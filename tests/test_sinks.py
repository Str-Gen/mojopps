"""Use private, small files for sink verification and failure paths."""

import io
import json
from pathlib import Path
import resource
import sys
import tempfile
import unittest
from argparse import Namespace
from unittest.mock import patch

from bench import sinks


@unittest.skipUnless(sys.platform == "linux", "The sink probe runs on Linux")
class Sinks(unittest.TestCase):
    def setUp(self):
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.root = Path(scratch.name)
        self.limit = resource.getrlimit(resource.RLIMIT_FSIZE)
        self.args = Namespace(
            exe=Path(sys.executable), threads=4, io="pread", features="rustiflow",
            length_source="wire", capture=Path(__file__), copies=1, packets=11,
            rows=2, scratch=[("scratch", self.root)], max_mib=1, runs=1,
            devices=[1, 2], gpu_memory_mib=512, window_mib=8, gpu_tile_mib=64,
            require_gpu=True, pause=0,
        )
        self.header = b"flow_id" + b",col" * 202 + b"\n"

    def child(self, cmd):
        self.assertLessEqual(resource.getrlimit(resource.RLIMIT_FSIZE)[0], 1 << 20)
        dst = Path(cmd[cmd.index("--export-path") + 1])
        if str(dst) != "/dev/null":
            dst.write_bytes(self.header + b"z\na\n")
        b = cmd[cmd.index("--backend") + 1]
        g = int(cmd[cmd.index("--gpus") + 1]) if b == "gpu" else 0
        stats = dict(backend=b, files=1, rows=2, records=11, packets=11,
                     length_source="wire", gpu_packets=11, host_packets=0,
                     gpu0_packets=6 if g == 2 else 11, gpu1_packets=5 if g == 2 else 0,
                     stream_files=1, stream_tiles=2, stream_peak_keys=2, host_decoded=0,
                     reducer="gpu", split_records=11, gpu0_decoded=6, gpu1_decoded=5,
                     peer_bytes=64 if g == 2 else 0, staged_exchange_bytes=0)
        return stats, dict(wall=0.1)

    def verify_cleanup(self):
        self.assertEqual(self.limit, resource.getrlimit(resource.RLIMIT_FSIZE))
        self.assertFalse(list(self.root.iterdir()))

    def execute(self):
        out = io.StringIO()
        with (patch.object(sinks, "timed", self.child),
              patch.object(sinks, "parse_stats", lambda x: x),
              patch.object(sinks, "fingerprint", side_effect=lambda p, fmt, n, rows: fmt)):
            sinks.execute(self.args, out)
        return list(map(json.loads, out.getvalue().splitlines()))[1:]

    def test_control_rotation_and_scratch(self):
        rows = self.execute()
        self.assertEqual(len(rows), 18)
        self.assertEqual(sum(r["trial"] == -1 for r in rows), 2)
        for r in rows:
            if r["sink"] == "discard":
                self.assertIsNone(r["digest"])
                self.assertEqual(r["file_s"] + r["directory_s"] + r["output_bytes"], 0)
            else:
                self.assertEqual(r["digest"], r["output"])
                self.assertGreater(r["output_bytes"], 0)
        ids = [(r["gpus"], r["output"], r["sink"]) for r in rows[2:]]
        self.assertEqual(len(set(ids)), 8)
        self.assertEqual(ids[8:], ids[1:8] + ids[:1])
        self.verify_cleanup()

    def test_reject_alias(self):
        for label in ("scratch", "control", "discard"):
            self.args.scratch = [("scratch", self.root), (label, self.root)]
            with self.assertRaisesRegex(ValueError, "Duplicate"):
                self.execute()
            self.verify_cleanup()

    def test_failed_flush_and_child(self):
        with patch.object(sinks, "sync_file", side_effect=OSError("flush")):
            with self.assertRaisesRegex(OSError, "flush"):
                self.execute()
        self.verify_cleanup()
        with patch.object(self, "child", side_effect=RuntimeError("exit")):
            with self.assertRaisesRegex(RuntimeError, "exit"):
                self.execute()
        self.verify_cleanup()

    def test_dense_csv(self):
        dst = self.root / "file"
        dst.write_bytes(self.header + b"z\na\n")
        expected = sinks.fingerprint(dst, "csv", 11, 2)
        dst.write_bytes(self.header + b"a\nz\n")
        self.assertEqual(sinks.fingerprint(dst, "csv", 11, 2), expected)
        for contents in (self.header + b"a\nz", self.header + b"a\n", b"a\nz\n" + self.header):
            dst.write_bytes(contents)
            with self.assertRaises(ValueError):
                sinks.fingerprint(dst, "csv", 11, 2)
