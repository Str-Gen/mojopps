"""Accounting and worker identity for concurrent and sequential capture jobs."""

import sys
import unittest
from argparse import Namespace
from copy import deepcopy
from pathlib import Path
from unittest.mock import patch

from bench.independent import configurations, launch, measure, per_input, summarize_workers, validate


class Independent(unittest.TestCase):
    def setUp(self):
        self.args = Namespace(worker=Path("worker"), threads=8, window_mib=24, io="pread",
                              output="csv", length_source="wire", features="rustiflow",
                              gpu_stream_keys=200, gpu_tile_mib=384, gpu_memory_mib=4096,
                              routed_keys=120, exchange="peer", batch=None, capture="file.pcap")
        self.plans = configurations(self.args)
        self.log = (
            "backend gpu reducer gpu workers 8 files 1 records 105 packets 100 rows 7 "
            "lanes 4 host_decoded 0 gpu_indexed 105 gpu_packets 100 host_packets 0 "
            "gpu_partitions 1 gpu_fp64 1 max_batch 105 seconds 0.1 frame_s 0.1 "
            "decode_s 0.1 Mpps 0.001 length_source wire gpu0_packets 100 gpu1_packets 0 "
            "peer_bytes 0 staged_exchange_bytes 0 stream_files 1 stream_tiles 2 "
            "stream_peak_keys 7 stream_host_runs 0\n"
        )

    def test_device_visibility(self):
        one, two = self.plans["pair"]
        for spec in (one, two):
            cmd, env = launch(self.args, spec)
            self.assertIsNone(env)
            self.assertEqual(cmd[1], str(spec[0]))
            self.assertNotIn("--gpus", cmd)
        cmd, env = launch(self.args, self.plans["routed_twice"][0])
        self.assertEqual(cmd[-2:], ["file.pcap"] * 2)
        for flag, value in (("--threads", "16"), ("--gpus", "2"),
                            ("--gpu-exchange", "peer"), ("--gpu-stream-keys", "120")):
            self.assertEqual(cmd[cmd.index(flag) + 1], value)
        self.args.worker = None
        self.args.exe = Path("mojopps")
        self.args.visible = ["a", "b"]
        cmd, env = launch(self.args, two)
        self.assertEqual(env["CUDA_VISIBLE_DEVICES"], "b")

    def test_work_and_identity(self):
        one = self.plans["single"][0]
        data = self.log + "ordinal 0 begin_ns 10 end_ns 20\n"
        result = validate(self.args, one, data)
        self.assertEqual(per_input(result), (105, 100, 7))
        self.assertEqual(per_input(dict(records=210, packets=200, rows=14, files=2)),
                         per_input(result))
        with self.assertRaises(RuntimeError):
            per_input(dict(records=210, packets=200, rows=15, files=2))
        for key, wrong in (("ordinal 0", "ordinal 1"), ("end_ns 20", "end_ns 10"),
                           ("host_decoded 0", "host_decoded 1"), ("peer_bytes 0", "peer_bytes 8"),
                           ("gpu0_packets 100", "gpu0_packets 99"), ("stream_files 1", "stream_files 0")):
            with self.assertRaises(RuntimeError):
                validate(self.args, one, data.replace(key, wrong))

    def test_concurrent_verbose_workers(self):
        def command(args, spec):
            code = (
                "import sys, time\n"
                "start = time.perf_counter_ns()\n"
                "print('x' * 262144, file=sys.stderr)\n"
                f"print({self.log!r}, file=sys.stderr)\n"
                f"print('ordinal', {spec[0]}, 'begin_ns', start, 'end_ns', "
                "time.perf_counter_ns(), file=sys.stderr)"
            )
            return [sys.executable, "-c", code], None

        with patch("bench.independent.launch", command):
            result = measure(self.args, self.plans["pair"])
        self.assertEqual([r["ordinal"] for r in result["samples"]], [0, 1])
        self.assertGreaterEqual(result["wall"], result["span_s"])
        self.assertLessEqual(result["overlap_s"], result["span_s"])

    def test_summary_rechecks_samples_and_denominators(self):
        self.args.routed_keys = None
        self.args.runs = 2
        report = dict(options=vars(self.args), commands={}, warmup={}, runs={})
        for name, specs in configurations(self.args).items():
            children = []
            report["commands"][name] = [launch(self.args, spec)[0] for spec in specs]
            for spec in specs:
                pos = spec[0]
                times = f"ordinal {pos} begin_ns {10 + pos} end_ns {20 + pos}"
                children.append(validate(self.args, spec, self.log + times))
            second = len(specs) == 2
            row = dict(samples=children, wall=2 if second else 1,
                       span_s=11e-9 if second else 10e-9, overlap_s=9e-9 if second else 0)
            report["warmup"][name] = dict(row, wall=121)
            report["runs"][name] = [deepcopy(row) for _ in range(self.args.runs)]
        result = summarize_workers(report)
        self.assertEqual(result["cases"]["pair"]["packets"], 200)
        self.assertAlmostEqual(result["efficiency"]["weak"]["span"], 10 / 11)
        self.assertAlmostEqual(result["efficiency"]["weak"]["wall"], .5)

        for field in ("ordinal", "rows", "gpu1_packets", "host_decoded"):
            bad = deepcopy(report)
            bad["runs"]["pair"][1]["samples"][1][field] += 1
            with self.assertRaises((RuntimeError, ValueError)):
                summarize_workers(bad)
        for field in ("overlap_s", "span_s", "wall"):
            bad = deepcopy(report)
            bad["warmup"]["pair"][field] = -1
            with self.assertRaises(ValueError):
                summarize_workers(bad)
        bad = deepcopy(report)
        bad["commands"]["single"][0].append("--profile")
        with self.assertRaises(ValueError):
            summarize_workers(bad)
        report["runs"]["pair"].pop()
        with self.assertRaises(ValueError):
            summarize_workers(report)
