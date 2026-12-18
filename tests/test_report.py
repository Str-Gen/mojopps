"""Check benchmark accounting without any accelerator."""

import unittest
from argparse import Namespace
from bench.run import check_stream
from bench.report import device_usage, summarize, traffic_counts


class Accounting(unittest.TestCase):
    def setUp(self):
        plan = dict(one=dict(threads=4, copies=2, gpus=1, output="none"),
                    two=dict(threads=4, copies=2, gpus=2, output="none"))
        self.header = dict(plan=plan, capture_bytes=88, runs=2)
        self.rows = [
            dict(trial=i, name=k, backend="gpu", wall=elapsed, seconds=elapsed / 2,
                 records=4, packets=2, rows=1, gpu_packets=2, gpu0_packets=1, gpu1_packets=1,
                 gpu_indexed=3, host_decoded=0, cpu_percent=300, peak_rss_bytes=10)
            for k, times in (("one", [80, 3, 5]), ("two", [60, 1, 3]))
            for i, elapsed in enumerate(times)
        ]
        self.counts = traffic_counts("records 2 original 64 captured 32 file 88 seconds 0.1")

    def test_selective_stream_spill(self):
        plan = Namespace(gpus=1, gpu_exchange=None, gpu_stream_keys=200)
        row = dict(files=1, stream_files=1, stream_tiles=2, stream_peak_keys=100,
                   packets=5097, gpu_packets=1000, host_packets=4097, host_decoded=0,
                   reducer="mixed", stream_host_runs=1)
        with self.assertRaises(RuntimeError):
            check_stream(row, plan)
        plan.allow_spill = True
        check_stream(row, plan)
        for override in (dict(stream_files=0), dict(host_decoded=1), dict(host_packets=1),
                         dict(stream_host_runs=0), dict(stream_host_runs=2),
                         dict(gpu_packets=0, host_packets=5097)):
            with self.assertRaises(RuntimeError):
                check_stream(dict(row, **override), plan)
        plan.require_gpu = True
        with self.assertRaises(RuntimeError):
            check_stream(row, plan)
        check_stream(dict(row, gpu_packets=5097, host_packets=0, stream_host_runs=0,
                          reducer="gpu"), plan)

    def test_denominators(self):
        row = summarize(self.header, self.rows, self.counts, "one")["two"]
        self.assertEqual(row["efficiency"], 1)
        self.assertEqual(row["samples"], 2)
        self.assertEqual(row["packet_mpps"], 1e-6)
        self.assertEqual(row["record_mpps"], 2e-6)
        self.assertEqual(row["pipeline_packet_mpps"], 2e-6)
        self.assertEqual(row["gpu_index_pct"], 75)
        self.assertEqual(row["rows_per_s"], 0.5)
        self.assertEqual(row["captured_Gbps"], 32 * 8 / 1e9)
        self.assertEqual(row["original_equivalent_Gbps"], 64 * 8 / 1e9)
        self.assertEqual(row["logical_file_GB_s"], 88 / 1e9)

    def test_reject_incomplete_or_unmatched_runs(self):
        for rows in [self.rows[:-1], self.rows[1:], self.rows + self.rows[:1],
                     [dict(self.rows[0], records=8), *self.rows[1:]],
                     [*self.rows[:-1], dict(self.rows[-1], gpu1_packets=0)]]:
            with self.assertRaises(ValueError):
                summarize(self.header, rows)
        with self.assertRaises(ValueError):
            traffic_counts("records 2 original 64 captured 32 file 98")
        with self.assertRaises(ValueError):
            summarize(self.header, self.rows, (2, 64, 34, 90))
        with self.assertRaises(ValueError):
            summarize(self.header, self.rows, reference="two")

    def test_missing_and_irregular_samples(self):
        gpu = dict(id=0, name="example", baseline_bytes=64, memory_bus_bits=128)
        header = dict(devices=[gpu])
        rows = [dict(id=0, used_bytes=96, dt=1, dram_bandwidth_pct=100, mem_mhz=1000),
                dict(id=0, used_bytes=128, dt=3, dram_bandwidth_pct=0, mem_mhz=1000),
                dict(end=5, code=0)]
        result = device_usage(header, rows)[0]
        self.assertIsNone(result["active_pct"])
        self.assertEqual(result["peak_bytes"], 128)
        self.assertEqual(result["dram_bandwidth_pct"], 25)
        self.assertEqual(result["dram_observed_fraction"], 0.8)
        self.assertEqual(result["estimated_dram_GB_s"], 8)
        gpu["memory_bus_bits"] = None
        self.assertIsNone(device_usage(header, rows)[0]["estimated_dram_GB_s"])
        with self.assertRaises(ValueError):
            device_usage(header, rows[:-1])
