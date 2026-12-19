"""Check benchmark accounting without any accelerator."""

import unittest
from argparse import Namespace
from bench.run import check_stream
from bench.scale import equivalents, forecast
from bench.report import device_usage, summarize, traffic_counts


class Accounting(unittest.TestCase):
    def setUp(self):
        plan = dict(one=dict(threads=4, copies=2, gpus=1, output="none"),
                    two=dict(threads=4, copies=2, gpus=2, output="none"))
        self.header = dict(plan=plan, capture_bytes=88, runs=2)
        self.rows = [
            dict(trial=i, name=k, backend="gpu", wall=elapsed, seconds=elapsed / 2,
                 records=4, packets=2, rows=1, gpu_packets=2,
                 gpu0_packets=2 if k == "one" else 1, gpu1_packets=int(k == "two"),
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

    def test_retained_staging(self):
        args = Namespace(gpus=2, gpu_exchange="staged", gpu_stream_keys=200)
        row = dict(files=2, stream_files=2, stream_tiles=8, stream_peak_keys=100,
                   records=2_000_000, packets=2_000_000, gpu_packets=2_000_000,
                   gpu0_packets=1_000_000, gpu1_packets=1_000_000,
                   split_records=2_000_000, gpu0_decoded=1_000_000, gpu1_decoded=1_000_000,
                   host_packets=0, host_decoded=0, reducer="gpu", peer_bytes=0,
                   staged_exchange_bytes=64 << 20, stream_staging_bytes=32 << 20,
                   stream_staging_slots=3)
        check_stream(row, args)
        check_stream(dict(row, stream_staging_slots=1), args)
        for override in (dict(stream_staging_bytes=0), dict(stream_staging_bytes=33 << 20),
                         dict(stream_staging_slots=0), dict(stream_staging_slots=2),
                         dict(peer_bytes=2), dict(staged_exchange_bytes=8 << 20)):
            with self.assertRaises(RuntimeError):
                check_stream(dict(row, **override), args)
        del row["stream_staging_bytes"]
        with self.assertRaises(RuntimeError):
            check_stream(row, args)
        del row["stream_staging_slots"]
        check_stream(row, args)  # Older CLI version.

    def test_stream_runs(self):
        plan = Namespace(gpus=1, gpu_exchange=None, gpu_stream_keys=200)
        row = dict(files=2, stream_files=2, stream_tiles=7, stream_peak_keys=100,
                   packets=703, gpu_packets=703, host_packets=0, host_decoded=0,
                   reducer="gpu", stream_ordered_runs=3, stream_split_runs=700,
                   stream_overlaps=5)
        check_stream(row, plan)
        check_stream(dict(row, stream_partial_runs=0), plan)
        check_stream(dict(row, stream_partial_runs=3, stream_split_runs=697), plan)
        for override in (dict(stream_ordered_runs=-1), dict(stream_split_runs=701),
                         dict(stream_partial_runs=-1), dict(stream_partial_runs=1),
                         dict(stream_partial_runs=4, stream_split_runs=690),
                         dict(stream_split_runs=0, stream_ordered_runs=0),
                         dict(stream_overlaps=-1), dict(stream_overlaps=6)):
            with self.assertRaises(RuntimeError):
                check_stream(dict(row, **override), plan)
        for key in ("stream_ordered_runs", "stream_split_runs"):
            with self.assertRaises(RuntimeError):
                check_stream({k: v for k, v in row.items() if k != key}, plan)
        plan.threads = 1
        with self.assertRaises(RuntimeError):
            check_stream(row, plan)
        plan.threads = 2
        plan.profile = True
        with self.assertRaises(RuntimeError):
            check_stream(row, plan)
        check_stream(dict(row, stream_overlaps=0), plan)

    def test_denominators(self):
        row = summarize(self.header, self.rows, self.counts, "one")["two"]
        self.assertEqual(row["efficiency"], 1)
        self.assertEqual(row["pipeline_efficiency"], 1)
        self.assertEqual(row["max_owner_share_pct"], 50)
        self.assertEqual(row["samples"], 2)
        self.assertEqual(row["packet_mpps"], 1e-6)
        self.assertEqual(row["record_mpps"], 2e-6)
        self.assertEqual(row["pipeline_packet_mpps"], 2e-6)
        self.assertEqual(row["gpu_index_pct"], 75)
        self.assertEqual(row["rows_per_s"], 0.5)
        self.assertEqual(row["captured_Gbps"], 32 * 8 / 1e9)
        self.assertEqual(row["original_equivalent_Gbps"], 64 * 8 / 1e9)
        self.assertEqual(row["logical_file_GB_s"], 88 / 1e9)

    def test_owner_balance_and_pipeline(self):
        for r in self.rows:
            r.update(records=10, packets=10, gpu_packets=10, gpu0_packets=10)
            if r["name"] == "two":
                first = 2 if r["trial"] == 2 else 8
                r.update(gpu0_packets=first, gpu1_packets=10 - first)
                r["seconds"] /= 2
        point = summarize(self.header, self.rows, reference="one")["two"]
        self.assertEqual(point["gpu0_packets"], 5)
        self.assertEqual(point["max_owner_share_pct"], 80)
        self.assertEqual(point["pipeline_efficiency"], 2 * point["efficiency"])
        self.rows[0]["gpu1_packets"] = 1
        with self.assertRaises(ValueError):
            summarize(self.header, self.rows)

    def test_saved_stream_requires_tagged_spill(self):
        self.header["allow_spill"] = True
        self.header["plan"].pop("two")
        self.header["plan"]["one"].update(gpu_stream_keys=20)
        rows = [dict(r, records=5000, packets=5000, gpu_packets=903, gpu0_packets=903,
                     host_packets=4097, reducer="mixed", files=2, stream_files=2,
                     stream_tiles=3, stream_peak_keys=18, stream_host_runs=1)
                for r in self.rows if r["name"] == "one"]
        self.assertEqual(summarize(self.header, rows)["one"]["max_host_reduced"], 4097)
        for bad in (dict(stream_host_runs=0), dict(stream_files=1), dict(host_decoded=2)):
            with self.assertRaises(ValueError):
                summarize(self.header, [dict(rows[0], **bad), *rows[1:]])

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


class NetworkScale(unittest.TestCase):
    def setUp(self):
        # Two copies, 10 Mpps, 100 original and 40 captured bytes per frame.
        self.traffic = (10, 1000, 400, 584)
        self.point = dict(
            records=20, packets=20, samples=5, record_mpps=10,
            original_equivalent_Gbps=8, gpu_aggregate_pct=90, rows_per_s=10_000,
            max_host_reduced=2, max_host_decode_records=4,
            wall_s=2e-6, wall_sd_s=1e-8, output="csv",
        )

    def test_denominators(self):
        rates = equivalents(8, monthly_gb=365 * 86400 / 12, hourly_gb=3600)
        self.assertAlmostEqual(rates["monthly_line_equivalents"], 1.)
        self.assertAlmostEqual(rates["peak_hour_household_equivalents"], 1.)
        cases = forecast(self.point, self.traffic, storage=(.292, 1), packet_sizes=(50,))
        self.assertEqual(cases["copies_per_trial"], 2)
        point = cases["measured_rate_and_equivalents"]
        self.assertEqual(point["max_host_reduced"], 2)
        self.assertEqual(point["max_host_decode_records"], 4)
        self.assertAlmostEqual(point["captured_Gbps"], 3.2)
        self.assertAlmostEqual(point["file_GB_s"], .584)
        self.assertAlmostEqual(point["input_file_reduction_pct"], 100 * (1 - 584 / 1184))
        self.assertEqual(cases["fixed_Mpps_sensitivity"][0]["original_Gbps"], 4)
        slow, fast = cases["ideal_read_overlap_bounds"]
        self.assertAlmostEqual(slow["record_Mpps"], 5.)
        self.assertAlmostEqual(fast["record_Mpps"], 10.)
        self.assertAlmostEqual(slow["original_Gbps"], 4.)

    def test_export_and_read_limits(self):
        result = forecast(self.point, self.traffic, storage=(.292, 1), sink_rows=(3000, 9000))
        self.assertEqual(result["measured_rate_and_equivalents"]["rows_per_million_packets"], 1000)
        self.assertEqual([r["record_Mpps"] for r in result["ideal_export_overlap_bounds"]],
                         [3, 3, 5, 9])
        resident = forecast(self.point, self.traffic, sink_rows=(11000,))
        row, = resident["ideal_export_overlap_bounds"]
        self.assertIsNone(row["input_GB_s"])
        self.assertEqual(row["rows_per_s"], 10000)
        for bad in (dict(output="none"), dict(rows_per_s=0), dict(rows_per_s=float("nan"))):
            with self.assertRaises(ValueError):
                forecast(dict(self.point, **bad), self.traffic, sink_rows=(11000,))
        with self.assertRaises(ValueError):
            forecast(self.point, self.traffic, sink_rows=(0,))

    def test_refuse_unusable_trials(self):
        for bad in (dict(samples=4), dict(packets=19), dict(records=19, packets=19),
                    dict(original_equivalent_Gbps=16), dict(record_mpps=float("nan"))):
            with self.assertRaises(ValueError):
                forecast(dict(self.point, **bad), self.traffic)
        with self.assertRaises(ValueError):
            forecast(self.point, (10, 1000, 400, 400))
        for bad in (dict(storage=(0,)), dict(month=-1), dict(hour=float("inf")),
                    dict(packet_sizes=(0,))):
            with self.assertRaises(ValueError):
                forecast(self.point, self.traffic, **bad)
