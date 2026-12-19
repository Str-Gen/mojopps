"""Derive packet, byte, export and scaling rates from a completed GPU sweep."""

import argparse
import json
import math
from pathlib import Path
import re
from statistics import median, stdev
from types import SimpleNamespace

if __package__:
    from .run import check_stream
else:
    from run import check_stream


def traffic_counts(text):
    """Read exactly one native traffic generator report."""
    matches = re.findall(
        r"^records (\d+) original (\d+) captured (\d+) file (\d+)(?: |$)", text, re.M
    )
    if len(matches) != 1:
        raise ValueError("Expected one native traffic generation record")
    n, original, captured, size = map(int, matches[0])
    if not n or original < captured or size != 24 + n * 16 + captured:
        raise ValueError("Inconsistent pcap totals")
    return n, original, captured, size


def rates(samples, plan, size, traffic):
    def med(key):
        return median(row[key] for row in samples)

    wall, core = med("wall"), med("seconds")
    n, packets, rows = (samples[0][key] for key in ("records", "packets", "rows"))
    if not 0 < packets <= n or rows < 0:
        raise ValueError("Invalid work counts")
    copies = plan["copies"]
    result = dict(
        gpus=plan["gpus"], threads=plan["threads"], samples=len(samples),
        output=plan["output"], records=n, packets=packets, rows=rows,
        wall_s=wall, wall_sd_s=stdev(r["wall"] for r in samples),
        pipeline_s=core, pipeline_sd_s=stdev(r["seconds"] for r in samples),
        record_mpps=n / wall / 1e6, packet_mpps=packets / wall / 1e6,
        pipeline_packet_mpps=packets / core / 1e6, rows_per_s=rows / wall,
        logical_file_GB_s=size * copies / wall / 1e9,
        gpu_index_pct=100 * med("gpu_indexed") / n,
        gpu_aggregate_pct=100 * med("gpu_packets") / packets,
        # Flag every trial with spill even if the median has none.
        max_host_decode_records=max(r["host_decoded"] for r in samples),
        max_host_reduced=max(packets - r["gpu_packets"] for r in samples),
        cpu_pct=med("cpu_percent"), peak_rss_bytes=max(r["peak_rss_bytes"] for r in samples),
    )
    for key in ("device_init_s", "decode_s", "exchange_s", "group_s", "publish_s",
                "stream_tiles", "stream_peak_keys", "peer_bytes", "staged_exchange_bytes",
                "stream_split_runs", "stream_ordered_runs", "stream_partial_runs", "stream_overlaps",
                "stream_staging_bytes", "stream_staging_slots",
                "gpu0_packets", "gpu1_packets", "gpu0_decoded", "gpu1_decoded"):
        if all(key in r for r in samples):
            result[key] = med(key)
    if plan["gpus"] == 2:
        # A balanced median can conceal a different overloaded owner each time.
        result["max_owner_share_pct"] = max(
            100 * max(r["gpu0_packets"], r["gpu1_packets"]) / r["gpu_packets"]
            for r in samples
        )
    if traffic:
        count, original, captured, file_size = traffic
        if n != count * copies or file_size != size:
            raise ValueError("Sweep and generated capture sizes/counts differ")
        result["original_equivalent_Gbps"] = 8 * original * copies / wall / 1e9
        result["captured_Gbps"] = 8 * captured * copies / wall / 1e9
    return result


def summarize(header, rows, traffic=None, reference=None):
    """Require one warmup, complete blocks, fixed work and comparable settings."""
    plan = header["plan"]
    runs = header["runs"]
    if not plan or runs < 2:
        raise ValueError("Need variants and at least two measured runs")
    if reference and (reference not in plan or plan[reference]["gpus"] != 1):
        raise ValueError("Scaling needs a one-device reference")
    signatures = {tuple(p.get(k) for k in ("capture", "copies", "output", "features",
                                            "length_source", "profile")) for p in plan.values()}
    if len(signatures) != 1:
        raise ValueError("Variants use different workloads")
    todo = {(i, name) for name in plan for i in range(runs + 1)}
    samples = {name: [] for name in plan}
    expected = None
    for row in rows:
        key = (row["trial"], row["name"])
        if key not in todo:
            raise ValueError(f"Unexpected sample {key}")
        todo.remove(key)
        counts = row["records"], row["packets"], row["rows"]
        if expected is not None and counts != expected:
            raise ValueError("Unequal work")
        expected = counts
        if row["backend"] != "gpu" or not 0 < row["gpu_packets"] <= row["packets"]:
            raise ValueError("No verified GPU aggregation")
        if not header.get("allow_spill", False) and row["gpu_packets"] != row["packets"]:
            raise ValueError("Unexpected host spill")
        spec = plan[row["name"]]
        if spec.get("gpu_stream_keys"):
            # Recheck the committed path even for saved or externally assembled
            # results. An opt-in to tagged long runs cannot admit full replay.
            settings = SimpleNamespace(
                gpus=spec["gpus"], gpu_exchange=spec.get("gpu_exchange"),
                gpu_stream_keys=spec["gpu_stream_keys"],
                allow_spill=header.get("allow_spill", False),
                profile=spec.get("profile", False), threads=spec["threads"],
            )
            try:
                check_stream(row, settings)
            except (KeyError, RuntimeError) as error:
                raise ValueError(f"Unverified streaming trial {key}") from error
        if spec["gpus"] == 2:
            a, b = row["gpu0_packets"], row["gpu1_packets"]
            if min(a, b) <= 0 or a + b != row["gpu_packets"]:
                raise ValueError("Both owners must aggregate packets")
        elif spec["gpus"] != 1 or row.get("gpu1_packets", 0) or (
            row.get("gpu0_packets", row["gpu_packets"]) != row["gpu_packets"]
        ):
            raise ValueError("Device counts disagree with the one-owner plan")
        if any(not math.isfinite(row[k]) or row[k] <= 0 for k in ("wall", "seconds")):
            raise ValueError("Invalid timing")
        if row["trial"]:
            samples[row["name"]].append(row)
    if todo:
        raise ValueError(f"Incomplete sweep with {len(todo)} missing samples")
    result = {k: rates(v, plan[k], header["capture_bytes"], traffic) for k, v in samples.items()}
    if reference:
        baseline = result[reference]
        for group in result.values():
            if group["gpus"] == 2:
                group["reference"] = reference
                group["same_threads"] = group["threads"] == baseline["threads"]
                group["efficiency"] = group["packet_mpps"] / (2 * baseline["packet_mpps"])
                group["pipeline_efficiency"] = (
                    group["pipeline_packet_mpps"] / (2 * baseline["pipeline_packet_mpps"])
                )
    return result

def device_usage(header, rows):
    """Time-weight GPM intervals. Preserve missing counters as unknown."""
    if not rows or rows[-1].get("code") != 0 or rows[-1].get("end", 0) <= 0:
        raise ValueError("Missing or failed monitored process")
    result = {}
    for gpu in header["devices"]:
        samples = [r for r in rows[:-1] if r["id"] == gpu["id"]]
        if not samples or any(r.get("dt", 1) <= 0 for r in samples):
            raise ValueError("Missing samples or invalid monitoring interval")
        row = dict(name=gpu["name"], baseline_bytes=gpu["baseline_bytes"],
                   peak_bytes=max(s["used_bytes"] for s in samples))
        for key in ("active_pct", "sm_busy_pct", "occupancy_pct", "dram_bandwidth_pct",
                    "pcie_rx_mib_s", "pcie_tx_mib_s", "link_tx_mib_s", "link_rx_mib_s"):
            pts = [(s[key], s["dt"]) for s in samples if "dt" in s and s.get(key) is not None]
            seconds = sum(dt for _, dt in pts)
            row[key] = sum(v * dt for v, dt in pts) / seconds if seconds else None
        # Theoretical bytes per cycle use a DDR memory clock and the reported
        # bus width. These are estimates, not an instrumented byte count.
        bandwidth = [s for s in samples if "dt" in s and s.get("mem_mhz") is not None
                     and s.get("dram_bandwidth_pct") is not None and gpu.get("memory_bus_bits")]
        observed = sum(s["dt"] for s in bandwidth)
        row["dram_observed_fraction"] = observed / rows[-1]["end"]
        row["estimated_dram_GB_s"] = (
            sum(s["dt"] * s["mem_mhz"] * s["dram_bandwidth_pct"] for s in bandwidth)
            / observed * 2 * gpu["memory_bus_bits"] / 8 / 1000 / 100 if observed else None
        )
        result[gpu["id"]] = row
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("jsonl", type=Path, help="Complete sweep, telemetry or independent worker file")
    parser.add_argument("--independent", action="store_true", help="Check independent.py JSON")
    parser.add_argument("--traffic", type=Path, help="Generator stderr for one input copy")
    parser.add_argument("--reference", help="Name of the one-device variant for strong scaling")
    args = parser.parse_args()
    if args.independent:
        if args.traffic or args.reference:
            parser.error("Use --traffic and --reference with a sweep")
        if __package__:
            from .independent import summarize_workers
        else:
            from independent import summarize_workers
        result = summarize_workers(json.loads(args.jsonl.read_text()))
        print(json.dumps(result, indent=2, allow_nan=False))
        return
    with args.jsonl.open() as stream:
        header = json.loads(next(stream))
        records = [json.loads(line) for line in stream]
    if "plan" in header:
        traffic = traffic_counts(args.traffic.read_text()) if args.traffic else None
        result = summarize(header, records, traffic, args.reference)
    else:
        if args.traffic or args.reference:
            parser.error("Use --traffic and --reference with a sweep")
        result = device_usage(header, records)
    print(json.dumps(result, indent=2, allow_nan=False))


if __name__ == "__main__":
    main()

