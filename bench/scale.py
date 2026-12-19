"""Translate a complete measured GPU sweep to line equivalents and input limits."""

import argparse
import json
import math
from pathlib import Path


# Decimal gigabytes. The two populations and averaging periods are different.
# Sources and scope are documented in results/network-scale.md.
BELGIUM_MONTH = 306.0
EVENING_DOWN = 1.544
EVENING_UP = 0.096
EVENING_TOTAL = round(EVENING_DOWN + EVENING_UP, 3)
CAIDA_MEAN = 838.488608134555


def positive(x):
    if not math.isfinite(x) or x <= 0:
        raise ValueError(f"Expected a finite positive value, got {x}")
    return x


def equivalents(gbps, monthly_gb=BELGIUM_MONTH, hourly_gb=EVENING_TOTAL):
    """Use a 365-day year and the sum of peak-hour downstream and upstream."""
    per_month = positive(monthly_gb) * 8 * 12 / (365 * 86400)
    per_hour = positive(hourly_gb) * 8 / 3600
    return dict(
        original_Gbps=positive(gbps),
        monthly_line_equivalents=gbps / per_month,
        peak_hour_household_equivalents=gbps / per_hour,
    )


def forecast(
    point,
    traffic,
    *,
    storage=(),
    sink_rows=(),
    packet_sizes=(64, 256, CAIDA_MEAN, 1500),
    month=BELGIUM_MONTH,
    hour=EVENING_TOTAL,
):
    """Extrapolate only from complete, decoded generator workloads.

    A rate in records per second counts the input cost of even a failed decode.
    Requiring equal record and packet counts avoids valuing rejected traffic as
    useful analysis. Count-only sweeps still perform the indicated reduction.
    """
    count, original, captured, size = traffic
    if not (0 < count and 0 < captured <= original and size == 24 + count * 16 + captured):
        raise ValueError("Invalid generated capture totals")
    if (
        point["samples"] < 5
        or point["records"] != point["packets"]
        or point["records"] <= 0
        or point["records"] % count
    ):
        raise ValueError("Need at least five complete, fully decoded trials")
    mpps = positive(point["record_mpps"])
    expected = mpps * original / count * 0.008
    if not math.isclose(expected, point["original_equivalent_Gbps"], rel_tol=1e-10):
        raise ValueError("Original byte totals disagree with this series")
    measured = equivalents(expected, month, hour)
    rows_per_million = point["rows_per_s"] / mpps
    if not math.isfinite(rows_per_million) or rows_per_million < 0:
        raise ValueError("Invalid export rate")
    measured.update(
        record_Mpps=mpps,
        captured_Gbps=mpps * captured / count * 0.008,
        file_GB_s=mpps * size / count / 1000,
        rows_per_s=point["rows_per_s"],
        rows_per_million_packets=rows_per_million,
        input_file_reduction_pct=100 * (1 - size / (24 + 16 * count + original)),
        gpu_aggregate_pct=point["gpu_aggregate_pct"],
        max_host_reduced=point["max_host_reduced"],
        max_host_decode_records=point["max_host_decode_records"],
        samples=point["samples"],
        wall_s=point["wall_s"],
        wall_sd_s=point["wall_sd_s"],
        output=point["output"],
    )
    sizes = [
        dict(mean_bytes=n, **equivalents(mpps * positive(n) * 0.008, month, hour))
        for n in packet_sizes
    ]
    limits = []
    combined = []
    if sink_rows and (point["output"] == "none" or not rows_per_million):
        raise ValueError("A sink limit requires a measured export workload")
    for gb_s in storage:
        # Physical pcap includes the global header and 16 bytes per record.
        rate = min(mpps, positive(gb_s) * 1000 * count / size)
        limits.append(
            dict(
                input_GB_s=gb_s,
                record_Mpps=rate,
                **equivalents(rate * original / count * 0.008, month, hour),
            )
        )
    # Keep the observed row density and schema. An independent sink may
    # limit throughput even when input is already resident.
    for capacity in sink_rows:
        for gb_s in storage or (None,):
            ceiling = min(mpps, positive(capacity) / rows_per_million)
            if gb_s is not None:
                ceiling = min(ceiling, gb_s * 1000 * count / size)
            combined.append(
                dict(
                    input_GB_s=gb_s,
                    sink_rows_per_s=capacity,
                    record_Mpps=ceiling,
                    rows_per_s=ceiling * rows_per_million,
                    **equivalents(ceiling * original / count * 0.008, month, hour),
                )
            )
    return dict(
        input_records=count,
        original_bytes=original,
        captured_bytes=captured,
        pcap_bytes=size,
        copies_per_trial=point["records"] // count,
        assumptions=dict(GB_per_month=month, GB_per_peak_hour=hour),
        measured_rate_and_equivalents=measured,
        fixed_Mpps_sensitivity=sizes,
        ideal_read_overlap_bounds=limits,
        ideal_export_overlap_bounds=combined,
    )


def main():
    if __package__:
        from .report import summarize, traffic_counts
    else:
        from report import summarize, traffic_counts

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("sweep", type=Path)
    parser.add_argument("traffic", type=Path, help="stderr from one traffic generator invocation")
    parser.add_argument("--variant", help="Limit the report to this variant")
    parser.add_argument("--monthly-gb", type=float, default=BELGIUM_MONTH)
    parser.add_argument("--peak-hour-gb", type=float, default=EVENING_TOTAL)
    parser.add_argument("--input-gb-s", nargs="+", type=float, default=[], help="Decimal GB/s")
    parser.add_argument("--sink-rows-s", nargs="+", type=float, default=[],
                        help="External sink capacities for this schema, in rows per second")
    parser.add_argument("--mean-bytes", nargs="+", type=float, default=[64, 256, CAIDA_MEAN, 1500])
    args = parser.parse_args()
    with args.sweep.open() as stream:
        header = json.loads(next(stream))
        rows = [json.loads(line) for line in stream]
    traffic = traffic_counts(args.traffic.read_text())
    points = summarize(header, rows, traffic)
    if args.variant:
        if args.variant not in points:
            parser.error("Variant missing from the sweep")
        points = {args.variant: points[args.variant]}
    result = {}
    for key, point in points.items():
        spec = header["plan"][key]
        if spec.get("profile"):
            parser.error("Rerun without diagnostic fences for throughput estimates")
        result[key] = dict(
            gpus=spec["gpus"],
            features=spec["features"],
            length_source=spec["length_source"],
            **forecast(
                point,
                traffic,
                storage=args.input_gb_s,
                sink_rows=args.sink_rows_s,
                packet_sizes=args.mean_bytes,
                month=args.monthly_gb,
                hour=args.peak_hour_gb,
            ),
        )
    print(json.dumps(result, indent=2, allow_nan=False))


if __name__ == "__main__":
    main()
