# Keeping key state across more than 2³² records

The single-pass experiment on [cluster 201](../machine.md) used one synthetic
capture with **4,294,967,313 records** and 2,097,152 distinct bidirectional keys.
At a fixed 64 host workers, CSV generation reached **249.90 Mpps on one H200
and 428.75 Mpps on two**, or **85.8% strong scaling efficiency**. Both GPUs
decoded and aggregated packets. The separate host-thread control below shows
why comparing a 32-thread baseline with a 64-thread pair is insufficient.

## Work and correctness

This is a header-only pcap in private tmpfs. The [generator](../traffic.md)
retained 226,124,686,198 of 3,620,224,405,590 original frame bytes. Its
294,844,163,230 file bytes include pcap framing. Original lengths come from
the synthetic generator. Traffic volumes exclude inter-frame gaps, physical
layer overhead and capture metadata. The 64-worker pair read 29.43 logical
GB/s and processed 180.59 Gbps of captured frames. The original lengths
correspond to **2.89 Tbps**. That equivalence cannot establish sustained
payload ingestion, line-rate capture or durable output throughput.

All timed variants use the full RustiFlow schema with explicit
`--length-source wire`. This policy estimates missing byte counts. The
RustiFlow-compatible default is `captured`. See [field-level comparisons](../traffic.md)
for equivalence limits. The CPU reference for this large test was the Mojo
CPU implementation with the same length policy. It produced 2,097,152 rows.
The SHA-256 digest of the C-locale sorted CSV including its header was common
to the CPU, striped GPU, persistent GPU and experimental overlap runs.

```text
a6073b5a9de25551996f0d6e42d21989fc02eb6b13ee630055d3d499e0b7a1d7
```

Sorting permits different export order across keys and preserves duplicate
rows. The smaller differential tests separately check capture-order
sensitivity, retransmission, timeout, malformed-input and schema behavior.
In this generated family each key has 2,048 or 2,049 records. It does not
exercise long TCP histories or high rates of early exports.

## Measured times

One warmup followed by five fresh-process trials per variant, rotated within
each output mode. Values are median wall time ± sample standard deviation.
Pipeline rates use the median internal timer. All records decoded, none
spilled. The CSV sink was `/dev/null`. Count-only still runs the reducers.

| Output | Workers | H200s | Wall s | Wall Mpps | Pipeline Mpps | Rows/s | CPU cores¹ | Peak RSS MiB² |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| CSV | 32 | 1 | 17.3148 ± 0.2626 | 248.05 | 264.60 | 121,119 | 11.49 | 266.0 |
| CSV | 32 | 2 | 12.7859 ± 0.3436 | 335.91 | 376.36 | 164,021 | 10.19 | 383.2 |
| CSV | 64 | 1 | 17.1867 ± 0.2787 | 249.90 | 268.23 | 122,021 | 15.58 | 341.2 |
| CSV | 64 | 2 | 10.0174 ± 0.1257 | 428.75 | 490.98 | 209,351 | 17.72 | 457.6 |
| Count | 32 | 1 | 16.3793 ± 0.1960 | 262.22 | 278.53 | 128,037 | 10.91 | 206.5 |
| Count | 32 | 2 | 11.8285 ± 0.3922 | 363.10 | 413.62 | 177,297 | 9.22 | 364.0 |
| Count | 64 | 1 | 16.4873 ± 0.1521 | 260.50 | 278.87 | 127,198 | 14.26 | 208.2 |
| Count | 64 | 2 | 9.3542 ± 0.2029 | 459.15 | 535.38 | 224,195 | 15.85 | 362.2 |

¹ Median user plus system CPU time divided by wall time, in logical CPU
equivalents. ² Highest process peak RSS across the five trials. This excludes
the tmpfs capture, device allocations and some driver-managed memory.

With both GPUs, increasing the worker count from 32 to 64 reduced median
elapsed input and decode time from 7.562 to 5.296 s. Grouping and reduction
stayed at 2.35 s, and exchange took 0.377 s. Formatting and publishing fell
from 0.941 to 0.562 s. The single GPU gained less than 1% in wall rate.
Holding worker counts at 32 gave 67.7% scaling efficiency. Count-only
efficiency at 64 workers was 88.1%. These observations implicate the input
path and CPU participation in scaling loss.

The 64-worker pair committed 46 tiles. The two readers decoded 2,147,472,882
and 2,147,494,431 packets. Device framing indexed 98.89% of records. Host
framing provided the remaining boundaries. Neither packet decoding nor
aggregation fell back. After exchanging compact packets, the two owners
processed 2,148,247,560 and 2,146,719,753 packets, with at most 1,048,949
keys per owner. There were no speculative repairs or history promotions.
The program counted 137,438,552,960 bytes of peer exchange. NVLink transmit
counter deltas of 68,694,487,040 and 68,744,064,000 bytes sum to that value.
Host-staged exchange was zero.

A separate 100 ms NVML run sampled 12.18 GiB total on each GPU at peak,
including a 0.60 GiB baseline. GPM intervals covered 98.9% and 99.3% of
the process lifetime. Time-weighted SM activity was 27.74% and 28.07%,
occupancy 6.79% and 7.07%, DRAM bandwidth 13.62% and 13.94% of peak.
The memory clock and bus width imply roughly 656 and 671 GB/s over sampled
intervals. These are counter-derived estimates. Host input arrived over PCIe
at approximately 15.69 and 15.58 GB/s. Neither GPU approached its measured
bulk memory or peer copy ceilings. A separate fenced profile accumulated
7.61 s in reads, 7.42 s in prefetch, 0.95 s in device inspection, 0.58 s
in decode and 3.86 s in reduction. Those stages include work from overlapping
streams and are not additive or directly comparable to elapsed phase times.

## What changed

With a 120,000 MiB budget per GPU and 32 workers, whole-file key stripes
(`0a2fc38`) needed four visits on one GPU or two visits on a pair. GPU 0
decoded the input and distributed by key. The 2-GPU run visited 8,589,934,626
records, took 25.3472 ± 0.5541 s (169.45 Mpps) and reached 111.32 GiB sampled
on GPU 0. One GPU took 44.0574 ± 0.5958 s (97.49 Mpps).

Persistent state (`4bb638f`) keeps a key's reduction cursor and TCP
state on its owner while recycling packet storage. Both devices decode
adjacent ranges and exchange only nonlocal metadata. Each owner applies
the earlier range first and receives capture-wide clock updates. A guessed
range boundary must agree with the completed earlier range. If it does
not, the second range is discarded and reread. The initial prototype
rejected this trace after 32 tiles when a false boundary matched two
plausible headers. Stronger lookahead and exact-position replay fixed it.
An initialization checker also caught reads of uninitialized state padding.
Zero-initializing the array eliminated those reports before promotion.

This strategy has distinct-key, row-arena and per-tile run bounds. It can
reject a file and restart on the CPU. Check `stream_files` and the
[documented constraints](../../README.md) before attributing results
to the GPU. UNSW lookahead stays on the ordinary path.

### Tile size and an overlap prototype

On a different, smaller 100 million record version with 1 million keys,
the RTX 5090 at 16 workers and 16 MiB windows reached 52.34 Mpps with
two stripes and 56.10 Mpps with 256 MiB tiles, both with 6,200 MiB of
flow workspace. At 12,288 MiB, 2,048 MiB tiles reached 67.95 Mpps.
Whole-file aggregation without a forced budget reached 66.02 Mpps.
This was an earlier single-device implementation with the same CPU digest
for the smaller input. The comparisons used five rotated samples per case.

A second-context prototype let reduction of one tile overlap decoding of
the next. On the large trace at 64 workers the two-device median improved
from 435.07 to 449.48 Mpps on the hash-balanced implementation (`841ef8a`).
Wall times were 9.8719 ± 0.1728 and 9.5553 ± 0.1395 s. Sampled memory
rose from about 12.18 to 16.33 GiB on GPU 0. RTX behavior depended on
tile size. At 128 MiB, median rates rose from 46.24 to 49.90 Mpps, while
at 3,072 MiB they fell from 67.82 to 65.78 Mpps. Keep this experiment
separate from release performance. The shipped code uses one processing
context per owner for this path.

## Repeat the matched comparison

Build in a clean checkout of `4bb638f` with its pinned submodules. The
measured development binary preceded only the final compile-time assertions
for copied state. It was 2,891,512 bytes and took 19.94 seconds to compile
in the worker. Its SHA-256 was
`bfcff106e708cf7debf68a2099f9541a025edba5272442958afb3685bcc4e2be`.
Use the report tool from `deff527` or later. A current build also runs the
commands, with a different owner hash and potentially different timings.

Use a new private scratch directory on a machine with headroom beyond the
275 GiB input. The following Bash session creates the pcap once. Prepare
the [aggregate model](../traffic.md) first. Its SHA-256 for this experiment
was `90e32e20cf0d179ae5e4b2b3056753d8fa54e648d86113079a7194fde5581abe`.

```bash
set -euo pipefail
export LC_ALL=C
pixi run --locked build
pixi run --locked build-traffic
work=$(mktemp -d /dev/shm/mojopps.XXXXXXXX)
export TMPDIR="$work"
p="$work/above.pcap"
build/traffic build/backbone.bin 4294967313 2097152 -1 interleaved sampled 42 32 \
    >"$p" 2>"$work/traffic.log"
common=(--stats --length-source wire -f rustiflow --output csv --header)
build/mojopps --backend cpu --threads 32 --io mmap "${common[@]}" "$p" \
    | sort -S 2G | sha256sum >"$work/cpu.sha256"
build/mojopps --backend gpu --gpus 2 --threads 64 --io pread --window-mib 24 \
    --gpu-exchange peer --gpu-memory-mib 24576 --gpu-stream-keys 1100000 \
    --gpu-tile-mib 3072 "${common[@]}" "$p" 2>"$work/pair.log" \
    | sort -S 2G | sha256sum >"$work/pair.sha256"
grep -q 'stream_files 1 ' "$work/pair.log"
cmp "$work/cpu.sha256" "$work/pair.sha256"
cat >"$work/variants.json" <<'JSON'
{
  "one32": {"threads":32,"gpu_stream_keys":2097152,"gpu_memory_mib":24576,"gpu_tile_mib":3072},
  "one64": {"threads":64,"gpu_stream_keys":2097152,"gpu_memory_mib":24576,"gpu_tile_mib":3072},
  "dual32": {"threads":32,"gpus":2,"gpu_exchange":"peer","gpu_stream_keys":1100000,"gpu_memory_mib":24576,"gpu_tile_mib":3072},
  "dual64": {"threads":64,"gpus":2,"gpu_exchange":"peer","gpu_stream_keys":1100000,"gpu_memory_mib":24576,"gpu_tile_mib":3072}
}
JSON
for output in csv none
do
    python bench/sweep.py "$p" "$work/variants.json" --window-mib 24 --io pread \
        --length-source wire --output "$output" --jsonl "$work/$output.jsonl"
    python bench/report.py "$work/$output.jsonl" --reference one64 \
        --traffic "$work/traffic.log" >"$work/$output.json"
done
rm -- "$p"
```

Keep the small files in `$work` with the executable digest, dependency
revisions and machine description. For the earlier replay comparison build
`0a2fc38` and replace the persistent key and tile options with
`--gpu-decode device --gpu-stripes 4 --gpu-memory-mib 120000` for one GPU
or `--gpu-decode device --gpu-stripes 2 --gpu-memory-mib 120000` for two.
Use 32 workers for both. Keep the peer exchange option on the pair.
