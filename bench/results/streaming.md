# Keeping key state across more than 2³² records

The single-pass experiment on [cluster 201](../machine.md) used one synthetic
capture with **4,294,967,313 records** and 2,097,152 distinct bidirectional keys.
At a fixed 64 host workers, CSV generation reached **249.90 Mpps on one H200
and 428.75 Mpps on two**, or **85.8% strong scaling efficiency**. Both GPUs
decoded and aggregated packets. The separate host-thread control below shows
why comparing a 32-thread baseline with a 64-thread pair is insufficient.
[A follow-up](#matched-follow-up-at-larger-tile-sizes) reached **281.82**
and **450.57 Mpps** using fewer, larger tiles.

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

### Matched follow-up at larger tile sizes

On `841ef8a`, five rotated timings at 64 workers gave the following
two-device CSV rates. Each configuration used a warmup. The input, output
sink, key limit and length policy are the same as above. The workspace
budget is per GPU. These are exploratory medians.

| Window MiB | Tile MiB | Batch records | Budget MiB | Wall s ± SD | Mpps |
|---:|---:|---:|---:|---:|---:|
| 16 | 3,072 | 524,288 | 24,576 | 10.2971 ± 0.1231 | 417.10 |
| 24 | 3,072 | 524,288 | 24,576 | 9.9412 ± 0.2756 | 432.04 |
| 32 | 3,072 | 1,048,576 | 24,576 | 10.1503 ± 0.2211 | 423.14 |
| 48 | 3,072 | 1,572,864 | 24,576 | 10.9453 ± 0.2438 | 392.40 |
| 64 | 3,072 | 2,097,152 | 24,576 | 11.4948 ± 0.2580 | 373.64 |
| 24 | 6,144 | 524,288 | 65,536 | 9.8426 ± 0.1448 | 436.36 |
| 24 | 12,288 | 524,288 | 65,536 | 9.4613 ± 0.1631 | 453.95 |
| 24 | 15,360 | 524,288 | 65,536 | 10.0373 ± 0.1832 | 427.90 |

A fresh comparison used seven rotations at the selected 24 MiB window
and 12,288 MiB tile, with up to 120,000 MiB per device. The default batch
limit applied. In the reproduction below use `841ef8a`, keep the two
64-thread entries, replace 24576 with 120000 and 3072 with 12288, and add
`--runs 7` to the sweep. The extra stream is an unshipped prototype.

| Devices | Scheduling | Wall s ± SD | Wall Mpps | Pipeline Mpps | Decode s | Route s | Group s | Publish s |
|---:|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | Original | 15.2402 ± 0.1137 | 281.82 | 300.51 | 8.798 | 0 | 4.638 | 0.515 |
| 2 | Original | 9.5324 ± 0.3078 | 450.57 | 525.04 | 4.784 | 0.405 | 2.194 | 0.562 |
| 1 | Extra stream | 15.2757 ± 0.1894 | 281.16 | 303.96 | 11.994 | 0 | 1.319 | 0.516 |
| 2 | Extra stream | 9.6825 ± 0.3210 | 443.58 | 515.18 | 6.249 | 0.569 | 0.695 | 0.575 |

The extra stream moved much of the wait into decode. It did not establish
a wall-time gain. Sampled GPU 0 memory rose from 25.92 to 59.66 GiB. Keep
the simpler ordering. For the original schedule the pipeline scaled at
87.4% efficiency. Wall efficiency was **79.9%**. The dual initialization
median alone was 1.00 s versus 0.64 s on one GPU. Aggregation scaled
well. Routing and publication remained visible costs. Times in this
table are independent medians and overlap in the prototype.

The matched pair processed **30.93 GB/s of file bytes**, or **189.77
Gbps of captured frames**, equivalent to **3,038.25 Gbps** of original
frame lengths. It exported 220,003 rows/s, averaged 17.27 logical CPUs
and reached 459.15 MiB peak host RSS. Input pages in tmpfs are separate.
GPU framing covered 99.47% of records. All records were decoded and
aggregated on the devices. The checksum run split 2,147,474,172 and
2,147,493,141 records between the decoders. The two owners reduced
2,148,851,719 and 2,146,115,594 packets. The program reported 137,438,727,744
peer bytes and zero staged bytes. Aggregate NVLink transmit counters rose by
137,549,008,896 bytes. Separately sampled SM activity averaged 26.53% and
26.07%, occupancy 7.13% and 7.33%, and inferred device memory traffic
617 and 613 GB/s. See the [counter definitions](../hardware.md).
Whole-application measurements remain far below the [native ceilings](../machine.md).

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

## Resuming a reader

Small tiles exposed the cost of rebuilding the first window. With
positioned reads a resumed reader now checks at most 28 header bytes
without selecting the first window again. This preserves the range
already selected for restart discovery. Each reader keeps its own
registered frame list and index scratch until the end of the capture.
Only the list allocation is reused. Each fill starts with an empty list.
The devices and descriptors never exchange this scratch.

A verified tile of N records gives the next tile a starting estimate of
N + floor(N / 8). The estimate is capped by the per-reader limit and the
space remaining if a second allocation grows to that limit. An allocation
refusal retries at one record. Checked growth, the exact range boundary
test, capacity checks and the valid-prefix replay path still apply. The
first window can now try device indexing if the estimate provided room.
Fallback allocates frame storage lazily.

On cluster 201 two H200s read a 100M header capture at 96 MiB per reader.
The control used `454ddaa`. One warmup preceded seven rotated trials.
Each row adds the change in the first column to the preceding row.
The last column is the share of records indexed on the devices.

| Change | Wall s ± SD | Mpps | Input and decode ms | GPU index |
|---|---:|---:|---:|---:|
| Control | 2.0432 ± .0457 | 48.94 | 386 | 74.70% |
| Short header | 2.0174 ± .0480 | 49.57 | 366 | 74.70% |
| Size estimate | 1.9648 ± .0453 | 50.89 | 283 | 98.25% |
| Lazy frame allocation | 1.8761 ± .0538 | 53.30 | 226 | 98.25% |
| Reuse scratch | 1.8232 ± .0633 | 54.85 | 161 | 98.25% |

A second seven-trial series compared the control with the movable
scratch implementation, before adding the tighter bound and allocation
retry. Fenced profiles were separate. For the 96 MiB header test the
summed index setup time fell from 44 to 1.1 ms in those profiles.
On the largest tiles little setup work remained to remove.

| Input | Tile MiB | Control s ± SD | Scratch s ± SD | Wall Mpps | Input and decode ms | GPU index |
|---|---:|---:|---:|---:|---:|---:|
| Headers 100M | 96 | 2.0344 ± .0530 | 1.8015 ± .0381 | 49.15 → 55.51 | 387 → 164 | 74.70 → 98.25% |
| Full random 10M | 96 | 1.7688 ± .0731 | 1.5282 ± .0580 | 5.65 → 6.54 | 443 → 205 | 74.76 → 99.41% |
| Snap 96, 100M | 384 | 1.8654 ± .0547 | 1.7463 ± .0764 | 53.61 → 57.26 | 296 → 201 | 92.93 → 99.06% |
| Headers 100M | 3,072 | 1.6996 ± .0999 | 1.7305 ± .0185 | 58.84 → 57.79 | 152 → 138 | 97.80 → 98.53% |

Retaining the entire reader or recycling the device packet buffer
gave 56.17 and 56.14 Mpps on the first input. We kept only the scratch
and count estimate to avoid retaining old cursor state or an oversized
packet allocation. The latter would also compete with the ownership
exchange. Independent sorted CSV checks matched the CPU on all inputs.
The device handled all packet decoding and aggregation.

Use [interleaved traffic](../traffic.md) with one key per 100 records,
sampled lengths, seed 42, 32 generator workers and snap -1, 0 or 96.
For snap 0 add `random`. Use the flags below for 100M headers. Change
the key limit to 100,000 for 10M full frames and use the tile sizes in
the table. The timing sink is the null device. Omit the export path for
the sorted content check.

```sh
build/mojopps --backend gpu --gpus 2 --gpu-exchange peer --threads 64 \
  --io pread --window-mib 24 --gpu-tile-mib 96 --gpu-memory-mib 120000 \
  --gpu-stream-keys 600000 --length-source wire -f rustiflow --output csv \
  --header --stats --export-path /dev/null "$input"
```

`pixi run --locked test-planner` injects initial allocation and retry
failures. `tests/compare_tiled.py` changes the average record size
from 4,096 to 64 bytes and back to 2,048, including skipped frames and
clock regressions. It also checks this input with a 104 MiB budget.

## Overlapping tiles

On one device a completed read can release its index scratch while its
packets and clock events remain live. Once the input stream has fenced
the packet writes, one task can reduce those packets on a second stream
while another reads the next tile. They share no mutable flow state.
The host joins both before checking the next boundary or discarding a
failed transaction. The last reduction always finishes before publication.

The reader may need the old and new allocations at once during growth.
Admission therefore reserves twice the reader's record limit times 64
bytes alongside the full cost of grouping the preceding tile. Each pcap
record has at least 16 header bytes. The cap allows two additional
windows for a folded range or a record at a boundary. A previous tile's
record count can guide allocation but cannot reduce this reservation.

### Sharing the host workers

One H200 on the same host, Mojo 1.3.0 and MAX 26.8, 64 workers, positioned
reads and a 120,000 MiB device budget. Timings include fresh process
startup and full RustiFlow CSV with wire lengths and a null sink. Values
are median ± sample SD in seconds over seven rotated runs after warmup.
The comparison uses the [integrated split implementation](continuation.md#integrated-comparison).
All eight independent sorted CSV checks matched the CPU.

* The header workload read the [100M fixture](windows.md) three times
  with 1M keys, a 3,072 MiB tile and a 24 MiB window. All 300M packets
  were decoded and aggregated on the GPU. Each file had three tiles.
* The [40M elephant-100 case](long-runs.md) used 100,000 keys, a 512 MiB
  tile and a 16 MiB window. The GPU decoded the entire capture. The CPU
  processed 19,629,679 packets in 500 long runs. Five of six tiles
  could overlap the next read.

| Scheduling | Headers wall s | Pipeline Mpps | Elephant wall s | Pipeline Mpps |
|---|---:|---:|---:|---:|
| Serial, 64 workers | 2.2890 ± 0.0250 | 223.31 | 1.5521 ± 0.0750 | 69.45 |
| Overlap, 32 readers and 32 host workers | 2.3478 ± 0.0725 | 230.59 | 1.4650 ± 0.0541 | 74.32 |
| Overlap, 48 readers and 16 host workers | 2.3622 ± 0.0422 | 226.13 | 1.5889 ± 0.0402 | 66.53 |

Giving each task the entire worker budget improved the mixed case to
83.67 pipeline Mpps and 1.4554 ± 0.0493 s wall. That experiment could
exceed the requested number of workers. Splitting the budget equally
kept the mixed improvement with a lower CPU cost, 5.46 average cores
compared with 7.01. The short header test shows how easily startup and
publication costs can outweigh a small change in pipeline speed.

Use `-D MOJOPPS_SERIAL_TILES` to build the control. Check
`stream_overlaps` on the ordinary timed CLI. A profiled run disables
overlap and can use all workers on one task. The read and grouping
timers can overlap, so use the pipeline clock to compare throughput.
The regression suite exercises one and two workers, a tight budget,
repeated files and a failed middle file with a valid host replay.

### Grouping before the reader join

In the two-stream path the calling thread now checks workspace capacity,
allocates grouping scratch and queues initialization, assignment and
scatter before starting the two host tasks. The reducer waits for group
counts and restores order. The reader can start while those kernels
are running. Both tasks finish before either packet store is released,
including when a speculative read fails. The non-overlapping path also
uses this submission order.

This change followed intermittent RTX 5090 initcheck warnings when the
first fill on a worker initialized group slots. A separate two-context
program without packet decoding reproduced the diagnostic on a fill,
an explicit memset and a host copy. It wrote a distinct nonzero value,
read every word atomically and checked each result on the host. A
128-word test reported 128 uninitialized reads in concurrent mode
despite all 1,024 returned words matching. Submitting a kernel on a
different buffer first removed the diagnostic in that test. Setting
the current context or synchronizing it first did not. The underlying
cause remains unresolved. There is no tool detection or warning filter
in the packet code.

`python tests/compare_tiled.py --require-overlap --require-split`
also alternates the maximum regular run and a clock-interrupted file.
It compares each file's output region separately, including a repeated
path. The revised schedule passed three repeated six-file initcheck
runs, plus a two-file run under memcheck, initcheck, synccheck and
racecheck. The earlier overlap throughput tables predate this change.
