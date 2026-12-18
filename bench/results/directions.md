# Constant offsets inside flow updates

The packet direction comes from the first packet of each open session.
That direction remains a runtime choice. A two-iteration `comptime for`
in the hot update paths gives the compiler a constant offset for each
side's session, bulk statistics and retransmission counters. Each packet
still updates one side. This applies to every GPU architecture and retains
the same update order, number types and rounding rules on the CPU.

## How much work is in the reducer?

`bench/persistent.mojo` loads and decodes once. Each trial creates a new
table, then feeds it four equal subranges of the resident packet buffer.
The timer covers grouping, ordering, reduction, clock processing and final
rows in device memory. It includes stage fences. Initialization has a
separate timer. No transfer or serialization of the result is timed.
The harness rejects spill, invalid records, changed key counts or anything
other than one export per key. A separate CLI digest verifies the values.

The [mixed input](../traffic.md) has 100,000,000 interleaved header records
and 1,000,000 keys with original lengths enabled. Original is the older
117,440,512-record fixed-length workload with 262,144 keys. The two
reducer builds used the grouping code from `97a19a3`, with and without
the four constant-offset updates. Each process ran a discarded warm-up
and 11 measured trials. Controls were repeated after the alternatives.
Median ± sample standard deviation in milliseconds.

| Input | GPU | Updates | Init | Reduce | Whole transaction | Mpps |
|---|---|---|---:|---:|---:|---:|
| Mixed | 5090 | Dynamic | 3.55 | 146.38 ± 1.86 | 171.13 ± 1.13 | 584 |
| Mixed | 5090 | Constant | 3.22 | 99.32 ± .87 | 124.17 ± .97 | 805 |
| Original | 5090 | Dynamic | .84 | 86.61 ± .72 | 101.17 ± .71 | 1,161 |
| Original | 5090 | Constant | .91 | 62.92 ± .85 | 77.76 ± .79 | 1,510 |
| Mixed | H200 | Dynamic | 1.19 | 123.13 ± .08 | 140.48 ± .09 | 712 |
| Mixed | H200 | Constant | 1.19 | 82.04 ± .07 | 99.41 ± .37 | 1,006 |
| Original | H200 | Dynamic | .33 | 87.09 ± .10 | 106.07 ± .11 | 1,107 |
| Original | H200 | Constant | .32 | 58.81 ± .15 | 77.67 ± .18 | 1,512 |

A reference directly into global memory seemed attractive because it
removed the explicit copy of the saved state. It took **194.11 ± .13 ms**
for the H200 mixed transaction. Updating a local value and publishing it
once was much faster. Varying the launch from four warps per block to
two or eight did little for this case (141.67 and 140.52 ms). Changing
only the feature accumulator took 108.62 ms. Changing only the session
peers took 124.10 ms. Explicit hand-written branches were close to the
compiled loop at 99.49 ms.

The largest embedded `continue_runs` text section fell from 109,696 to
82,816 bytes for the RTX and from 115,840 to 95,488 bytes for the H200.
An Nsight Systems trace of the mixed RTX CLI recorded five calls in
132.13 and 78.97 ms respectively. Both used 255 registers per thread.
The trace field `localMemoryTotal` fell from 785,448,960 to 451,215,360
bytes. This is a reported allocation. It does not measure spill traffic
or DRAM bandwidth. The final close kernel remained near 22 ms.

## Consumer end-to-end effects

The control is `a5d616a`. Both variants process the complete capture and
serialize all RustiFlow columns to the null device. The sorted full CSV
digests matched across five CPU and GPU builds on both inputs. These are
fresh processes, rotated with one warmup, nine timed GPU repetitions and
seven CPU repetitions. Times include process startup. The pipeline timer
excludes device initialization. See [machines](../machine.md).

| Input | Processor | Updates | Wall s ± SD | Group s | Wall Mpps | Pipeline Mpps |
|---|---|---|---:|---:|---:|---:|
| Mixed | RTX 5090 | Dynamic | 1.3317 ± .0353 | .1831 | 75.09 | 96.19 |
| Mixed | RTX 5090 | Constant | 1.2751 ± .0358 | .1282 | 78.42 | 103.35 |
| Original | RTX 5090 | Dynamic | 1.2510 ± .0169 | .1069 | 93.88 | 124.92 |
| Original | RTX 5090 | Constant | 1.2532 ± .0291 | .0879 | 93.71 | 127.58 |
| Mixed | Ryzen 5950X | Dynamic | 5.6614 ± .0317 | — | 17.66 | — |
| Mixed | Ryzen 5950X | Constant | 5.6118 ± .0521 | — | 17.82 | — |
| Original | Ryzen 5950X | Dynamic | 3.0999 ± .0306 | — | 37.89 | — |
| Original | Ryzen 5950X | Constant | 3.0226 ± .0264 | — | 38.85 | — |

The improvement on the original GPU input was smaller than wall-time
variation. The mixed GPU run still spent .465 s in decode and .314 s
publishing rows. Specializing just the device side reached 77.85 and
95.66 Mpps on mixed and original. Hand-written branches reached 78.49
and 95.37 Mpps. Neither justified a separate CPU implementation.

The RTX binary changed from 3,797,136 to 3,616,976 bytes (13.49 vs
13.73 s to build). The H200 binary changed from 3,145,256 to 3,133,024
bytes (15.57 vs 16.29 s). Build times are individual observations.

## Multi-device effects on a single large file

Seven rotated fresh-process trials after one warm-up per variant. Both
H200s remained visible, even for one-device runs. Each trial consumed
[the same 4,294,967,313-record capture](streaming.md) and generated full
CSV on the null device. Separate runs verified matching sorted digests
with 2,097,152 exported rows. No host decoding or aggregation was needed.

| GPUs | Build | Wall s ± SD | Input + decode s | Group s | Wall Mpps | Pipeline Mpps |
|---:|---|---:|---:|---:|---:|---:|
| 1 | `97a19a3` | 14.9041 ± .3085 | 8.4902 | 4.6415 | 288.17 | 309.55 |
| 1 | `a5d616a` | 14.8597 ± .1473 | 8.5362 | 4.6456 | 289.03 | 309.73 |
| 1 | Constant | 13.4913 ± .3465 | 8.5539 | 3.2045 | 318.35 | 345.79 |
| 2 | `97a19a3` | 8.9891 ± .1889 | 4.3611 | 2.1978 | 477.80 | 564.71 |
| 2 | `a5d616a` | 9.0298 ± .1488 | 4.4580 | 2.1960 | 475.65 | 557.91 |
| 2 | Constant | 8.3910 ± .1200 | 4.4516 | 1.5364 | 511.85 | 613.52 |

The specialized build won all seven comparisons against its direct
parent on each device count. Single-device group time fell 31% and
dual-device group time fell 30%. Input plus decode now occupies about
64% of the two-device pipeline. The ratio of medians is 1.61× wall
scaling (80.4% efficiency) or 1.77× for the pipeline (88.7%).
Device initialization took .689 s single and .981 s paired. The pair
exchanged 137,438,727,744 payload bytes, spending .426 s on exchange
and .440 s on publication. Medians of stages are independent, and
device setup accounts for only part of the process overhead.

In addition to full-file digests the H200 builds passed the long-flow,
streaming and replay oracles on both peer and staged links. On the RTX,
both passed 69 typed Parquet comparisons, 20 replay and 24 streaming
cases. No result here establishes sustained writes to disk or live
packet capture.

## Reproduction

Use the [original and mixed inputs](export.md#reproduction) and save
separate binaries from before and after the change. Use the same
`bench/persistent.mojo` harness for the baseline, supplying its path to
the compiler from the other checkout. A predecoded array and all tables
must fit in device memory. Trial zero is warmup. Keep the corresponding
`stages` lines from stderr in order for the per-phase times.

```bash
pixi run --locked mojo build -O3 -I src -I deps/pyroquet/src \
    -I deps/mojo-snappy/src -I packages/flywheel/src bench/persistent.mojo \
    -o build/persistent
build/persistent "$RAM/mixed.pcap" 100000000 1000000 25000000 16 11 wire
build/persistent build/original.pcap 117440512 262144 29360128 16 11 captured
```

Use 64 workers on the H200 host. For the RTX CLI rotation use
[the same sweep as the writer](export.md#reproduction) with the
`a5d616a` and current binaries, a 16 MiB window, 16 workers,
1,536 MiB tiles and 1,000,000 keys for mixed, and 12,288 MiB tiles and
262,144 keys for original. Both have a 24,576 MiB workspace per device.
The CPU controls use the same inputs and output, 16 threads and
`--backend cpu --io mmap`. The two-device verification commands are
[documented with the large input](streaming.md#matched-follow-up-at-larger-tile-sizes).
