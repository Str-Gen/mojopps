# Verified record ranks on the accelerator

A capture window can start with one wrong guess, cross a workgroup
boundary or lack space for the decoded records. A successful guess in
one block says nothing about another block. On a failed window, the
reader must retain its position, scan threshold and valid prefix.

## Algorithm and checks

The first two inspection launches use separate arrays for guesses and
repairs. The local scan verifies the predecessor links, produces
exclusive ranks inside each block and records each block's end offset,
count, last record and clock flag. A single workgroup visits these
summaries in workgroup-sized stripes. The last lane broadcasts each
stripe's cumulative rank to the next stripe. A reduction over status
flags rejects any broken link. Every lane in the decode kernel checks
one final count before using an offset. This count is zero on rejection
or insufficient capacity. No partial writes become visible on failure.

Previously a host loop computed the global ranks and uploaded the starts
before decoding. The decoder now uses the preceding block's inclusive
rank and the segment's local rank. A reusable Flywheel host window
receives the summaries after decode while the reader prepares its next
slot. The host checks completion, visits only blocks whose timestamps
could trigger a scan, and commits the window. Even invalid packets affect
the expiration clock. Capture order determines scan positions.

Run `pixi run --locked test-framing` for direct checks of multiple stripes,
tail padding, failures and the decoder's no-write guarantee. The RTX
sorted CSV digest on 100 million mixed records matched at 1, 16, 24 and
64 MiB with the default batch and at 64 MiB with a batch of 1,200,000.
The default 64 MiB case indexed only 46,522,624 records on the device.
Raising the batch raised that to 93,156,564. All 100 million records
were decoded and reduced on the device in either case.

## Measurements

The control is `aeb3d0b`. Both versions use the same release compiler and
the [same machines](../machine.md). Use [these commands and input
parameters](export.md#reproduction), rotating 8, 16 and 24 MiB windows
over seven repetitions after one warmup. Each timing uses a fresh process
and sends RustiFlow CSV to the null device. Times are medians ± sample SD.
The original file is in warm cache. The mixed header file is on tmpfs.

| RTX 5090 input | Window MiB | Control s | Revised s | Control Mpps | Revised Mpps |
|---|---:|---:|---:|---:|---:|
| Original | 8 | 1.3242 ± 0.0197 | 1.2949 ± 0.0076 | 88.69 | 90.70 |
| Original | 16 | 1.2600 ± 0.0085 | 1.2671 ± 0.0129 | 93.21 | 92.69 |
| Original | 24 | 1.3236 ± 0.0170 | 1.3035 ± 0.0168 | 88.73 | 90.10 |
| Mixed | 8 | 1.3471 ± 0.0228 | 1.3203 ± 0.0124 | 74.24 | 75.74 |
| Mixed | 16 | 1.3638 ± 0.0358 | 1.3450 ± 0.0169 | 73.32 | 74.35 |
| Mixed | 24 | 1.4033 ± 0.0310 | 1.4174 ± 0.0268 | 71.26 | 70.55 |

The consumer result depends on the window. The fastest original-file
measurement was slightly lower with the change, well inside the two runs'
variability. The best mixed rate rose by 2%. A single local build took
13.17 s and produced 3,576,568 bytes.

### Why change host storage?

The first prototype used a MAX HostBuffer for the block summaries. It
raised the 16 MiB mixed median from 1.3524 to 2.0748 s. An Nsight
Systems trace showed 523 ms in the first pinned allocation. An isolated
[allocation test](../../packages/flywheel/README.md#fresh-process-allocation-measurements)
reproduced that delay. Ordinary pageable lists avoided the large
allocation but left the transfer on the critical path. A manually
registered list had to reserve excess storage and retain its original
address. On the 4,294,967,313-record H200 test, the pageable and
manually registered prototypes reached 466.52 and 478.06 Mpps with
two devices, compared with 455.10 for their rotated control. The
implementation uses a small fixed, registered allocation with explicit
ownership and a MAX fallback.

### Matched H200 comparison

Use the [large input and matched tile settings](streaming.md#matched-follow-up-at-larger-tile-sizes)
with 64 workers, a 24 MiB window, 12,288 MiB tiles and 120,000 MiB per
device. The one-device key budget is 2,097,152. The pair uses 1,100,000
keys per owner and peer exchange. Both input ranges refer to the same
synthetic header capture. Output digests match between the control and
revised executables on both device counts.

Median seconds ± sample SD and Mpps across seven rotations. Each
program and device count completed one prior warmup. Pipeline timing
includes CSV formatting. It excludes process and device initialization.

| GPUs | Framing | Wall s | Decode s | Group s | Wall Mpps | Pipeline Mpps |
|---:|---|---:|---:|---:|---:|---:|
| 1 | Control | 15.1560 ± 0.1209 | 8.8723 ± 0.1575 | 4.6466 | 283.38 | 302.69 |
| 1 | Device ranks | 14.8585 ± 0.1987 | 8.5567 ± 0.1428 | 4.6471 | 289.06 | 308.66 |
| 2 | Control | 9.3984 ± 0.2055 | 4.7612 ± 0.1869 | 2.1941 | 456.99 | 534.92 |
| 2 | Device ranks | 9.1766 ± 0.1944 | 4.4624 ± 0.1960 | 2.1977 | 468.04 | 559.72 |

On two GPUs, six of seven rotations had lower wall time. The median
gain is close to the observed standard deviation. The stronger evidence
is the decrease in the combined input and decode phase with little
change in grouping. The revised pipeline reached 90.7% scaling
efficiency. Wall efficiency was 81.0%. Median device setup took
0.610 and 0.972 s on one and two devices. Peak process RSS reached
331 and 463 MiB. The server build took 14.73 s and produced 2,969,744
bytes in a single trial.

The two-device validation run processed 12 tiles and exchanged
137,438,727,744 payload bytes through the peer API. The devices decoded
2,147,474,172 and 2,147,493,141 records, then aggregated 2,148,851,719
and 2,146,115,594 packets. The device indexer accepted 4,272,261,571
records. Only record framing used host fallback.
