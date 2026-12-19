# One capture or two independent inputs

The job boundary matters. Two workers can close all their flows
independently when the inputs are separate files. An individual capture
whose keys span both readers needs a shared assignment and consistent
clocks. Treating its halves as files could change the answers.

## Measured controls

Two visible H200s on [cluster 201](../machine.md), Mojo 1.3.0 and MAX
26.8.0. All cases used the same intermediate worker with separate
direction updates, a compact state layout and overlapping one-device
tiles. This build predates the final layout and CSV changes. Its
executable SHA-256 was
`f177c9ff09beeeb09ef5296f1565bad306a1bbc68f84ae1227730aaf3efca2e0`.
All three ownership modes matched the CPU's sorted CSV digest separately
for each input. The six cases then ran once to warm up and seven times
in rotating order with full RustiFlow CSV sent to the null device.
Each file was one complete synthetic header capture on tmpfs with wire
length inference. Repeated copies read the same bytes. In particular
the second input does not imply a second independent storage device.

The table gives median wall time ± sample SD and aggregate Mpps.
Span uses the first and last native processing timestamps across
all workers, after each worker's context initialization. Single
independent workers used 32 threads each. All other cases used 64
threads total. The H200 pair used peer exchange for a shared capture.

| Records per file | Case | Files | Wall s | Wall Mpps | Span Mpps |
|---|---|---:|---:|---:|---:|
| 100M | One independent worker | 1 | 1.4211 ± 0.0102 | 70.37 | 178.45 |
| 100M | Two independent workers | 2 | 2.0558 ± 0.0676 | 97.29 | 245.89 |
| 100M | One GPU | 1 | 1.5664 ± 0.1431 | 63.84 | 196.34 |
| 100M | Two owners | 1 | 1.8322 ± 0.0194 | 54.58 | 184.50 |
| 100M | One GPU, sequential | 2 | 1.8511 ± 0.0977 | 108.04 | 211.44 |
| 100M | Two owners, sequential | 2 | 2.0514 ± 0.1071 | 97.50 | 220.05 |
| 4,294,967,313 | One independent worker | 1 | 10.9945 ± 0.0799 | 390.65 | 430.88 |
| 4,294,967,313 | Two independent workers | 2 | 12.8560 ± 0.3123 | 668.16 | 748.69 |
| 4,294,967,313 | One GPU | 1 | 10.9646 ± 0.0586 | 391.71 | 437.61 |
| 4,294,967,313 | Two owners | 1 | 8.0608 ± 0.2090 | 532.82 | 658.76 |
| 4,294,967,313 | One GPU, sequential | 2 | 20.3676 ± 0.0860 | 421.75 | 445.12 |
| 4,294,967,313 | Two owners, sequential | 2 | 13.9007 ± 0.2760 | 617.95 | 691.22 |

Efficiency divides the pair's total rate by twice the matching single
rate. The large independent pair's processing intervals overlapped by
11.38 s at the median. For 100M they overlapped by 0.80 s. The second
context and process cost enough to reverse the short-input result
against two files through one context.

| Work held fixed | 100M wall | 100M span | Large wall | Large span |
|---|---:|---:|---:|---:|
| One file per GPU, weak scaling | 69.13% | 68.89% | 85.52% | 86.88% |
| One shared file | 42.75% | 46.99% | 68.01% | 75.27% |
| Two files, sequential to independent | 45.02% | 58.15% | 79.21% | 84.10% |
| Two files, sequential to two routed runs | 45.12% | 52.04% | 73.26% | 77.64% |

Use the [ordinal worker commands](../hardware.md) for 100M. For the larger
input, change `--gpu-stream-keys` to 2097152, `--routed-keys` to 1100000
and `--gpu-tile-mib` to 12288. Keep both devices visible and the window
at 24 MiB. The [traffic guide](../traffic.md) describes the generator.

## Two input ranges in one file

The [routing probe](../hardware.md#routing-predecoded-packets) starts
with decoded records. It restores exactly the same bytes before each
trial because one implementation overwrites input storage. Both paths
produced the same two ordered sequences of packets and projected scans
on the H200 pair. The 10M input had 100,000 keys and 320,059,136 bytes
crossed the boundary. At 100M records and one million keys, 3,199,973,056
bytes crossed it. Both inputs used the header generator, interleaved
sampled directions and seed 42. Each reader used 32 host workers.

The control computed one maximum timestamp per four warps, prepared both
sets of ranks in sequence and reused input storage. The prototype
summarized eight times as many consecutive records per maximum. It
prepared the two sets of ranks concurrently for at least 2²⁵ records.
When the two retained destinations and outgoing records fit, it packed
each input once, using separate destinations for inputs of at least
64 MiB combined. The prototype still copied every packet in each time
range that might contain a scan.

The table reports median ± sample SD in milliseconds from 13 peer or
nine staged trials after warmup. Total includes clock recovery and both
device fences. The clock columns isolate recovery of the second range's
initially unknown scan history. The measured probe predates extra
readback bounds and stream checks outside the timed interval.

| Records | Interval µs | Scans | Exchange | Control clock | Prototype clock | Control total | Prototype total |
|---:|---:|---:|---|---:|---:|---:|---:|
| 10M | 10 | 100,000 | Peer | 499.724 ± .503 | 148.886 ± .185 | 501.910 ± 1.198 | 150.884 ± .194 |
| 10M | 100 | 10,000 | Staged | 61.922 ± .039 | 149.059 ± .091 | 66.448 ± .050 | 153.441 ± .089 |
| 10M | 100,000 | 10 | Peer | .268 ± .003 | .260 ± .003 | 1.321 ± .005 | 1.215 ± .008 |
| 100M | 60,000,000 | 1 | Peer | 1.497 ± .004 | .829 ± .002 | 9.732 ± .012 | 7.674 ± .016 |
| 100M | 60,000,000 | 1 | Staged | 1.476 ± .004 | .832 ± .001 | 41.120 ± .004 | 39.039 ± .017 |

The reversal at 10,000 scans came almost entirely from the clock pass.
Longer ranges cut the number of transfers at the highest frequency,
but they also increased the cost per transfer. For the default 60-second
interval, these captures ended before the second scan. Those runs mainly
exercise rejection of entire ranges and the cost of moving records.

### Independent work during routing

We also timed three complete reads of the same 100M capture per fresh
process, including device initialization, full RustiFlow CSV with header
and a null sink. All variants passed the sorted CPU digest and reported
300M device reductions, 3M rows and no host decoding. Device 0 handled
50.05% of the packets. All builds used Flywheel's reusable link.
The three variants following the control used a compact state layout
and separate direction updates.
Use the [final layout comparison](continuation.md) to interpret the
differences from later builds.

The table shows wall time in seconds, median ± sample SD of seven rotated
trials after warmup. All cases used 24 MiB windows, 64 threads, peer
transport, wire lengths, 600,000 keys per owner and 120,000 MiB per device.
The last two columns assign previous-tile reduction to extra streams
during the next read, or during both that read and the ensuing route.

| Tile per reader | Control | Pack once | During read | During read and route |
|---:|---:|---:|---:|---:|
| 96 MiB | 2.7174 ± .0710 | 2.5019 ± .0514 | 2.5696 ± .0885 | 2.5018 ± .1077 |
| 768 MiB | 2.4593 ± .1213 | 2.2337 ± .0775 | 2.3089 ± .0601 | 2.2373 ± .0780 |
| 3072 MiB | 2.5033 ± .0861 | 2.3221 ± .1178 | 2.3009 ± .0772 | 2.2418 ± .0549 |

The control in this table predates the direction split. To isolate
routing, the corresponding split builds with the original routing took
2.5652 ± .1504, 2.3227 ± .0804 and 2.2597 ± .1876 s respectively.
Reducing the cost of routing in isolation did not guarantee a wall-time
gain. The last two designs also require retaining more packet storage.

## Repeating the six controls with the combined prototype

The [four-billion-packet experiment](expedition.md) changed the flow
layout, CSV writer and routing. We repeated the six comparisons above
using that prototype, with the same worker counts, flags, warmup and
rotation. Only the worker entry point changed to select the ordinal and
record both native timestamps. Its executable SHA-256 was
`ddb987bceaaeadb7fc0c1e7e112e09f776c82d447dd9b3f1ba7891f6cf9cfb0d`.
The worker on either ordinal and the routed build matched the CPU
digest of each file. Every packet was decoded and reduced on a GPU.
The span of two separate processes includes any gap between their
native start times. Times are median ± sample SD across seven trials.

| Records per file | Case | Files | Wall s | Span s | Wall Mpps | Span Mpps |
|---|---|---:|---:|---:|---:|---:|
| 100M | One independent worker | 1 | 1.4355 ± 0.1132 | 0.5808 ± 0.0505 | 69.66 | 172.17 |
| 100M | Two independent workers | 2 | 1.8486 ± 0.1517 | 0.7239 ± 0.0540 | 108.19 | 276.28 |
| 100M | One GPU | 1 | 1.4468 ± 0.1396 | 0.5061 ± 0.0516 | 69.12 | 197.59 |
| 100M | Two owners | 1 | 1.7277 ± 0.0795 | 0.5347 ± 0.0311 | 57.88 | 187.01 |
| 100M | One GPU sequentially | 2 | 1.7384 ± 0.1569 | 0.9037 ± 0.0363 | 115.05 | 221.31 |
| 100M | Two owners sequentially | 2 | 1.9586 ± 0.1380 | 0.8844 ± 0.0596 | 102.11 | 226.13 |
| 4,294,967,313 | One independent worker | 1 | 10.8233 ± 0.1418 | 9.9365 ± 0.0986 | 396.83 | 432.24 |
| 4,294,967,313 | Two independent workers | 2 | 12.5336 ± 0.3860 | 11.2750 ± 0.2842 | 685.35 | 761.86 |
| 4,294,967,313 | One GPU | 1 | 10.7714 ± 0.2167 | 9.8314 ± 0.0785 | 398.74 | 436.86 |
| 4,294,967,313 | Two owners | 1 | 7.4466 ± 0.3474 | 6.0265 ± 0.3568 | 576.77 | 712.68 |
| 4,294,967,313 | One GPU sequentially | 2 | 20.1368 ± 0.1018 | 19.2862 ± 0.1151 | 426.58 | 445.39 |
| 4,294,967,313 | Two owners sequentially | 2 | 13.2697 ± 0.3113 | 11.9391 ± 0.2893 | 647.33 | 719.48 |

The two independent workers' processing intervals overlapped by
0.69 s at 100M and 10.50 s on the large file, at the median.
Keep the input count fixed when comparing alternatives for a job.
The weak scaling row instead holds work per device fixed.

| Work held fixed | 100M wall | 100M span | Large wall | Large span |
|---|---:|---:|---:|---:|
| One file per GPU, weak scaling | 77.65% | 80.23% | 86.35% | 88.13% |
| One shared file | 41.87% | 47.32% | 72.32% | 81.57% |
| Two files, sequential to independent | 47.02% | 62.42% | 80.33% | 85.53% |
| Two files, sequential to two routed runs | 44.38% | 51.09% | 75.87% | 80.77% |

For two independent large captures, the two processes finished in
12.53 s. Processing them sequentially through two owners took 13.27 s.
For two 100M captures, reusing one GPU and one context gave the lowest
median wall time at 1.74 s, even though the independent processes had
the highest rate within the native span. The smaller time differences
are comparable with the variation between fresh processes.

### Overlapping reduction on both owners

One further experiment kept both readers and set aside eight of the 64
host workers to reduce the previous tile. Each reader then had 28
workers. Two extra device streams let the previous reduction run
during the next read and route. The control used 32 workers per reader
and completed each reduction before the next tile. Both used the same
12 tiles and peer policy, with one large input per fresh CLI process.
The output check and telemetry run each recorded 11 requests to
overlap adjacent tiles. They establish the schedule. They do not measure
how long both devices executed simultaneously.

| Plan | Wall s | Pipeline s | Wall Mpps | Read and decode s | Exchange s | Group s |
|---|---:|---:|---:|---:|---:|---:|
| Control | 7.3260 ± 0.2041 | 6.1252 ± 0.1965 | 586.27 | 4.1402 ± 0.1969 | 0.4313 ± 0.0286 | 0.9262 ± 0.0015 |
| Overlap | 8.2276 ± 0.1708 | 6.8232 ± 0.2135 | 522.02 | 5.3186 ± 0.2319 | 0.6546 ± 0.0605 | 0.9270 ± 0.0002 |

Each case passed the same sorted CSV digest and sent 137,438,727,744
useful bytes. Link counters reported 137,529,007,104 bytes sent in the
control and 137,529,006,080 with overlap. Stage timers can overlap.
The extra concurrency came with a longer read and exchange. These
measurements cannot isolate contention from the change in worker
allocation. We retained sequential tile reduction on the pair.

## Recovering the second reader's clock

The first reader determines when the second should next scan for
expired flows. A skipped packet can trigger a scan. A timestamp that
moves backwards can never undo an earlier trigger. Copying individual
groups of records to the host works well when deadlines are sparse.
With more frequent scans the host spends most of its time waiting
for many short transfers.

Each block now summarizes four planes of consecutive records. On the
H200, 128 threads produce one maximum for 512 records. A group whose
maximum reaches the current deadline needs a closer look. Two such
groups within 32,768 records of each other trigger a switch to
timestamp-only transfers, if the device has room for at least four
extra groups. The scratch is capped at 1 MiB per side of the transfer.
The maximum by itself never moves the deadline. The host still checks
candidate timestamps in order and advances from each triggering record.
When the gap widens the reader fetches one group again.

The [routing probe](../hardware.md#routing-predecoded-packets) timed
only the recovery step below, after restoring the packet buffers.
All nine builds used the same two H200s, peer exchange and destination
layout. Each verified both owners' sequences, including projected
scans, before and after the measurements. The table shows medians
and sample SD in milliseconds over 13 rounds after warmup. The control
copied individual groups of 128 complete records. The remaining columns
vary the number of records per group with the same bounded timestamp
path. The eight 10M cases deliberately use microsecond intervals.
The CLI accepts whole seconds. The 100M case uses its default 60 s.

| Records | Interval µs | Scans | Control | 128 | 256 | 512 | 1,024 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 10M | 10 | 100,000 | 503.927 ± 0.510 | 8.894 ± 0.621 | 9.225 ± 0.660 | 9.556 ± 0.756 | 10.492 ± 0.477 |
| 10M | 100 | 10,000 | 64.469 ± 0.042 | 4.139 ± 0.857 | 9.816 ± 5.496 | 7.407 ± 1.287 | 12.660 ± 0.163 |
| 10M | 1,000 | 1,000 | 6.603 ± 0.004 | 2.072 ± 0.012 | 2.155 ± 0.077 | 2.447 ± 0.201 | 2.955 ± 0.029 |
| 10M | 2,500 | 400 | 2.635 ± 0.007 | 1.894 ± 0.010 | 1.891 ± 0.021 | 2.000 ± 0.012 | 2.196 ± 0.021 |
| 10M | 5,000 | 200 | 1.497 ± 0.009 | 1.489 ± 0.007 | 1.678 ± 0.006 | 2.194 ± 0.010 | 3.161 ± 0.028 |
| 10M | 10,000 | 100 | 0.853 ± 0.009 | 0.837 ± 0.004 | 0.912 ± 0.028 | 1.145 ± 0.016 | 1.638 ± 0.022 |
| 10M | 50,000 | 20 | 0.325 ± 0.002 | 0.316 ± 0.004 | 0.297 ± 0.004 | 0.319 ± 0.007 | 0.402 ± 0.016 |
| 10M | 100,000 | 10 | 0.270 ± 0.003 | 0.263 ± 0.001 | 0.228 ± 0.034 | 0.225 ± 0.004 | 0.257 ± 0.004 |
| 100M | 60,000,000 | 1 | 1.588 ± 0.011 | 1.378 ± 0.004 | 1.065 ± 0.003 | 0.926 ± 0.006 | 0.830 ± 0.015 |

The 512-record choice keeps most of the benefit at one deadline and
avoids the worst slowdowns of 1,024 at intermediate densities. At 200
scans it still costs an extra 0.70 ms. The same 512-record design with
pageable scratch took 4.548 ± 0.013 ms at 1,000 scans. Requesting the
full-sized registration reduced that to 2.447 ± 0.201 ms. Gathering
timestamps starting at the first event with pageable scratch took
4.577 ± 0.026 ms. Changes this small in the sparse case need a separate
end-to-end comparison.

Run `pixi run --locked test-clock` to check 112 shapes against a
sequential replay. Each checks exact event indices, timestamps and
the outgoing deadline with and without extra space, including one
byte below the required capacities. Additional cases cover empty and
malformed descriptors, prior ticks and an invalid interval.

## Direct scatter after ranking

One experimental route gave each device space for a complete incoming
and local range. When a large transfer fit, it could scatter local
and outgoing packets directly and rank the two readers concurrently.
A control in the same source retained bounded output storage and the
original rank order. Both used the same clock recovery. This comparison
changes two choices together.

For the predecoded 100M-header file with a 60-second scan interval,
the peer route fell from 8.231 ± 0.007 to 6.987 ± 0.052 ms. Staging
fell from 39.641 ± 0.005 to 38.392 ± 0.070 ms. These are medians and
sample SDs over 13 peer or nine staged trials after warmup. The
[routing probe](../routing.mojo) checked the packed records and
projected clocks before and after the timing loop.

Complete runs gave a different answer. Each fresh process read the
100M input twice, with 64 workers, 24 MiB windows, wire lengths and
full RustiFlow CSV to the null device. All 200M records were assigned
and reduced on the two devices. The tiled path used 3,072 MiB per
reader and 600,000 keys per owner. The resident comparison used
`--gpu-routing split --gpu-decode device`. Here are seven shuffled
peer runs after one warmup, with the same definitions as above.

| Path | Storage | Process s | Pipeline s | Exchange ms |
|---|---|---:|---:|---:|
| Resident | Bounded | 1.9671 ± 0.0634 | 0.8204 ± 0.0538 | 29.314 ± 7.524 |
| Resident | Direct | 1.9872 ± 0.0815 | 0.8367 ± 0.0494 | 50.546 ± 17.872 |
| Tiled | Bounded | 1.9660 ± 0.0573 | 0.8373 ± 0.0216 | 37.896 ± 5.989 |
| Tiled | Direct | 1.9637 ± 0.0269 | 0.8575 ± 0.0375 | 75.245 ± 14.971 |

The larger reservations and extra scheduling did not produce a
repeatable process-level gain. The CLI keeps the bounded route.
The [four-billion-record experiment](expedition.md) used an earlier
combined prototype. Its result cannot establish an independent speedup
for direct scatter or concurrent ranking.
