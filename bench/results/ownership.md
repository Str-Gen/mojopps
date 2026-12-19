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
