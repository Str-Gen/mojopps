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
