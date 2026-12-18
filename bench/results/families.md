# How traffic mix changes throughput

On 18 December 2026 the same twelve deterministic inputs produced identical
sorted CSV bytes across the Ryzen, RTX, Xeon, one H200 and two H200s.
We measured `0a2fc38` on [these machines](../machine.md), using
[the workload matrix](../traffic.md#repeatable-workload-matrix). Build
`bench/traffic.mojo` and the executable at that revision. Run the harness
from `a34e16f` or later. Each invocation opened three copies of a
10-million-record file, resetting state between copies. All records decoded.
The table reports median **process Mpps** with sample standard deviation
of wall time **in milliseconds** in parentheses, after one warm-up and
five measured runs per configuration. Row counts are per copy. The full
RustiFlow projection went to CSV on the null device.

| Input | Rows | Ryzen | RTX 5090 | Xeon | H200 | H200 pair |
|---|---:|---:|---:|---:|---:|---:|
| mixed | 100,000 | 28.00 (4) | 44.32 (27) | 35.12 (64) | 22.31 (166) | 15.69 (150) |
| minimum | 100,000 | 26.99 (10) | 42.86 (26) | 31.72 (57) | 20.91 (183) | 16.31 (109) |
| mtu | 100,000 | 27.48 (18) | 45.16 (25) | 34.90 (49) | 21.84 (121) | 15.29 (184) |
| alternating | 100,000 | 28.85 (14) | 45.97 (24) | 35.71 (71) | 23.88 (126) | 17.79 (174) |
| long | 4,096 | 47.82 (5) | 50.40 (11) | 49.06 (37) | 25.17 (96) | 20.39 (164) |
| short | 2,500,000 | 3.80 (33) | 8.26 (141) | 6.62 (210) | 8.64 (163) | 9.47 (178) |
| churn | 1,000,000 | 10.94 (21) | 18.58 (43) | 15.59 (89) | 13.40 (184) | 12.44 (138) |
| bursts | 100,000 | 26.37 (7) | 37.78 (29) | 33.48 (70) | 20.20 (158) | 16.25 (136) |
| history | 4,096 | 43.01 (9) | 47.42 (19) | 46.65 (14) | 24.23 (124) | 18.04 (128) |
| tail | 100,000 | 26.42 (19) | 33.91 (23) | 32.14 (37) | 19.79 (68) | 14.69 (142) |
| elephant | 100,000 | 15.15 (8) | 15.77 (76) | 18.31 (75) | 11.01 (188) | 9.20 (111) |
| apps | 100,000 | 22.10 (8) | 26.87 (22) | 24.62 (81) | 18.70 (85) | 14.69 (132) |

Only the minimum-size and application rows retain full frames. The others
use per-record network and transport headers with inferred wire lengths.
The MTU row therefore measures header processing. The application case
exercises the ordinary RustiFlow projection. Payload-dependent UNSW
features have a [separate compatibility check](../traffic.md).

The Xeon completed the mixed workload in 0.854 s. The same three files took
0.381 s inside the one-H200 pipeline and 1.345 s for the entire process.
Median device initialization alone took 0.674 s. For the pair it took
0.976 s and the pipeline took 0.533 s. The medians describe separate
observations. The timed commands used 16 workers locally, 32 on the
server with zero or one GPU and 64 with two GPUs. CPU input used mmap.
GPU input used pread and forced device decoding with 16 MiB windows on
the workstation and 24 MiB on the server.

## Separating serialization and spill

The RTX result for short flows changed the most when counting rows
without formatting. The two skewed inputs still paid for a host spill.
In every GPU configuration the long-key path received 12.5% of the
packets in the tail case and 50% in the elephant case. The other ten
cases had complete device aggregation.

| Input | RTX count-only process Mpps | Wall SD in ms | CSV Mpps |
|---|---:|---:|---:|
| mixed | 60.78 | 27 | 44.32 |
| short | 57.01 | 61 | 8.26 |
| churn | 55.94 | 19 | 18.58 |
| tail | 43.12 | 13 | 33.91 |
| elephant | 17.52 | 71 | 15.77 |

Repeat the same three-copy command with
`--families mixed short churn tail elephant --output none`. These rates
include opening, framing, decoding and reduction. The spill fractions
come from `host_packets / packets`, independently of the decoding path.
