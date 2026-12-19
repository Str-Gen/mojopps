# Finishing a tile

A sweep at shutdown visits every saved key, including keys without a
packet in the last tile. It can write one full numeric flow per key.
For one million keys on an H200, sharing the copy between two lanes
reduced the time for a complete resident transaction from 79.39 to
65.45 ms. This clock ends before the host reads the results.

## Closing each cursor once

The leader processes the remaining clock events, resets the previous
packet index and closes the cursor if needed. Its reason determines
whether to claim a row. Even when the result arena is too small, the
row counter includes every claim so the host can reject the transaction.
Only in-range claims write results. Each group broadcasts its row within
the warp. All lanes participate even for inactive, rejected and missing
keys. A leader writes the cause and the group copies disjoint aligned
chunks of the numeric flow. No field that the sweep changes is copied.

The cooperative path uses 16 groups per warp on 32- and 64-lane targets.
Only the final sweep of a detailed schema with a result arena uses it.
Earlier scans often close very few sessions. They use the scalar path,
as do count-only jobs and smaller schemas. Use
`-D MOJOPPS_SCALAR_CLOSE` to force the scalar path for comparison.

## Resident measurements

One H200 on [cluster 201](../machine.md), Mojo 1.3.0 and MAX 26.8.0,
full RustiFlow metrics, mixed interleaved headers with one key per
100 packets and wire length inference. Each cell gives the median and
sample SD in ms of 11 timed transactions in one process after warm-up.
The probe fences grouping, reduction and final output to the device.
Table initialization, input, decode, download, projection and CSV are
outside these times. Each width used a separate executable. The
differences between two and four lanes are small.

| Records and tiles | Original scalar | Four lanes | Two lanes |
|---|---:|---:|---:|
| 10M in one tile | 7.956 ± 0.069 | 6.464 ± 0.020 | 6.419 ± 0.018 |
| 100M in four tiles | 93.223 ± 0.066 | 79.742 ± 0.258 | 79.583 ± 0.078 |
| 100M in one tile | 79.393 ± 0.064 | 65.641 ± 0.070 | 65.449 ± 0.042 |

These are intermediate comparisons on `b63f9d6` and prototypes changing
only shutdown. The prototypes' `close_runs` timer also covered earlier
work queued on the stream. The table uses complete transaction times.
The integrated profiler fences the preceding ordered kernel separately.
Both timers contribute to `reduce`.

Repeat the [resident grouping commands](grouping.md#reproduction).
`pixi run --locked test-close` checks both kernels with timestamp scans,
previously closed keys, different expiration causes, rejected tables,
partial groups, existing rows and undersized result arenas. It checks
untouched prefixes and suffixes and compares every byte of cooperative
flow copies. The CLI differential tests independently check projected
rows.
