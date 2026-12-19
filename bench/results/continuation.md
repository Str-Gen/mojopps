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

## Updating directions independently

In a 100M-record resident transaction, 50.12 of 65.43 ms went into a
single ordered update per key. A key with 100 packets forced one lane to
hold both direction histories as well as the shared session. A first pass
can keep the shared state and leave two independent subsequences for a
second pass. A proof that the whole run belongs to one session is essential.

The first pass looks up each full key once. It checks every packet's time
and flags, any earlier FIN, the saved session and the final scan of this
tile. A possible expiration or close routes that entire key to the ordinary
update. The proof uses strict inequalities at both timeout boundaries.
Early export disables the split throughout. The mapping holds the assigned
index, the initial SYN+ACK exception and the need to reset direction
statistics on a fresh session. The table cannot use this mapping if its
keys need more than 29 bits. A failed claim precludes both subsequent
updates and rejects the transaction.

For eligible keys the first pass processes the session, interval histories,
bulks and combined statistics in order. Within each key the other two lanes
each replay just one direction, retaining the original order of floating
point additions. The data layout stays the same on the CPU and GPU.
`stream_split_runs` and `stream_ordered_runs` count nonempty GPU ranges,
including repeated appearances of the same key across tiles. A host
handoff counts separately.

### Results on one H200

These are intermediate builds on the same fixtures, runtime and timing
boundaries as the shutdown sweep above. The control was `faad54e`.
Each cell is the median ± sample SD in milliseconds from 11 measured
resident transactions after warmup. The input was decoded once. The result
arena holds one full RustiFlow row per key. A separate complete CSV run
verified the contents. A second policy enables early export with a deadline
after the capture ends. It forces the ordered path on exactly the same data.

| Records and tiles | Control | Split enabled | Early policy, control | Early policy, new |
|---|---:|---:|---:|---:|
| 10M in one | 6.423 ± 0.025 | 3.851 ± 0.013 | 6.444 ± 0.036 | 6.455 ± 0.037 |
| 100M in four | 79.518 ± 0.070 | 51.808 ± 0.064 | 79.492 ± 0.043 | 80.048 ± 0.064 |
| 100M in one | 65.425 ± 0.087 | 42.178 ± 0.152 | 65.464 ± 0.074 | 65.582 ± 0.051 |

On 100M in one tile the new core took 16.88 ms, the direction pass 9.93,
the remaining ordered launch 0.016 and shutdown 2.29. The resulting
2,371 Mpps describes the resident transaction only. For complete CSV
throughput see [network scale](network-scale.md).

Three decisions came from additional controls.

* A rearranged state with packed flags gave 42.530 ± 0.041 ms on 100M
  but 71.638 ± 0.063 ms under the early policy. A separate ordered-only
  specialization still took 71.633 ± 0.066 ms. Keeping the original
  layout avoids most of that penalty.
* On an earlier split prototype with 2,097,152 records and one packet
  per key the ordered path took 17.754 ± 0.036 ms. Allowing the split
  at every density took 13.755 ± 0.035 ms. An eight-packet average
  threshold discarded that gain.
* For 32,768 TCP keys with a final RST on about 1% of keys, copying
  the rejected indices into a separate list increased the median from
  1.837 ± 0.035 to 2.066 ± 0.032 ms. With 25% resets the list helped
  (2.178 ± 0.040 to 2.082 ± 0.032 ms). The simpler implementation
  marks each run in place and leaves ordering to the original kernel.

### Reproduce the path

Use the [resident grouping commands](grouping.md#reproduction).
Build `bench/persistent.mojo` normally and with `-D MOJOPPS_ORDERED_RUNS`
to compare at the same revision. Add `-D MOJOPPS_EARLY_POLICY` to the
probe for the long early deadline. The production flag is `--early-export`.
Run `python tests/compare_tiled.py --require-split` against the default
CLI. It checks the number of ordered exceptions on known RST positions
and a skipped record exactly at a scan deadline. Other cases compare
RustiFlow on either side of the deadline, reversed clocks and keys
which close and reopen across tiles.

The resource probe uses the runtime's compiled kernel attributes.
Reported active blocks and warps are occupancy limits at the production
block size. A negative attribute indicates that this backend lacks
the legacy accessor. These numbers cannot measure hardware utilization.

```sh
pixi run --locked mojo run -I src -I deps/pyroquet/src -I deps/mojo-snappy/src \
    -I packages/flywheel/src bench/resources.mojo
```

### Integrated comparison

The repeat used the split algorithm from `80f147b`, a zero-initialized
counter reserved for the next experiment and the same 32-worker probe.
The benchmark copy predates the field-count assertions. Its two controls
were the previous implementation and the same code compiled with
`MOJOPPS_ORDERED_RUNS`. These are 11 warm measurements in ms on one
H200 with the fixtures above.

| Records and tiles | `faad54e` | Split | Forced ordered |
|---|---:|---:|---:|
| 10M in one | 6.457 ± 0.023 | 3.874 ± 0.016 | 6.428 ± 0.027 |
| 100M in four | 79.533 ± 0.110 | 51.999 ± 0.330 | 79.984 ± 0.075 |
| 100M in one | 65.413 ± 0.060 | 42.241 ± 0.064 | 65.510 ± 0.078 |

With the early policy the 100M single tile took 65.483 ± 0.061 ms before
and 65.561 ± 0.057 ms after. For the default policy, 42.241 ms gives
2,367 Mpps. A separate complete command read the 100M file three times
per fresh process with a 768 MiB tile, 64 workers, 24 MiB read windows
and full CSV to the null device. Seven shuffled repetitions after a
warmup gave 2.2772 ± 0.1128 s forced ordered and 2.3146 ± 0.0827 s split.
The respective pipeline medians were 1.4723 and 1.3927 s. On this input
the faster kernel alone gave no clear process gain. Both builds
matched the sorted single-file CPU digest in [windows](windows.md).

The resource probe reported 1,792 bytes per saved cursor and 1,728 per
result. Each block used 128 threads. The H200 limit was 64 warps per SM.

| Pass | Registers per thread | Local bytes per thread | Maximum resident warps per SM |
|---|---:|---:|---:|
| Ordered | 255 | 1,120 | 8 |
| Core | 255 | 256 | 8 |
| Directions | 150 | 0 | 12 |
| Scalar close | 168 | 0 | 12 |
| Cooperative close | 34 | 0 | 48 |

Splitting reduced local storage while the core still reached the same
register limit. These attributes describe compiled kernels. Only a
separate utilization measurement can establish how busy the device was.
