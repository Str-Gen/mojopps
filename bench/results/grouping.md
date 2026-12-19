# Exact ranks and capture order

Grouping assigns each packet an output slot, then restores capture order
inside each key. The 10M header case shows why both steps matter. Reserving
ranks by warp cut assignment time by 30%, but the original sort then spent more
than twice as long reordering the packets. Bounded insertion reduced that
cost to 50 µs and the combined grouping time to 0.832 ms.

## What makes a rank safe

1. Probe with a relaxed atomic load. Only try to claim a vacant slot.
   Its representative is a one-based index into the already decoded,
   immutable packet buffer. Every collision still compares the complete
   bidirectional key. No packet data is published by the assignment kernel.
2. On targets recognized by the locked compiler as SM 8.x or newer, match
   lanes by **verified slot**. One lane reserves the entire group's range
   and each matching lane counts its predecessors in the mask. Skipped
   records, padding and spills participate in the vote and shuffle without
   incrementing a count. Other targets use one increment per selected packet.
3. After scattering, scan the original packet indices. A rare inversion
   only shifts larger predecessors. Charge each move to a budget of one
   shift per packet. Complete the insertion before checking the budget,
   so even an interrupted sort leaves a permutation. If exhausted, heap
   sort the whole run. The last insertion can cost at most another run
   length. Worst-case work remains O(n log n).

## Predecoded H200 trials

These are fenced **grouping** times, excluding reduction and publication.
For each measured trial sum `assign_s`, `allocate_runs_s`, `scatter_s`,
`counts_s` and `reorder_s`. Report the median of those sums ± sample SD in
ms. Each cell has one warmup and eleven trials in a process on GPU 0 of
the [Xeon allocation](../machine.md). The 100M inputs have 1M keys. The
10M input has 100k keys. Four tiles refers to 25M records per tile.

| Probe | 10M, one tile | 100M, four tiles | 100M, one tile |
|---|---:|---:|---:|
| Original grouping | 1.761 ± 0.040 | 17.036 ± 0.019 | 18.515 ± 0.055 |
| Load before claim | 1.456 ± 0.033 | 13.560 ± 0.025 | 14.999 ± 0.404 |
| Warp ranks alone | 1.697 ± 0.064 | 13.697 ± 0.022 | 15.176 ± 0.026 |
| Allocate groups in hash order | 1.633 ± 0.018 | 22.683 ± 0.050 | 19.047 ± 0.035 |
| Load before claim, repeat | 1.507 ± 0.042 | 13.564 ± 0.027 | 15.022 ± 0.056 |
| Load and warp ranks | 1.979 ± 0.027 | 11.597 ± 0.017 | 13.107 ± 0.047 |
| Load, warp ranks and bounded repair | 0.832 ± 0.003 | 10.515 ± 0.014 | 12.967 ± 0.042 |

The first four rows share one campaign with the original reducer. The last
three share a second campaign with a split-direction reducer and identical
grouping inputs. The earlier prototypes are intermediate measurements.
For 10M records in the second campaign, assignment fell from 0.604 to
0.420 ms with warp ranks. Reordering rose from 0.533 to 1.195 ms before
the repair change. A 32-shift cap and a separate ordered-prefix pass
both took longer than a run-sized budget on that input. The original
code is available at `744c660`. Repeat the final probe with
`-D MOJOPPS_SCALAR_RANKS` to isolate the portable ranking path with
the same repair algorithm.

## Reproduction

Use the [mixed interleaved header generator](../traffic.md) with seed 42,
sampled directions and one key per 100 packets. Generate each input once
and use the same bytes across revisions. Run from separate worktrees
using the locked environment.

```sh
pixi run --locked test-group
pixi run --locked mojo build -I src -I deps/pyroquet/src \
  -I deps/mojo-snappy/src -I packages/flywheel/src bench/persistent.mojo \
  -o build/persistent
build/persistent "$RAM/ten.pcap" 10000000 100000 10000000 32 11 wire
build/persistent "$RAM/hundred.pcap" 100000000 1000000 25000000 32 11 wire
build/persistent "$RAM/hundred.pcap" 100000000 1000000 100000000 32 11 wire
```

The test exercises both implementations with tails around warp and block
boundaries, identical fingerprints on distinct IPv6 keys, reverse packets,
partition filtering, invalid records, full-table spill, long-run tags and
54 guarded permutations through the maximum regular run length. The
[transaction probe](directions.md) checks counts. Use whole-output
comparisons and per-key order tests separately.
