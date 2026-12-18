# Long flows across tile boundaries

A hot key need no longer force a second read of the entire capture.
On the 10-million-record tail workload, the 5090 completed the 512 MiB
tiled run in 0.541 s. Retrying the whole file took 0.911 s.
The fully resident path was faster at this size. With one connection
carrying half the traffic, the CPU alone still won.

## Ownership and ordering

* The device groups both directions together, with full key verification.
  It keeps a byte per record. Values 3 through 255 name oversized runs
  within this owner and tile. A run is oversized above 4,096 packets.
  Unresolved collisions retain tag 1 and force a transaction retry.
* Each oversized key looks up or creates one persistent state. Its host
  cursor receives the live TCP intervals and steps through gathered records
  in capture order. Indices still refer to the unfiltered local sequence.
  Gathering reuses unoccupied, aligned portions of the grouping buffers.
  A hot key can become a regular key in the next tile and vice versa.
* The host returns updated state, live intervals, page allocations and
  partial results before ordinary device continuation and the shared
  end-of-tile expiration sweep. Only one processor can update a key at a
  time. The arena remains private until every tile succeeds.
* The host reads a mask of one byte per record for an affected owner.
  Up to 65,536 selected packets and 2,048 temporary result rows are
  staged at once. The existing per-key TCP history contract still applies.
  There is no cross-capture state. Count-only exports use a host-sized
  total across tiles.

## Experiments

Both inputs use 100,000 distinct keys, protocol-header truncation and
`--length-source wire` with the [traffic model](../traffic.md).
The tail has 1.25 million packets in its hottest 100 keys. The elephant
puts five million packets in one flow. Sorted CSV SHA-256 digests include
all rows and the header, retaining duplicates. Each cell below gives
median fresh-process wall seconds ± sample standard deviation, including
full RustiFlow CSV formatting to the null device. All reads were warm,
using positioned reads and a 16 MiB window. See [machines](../machine.md).

The retry column used revision `97a19a3` with 512 MiB per reader. Its
stream transaction rejected a spill and restarted on the host. CPU-only
and fully resident controls used the same revision. The two right columns
used the corrected selective path before the final handoff counter was
added. Rotations include one excluded warm-up and nine measured trials
on the Ryzen/5090 (16 threads), seven on the Xeon/H200 host (64 threads).
Each process received a 24,576 MiB flow budget per GPU and a limit of
100,000 stream keys per owner. The pair used peer exchange.

| Trace | Device | CPU | Resident | Retry | Selective 512 MiB | Selective 128 MiB |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Tail | 5090 | .562 ± .009 | .481 ± .025 | .911 ± .022 | .541 ± .014 | .536 ± .017 |
| Elephant | 5090 | .733 ± .007 | .814 ± .025 | 1.120 ± .010 | .790 ± .013 | .808 ± .027 |
| Tail | H200 | .352 ± .009 | 1.252 ± .046 | 1.512 ± .026 | 1.312 ± .075 | 1.254 ± .043 |
| Elephant | H200 | .587 ± .009 | 1.541 ± .093 | 1.673 ± .040 | 1.520 ± .053 | 1.553 ± .042 |
| Tail | 2 × H200 | .345 ± .007 | 1.371 ± .071 | 1.505 ± .039 | 1.377 ± .045 | 1.427 ± .034 |
| Elephant | 2 × H200 | .597 ± .004 | 1.705 ± .102 | 1.771 ± .053 | 1.634 ± .046 | 1.643 ± .031 |

The 512 MiB tail sent 978,217 packets to the CPU with one GPU and
1,250,000 with two. The 128 MiB path sent zero and 978,217 respectively.
A pair reads twice as much per round. The per-key threshold applies
after routing. All selective elephant runs sent five million packets to
the CPU. A 1,024 MiB RTX run finished in .525 ± .015 s for the tail
(19.05 Mpps, 87.5% GPU aggregation) and .781 ± .022 s for the elephant
(12.80 Mpps, 50%). Initialization and the serial hot key can outweigh
any advantage from a second device on short captures.

## What went wrong during development

A first gather used a word offset that could misalign a Packet. Compute
Sanitizer caught it. The corrected version rounds up to a whole Packet
and checks the available tail before scheduling a gather. A second bug
appeared only when the final launch needed another workgroup. All 100,000
keys were bound, but 32 rows went missing. The final sweep now includes
newly allocated oversized keys. A regression with 512 regular keys and
one oversized key forces the boundary. Full sorted CSV comparisons passed
with one device and with peer and staged transport.

An early prototype reserved 131,072 temporary rows at a time. Reducing
this to two possible exports per step in a batch of 1,024 improved the
512 MiB tail median from .636 to .534 s and the elephant from .981 to
.781 s (seven RTX trials, matched correct output at this tile size).
Further loop rearrangements did not improve both distributions.
The retained path passed memory, initialization, synchronization and race
checks on the RTX using both 1 and 2 MiB tiles. The typed test passed
69 comparisons, including mixed reduction with early exports across six
schemas and both projections. PyArrow, DuckDB and fastparquet read each
file and the test compares values and types with RustiFlow.

## Reproduction

Save a build at `97a19a3` as `build/before` and use the same toolchain
for the new executable. Build the [generator and model](../traffic.md).
Use a new private directory with enough RAM for the inputs. The comparison
script expects the original version to retry at 512 MiB and checks for
that reason specifically. It rejects a retry by the candidate.

```sh
pixi run --locked build
pixi run --locked test-long
uv run --script tests/compare_parquet.py --backends gpu --tiled --row-groups
work=$(mktemp -d /dev/shm/skew.XXXXXX)
for family in tail elephant; do
    build/traffic build/backbone.bin 10000000 100000 -1 "$family" sampled 42 16 \
        > "$work/$family.pcap"
    python bench/skew.py "$work/$family.pcap" "$work/$family.jsonl" \
        build/before build/mojopps --runs 9 --threads 16 --tiles 1024 512 128
done
```

For the H200 setup use `--threads 64 --runs 7 --tiles 512 128` and repeat
with `--devices 2` and a new output file. For a strict all-device timing,
use `bench/sweep.py` without `--allow-spill`. To admit selective handoffs,
add that switch. It still checks that tiled processing commits, decoding
stays on device, all packets are accounted for and both owners on a pair
do useful work. `bench/run.py --require-gpu` always rejects host aggregation.
