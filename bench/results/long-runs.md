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
  It stages up to 65,536 selected packets. A single oversized key uses
  2,048 temporary result rows at most. With several keys the upper bound
  is 16,384 rows. The existing per-key TCP history contract still applies.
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

## Scheduling independent keys

The original handoff updated one cursor at a time in capture order across
all keys. Only packets with the same tag require that order. The revised
handoff counts the tags in each batch of up to 8,192 gathered packets,
computes prefix ends, and fills a 16-bit index array backwards. Each worker
claims a whole range of indices for a single verified key. The cursor and
its two sets of intervals belong exclusively to that worker until the join.
Rows claim separate slots with the existing atomic counter. Every packet
retains its position in the original range for expiration checks.

For one oversized key the worker simply walks the gathered packets without
a tag lookup. The hot loop has one known cursor. Giving several workers the
same key would risk updating sequence history out of order.

### RTX 5090, 100 million records

The control is `854be8a`. Both versions used the same 100,000 keys and
512 MiB tiles. One warmup per executable preceded seven rotated repetitions.
The times below are medians with sample standard deviations. Rates include
startup and RustiFlow CSV formatting to the null device. Sorted output from
each executable matched the full CPU result. All 100 million records were
decoded on the GPU. These are **mixed CPU/GPU reductions**.

| Workload | CPU packets | Host runs | Before s | After s | Before Mpps | After Mpps |
|---|---:|---:|---:|---:|---:|---:|
| Tail | 12,500,000 | 1,300 | 2.1331 ± .0291 | 1.5414 ± .0260 | 46.88 | 64.88 |
| Elephant | 50,000,000 | 13 | 4.2320 ± .0349 | 3.8004 ± .0179 | 23.63 | 26.31 |

On the tail, median grouping time fell from 1.285 to .704 seconds. The
process used 5.93 CPU cores on average at the median, up from 3.96. Median
peak RSS was 295 MiB versus 300 MiB. On the elephant the grouping stage
still occupied 2.94 of 3.52 pipeline seconds. A separate prototype kept
larger output buffers on the ledger and cached each cursor on the stack.
It reached 65.78 Mpps on the tail but used 350 MiB and processed the
elephant at 25.43 Mpps. We retained the smaller batches.

To reproduce the paired run, save the two release executables as
`build/before` and `build/mojopps`. Set `work` to an empty private tmpfs
directory with at least 14 GB free.

```bash
set -Ceuo pipefail
python - >"$work/variants.json" <<'PY'
import json
print(json.dumps({v: dict(exe="build/" + v, gpu_memory_mib=24576,
                          gpu_stream_keys=100000, gpu_tile_mib=512)
                  for v in ("before", "mojopps")}))
PY
for family in tail elephant; do
    p="$work/$family.pcap"
    build/traffic build/backbone.bin 100000000 100000 -1 "$family" sampled 42 16 >"$p"
    for v in before mojopps; do
        build/"$v" --backend gpu --io pread --window-mib 16 --threads 16 \
            --gpu-memory-mib 24576 --gpu-stream-keys 100000 --gpu-tile-mib 512 \
            --length-source wire -f rustiflow --output csv --header --stats "$p" \
            | LC_ALL=C sort -S 512M | sha256sum >"$work/$family-$v.sha"
    done
    build/before --backend cpu --threads 16 --length-source wire -f rustiflow \
        --output csv --header "$p" | LC_ALL=C sort -S 512M | sha256sum >"$work/$family-cpu.sha"
    cmp "$work/$family-before.sha" "$work/$family-cpu.sha"
    cmp "$work/$family-mojopps.sha" "$work/$family-cpu.sha"
    python bench/sweep.py "$p" "$work/variants.json" --threads 16 --window-mib 16 \
        --io pread --length-source wire --output csv --allow-spill --runs 7 \
        --jsonl "$work/$family.jsonl"
done
```
