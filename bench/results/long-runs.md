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
  end-of-tile expiration sweep. Each cursor has one writer. The arena
  remains private until every tile succeeds.
* The host reads a mask of one byte per record for an affected owner.
  It stages up to 65,536 selected packets. A single oversized key uses
  2,048 temporary result rows at most. With several keys the upper bound
  is twice the smaller of the gather size and the per-owner key limit.
  At 1,728 bytes per detailed row this reserves at most 216 MiB per
  affected owner. Only occupied slots need initialization. The existing
  per-key TCP history contract still applies.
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
all keys. Only packets with the same tag require that order. The first parallel
handoff counted the tags in each batch of up to 8,192 gathered packets,
computed prefix ends and filled a 16-bit index array backwards. Each worker
claims a whole range of indices for a single verified key. The cursor and
its two sets of intervals belong exclusively to that worker until the join.
Rows claim separate slots with the existing atomic counter. Every packet
retains its position in the original range for expiration checks.

One oversized key needs no tag lookup. A single worker still owns its
sequence history. The [single-key path](#one-dominant-connection) can
update other fields at the same time.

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

## Saturated TCP histories

A forward gap can append a new interval when a direction already has
1,024 separate ranges. Shifting 1,023 intervals for each such append
made one busy key hold up its whole warp. The bounded reducer now
overwrites the oldest slot and advances the logical start. Earlier
inserts, duplicates, partial overlaps and merges keep their sorted
semantics. The host list remains an independent storage implementation.

A rotated direction has filled its complete allocation at least once.
A merge can leave a short logical list split across the physical ends.
The host handoff therefore reserves a large page and copies the full
direction whenever the head is nonzero. A new session resets both heads.
For the ordinary resident reducer each direction needs at most one new
physical slot per observation on that side. The two sides can still grow
from opposite ends of one slice with a slot per packet.

On [cluster 201](../machine.md) the stress case used six million TCP
records, 50,000 keys and 100 hot keys sharing half the packets. Each
direction of a hot key eventually had more than 1,024 gaps. All 100
histories were promoted. The table compares two experimental builds
with identical host scheduling, differing only in physical interval
storage. The control shifted the oldest interval out. Each row uses
seven rotated trials after warmup. Group and wall times are medians
± sample SD. The group timer covers the whole tile update, including
any tagged host work. Pipeline rates exclude process and device startup.

| Tile per reader | H200s | Host packets | Group ms, shift → rotate | Wall s, shift → rotate | Pipeline Mpps |
|---|---:|---:|---:|---:|---:|
| 16 MiB | 1 | 0 | 450.9 ± 11.4 → 285.6 ± 1.5 | 1.646 ± .105 → 1.491 ± .043 | 9.33 → 12.19 |
| 16 MiB | 2 | 0 | 416.2 ± 10.8 → 290.3 ± 4.4 | 1.688 ± .055 → 1.575 ± .133 | 10.01 → 12.88 |
| 128 MiB | 1 | 3,000,000 | 87.9 ± 3.6 → 87.6 ± 3.3 | 1.115 ± .075 → 1.245 ± .115 | 29.53 → 29.14 |
| 128 MiB | 2 | 3,000,000 | 55.0 ± 1.1 → 52.7 ± 2.0 | 1.279 ± .073 → 1.257 ± .024 | 39.34 → 39.07 |

At 128 MiB each hot run crosses the 4,096-packet limit. Host scheduling
then matters much more than interval rotation. For comparison, the
earlier `454ddaa` host path spent 216.9 ± 19.1 ms and 228.2 ± 23.7 ms
on grouping at that tile size. On a separate 100M interleaved header
control with one million keys, [the resident probe](directions.md)
took 84.87 ± .10 ms before the experiments and 84.98 ± .12 ms with
rotating storage using a single 100M tile. Both used 11 measured trials.

Use `pixi run --locked test-history` to compare each logical interval and
the two guard slots after every edit in both directions. The full command
below expects the [traffic model](../traffic.md) and an empty tmpfs path.
For the pair add `--gpus 2 --gpu-exchange peer`. Repeat at 128 MiB to
exercise the mixed path. Omit the export path and pipe to
`LC_ALL=C sort | sha256sum` for the CPU and GPU content check. Both tile
sizes gave `ab46e0b06678f8afa466f98630b475a9d02205cee20d89a5d1d60fa7d2108155`.

```sh
build/traffic build/backbone.bin 6000000 50000 -1 history-100 sampled 42 32 >"$work/gaps.pcap"
build/mojopps --backend gpu --io pread --window-mib 4 --threads 64 \
  --gpu-stream-keys 50000 --gpu-tile-mib 16 --gpu-memory-mib 120000 \
  --length-source wire -f rustiflow --output csv --header --stats \
  --export-path /dev/null "$work/gaps.pcap"
```

## Gathering a full batch on each owner

On the [two H200s](../machine.md), a batch of 8,192 records led to
frequent worker joins. The new handoff gathers up to 65,536 positions in
one pass. Little-endian hosts use SIMD to validate the mask, then extract
the selected positions from low bit to high. Partial vectors and the
last few available positions use the scalar walk. A 16-bit index still
covers every position. With multiple tags the workers now consume the
whole gather together. One tag keeps the smaller result reserve.

When both owners have work they split the host thread budget. Both finish
before the first error is propagated, the transaction retries, or either
device resumes its ordinary groups. The common path with no spill launches
no host worker. Run `pixi run --locked test-handoff` to check malformed
masks, the 65,536-position boundary, stable ranges and paired failures.

The control was `454ddaa`. The prototype used full gathers and concurrent
owners with the original TCP interval storage. These are **mixed CPU/GPU**
runs, with 64 host threads, 16 MiB positioned reads, 512 MiB tiles,
100,000 keys per owner and a 120,000 MiB device budget. Other settings
match the recipe above. For two devices add `--gpus 2 --gpu-exchange peer`.
Every CSV matched the sorted CPU digest. Times are fresh-process median
seconds ± sample SD across seven rotated trials after warmup.

| Capture | H200s | Host packets | Control s | Full gather s | Control → full gather Mpps | CPU cores | Peak RSS MiB |
|---|---:|---:|---:|---:|---:|---:|---:|
| 100M tail | 1 | 12,500,000 | 2.3051 ± .1530 | 2.0273 ± .1009 | 43.38 → 49.33 | 5.05 → 6.03 | 326 → 305 |
| 100M tail | 2 | 12,500,000 | 2.6981 ± .0794 | 1.8319 ± .0604 | 37.06 → 54.59 | 3.95 → 4.71 | 413 → 460 |
| 40M elephant-2 | 1 | 20,000,000 | 2.6201 ± .1250 | 2.2072 ± .0350 | 15.27 → 18.12 | 2.42 → 2.49 | 332 → 308 |
| 40M elephant-8 | 1 | 20,000,000 | 2.5521 ± .1448 | 2.1661 ± .0992 | 15.67 → 18.47 | 4.23 → 3.73 | 333 → 310 |
| 40M elephant-8 | 2 | 20,000,000 | 3.1500 ± .0694 | 2.1282 ± .0551 | 12.70 → 18.79 | 2.90 → 3.14 | 416 → 468 |
| 40M elephant-100 | 1 | 19,629,679 | 2.2174 ± .0993 | 1.7357 ± .0456 | 18.04 → 23.05 | 4.85 → 6.65 | 328 → 305 |
| 40M elephant-100 | 2 | 20,000,000 | 2.7421 ± .1746 | 1.6072 ± .0297 | 14.59 → 24.89 | 3.85 → 4.93 | 410 → 466 |

For the 40M cases generate 40,000,000 records and 100,000 keys with
the named family. Every second packet cycles through the specified
number of hot keys. A short last tile kept some of those packets on
the device with one owner. Host counts match within each comparison.
For 100M tail on two devices, grouping fell from 1.117 to 0.365 s.
The higher peak memory reflects overlapping host work. Neither speedup
requires a change in packet order within any flow.

## One dominant connection

Increasing the gather size did little for a single hot key. Instead,
a detailed run with one tag, at least 8,192 gathered packets and at
least four available workers can use four ordered passes. One owns
session state and TCP intervals. A second computes the combined features,
including bulks that depend on the other direction. The remaining two
update one direction each. All four keep the original observation order,
including each floating-point recurrence. A join precedes assembly of
the cursor. A first SYN+ACK reverses the key and has special direction
even for identical endpoints.

This is valid only when a batch cannot emit a row. Early exports,
a pending FIN, or any FIN or RST in the batch keep the serial path.
The earliest possible active deadline uses the minimum timestamp seen
so far or in the batch. The earliest idle deadline uses the previous
maximum timestamp. Every packet timestamp and the last monotone scan
timestamp must precede both deadlines. This conservative test also
covers skipped packets and a capture clock that moves backwards.
Rejection leaves the cursor and interval storage untouched.

With 50 million of 100 million packets in one hot connection, all 50
million of its updates ran on the host. These are the same seven-trial
rotations as the 100M tail above, using `elephant`. Each CSV, including
the header, had sorted SHA-256
`65643c988efd0051aa76a82984273e2572507155cf2c86d328b7958be5ec7e0c`.
The four-pass build also included the circular interval storage.

| H200s | Handoff | Wall s | Wall Mpps | Pipeline Mpps | CPU cores | Peak RSS MiB |
|---:|---|---:|---:|---:|---:|---:|
| 1 | Original | 4.3715 ± .0427 | 22.88 | 28.43 | 2.30 | 310 |
| 1 | Full gather | 4.4920 ± .1176 | 22.26 | 29.15 | 2.28 | 312 |
| 1 | Four passes | 3.3965 ± .0879 | 29.44 | 42.52 | 3.21 | 308 |
| 2 | Original | 4.8439 ± .1005 | 20.64 | 28.09 | 1.86 | 392 |
| 2 | Full gather | 4.4886 ± .1230 | 22.28 | 30.04 | 1.91 | 393 |
| 2 | Four passes | 3.4116 ± .0515 | 29.31 | 44.13 | 2.81 | 390 |

Precomputing a byte of direction per packet yielded 28.85 and 29.18
Mpps, so we kept the direct comparisons. On 30 million records with
**one key in the entire file**, the GPU decoded every packet and the
CPU aggregated every packet. An earlier four-pass prototype measured
2.2752 ± .0382 s versus 3.1031 ± .1017 s for the original handoff.
CPU-only was faster at 1.7781 ± .0063 s. This case used the same
512 MiB tiles, one H200 and a key limit of 4,096. Use `interleaved`
with a flow count of one. A strict device-only gate must reject this case.

Run `pixi run --locked test-channels` to compare serial and parallel state,
every TCP interval, typed values and CSV bytes on 70 batches. The test
includes short tails, 65,536 and 262,144 positions, mixed protocols, sequence wrap,
identical endpoints, reversed clocks and all the rejection conditions.

## Gathering a dominant key

For a single long key, ordered selection already produces the exact input
sequence. That path never builds a 16-bit permutation. It can therefore
gather a larger prefix without changing the order type used by other
keys. We cap it at 16 MiB of packets (262,144 records on this build).
Multiple long keys still stop at 65,536. Both limits shrink to fit the
unused device scratch and actual spill. There is no new device allocation.

The host attempts to register the packet list using the same `Staging`
owner as the output path. Registration is optional. The list retains its
allocation until the context drains and finishes unregistration. The
`transfer` statistic describes the file window alone. It cannot certify
an individual gather registration. The card still synchronizes after each
gather. A session boundary or ambiguous clock still selects the original
ordered steps in batches of at most 1,024 for a single key.

The 100M `elephant` case above was repeated on the same H200 host after
the [grouping change](grouping.md), with 100,000 keys, a 100,000-key
budget per owner, 512 MiB tiles, 16 MiB windows, `pread`, 64 threads,
120,000 MiB per device and peer exchange on the pair. Each process
formatted full RustiFlow CSV with the header to the null device using
wire lengths. Every sorted output gate yielded the same `65643c98…`
digest. All timed trials reported **50M GPU and 50M host reductions**
with device decoding throughout. Seven fresh measured processes per
setting followed warmup, rotating the order. Times give median ± sample
SD. CPU cores and peak process RSS are medians.

| GPUs | Host destination and maximum records | Wall s | Wall Mpps | Pipeline Mpps | CPU cores | MiB |
|---:|---|---:|---:|---:|---:|---:|
| 1 | Ordinary list, 65,536 | 3.3559 ± .0896 | 29.80 | 43.71 | 3.18 | 312.5 |
| 1 | Staging, 65,536 | 2.9356 ± .1455 | 34.06 | 52.12 | 3.50 | 310.3 |
| 1 | Staging, 262,144 | 2.8099 ± .0772 | 35.59 | 57.11 | 3.38 | 321.8 |
| 1 | Two slots, 131,072 each | 2.8729 ± .1443 | 34.81 | 55.39 | 3.43 | 320.8 |
| 1 | Two slots, 262,144 each | 2.8268 ± .1106 | 35.38 | 55.39 | 3.38 | 341.1 |
| 1 | Two slots and staged mask | 2.8471 ± .0411 | 35.12 | 55.60 | 3.41 | 342.6 |
| 2 | Ordinary list, 65,536 | 3.3291 ± .1569 | 30.04 | 44.74 | 2.88 | 421.1 |
| 2 | Staging, 262,144 | 2.7781 ± .0496 | 36.00 | 61.35 | 3.02 | 420.6 |
| 2 | Two slots, 262,144 each | 2.8818 ± .0982 | 34.70 | 58.13 | 2.94 | 445.0 |

A separate single-card profile put 1.969 s into handling spill in the
control, 1.516 s with the smaller staging buffer and 1.401 s with the
larger one. These individual fenced samples locate the work. They do
not determine the speedup. With double buffering we could initiate the
next indexed gather during the previous CPU reduction. There was no
consistent wall advantage, and it required another pair of buffers and
more complex cleanup.

For the 12.5M-spill tail on two cards, the original list, the smaller
staging buffer and two slots gave 1.8795 ± .0664, 1.8602 ± .0390 and
1.8673 ± .0809 s. With 16M records, 100,000 keys and `history-1` (8M
host packets), the list and the larger single buffer measured 1.5607 ±
.0528 and 1.5155 ± .1117 s, respectively. Neither series establishes
a substantial wall advantage. The gain is clearest on the dominant key.

For the **entire file with one flow**, 30M packets, 64 threads, 16 MiB
windows and 512 MiB tiles, the same rotation measured 2.4044 ± .1282 s
for the original gather, 1.9357 ± .1225 s for the larger single buffer
and 1.9085 ± .0705 s with two large buffers. The latter two used 216
and 232 MiB peak host RSS. Each reported 30M host reductions and zero
host decodes. CPU alone finished in 1.7785 ± .0119 s and used 1,983 MiB.
The sorted full CSV matched in every case. The one-key input has no
parallelism across flows and provides no evidence of device reduction.

## Keeping the longest keys on the device

A fast way to gather indices did little to shorten the serial updates
within one flow. We tried two ways to construct a **stable** range of
indices for each verified long tag using space released after grouping.
The first counted a warp's votes separately for each tag. The second
grouped equal tags within each warp before incrementing a shared count.
Both used a block prefix sum per tag and checked every count and range
against the original grouping before scattering. The ordinary device
continuation then consumed these ranges. A third control simply allowed
the existing sort to accept runs up to 1,048,576 packets.

Here are wall milliseconds for one predecoded tile on one H200. Host
is the registered handoff, which reduced half the packets on the CPU
and the rest on the device. Both warp methods used 16 steps of 32 lanes.
The last three columns kept every reduction on the GPU. Each observation
includes grouping, ordering, state updates and final close with stage
fences. It excludes process startup, decoding and publication. See
[the resident clock](continuation.md#resident-measurements).

| Hot keys | Host | Votes per tag | Equal lanes | Higher sort limit |
| --- | ---: | ---: | ---: | ---: |
| 1 | 30.525 ± 0.950 | 3,469.844 ± 18.016 | 3,468.449 ± 13.094 | — |
| 2 | 41.084 ± 0.884 | 1,895.425 ± 61.957 | 1,867.410 ± 61.620 | — |
| 8 | 36.384 ± 1.191 | 587.037 ± 17.033 | 564.010 ± 25.197 | — |
| 17, TCP history | 23.861 ± 0.640 | 302.690 ± 10.887 | 300.394 ± 8.511 | — |
| 32 | 25.600 ± 1.567 | 186.485 ± 6.004 | 183.092 ± 4.378 | 491.889 ± 69.076 |
| 100 | 18.419 ± 4.559 | 67.093 ± 1.171 | 66.030 ± 2.305 | 176.645 ± 13.210 |
| 253 | 22.516 ± 1.293 | 27.604 ± 0.449 | 27.579 ± 0.462 | 65.236 ± 8.564 |

Each input contained 2,097,152 records and 32,768 keys with exactly
1,048,576 records distributed across the hot keys. Generate with
`elephant-K` or `history-17`, sampled directions, base headers and seed
42. The resident probe used 32 workers. Values are median ± sample SD
over nine timed iterations after warmup, seven for one and two keys.
Executable order was shuffled per input. Dashes mark omitted expensive
controls. The local `hot-order` and `hot-proof` archives retain generator commands,
modified resident probes and observations. The underlying experimental
build predates the final continuation layout.

At 100 keys, grouping equal lanes took 0.50 ms for ordering, including
the regular keys. The core and directional passes took 43.71 and
21.52 ms respectively. With the higher sort limit, ordering alone took
119.54 ms. Changing the warp span from 16 to 8 or 32 steps kept the
total between 65 and 68 ms for the two mask algorithms on this input.
Even at the 253-key tag limit the registered handoff stayed faster.

All timed variants passed a separate full-CSV comparison to the CPU,
including all 1,048,576 hot records. Both 16-step variants passed
25 one-device long-flow comparisons and 23 per two-device exchange
policy. Their order and count tests also passed memcheck, initcheck,
synccheck and racecheck. Per-key capture order and exact arithmetic
still constrain parallelism. We kept the registered handoff and the
4,096-record cutoff.
