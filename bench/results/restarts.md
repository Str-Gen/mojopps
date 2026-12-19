# Finding classic pcap record boundaries

A device thread often starts inside the previous packet's payload. Searching
one byte at a time was especially expensive for full frames. Profiling a
second copy queue also showed that moving the next upload earlier was of
little help when most of the window was spent copying data.

## Search and expiration checks

The fast path needs classic little-endian pcap with microsecond timestamps.
For each candidate the subsecond field is below one million and
`0 < captured <= original <= MAX_SNAP` is necessary for a speculative
restart. Each of the three high bytes must therefore be zero. Two
64-bit loads cover those bytes for eight consecutive candidate positions.
Testing for zero bytes in their bitwise union skips most payload positions.
A borrow may yield extra candidates. The original two-header check tests
every surviving candidate in ascending order. If both loads were zero,
all eight captured lengths would be zero. The tail uses the scalar search.

A successful search remains speculative. The [predecessor chain, capacity
and output guards](framing.md) must still succeed. Ordinary records whose
original lengths exceed this search limit can still be processed through
the verified chain or host framing.

The initial scan deadline can precede every timestamp in the first window.
All blocks then request a host rescan, even when only record zero triggers
an event. The new path passes a provisional deadline based on that record
to the inspection kernel. It commits the first event only when the entire
window succeeds. Further flagged blocks are replayed in order, even after
the capture clock jumps backwards. This optimization does not need
monotone record timestamps.

## Isolating the work

`bench/index.mojo` keeps a prefetched input window resident and repeats
inspection, link verification, rank calculation, packet decoding, metadata
download and scan handling. It checks reader state every iteration. After
warmup and again at the end it compares every packet byte and every tick to
a CPU reference. A refused window prints `fallback` and is ineligible for a
timing comparison. This probe excludes per-iteration storage reads, bulk
upload, flow processing and export.

Times in microseconds are medians ± sample SD across nine trials. Each
trial combines the arithmetic means of 48 iterations on each of four
consecutive windows with equal weight. The first window includes one
expiration event. The next three have none. This overweights the initial
clock cost compared with a large file. The control is the framing code
at `854be8a`. The clock-only prototype retains scalar byte search.

| Input | Device | Control | Clock only | Clock and search |
|---|---|---:|---:|---:|
| Original | RTX 5090 | 139.52 ± 10.06 | 65.17 ± 2.04 | 53.05 ± 2.33 |
| Headers | RTX 5090 | 161.09 ± 3.13 | 66.19 ± 4.36 | 54.65 ± 3.50 |
| Snap 96 | RTX 5090 | 138.04 ± 6.29 | 65.59 ± 3.23 | 51.23 ± 3.01 |
| Full, fixed byte | RTX 5090 | 410.93 ± 8.44 | 362.19 ± 6.42 | 115.37 ± 3.95 |
| Full, random | RTX 5090 | 417.57 ± 4.31 | 367.60 ± 3.39 | 119.18 ± 4.15 |
| Full, zeros | RTX 5090 | 424.80 ± 9.53 | 366.24 ± 2.46 | 126.13 ± 6.55 |
| Original | H200 | 548.69 ± 23.77 | 123.34 ± .12 | 100.69 ± 3.61 |
| Headers | H200 | 507.92 ± 7.93 | 125.13 ± .17 | 105.82 ± 1.99 |
| Snap 96 | H200 | 555.39 ± 32.87 | 116.72 ± .24 | 92.60 ± 3.32 |
| Full, fixed byte | H200 | 766.89 ± 3.32 | 564.90 ± .22 | 182.71 ± .21 |
| Full, random | H200 | 733.73 ± 3.79 | 564.90 ± 1.43 | 182.69 ± .19 |
| Full, zeros | H200 | 755.95 ± 16.14 | 565.45 ± 1.47 | 200.56 ± 1.98 |

The first mixed-header window on H200 went from 1,673 to 136 µs with
the clock change alone. The following windows averaged 119 and 121 µs
respectively at the median. Adding the byte filter reduced the latter
to 101 µs. A variant checking only the high byte of original length
with no padding check improved random payloads further to 150 µs per
window. It regressed zero padding to 598 µs from 565. A second version
checked for all-zero padding and reached 152 µs on random content and
207 on zeros. Its header result was 122 µs. Reducing the number of
offset slots to one warp caused refusals on full-frame windows.

## Searching for restarts with a warp

On full frames, a lane could spend hundreds of iterations looking for
the next record. At a 24 MiB window and 2,048 bytes per segment, even
a full window launches only 12,288 search threads in the single-lane
implementation. We tested one warp per segment on an H200. Each lane
checks a short interval. Every lane votes, even if its interval is
empty. A broadcast from the first successful lane recovers the first
plausible start. In this first experiment a separate launch walked the records as before.
The guesses occupy the first word of each unused repair entry. The
stream orders all reads of these words before the repair pass.

The table reports median ± sample SD in microseconds per cached
window. We used the [same probe](#isolating-the-work) with
`build/index "$p" 24 48 9 4`. One process per build and input ran in
shuffled order. It warmed up once per window and measured nine blocks
of 48 passes, taking the mean across four consecutive windows in each
block. The header and 96-byte captures had 100M packets and 1M keys.
The three full captures had 10M packets and 100,000 keys with the
same underlying packet lengths. All five used sampled directions,
interleaved keys and seed 42. The first window held 366,621 records
for headers, 235,582 at 96 bytes and 29,468 on full frames.

| Search per segment | Headers | Snap 96 | Full, fill | Full, random | Full, zeros |
|---|---:|---:|---:|---:|---:|
| One lane | 106.77 ± 0.19 | 91.67 ± 0.17 | 182.90 ± 0.19 | 182.19 ± 0.27 | 201.75 ± 1.98 |
| One lane, 8 decode lanes | 112.10 ± 0.18 | 93.45 ± 0.21 | 177.82 ± 0.18 | 177.78 ± 0.27 | 195.43 ± 2.07 |
| Warp, 8 positions per lane | 105.46 ± 0.17 | 84.88 ± 0.16 | 62.53 ± 0.14 | 60.79 ± 0.21 | 61.05 ± 0.23 |
| Warp, 16 positions per lane | 113.00 ± 0.18 | 93.46 ± 0.18 | 62.22 ± 0.50 | 62.14 ± 0.39 | 65.19 ± 0.39 |
| Warp, 64 positions per lane | 195.44 ± 3.96 | 185.39 ± 0.17 | 158.91 ± 0.25 | 158.43 ± 0.17 | 166.82 ± 0.23 |
| Warp, 8 positions, aligned | 102.59 ± 0.13 | 83.41 ± 0.21 | 54.64 ± 0.23 | 55.47 ± 0.41 | 58.53 ± 0.41 |
| Aligned, 8 decode lanes | 106.69 ± 0.25 | 85.73 ± 0.17 | 54.55 ± 0.18 | 52.44 ± 0.20 | 52.74 ± 0.22 |
| Aligned, 4 KiB segment | 127.97 ± 3.93 | 99.67 ± 0.27 | 47.90 ± 0.45 | 47.25 ± 0.66 | 50.56 ± 0.31 |
| One lane, 8 KiB segment | refused | refused | 110.12 ± 0.18 | 111.38 ± 0.10 | 128.25 ± 0.19 |
| Warp, 16 positions, 8 KiB segment | refused | refused | 48.99 ± 0.18 | 48.40 ± 0.17 | 51.63 ± 0.23 |

The aligned version rounds down the address of the first high byte,
so its two 64-bit loads can start before the first high byte by at
most seven bytes. The eight possible starts can therefore include
positions before the segment. We discard them and check the remaining
candidates in increasing order. The first load is always inside the
capture. A short tail goes through the scalar predicate.

Six of 75 configurations declined the first window. Both dense inputs
exceeded the 64-record limit for 8 and 16 KiB single-lane segments and
for the 8 KiB cooperative variant. Those trials have no timing. The
4 KiB aligned variant won on full frames but slowed the header input.
The 2 KiB aligned search with the original decode width improved all
five medians. These timings omit the read and bulk transfer. They do
not imply a threefold gain for the command.

### Combining search and inspection

A second sweep used the same five inputs and the same timing and
verification procedure. All 40 combinations passed. The scalar
control still used the original unaligned high-byte loads. The
first warp implementation from the table above used a separate
search launch. The other versions share one aligned eight-position
probe for full and short intervals and use 2 KiB segments.

| Schedule | Headers | Snap 96 | Full, fill | Full, random | Full, zeros |
|---|---:|---:|---:|---:|---:|
| One lane, original | 106.26 ± 4.07 | 91.88 ± 0.24 | 182.78 ± 2.11 | 182.61 ± 2.00 | 200.40 ± 1.90 |
| First aligned warp | 103.57 ± 3.49 | 83.44 ± 0.17 | 55.74 ± 0.55 | 54.42 ± 0.15 | 59.36 ± 0.48 |
| One lane, aligned | 104.74 ± 3.96 | 91.49 ± 0.08 | 101.13 ± 0.13 | 100.83 ± 0.31 | 118.10 ± 0.16 |
| Combined, 64 decode lanes | 102.99 ± 0.21 | 81.58 ± 0.15 | 51.33 ± 0.20 | 51.11 ± 0.18 | 50.76 ± 0.21 |
| Separate, 16 decode lanes | 103.35 ± 3.87 | 85.96 ± 0.16 | 51.96 ± 0.24 | 51.93 ± 0.20 | 52.56 ± 0.19 |
| Separate, 8 decode lanes | 105.57 ± 3.64 | 85.39 ± 0.13 | 50.15 ± 0.51 | 49.96 ± 0.43 | 52.11 ± 0.14 |
| Combined, 8 decode lanes | 108.10 ± 3.86 | 83.77 ± 0.17 | 43.68 ± 0.18 | 42.84 ± 0.24 | 45.11 ± 0.24 |
| Separate, 64 decode lanes | 102.84 ± 3.90 | 83.99 ± 0.21 | 52.53 ± 0.23 | 52.58 ± 0.24 | 53.04 ± 0.24 |

The combined schedule launches one warp per segment on devices with
32- or 64-lane warps. After all lanes agree on the earliest candidate,
only the leader walks the chain. For the first segment it starts at
zero. Only the leader writes guesses and offsets. The second kernel
still assigns one thread per segment for isolated repairs. It reads
the original guesses from a separate buffer.

Keeping two warps of decode lanes per segment gave a good result across
record densities. Using eight lanes won on full frames and slowed the
header case. The combined schedule avoids a launch and scratch exchange.
Compile with `-D MOJOPPS_SCALAR_RESTARTS` to keep the aligned checks
but search with one lane.

`pixi run --locked test-framing` compares 131,072 single-lane and
88,400 cooperative searches with the scalar predicate. The latter vary
the base address, offset, tail length, stop point and placement of
plausible headers. The task also checks ranks and rejection, including
complete windows with forged headers near a block boundary. A bad
chain or insufficient output capacity must leave the destination
untouched, even when reusing the same scratch after a success.

## Transfer alternatives

On the original RTX workload, submitting the next window on a second
context and waiting with a stream dependency improved wall throughput
from 95.07 to 98.15 Mpps. On 100 million mixed headers the result was
79.16 versus 78.44. Nine rotated trials followed a warmup. Nsight Systems
recorded 14.72 ms of overlap between large uploads and framing kernels
on the latter input, with 413 rather than 409 large uploads because the
prototype read ahead past tile boundaries. Synchronizing the new context
on the CPU instead slowed the header run to 72.02 Mpps. A single reusable
device buffer reached 78.93. Combining an event and two reusable buffers
reached 78.61.

On the same header input, waiting with a stream dependency changed the
one-H200 pipeline rate from 164.33 to 164.42 Mpps, and the pair from
182.62 to 182.37. The extra stream and ownership state were left out.
All variants were checked against sorted output before timing.

## Full application

Each cell uses seven rotated fresh processes per build after a warmup.
The table reports median wall seconds ± sample SD and median Mpps. The
pipeline clock excludes process and device initialization. These are full
RustiFlow CSV rates to the null device, with all keys reduced on the GPU.
We checked sorted CSV digests against the CPU for every input and
executable before timing. The controls were `c7f995b` on the 5090 and
`854be8a` on H200. The latter predates changes to the host spill path,
which these captures did not use. Both tested the same combined search
and clock changes.

| Device | Capture | Control s | Revised s | Wall Mpps, old → new | Pipeline Mpps, old → new |
|---|---|---:|---:|---:|---:|
| 5090 | Original | 1.2393 ± .0289 | 1.2329 ± .0250 | 94.76 → 95.25 | 127.49 → 128.35 |
| 5090 | Headers | 1.2665 ± .0220 | 1.2661 ± .0217 | 78.96 → 78.98 | 103.53 → 103.00 |
| 5090 | Snap 96 | 1.5097 ± .0262 | 1.5196 ± .0197 | 66.24 → 65.80 | 81.74 → 81.73 |
| 5090 | Full, fixed byte | 2.5590 ± .0154 | 2.1984 ± .0165 | 11.72 → 13.65 | 13.16 → 15.67 |
| 5090 | Full, random | 2.5558 ± .0121 | 2.1899 ± .0163 | 11.74 → 13.70 | 13.14 → 15.64 |
| 5090 | Full, zeros | 2.5611 ± .0245 | 2.2155 ± .0126 | 11.71 → 13.54 | 13.12 → 15.43 |
| 1 H200 | Headers | 2.6465 ± .1319 | 2.6923 ± .1458 | 113.36 → 111.43 | 178.66 → 180.16 |
| 2 H200 | Headers | 2.6679 ± .2182 | 2.7098 ± .1301 | 112.45 → 110.71 | 215.67 → 216.03 |
| 1 H200 | Full, fixed byte | 2.3649 ± .0504 | 1.9882 ± .0664 | 12.69 → 15.09 | 20.77 → 27.49 |
| 2 H200 | Full, fixed byte | 2.2516 ± .1596 | 2.1134 ± .0986 | 13.32 → 14.20 | 30.98 → 37.22 |
| 1 H200 | Full, random | 2.3674 ± .0860 | 2.0041 ± .0865 | 12.67 → 14.97 | 21.07 → 27.17 |
| 2 H200 | Full, random | 2.3119 ± .0804 | 2.1311 ± .1083 | 12.98 → 14.08 | 30.47 → 37.28 |
| 1 H200 | Full, zeros | 2.3439 ± .1055 | 2.0234 ± .0915 | 12.80 → 14.83 | 20.86 → 27.20 |
| 2 H200 | Full, zeros | 2.2582 ± .1155 | 2.1182 ± .0962 | 13.29 → 14.16 | 32.06 → 38.76 |

The isolated speedup matters most with long payloads. On the 5090
the time in decode including input fell from 2.0305 to 1.6745 s for
random bytes. The two H200s reduced the corresponding stage from
.6211 to .4744 s. The second card improved pipeline throughput by 37%
on this input. Startup outweighed its benefit in a fresh process. On
short records the wall-time differences were within run-to-run variation.

The high-byte test on original length alone, with an all-zero guard,
also reached 13.70 Mpps on random bytes on the 5090. It reached 13.43
on zeros and 79.23 on headers. Both candidates built into 3,843,328-byte
executables in 13.67 and 13.80 s respectively (one build each). The
three-field filter rejects more false candidates before the scalar test.

## Crossing the 32-bit record count

The [large mixed-header input](streaming.md#matched-follow-up-at-larger-tile-sizes)
has 4,294,967,313 records and 2,097,152 keys. It occupies 294,844,163,230
bytes in tmpfs. With the same toolchain, one warmup preceded seven
rotations of all six combinations on the H200 host. The control is
`854be8a`. Both newer builds include `c7f995b`. This workload exercised
no oversized flow handoffs. All four new builds and device combinations
matched the previously verified sorted CSV SHA-256
`a6073b5a9de25551996f0d6e42d21989fc02eb6b13ee630055d3d499e0b7a1d7`.

| Devices | Filter | Wall s ± SD | Input and decode s | Group s | Wall Mpps | Pipeline Mpps |
|---:|---|---:|---:|---:|---:|---:|
| 1 | Control | 13.2923 ± .2217 | 8.4904 | 3.2098 | 323.12 | 349.42 |
| 1 | One field | 13.3973 ± .0732 | 8.5461 | 3.1961 | 320.58 | 347.09 |
| 1 | Three fields | 13.2470 ± .1198 | 8.3955 | 3.2027 | 324.22 | 349.73 |
| 2 | Control | 8.5237 ± .1982 | 4.5668 | 1.5367 | 503.89 | 601.47 |
| 2 | One field | 8.3233 ± .1676 | 4.3818 | 1.5365 | 516.02 | 621.09 |
| 2 | Three fields | 8.2911 ± .1520 | 4.2813 | 1.5361 | 518.02 | 625.75 |

The small change on one device was within the observed variation. We
kept the three-field test for its consistent performance across both
payload and header workloads. H200 binaries for the two candidates were
3,359,384 bytes each and built in 15.73 and 15.94 s in single observations.
The pipeline includes host work between kernels. Each stage has its own
median.

The pair achieved **79.89% wall efficiency** and **89.46% pipeline
efficiency** with this filter. The 12 tiles used peer exchange for
137,438,727,744 bytes and zero host-staged bytes. Device setup took
.951 s, exchange .402 s and publication .429 s. Median CPU usage was
17.73 logical processors, and median peak process RSS 454.27 MiB,
excluding the input. The verified pair run decoded and aggregated every
packet on the GPUs. Device framing covered 4,272,261,571 of the packet
headers. All other boundaries came from the host.

On this input 518.02 Mpps represents **35.56 GB/s of file input**,
**218.19 Gbps of captured frames**, **3,493.14 Gbps of original frames**
and 252,942 exported rows/s. Only the headers were stored. The wall
clock includes the CSV formatter writing to the null device. Live
ingestion and durable output have separate costs.

To rerun, use the same generator, length mode, output and sweep flags
with the following changes to the full-frame example below.

* Generate with `build/traffic build/backbone.bin 4294967313 2097152 -1
  interleaved sampled 42 32`. Redirect stdout to a new private file on
  a host with enough RAM. Use `--copies 1`.
* Set `--threads 64 --window-mib 24` and use 12,288 MiB tiles and 120,000
  MiB per device. Reserve 2,097,152 stream keys on one card and 1,100,000
  per owner on the pair. Use peer exchange on the pair. These settings
  apply to timing and the preceding digest checks.

## Reproducing the workloads

Prepare the [calibrated length model](../traffic.md) and build the
current generator. Keep source and binaries for the control in a
separate worktree. The following example uses private RAM-backed
storage, 16 host workers and a single 5090.

```bash
set -Ceuo pipefail
pixi run --locked build-traffic
pixi run --locked build
pixi run --locked mojo build -O3 -I src -I deps/pyroquet/src \
    -I deps/mojo-snappy/src -I packages/flywheel/src bench/index.mojo -o build/index
work=$(mktemp -d /dev/shm/restarts.XXXXXXXX)
p="$work/random.pcap"
build/traffic build/backbone.bin 10000000 100000 0 interleaved sampled 42 16 random >"$p"
build/index "$p" 16 48 9 4
python - >"$work/variants.json" <<'PY'
import json
print(json.dumps({v: dict(exe="build/" + v, gpu_memory_mib=24576,
                          gpu_stream_keys=100000, gpu_tile_mib=1536)
                  for v in ("before", "mojopps")}))
PY
for v in before mojopps; do
    build/"$v" --backend gpu --io pread --window-mib 16 --threads 16 \
        --gpu-memory-mib 24576 --gpu-stream-keys 100000 --gpu-tile-mib 1536 \
        --length-source wire -f rustiflow --output csv --header --stats "$p" \
        | LC_ALL=C sort -S 512M | sha256sum >"$work/$v.sha"
done
build/before --backend cpu --threads 16 --length-source wire -f rustiflow \
    --output csv --header "$p" | LC_ALL=C sort -S 512M | sha256sum >"$work/cpu.sha"
cmp "$work/before.sha" "$work/cpu.sha"
cmp "$work/mojopps.sha" "$work/cpu.sha"
python bench/sweep.py "$p" "$work/variants.json" --threads 16 --window-mib 16 \
    --io pread --length-source wire --output csv --copies 3 --runs 7 \
    --jsonl "$work/random.jsonl"
```

* Substitute `zero` or `fill` for `random` to change payload content.
  Each full-frame measurement reads the 10-million-record file three
  times in one process. Each copy is a separate capture with fresh state.
* Use 100,000,000 records, 1,000,000 keys and stream slots, `fill` and
  snap length −1 for headers or 96 for truncation. Use one copy on the
  5090 and three on the H200s.
* The original input uses `python bench/generate.py "$p" --flows 262144
  --rounds 448 --payload 16`, 262,144 stream slots, a 12,288 MiB tile,
  captured lengths and one copy.
* The H200 trials used 64 host threads, 24 MiB windows for both
  commands and 120,000 MiB per device. For the second card also set
  `gpus=2, gpu_exchange="peer"` in the plan and the corresponding CLI
  options in the digest check. Use the same stream key bound on each card.
