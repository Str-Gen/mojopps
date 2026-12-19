# Feeding independent streams with bounded windows

A stable 24 MiB read window with 262,168 bytes of lookahead delivered
**35.12 ± 0.79 GB/s** on one H200 and **73.67 ± 1.83 GB/s** on two.
The limiting operation changes with the workload. Smaller read tasks
helped a single checksum worker, yet slowed two independent readers.
In the full program the pair favored 24 MiB windows on both traffic
mixes. The normal Flywheel reader stays unchanged.

## Measure bytes once

The [feed example](../../packages/flywheel/examples/feed.mojo) divides
the file at whole windows. Each consumer owns two slots, checksums
only its range and joins before timing stops. The numerator is logical
file bytes. Lookahead bytes can cross the worker boundary. Reads and
pinned transfers can therefore exceed the numerator. The checksum is a
32-bit byte sum. It detects many coverage failures but cannot detect
reordering. The packet comparisons below provide separate content checks.

Use the [backbone model](../traffic.md) on private scratch. The two
commands produce the fixtures used below, 6,864,449,224 and 8,574,549,259
bytes respectively. The byte sum for the first is 2,737,141,684.

```sh
pixi run --locked build-traffic
set -C
build/traffic build/backbone.bin 100000000 1000000 -1 interleaved sampled 42 32 >build/headers.pcap
build/traffic build/backbone.bin 10000000 100000 0 interleaved sampled 42 32 random >build/bodies.pcap
pixi run --manifest-path packages/flywheel/pixi.toml --locked build-feed
for first in 0 1; do
    packages/flywheel/build/feed build/headers.pcap pread 24 64 1 3 262168 pinned "$first"
done
packages/flywheel/build/feed build/headers.pcap pread 24 32 2 3 262168 pinned 0
```

These measurements used tmpfs on the [two-H200 server](../machine.md),
Mojo 1.3.0 and MAX 26.8. Both devices remained visible. A process made
one warm read and three measured reads. Its result was their median.
Each row reports median ± sample SD across seven fresh processes after
one excluded warm process per configuration. Within each block the
process order was shuffled. All reads passed the byte-sum check.
The table reports time in the worker loop, excluding process startup.
At 24 MiB the normal reader uses at most 48 concurrent pieces even
when asked for 64. The pair requested 32 per device.

| Allocation or read pattern | GPU 0 GB/s | GPU 1 GB/s | Both GB/s |
|---|---:|---:|---:|
| Normal registered slots | 35.12 ± 0.79 | 35.64 ± 0.96 | 73.67 ± 1.83 |
| Page-aligned read splits | 34.00 ± 0.57 | 35.30 ± 0.72 | 72.20 ± 1.39 |
| Parallel first touch | 35.30 ± 0.87 | 34.99 ± 0.99 | 72.65 ± 1.63 |
| Large-page advice | 34.77 ± 0.57 | 35.02 ± 0.62 | 75.08 ± 2.43 |
| First touch plus advice | 35.53 ± 0.97 | 34.00 ± 0.57 | 73.51 ± 1.64 |
| Interleaved 128 KiB pieces | 33.95 ± 0.59 | 34.51 ± 0.36 | 71.78 ± 3.26 |
| Fixed 64 KiB alignment | 34.86 ± 0.71 | 34.23 ± 0.68 | 72.88 ± 1.58 |
| MAX host allocation | 34.88 ± 0.94 | 34.90 ± 0.64 | 72.13 ± 0.75 |

Large-page advice succeeded. Page size and NUMA placement were unverified.
The runtime accepted registered slots on both devices. A separate
experiment using a MAX CPU context to enqueue the next read after
upload submission changed 35.05 ± 0.51 to 36.78 ± 0.93 GB/s on GPU 0,
and 74.51 ± 1.90 to 73.20 ± 5.10 GB/s on the pair. Issuing the reads
before upload yielded 33.01 ± 1.32 and 72.01 ± 1.16 GB/s. Each series
includes a new control to account for placement and run-to-run changes.

## Dynamic work assignment

A shared atomic counter gave each reader a disjoint byte interval until
the full window was covered. The guided version used half-size initial
pieces aligned to pages and then 64 KiB claims. The reduced-worker
version halved the requested reader count and used 64 KiB claims.

| Policy | GPU 0 GB/s | Both GB/s |
|---|---:|---:|
| Static control | 35.65 ± 0.75 | 76.42 ± 2.59 |
| 32 KiB | 37.33 ± 0.51 | 56.72 ± 1.46 |
| 64 KiB | 37.30 ± 0.35 | 58.21 ± 2.63 |
| 128 KiB | 36.85 ± 0.56 | 61.92 ± 2.86 |
| 256 KiB | 36.75 ± 0.70 | 64.53 ± 2.69 |
| 512 KiB | 36.30 ± 1.17 | 62.46 ± 3.08 |
| Guided | 37.20 ± 0.79 | 64.06 ± 2.43 |
| Reduced workers | 38.01 ± 0.41 | 42.74 ± 2.32 |

## Through the CSV writer

The same control and guided read strategies ran in a prototype using
stable GPU ranks, cooperative shutdown and separate directions. The
executables had SHA-256 prefixes `eceb6d278991` and `f5b2892dff9c`.
They shared the same packet code. These comparisons isolate I/O policy
during development. Run the current binary with the same options to
obtain a new control.

Each fresh process processed one input three times with independent flow
state. Use 64 workers, `--io pread --gpu-memory-mib 120000 --gpu-tile-mib 6144`,
one million stream keys on the header capture or 100,000 on full frames.
For two devices add `--gpus 2 --gpu-exchange peer`. With windows of 32 MiB
or more the batch capacity was the window size in MiB times 32,768.
Every configuration used `--length-source wire -f rustiflow --output csv
--header --stats` and passed a complete sorted CPU comparison before
timing to the null device. All packets were decoded and aggregated on the
GPUs. The full-frame fixture has deterministic random payloads.

| Reader, MiB | Headers 1 | Headers 2 | Full frames 1 | Full frames 2 |
|---|---:|---:|---:|---:|
| Static 24 | 210.09 ± 10.34 | 239.54 ± 12.08 | 29.61 ± 0.40 | 40.80 ± 1.77 |
| Static 32 | 212.74 ± 9.17 | 216.68 ± 9.23 | 31.19 ± 0.45 | 39.69 ± 0.71 |
| Static 48 | 214.10 ± 6.89 | 202.76 ± 8.74 | 31.83 ± 1.51 | 35.22 ± 3.23 |
| Static 64 | 206.63 ± 6.42 | 189.80 ± 7.03 | 31.77 ± 1.21 | 31.90 ± 3.41 |
| Guided 24 | 213.18 ± 6.64 | 228.25 ± 11.92 | 30.84 ± 0.91 | 41.79 ± 2.97 |
| Guided 48 | 200.31 ± 5.62 | 198.65 ± 11.11 | 29.79 ± 2.20 | 36.50 ± 3.72 |

Rates are **pipeline Mpps**, median ± sample SD across seven rotated
trials after warmup. The static 24 MiB process took 2.3694 ± 0.1388 s
on one card and 2.6062 ± 0.0659 s on two for the headers. Corresponding
full-frame times were 1.8637 ± 0.0287 and 1.9809 ± 0.0361 s. The guided
pair took 1.8089 ± 0.0907 s on full frames. Its smaller win in pipeline
rate was within the observed variation. Neither the checksum test nor
these short fresh processes establish a sustained storage rate.

## Keeping a link through the last tile

Each completed exchange drains every stream that can still touch its
buffers. Keeping one [DeviceLink](../../packages/flywheel/README.md)
per file therefore allows the same registered addresses to serve the
next tile. The two directions can grow independently up to 16 MiB each.
A larger allocation replaces the old one only after completion. The
link is released on rejection or before publishing any rows.

The following experiment separated reuse from overlapping device copies.
The serial control used Flywheel at `d2b2a29`. The three-slot prototype
overlapped uploads and downloads within the same pin budget. Both ran
the same development reducer with separate direction passes and a
two-lane final copy. This isolates transport changes from later edits
to the reducer. For each tile size the same 100M-header file above ran
three times in each fresh process. Times are seconds, median ± sample
SD for seven rotated trials after warmup. Exchange includes routing,
compaction and the transfer. It is part of process time.

| Tile per reader | Link lifetime | Slots | Exchange s | Process s |
|---|---|---:|---:|---:|
| 96 MiB | Tile | 1 | 1.4244 ± 0.0696 | 4.1693 ± 0.1294 |
| 96 MiB | Tile | 3 | 1.3436 ± 0.0455 | 4.0756 ± 0.1664 |
| 96 MiB | File | 1 | 0.2483 ± 0.0053 | 3.0780 ± 0.0599 |
| 96 MiB | File | 3 | 0.1695 ± 0.0030 | 2.9988 ± 0.0990 |
| 96 MiB | Peer | 0 | 0.0430 ± 0.0021 | 2.8802 ± 0.0378 |
| 3072 MiB | Tile | 1 | 0.3144 ± 0.0071 | 2.6347 ± 0.1359 |
| 3072 MiB | Tile | 3 | 0.2284 ± 0.0144 | 2.5839 ± 0.0811 |
| 3072 MiB | File | 1 | 0.2556 ± 0.0117 | 2.6108 ± 0.0726 |
| 3072 MiB | File | 3 | 0.1884 ± 0.0155 | 2.4680 ± 0.0566 |
| 3072 MiB | Peer | 0 | 0.0437 ± 0.0142 | 2.3969 ± 0.0655 |

Reuse saved the most on small tiles. They required 34 exchanges per file,
compared with two for the large tiles. The owner counts were 50,048,800
and 49,951,200 with no host spill. A separate single-file run for each
cell produced the same sorted full CSV digest
`b277e13785d1375dd93b9a859e0a250434042db4a196f4befcfccbb62d841b48`.
Read-only NVLink counters recorded 3.20004 and 3.20000 GB sent on the
two peer checks. All eight staged checks recorded zero additional bytes.
Each file-scoped three-slot link retained 32 MiB at the end of the run.

To repeat the staging measurement on a pair, use 96 and 3072 for the
tile and also run with peer exchange. Report the two time columns
separately. Check `stream_staging_bytes` and `stream_staging_slots`
alongside the logical transport byte counts. These peaks are taken
across files. They exclude input windows and driver overhead.

```sh
f=build/headers.pcap
build/mojopps --backend gpu --threads 64 --io pread --window-mib 24 \
  --gpu-memory-mib 120000 --gpu-stream-keys 600000 --gpu-tile-mib 96 \
  --gpus 2 --gpu-exchange staged -f rustiflow --output csv --header \
  --stats --length-source wire --export-path /dev/null pcap "$f" "$f" "$f"
python tests/compare_tiled.py --gpus 2 --gpu-exchange staged --require-staging-overlap
```

## Can we skip the payload transfer?

A private experiment framed a mapped capture on the CPU and packed up to
96 bytes of each frame with 16 bytes of metadata. This covers Ethernet,
the longest IPv4 header and the mandatory TCP header. The GPU decoded
only the bytes present. Larger frames with variable link headers or IPv6
extensions sent the whole batch back through the usual decoder. Another
control decoded entirely on the CPU and uploaded the 64-byte packet.
All variants grouped and reduced on the GPU. The host decoder is a
mixed input path.

The two files at the top of this page were each read three times per
process. The full CSV went to the null device. The trial order was
shuffled, with seven fresh processes after one warmup, a 6,144 MiB tile
target, 64 workers, 24 MiB windows and peer exchange on the pair.
Times are median ± sample SD in seconds. The first row used the
earlier split build with regular reads. The second isolates the cost
of building in the extra code without taking the new path.

| Input path | Full, one H200 | Full, two | Headers, one H200 | Headers, two |
|---|---:|---:|---:|---:|
| Positioned reads, control | 1.8338 ± 0.1708 | 1.8577 ± 0.0993 | 2.4280 ± 0.1289 | 2.3301 ± 0.1186 |
| Positioned reads, experiment | 1.9407 ± 0.0687 | 1.9066 ± 0.1069 | 2.4276 ± 0.0948 | 2.4854 ± 0.0686 |
| Map and pack prefixes | 2.1894 ± 0.3045 | 2.7934 ± 0.2556 | 5.5494 ± 0.1495 | 4.4944 ± 0.1766 |
| Map and decode on CPU | 2.3703 ± 0.1710 | 2.6130 ± 0.2253 | 5.0755 ± 0.1231 | 4.2421 ± 0.1821 |

All 16 sorted CSV checks matched. The counters showed every record
took its intended path. The packing test compared 73,749 decoded
records byte for byte and verified eight refusals on both GPU models.
Memcheck, initcheck, synccheck and racecheck passed on each. There
were 56 end-to-end single-card checks and six per transport on the pair.

Mapping reduced the time reported for device decode on full frames.
It also moved boundary discovery, page access and packing into the
host path. The median peak RSS of the one-card full-frame process
rose from 331 to 8,420 MiB, including resident mapped pages. At this
size there was no end-to-end win. The tiled CLI keeps positioned reads.

## Short duplex transfers

The [Flywheel probe](../../packages/flywheel/README.md#short-transfers)
checked 1,890 blocks from six implementations, 15 payload sizes and
three directions. Every block checked destination values. All 12
counter pairs collected at 1.5 and 2 MiB recorded zero additional
NVLink data. The adaptive count keeps the 2 MiB threshold and the
same maximum slot size as the original three-slot implementation.

The micromojo probe rotated peer and staged transport on the same pair
with seven measured blocks. These are staged medians ± sample SD in
microseconds per operation. The gradient row exchanges one FP32 array
of 524,288 elements per replica. The graph rows include both replicas
and an optimizer step. Peer operation bypasses the staging schedule.

| Work | Six-chunk target | Adaptive | Four through 4 MiB |
|---|---:|---:|---:|
| 2 MiB gradient | 131.9 ± 0.4 | 110.1 ± 0.2 | 111.3 ± 0.2 |
| Graph 1024 × 512 | 262.0 ± 1.2 | 243.2 ± 0.9 | 242.3 ± 0.9 |
| Graph 1024 × 640 | 303.1 ± 0.9 | 298.9 ± 0.8 | 298.0 ± 0.7 |
| Eager 130 × 513 | 280.2 ± 2.2 | 256.4 ± 2.0 | 258.6 ± 2.1 |
| Graph 2048 × 1024 | 680.4 ± 0.6 | 679.2 ± 0.4 | 681.6 ± 0.7 |

All six peer and staged attempts at 129 × 513 rejected an odd batch
before timing. The 130-row run above is a separate equal-shard control.
The largest reported numerical difference on the successful runs was
1.55 × 10⁻⁶ after rounding up.

For packet processing, three otherwise identical experimental builds
ran full RustiFlow CSV to the null device on two GPUs with 64 workers,
60,000 keys per owner and positioned reads. Each sorted digest matched
the corresponding reference and all six staged checks showed three
slots and stationary link counters. Seven shuffled fresh processes per
case followed a warmup. With five copies of the ten-million-record
header file, 6 MiB tiles and 2 MiB windows, the six-chunk and adaptive
builds took 2.0856 ± 0.0740 and 2.0817 ± 0.1246 s. With three copies of
the full random-body file, 72 MiB tiles and 24 MiB windows, the times
were 2.2569 ± 0.0513 and 2.2144 ± 0.1164 s. Neither difference resolves
a packet speedup. Short gradient exchanges motivated the change.
