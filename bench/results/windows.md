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
