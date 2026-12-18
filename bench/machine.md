# Reference machines and practical ceilings

Measurements on 18 December 2026. Reproduce with [the native probes](hardware.md).
Both executables used Mojo 1.3.0 (421b1046) and MAX 26.8.0 for Linux
x86-64. No clock or driver settings were changed.

## Environment

| Property | Local workstation | Cluster 201, one host |
|---|---|---|
| CPU | Ryzen 9 5950X, 16 cores and 32 threads | Two Xeon Platinum 8480C sockets, allocation of 32 physical cores and 64 threads |
| NUMA | One node | Five allocated cores on node 0, 27 on node 1, both SMT siblings |
| RAM | 62.68 GiB visible | 384 GiB cgroup limit including tmpfs |
| Accelerator | RTX 5090, compute capability 12.0 | Two H200, compute capability 9.0, NV18 between devices |
| Driver and power limit | 620.85.02, 600 W | 580.178.04, 700 W each |
| Memory | 32,607 MiB total, desktop services resident | 143,771 MiB total and 143,156 MiB initially free per device |
| Negotiated PCIe | Gen 4 ×16 | Gen 5 ×16 per GPU |
| Kernel | 7.3.6-17-omarchy | 6.8.0-79-generic, seccomp filter |
| Storage tested | RAM and encrypted local NVMe Btrfs | RAM under /dev/shm, limited writable container layer |

The allowed CPU list was `51-74,79,81-86,104,163-186,191,193-198,216`.
Affinity was uneven relative to the GPUs on different NUMA nodes. Host
allocation policy was first touch under the default policy. Explicit
memory binding and `io_uring_setup` failed with EPERM inside the job.
The locked memory soft limit was 8 MiB on both machines. MAX pinned
transfers worked, including at 512 MiB. CPU perf paranoia was 4 on the
server and 2 locally. Access to detailed GPU profiling counters was
restricted. Read-only device counters, driver link data and separate
instrumented runs supplied utilization evidence.

The job had no project or dataset mounts. The storage figures in the
packet study must be interpreted by input location. The 384 GiB tmpfs
was charged to the same memory limit as host allocations. No shared
storage was load-tested. Temp files used only generated traffic.

On the H200s the snapshot at rest showed 345 MHz SM and 3,201 MHz memory.
Samples with over 10% SM activity during the 4.29 billion record
three-stripe run showed 1,980 MHz SM and 3,201 MHz memory on both
devices. The corresponding 5090 samples for five copies of the original
117 million record workload spanned 1,267–2,977 MHz SM. There is desktop
activity on that machine. Other users of the server's memory controllers
and fabric were outside the container's visibility.

## Native GPU probes

Median ± sample standard deviation. Three launches with five measurements
each on the RTX and the pair. One launch with five measurements per
individual H200. Every launch includes a separate warm-up per operation.
The last column reports the overlap of host timing intervals in percent.
For latency, the pair column reports time per *pair* of operations.
Rates use decimal units and count useful bytes as defined in the probe.

| Operation | RTX 5090 | H200 0 | H200 1 | Two H200s | Overlap % |
|---|---:|---:|---:|---:|---:|
| read GB/s | 1663.90 ± 101.21 | 3997.50 ± 2.31 | 3995.58 ± 2.66 | 7709.83 ± 116.03 | 94.54 ± 2.91 |
| write GB/s | 1619.10 ± 86.45 | 4606.87 ± 1.63 | 4606.39 ± 8.14 | 8661.57 ± 225.13 | 89.06 ± 5.11 |
| transform GB/s | 1485.60 ± 74.98 | 4254.62 ± 4.29 | 4254.91 ± 3.10 | 8334.31 ± 104.95 | 96.61 ± 2.63 |
| copy GB/s | 1461.48 ± 73.27 | 4217.42 ± 3.31 | 4217.54 ± 3.61 | 8244.11 ± 116.22 | 96.94 ± 2.71 |
| gather GB/s | 131.66 ± 3.90 | 304.54 ± 0.05 | 304.54 ± 0.06 | 604.91 ± 2.35 | 98.94 ± 0.74 |
| gather Gop/s | 16.46 ± 0.49 | 38.07 ± 0.01 | 38.07 ± 0.01 | 75.61 ± 0.29 | 98.94 ± 0.74 |
| scatter GB/s | 37.95 ± 0.35 | 131.19 ± 0.01 | 131.17 ± 0.03 | 262.11 ± 0.46 | 99.92 ± 0.34 |
| scatter Gop/s | 4.74 ± 0.04 | 16.40 ± 0.00 | 16.40 ± 0.00 | 32.76 ± 0.06 | 99.92 ± 0.34 |
| atomic Gop/s | 184.58 ± 14.13 | 138.22 ± 0.11 | 136.65 ± 0.12 | 272.65 ± 4.02 | 98.69 ± 2.78 |
| warp Gop/s | 41.30 ± 4.44 | 36.10 ± 0.04 | 36.00 ± 0.03 | 71.78 ± 0.38 | 99.54 ± 1.02 |
| hot Gop/s | 68.46 ± 9.26 | 41.25 ± 0.07 | 41.09 ± 0.13 | 65.53 ± 9.79 | 68.25 ± 24.13 |
| launch µs | 1.96 ± 0.01 | 1.83 ± 0.06 | 2.09 ± 0.08 | 2.11 ± 0.53 | 90.04 ± 3.74 |
| sync µs | 0.18 ± 0.00 | 1.30 ± 0.01 | 1.37 ± 0.00 | 1.47 ± 0.07 | 94.55 ± 6.44 |
| h2d GB/s | 28.34 ± 0.03 | 55.85 ± 0.01 | 55.83 ± 0.01 | 111.08 ± 0.23 | 99.55 ± 0.50 |
| d2h GB/s | 28.62 ± 0.01 | 53.23 ± 0.01 | 52.73 ± 0.03 | 96.55 ± 0.52 | 91.14 ± 0.90 |
| duplex GB/s | 41.07 ± 0.34 | 99.55 ± 0.01 | 99.45 ± 0.09 | 157.69 ± 1.00 | 89.74 ± 0.80 |

The scatter permutation costs much more than a contiguous write.
It achieves about 3% of the H200 sequential write rate even though the
scatter accounting includes both the read and the write. The atomic
microbenchmarks use different working sets and contention. The short
single-address kernel in particular had inconsistent overlap. Avoid
projecting its aggregate result onto a longer, fully concurrent run.

## Host and interconnect

The SIMD host streaming probe counted one 512 MiB read and one 512 MiB
write. Five timed trials per configuration gave these GB/s.

| Workers | Ryzen 5950X | Xeon allocation |
|---:|---:|---:|
| 1 | 25.42 ± 0.14 | 12.30 ± 0.02 |
| 8 | 24.94 ± 0.49 | 55.06 ± 0.47 |
| 16 | 25.16 ± 0.36 | 71.76 ± 4.58 |
| 32 | 24.45 ± 0.21 | 79.62 ± 10.67 |
| 64 | — | 79.13 ± 12.22 |

An earlier 32-worker server pass gave 84.76 ± 8.69 GB/s. Placement and
variance make a single precise CPU limit misleading.

The two-device transfer probe used repeated 128 MiB buffers, 24 copies
per direction per trial, with five measured trials. Forward latency uses
a separate single-word copy including both fences.

| Transport | 0 → 1 GB/s | 1 → 0 GB/s | Simultaneous GB/s | Forward µs |
|---|---:|---:|---:|---:|
| Buffer copy after producer fences | 384.04 ± 0.29 | 383.55 ± 0.16 | 749.84 ± 0.98 | 11.27 ± 1.26 |
| Implicit stream dependencies | 376.35 ± 1.19 | 373.93 ± 1.35 | 377.04 ± 2.60 | 17.25 ± 1.30 |
| Two pinned host buffers | 27.50 ± 0.01 | 27.11 ± 0.02 | 50.66 ± 0.08 | 20.11 ± 1.49 |

Both devices reported peer read and write support. NVLink data counters
advanced by 36 GiB in each direction per GPU across the peer trials
including warm-up. Staging produced zero corresponding link traffic.
The [overlap experiment](hardware.md#ordering-and-overlap) checks whether
the application can execute independent work during those copies.

### Cost of the reusable transport

[Flywheel's DeviceLink](../packages/flywheel/README.md#moving-buffers-between-two-gpus)
at `dfb2d21` adds context and range checks, a producer fence and completion
on each call. The low-level peer control batches independent copies of a
fixed source and fences once at the end. The pinned control synchronizes
both phases of every copy. The following numbers use five timed blocks
after warm-up and include all validation inside the API. Destination
content checks run outside the timer. The two columns for small messages
are forward and simultaneous **time per call** over 1,024 repetitions,
so the batched peer timing is amortized submission cost.

| Policy | 4 B forward µs | 4 B both µs | 4 KiB both GB/s | 1 MiB + 12 B both GB/s | 128 MiB both GB/s |
|---|---:|---:|---:|---:|---:|
| `peer` | 7.55 ± 0.03 | 9.23 ± 0.01 | 0.888 ± 0.002 | 217.27 ± 3.07 | 751.04 ± 1.04 |
| `link-peer` | 12.90 ± 0.02 | 18.68 ± 0.02 | 0.430 ± 0.000 | 96.71 ± 0.23 | 737.09 ± 0.30 |
| `staged` | 15.16 ± 0.02 | 18.65 ± 0.11 | 0.413 ± 0.002 | 35.62 ± 0.30 | 51.53 ± 0.13 |
| `link-staged` | 18.52 ± 0.02 | 22.20 ± 0.14 | 0.355 ± 0.000 | 33.71 ± 0.27 | 49.74 ± 0.04 |

Each direction of the 128 MiB peer controls produced the expected 36 GiB
of NVLink traffic per GPU including warm-up. Neither staged control
moved bytes on those counters. The synchronized API retains 98% of
bulk bidirectional peer bandwidth. Pack small transfers if possible.
With 1, 4, 8, 16, 32, 64 and 128 MiB staging windows per direction,
the 128 MiB bidirectional control achieved 35.11, 48.34, 50.75, 49.74,
50.49, 50.65 and 50.96 GB/s. The default 16 MiB bounds a two-way link
at 32 MiB retained pinned memory.

```bash
for policy in peer link-peer staged link-staged
do
    build/duplex "$policy" 1 1024
    build/duplex "$policy" 1024 1024
    build/duplex "$policy" 262147 256
    nvidia-smi nvlink -gt d
    build/duplex "$policy" 33554432 24
    nvidia-smi nvlink -gt d
done
for window in 1 4 8 32 64 128
do
    build/duplex link-staged 33554432 24 "$window"
done
```

In mojopps the same link replaces private transfer code in both replay
and tiled execution. On the [100M mixed case](results/export.md#paired-h200-writer-control)
with two H200s, 24,576 MiB per device and the same 64 workers, nine
rotated trials per version followed a warm-up. Peer wall time was
1.735 ± 0.030 s before and 1.738 ± 0.037 s after. Forcing host staging
gave 2.949 ± 0.060 and 2.965 ± 0.092 s. Peer exchange alone took 15.9 ms
with the link, against 921 ms with staging. End-to-end differences
between implementations were smaller than run-to-run variability. The
shared implementation removes the second definition of buffer ownership,
blocking transfer and exception cleanup. The replay and tiled differential
suites passed under both policies, including typed Parquet with peer copies.
