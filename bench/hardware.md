# Practical ceilings

Run from the root of `mojopps` with the locked Pixi environment. Start with
a quiet device. A run warms each operation once and prints its next five
measurements. These are native Mojo kernels and MAX transfers.

```sh
mkdir -p build
pixi run --locked mojo build bench/ceilings.mojo -o build/ceilings
pixi run --locked mojo build -I packages/flywheel/src bench/duplex.mojo -o build/duplex
build/ceilings host 16
build/ceilings gpu 0
build/ceilings gpu 1
build/ceilings pair 0
```

The columns are operation, repetition, seconds per iteration, billions of
items per second and useful GB/s. Use the seconds column for launch and
idle synchronization latency, operations/s for atomics and GB/s for the
others. Do not equate useful bytes with memory-controller traffic.

- The host probe transforms two 512 MiB arrays with target-width SIMD.
- Device reads include a block checksum. The read and write tests each
  count one word per item. Copy, transform and the deterministic permuted
  gather and scatter count one word read and one written. The permutation
  is bijective, so scattered stores have no races.
- Atomic destinations are unique, shared by a warp or shared by all
  threads. The last case uses a smaller grid to bound runtime.
- Upload and download use separate registered allocations. Duplex runs
  both concurrently on distinct contexts of the same device, with distinct
  device allocations. It counts bytes in both directions. Each queue is
  drained before validating the result.
- Launch measures amortized submission and completion of small kernels.
  The synchronization test repeatedly fences a drained stream.

`pair 0` runs the same operation on devices 0 and 1 concurrently.
`loopback 0` exercises both workers on device 0 as a functional check.
Every worker owns independent buffers and two queues. In paired mode
the output starts with the mode name. The next five columns have the
usual meanings, with time from the first start to the last completion
and work summed across both devices. The final three columns are the two
individual durations per iteration and the fraction of the interval
where both workers were inside their timed sections. This is a measure
of host submission and waiting intervals. Use a device timeline for
actual kernel overlap.

See [the reference measurements](machine.md) for the machines, variability
and restrictions that applied to the December 2026 run.

## Two devices

```sh
build/duplex peer 33554432 24
build/duplex ordered 33554432 24
build/duplex put 33554432 24
build/duplex put 1048579 1
build/duplex staged 33554432 24
build/duplex peer 1 1
build/duplex link-peer 33554432 24
build/duplex link-staged 33554432 24 16
build/duplex link-serial 33554432 12 16 1 7
build/duplex link-overlap 33554432 12 16 1 7
# One GPU, two distinct contexts, 1 MiB per direction and a short tail
build/duplex link-staged 1048579 5 1 0
```

The arguments are transfer policy, number of 32-bit words and copies per
trial. Columns give the policy, direction (1 forward, 2 reverse, 3 both),
repetition, aggregate bytes, elapsed seconds and aggregate GB/s. The
single-word case includes host submission and both stream fences.

The `link-peer` and `link-staged` modes time Flywheel's synchronous
`DeviceLink` API, including buffer validation and completion on each call.
The optional arguments for the staged link are the pinned window in MiB
per direction, second GPU ordinal and timed trials after one warmup
(defaults 16, 1, 5). `link-serial` disables the additional upload streams.
`link-overlap` requires multiple staging slots and fails if the request
is too small or allocation falls back. `link-staged` accepts either strategy.
The benchmark checks the retained staging capacity. Use ordinal 0 and zero
timed trials for a single-GPU correctness check.

The peer test requires bidirectional capability. Both source streams
are drained before the first copy. The ordered test uses MAX's implicit
cross-stream ordering. Both use device buffer copies. Only `put` calls
`enable_peer_access` before allocation. Its kernels dereference remote
pointers to write aligned vectors to the other device's memory. The odd size exercises the partial vector. The staged control uses
two host buffers with producer and consumer fences. Every trial checks
the entire destination against an index-dependent pattern.

Verify the physical path independently. On an NVIDIA host with supported
counters, capture `nvidia-smi nvlink -gt d` before and after each policy.
Sum per-link changes on each device. Include the warm-up and both direction
tests. For the commands above each GPU sends and receives 36 GiB in peer
mode. Concurrent traffic can obscure this signal. The staged control should
leave the data counters unchanged. Allow for counter granularity and control
traffic. For peer stores, compare actual link data with the requested
payload. Small writes to separate sectors can amplify traffic even when
the destination contents are correct.

For independent captures use the following NVIDIA-specific **launcher**.
It selects distinct devices through process visibility. Each process runs
the same portable binary, with its own context and input file cursor.

```sh
python bench/independent.py build/outsize.pcap --threads 16 --window-mib 32 \
  --output csv --json build/independent.json
```

A paired run processes two copies of the input. Its throughput uses the
combined packet count divided by wall time until both processes exit.
Single-capture scaling uses `bench/run.py` and keeps total input fixed.

To keep both devices visible and compare the same capture under different
ownership policies, build the native worker. It opens the requested MAX
device and checks its ordinal. The example uses the 100M interleaved
headers in the [window study](results/windows.md).

```sh
pixi run --locked mojo build -I src -I deps/pyroquet/src -I deps/mojo-snappy/src \
  -I packages/flywheel/src bench/ordinal.mojo -o build/ordinal
python bench/independent.py build/headers.pcap --worker build/ordinal \
  --threads 32 --window-mib 24 --io pread --gpu-memory-mib 120000 \
  --gpu-stream-keys 1000000 --routed-keys 600000 --gpu-tile-mib 3072 \
  --length-source wire --exchange peer --runs 7 --json build/owners.json
python bench/report.py --independent build/owners.json
```

In this example each independent worker has 32 threads. The other
configurations use a total of 64. Every case measures the full output
path to the null device. Compare sorted CSV against a reference in a
separate run before measuring. A repeated path represents independent
files with identical bytes. Flows close at each file boundary.

| Compare | Work held fixed |
|---|---|
| `one` and `routed` | One file, 64 workers, one process |
| `sequential` and `pair` | Two files, 64 workers, one or two processes |
| `sequential` and `routed_twice` | Two files in one process, one or two owners |
| `single` and `pair` | One file and 32 workers **per device** |

Use packets from **all** processes divided by elapsed time. Two-device
efficiency is the resulting rate divided by twice the matching single-device
rate. The JSON preserves commands, executable hash, warmups, all rotated
samples and each child's peak RSS and CPU time. Child peaks can occur at
different times. The wall clock includes both launches and exits. With
the native worker, `span_s` runs from the first file-processing call to
the last return on a common monotonic clock. It includes offsets between
workers and printing counters. `overlap_s` measures intersecting call
intervals. Concurrent calls alone do not prove simultaneous kernel activity.
Use the [telemetry probe](telemetry.py) for that check.

The report rechecks the commands, warmups, trial counts, device counters
and timestamps before computing ratios. See [the ownership runs](results/ownership.md)
for the crossover between 100M headers and the larger capture.

### Checking the copy API

MAX 26.8 with driver 580.178.04 allowed device buffer copies between
two H200s without mapping remote allocation pools. In the 32 Miword
test the NVLink data counters advanced by exactly 36 GiB per direction
and device. Check each system individually. Capability and a successful
copy do not identify the physical route.

On the same host Compute Sanitizer 13.5.76 reported one CUDA API error
in `cuMemPoolSetAccess` per call to MAX's `enable_peer_access`. The
runtime tried to set access on a host pool. This even reproduced with
only two contexts and one enable call, before any allocations. The
experimental `put` kernel needs that enable step. Production exchange
uses the copy API. The following test covered both receivers, including
an uneven last batch, with zero reported errors or hazards.

```sh
build/traffic build/backbone.bin 131073 4096 96 interleaved sampled 42 8 >build/sanity.pcap
for tool in memcheck initcheck synccheck racecheck; do
  compute-sanitizer --tool "$tool" --error-exitcode 42 build/mojopps \
    --backend gpu --gpus 2 --gpu-routing split --gpu-exchange peer \
    --io pread --window-mib 1 --stats --length-source wire -f rustiflow \
    --output csv --export-path /dev/null build/sanity.pcap || exit 1
done
```

Repeat with `--gpu-exchange staged`. Verify `split_records`, both device
packet counts and exchange bytes. Racecheck covers shared-memory hazards
inside kernels. Check inter-stream and host ordering separately with the
differential suite.

## Inspecting a separate process

The production executable does not depend on NVML, Python or a profiler.
Collect telemetry on a separate repetition. On Linux the audit needs
glibc's loader and binutils.

```sh
uv run --script bench/telemetry.py --devices 0 1 --interval-ms 50 \
  --jsonl build/devices.jsonl -- build/mojopps --stats --backend gpu \
  --gpus 2 --gpu-routing split --threads 32 --io pread --window-mib 24 \
  --output csv --export-path /dev/null build/outsize.pcap
python bench/audit.py build/mojopps --backend gpu --gpus 2 \
  --gpu-routing split --stats --threads 32 --io pread --window-mib 24 \
  --output parquet --export-path /dev/null build/outsize.pcap
```

Use the **physical** NVML device numbers. The JSONL header records used
bytes before launch. The last line has the exit code and elapsed seconds.
All measurements are device wide. Sampled peaks can miss brief allocations
and include other users of the device. Keep the baseline visible.
Use the instantaneous samples for peak memory, power and clock range.
Weight interval metrics by `dt` and report coverage. A missing metric
means unavailable. The sampler leaves the device settings unchanged and
spaces GPM samples by at least 120 ms to avoid repeating stale counters.
Some devices cannot supply GPM.

[NVML GPM](https://docs.nvidia.com/deploy/nvml-api/latest/api/group__nvmlGpmEnums.html)
reports PCIe and NVLink rates in MiB/s. Convert to decimal GB/s using
`2**20 / 1e9`. Metric 10 estimates DRAM throughput as a percentage of
the theoretical maximum. Where the reported clock represents two
transfers per cycle, estimate GB/s from `dram_bandwidth_pct / 100 *
2 * mem_mhz * memory_bus_bits / 8000`. Use the separate
`controller_active_pct` only for time spent active. Compare these
samples with the validated bytes per elapsed second of a matching
microbenchmark.

The audit checks ELF dynamic dependencies and symbol names, runs the
supplied workload and lists library basenames observed at initialization.
It exits nonzero on a suspect dependency or a failed workload. Run it on
each distinct path. Check source and code generation separately for
static dependencies, stripped symbols and unexercised dispatch branches.

## Ordering and overlap

```sh
pixi run --locked mojo build bench/overlap.mojo -o build/overlap
for policy in fence events; do
    build/overlap "$policy" 1 1 5000 1
    build/overlap "$policy" 1 1048579 64 1
done
build/overlap work 1 8388608 96 64
```

The arguments are policy, second device, words, repetitions per trial
and mixing rounds. Use device 0 twice for a single-device correctness
check. Trial zero warms the streams. Each of seven measured trials checks
all destination words after timing. Allocation and validation are excluded.

The chain changes each word after every transfer, then sends it back.
It checks both directions of a producer-consumer dependency. The last
column is microseconds per hop including submission, ordering, transfer,
an increment kernel and amortized final synchronization. Policy 0 uses
a host fence and 1 uses `enqueue_wait_for` on the receiving context.

The work probe rotates four modes. Each device has separate queues for
compute and DMA. Columns give the probe, mode, trial, seconds and nominal
duplex bytes (only transferred in 0, 2 and 3). The mixing kernel performs
a dependent sequence of integer shifts, XORs and multiplications. Its
data are independent of the two immutable copy sources.

On two H200s on the same host with Mojo 1.3.0, MAX 26.8.0 and driver
580.178.04 the commands above gave the following medians and sample
standard deviations in milliseconds.

| Mode | Work | Median | SD |
|---|---|---:|---:|
| 0 | Simultaneous copies | 9.294 | 0.019 |
| 1 | Kernels on both devices | 11.129 | 0.006 |
| 2 | Finish both kernels' queues before copying | 20.432 | 0.058 |
| 3 | Submit both kinds of work without an intervening fence | 11.205 | 0.006 |

NVLink data counters advanced by exactly 72 GiB per direction per
device across the eight trials and three copy modes. The simultaneous
case took only 0.075 ms more than the slower isolated operation. This
is an upper bound on the opportunity to hide transfers behind independent
work. A dependent hop took 13.10 µs with a fence and 21.43 µs with a
queued wait for one word, or 29.37 and 35.05 µs for 1,048,579 words.
The best choice depends on when the consumer needs the data.

## Routing predecoded packets

[The ownership study](results/ownership.md#two-input-ranges-in-one-file)
isolates the handoff between two readers and two persistent flow owners.
Use two GPUs, a [synthetic Ethernet capture](traffic.md) large enough for
two 24 MiB windows and enough memory for an immutable device copy of each
range as well as the writable packet stores.

```sh
pixi run --locked test-routing
pixi run --locked test-clock
pixi run --locked mojo build -I src -I deps/pyroquet/src -I deps/mojo-snappy/src \
    -I packages/flywheel/src bench/routing.mojo -o build/routing
build/traffic build/backbone.bin 10000000 100000 -1 interleaved sampled 42 32 >build/ten.pcap
build/routing build/ten.pcap 10000000 peer 13 10
build/routing build/ten.pcap 10000000 staged 9 100
```

Arguments give the capture, exact record count, transfer policy, measured
rounds and interval between expiration checks in **microseconds**. Use
an input with both owners and nonzero traffic across the device boundary.
The probe accepts up to 2²⁸ records, rejects host decoding and requires
the selected exchange method. Trial zero warms each measurement. Exclude
that trial and the two `verified` lines when summarizing elapsed times.

Before timing, the probe replays the original decoded bytes into the two
packet stores and waits for both copies. Timing ends when both routing
streams have completed. `clock_s` and `route_s` are subintervals of
`seconds`. The latter subinterval includes rank calculation, projection,
packing and the completed exchange. `bytes` is the total useful packet
payload sent across the boundary. `footprint` describes the largest retained
packet allocation on an owner. Additional transient allocations, input
windows and persistent tables have separate lifetimes.

The first and last routings undergo independent, untimed host replay.
It checks both positions of every scan, the order and all 64 bytes of
each packet, each owner count and exchanged byte totals. A one-device
unit test flips each byte in turn and checks offset, length and stream
rejection. Use the full CLI to measure a complete capture.
