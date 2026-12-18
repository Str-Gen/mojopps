# Practical ceilings

Run from the root of `mojopps` with the locked Pixi environment. Start with
a quiet device. A run warms each operation once and prints its next five
measurements. These are native Mojo kernels and MAX transfers.

```sh
mkdir -p build
pixi run --locked mojo build bench/ceilings.mojo -o build/ceilings
pixi run --locked mojo build bench/duplex.mojo -o build/duplex
build/ceilings host 16
build/ceilings gpu 0
build/ceilings gpu 1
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

## Two devices

```sh
build/duplex peer 33554432 24
build/duplex ordered 33554432 24
build/duplex put 33554432 24
build/duplex put 1048579 1
build/duplex staged 33554432 24
build/duplex peer 1 1
```

The arguments are transfer policy, number of 32-bit words and copies per
trial. Columns give the policy, direction (1 forward, 2 reverse, 3 both),
repetition, aggregate bytes, elapsed seconds and aggregate GB/s. The
single-word case includes host submission and both stream fences.

The peer test requires bidirectional capability and successful enablement
in MAX. The source streams are drained before the first copy. The ordered
test uses MAX's implicit cross-stream ordering. The `put` test launches a
native kernel on each source to write aligned vectors to the peer's
memory. The odd size exercises the partial vector. The staged control uses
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
