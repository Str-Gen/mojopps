# Independent captures in a warm process

Four 10-million-record jobs took **1.50 s** in one process on an H200,
including accelerator startup, independent CSV exports and teardown.
Starting a process for each job took 4.69 s. When a single output file
is sufficient, pass several inputs directly to the CLI. This took 1.48 s.

## What was shared

The [probe](../requests.mojo) parses common options once and constructs
one GPU backend. Each request gets a fresh capture reader, flow table,
TCP histories, scan thresholds, output writer, header and report. An
invalid capture can still emit its valid prefix. The probe records the
error, tries the next file and returns the first failure at the end.
The input paths must pass the CLI's up-front checks. These tests cover
parse errors in readable files. Recovery from a lost device is untested.

The CLI's multiple-input mode also closes every flow at each file
boundary. It shares an output and one final report across files. The
probe opens an output per request. It accepts the null device for timing
and a CSV pipe for checking. It rejects regular files, including redirected
standard output, because reopening them could erase earlier results.

## Four requests on cluster 201

The [generator](../traffic.md) made 100,000 interleaved bidirectional
keys in each capture. The order was headers, snap 96, headers, snap 96,
revisiting the same two files on tmpfs. The [machine](../machine.md)
ran the packet code at `454ddaa` with 64 workers, 24 MiB positioned
reads, 384 MiB tiles, 100,000 keys and a 120,000 MiB budget per GPU.
Both devices remained visible. The pair split one capture across both
owners and exchanged records over the peer link. Each series verified
40 million records, 400,000 rows, device decoding and aggregation, both
owners where requested, and no retry. Full RustiFlow CSV with original
length inference went to the null device.

Each policy had a warmup followed by seven rotated trials. Times are in
seconds. Total is median ± sample SD across trials. For fresh processes,
each trial sums four sequential wall clocks. Init sums the reported
backend construction times. Pipeline sums the CLI work timers, including
open and close. These columns have independent medians. Wall time also
includes process launch, argument checks, runtime setup and teardown.
RSS is the median of the maximum child peak in each trial.

| H200s | Output policy | Total s | Init s | Pipeline s | RSS MiB |
|---:|---|---:|---:|---:|---:|
| 1 | Fresh processes | 4.6892 ± .0767 | 3.158 | .584 | 310 |
| 1 | Combined CLI | 1.4806 ± .0532 | .747 | .452 | 349 |
| 1 | Independent requests | 1.4960 ± .0421 | .762 | .444 | 337 |
| 2 | Fresh processes | 5.1485 ± .0771 | 3.156 | .738 | 404 |
| 2 | Combined CLI | 1.6314 ± .0361 | .800 | .521 | 491 |
| 2 | Independent requests | 1.6845 ± .0888 | .769 | .556 | 491 |

In the independent run the first and second visits to the header input
took 146.7 and 83.0 ms on one card, measured around the complete per-file
call. The pair took 178.5 and 107.7 ms. The second card added overhead on
this small workload. Do not extrapolate these serial submission times to
concurrent clients, storage service time or a daemon under backpressure.

A separate content check combined one full CSV stream from each file,
including both headers, and sorted the lines in the C locale. The CPU,
the one- and two-card CLI processes and both warm configurations produced
SHA-256 `a1f353c7eb1c6fcddd21f5c13224fe4dbc2e5787fde6168e1d77ec7392cc2b3a`.
The two pcap SHA-256 values were
`32ecb4dea1f5f39c7cb4082b1a52fbd4baa93e6ed8016ed47588870c06a490ec`
and `382b15613f5bc8cbf7751b10550557e3565a85ef315e14236e0658d3588e5a29`
in request order.

## First touch

Starting the two contexts on separate workers did not improve startup
on this host. The [context probe](../context.mojo) synchronizes both
contexts, constructs a peer link, allocates four device buffers and two
host windows, then checks every byte of a duplex exchange of 4,097 bytes
per direction. Each process runs that sequence three times with new
objects. The pair stays visible in both modes.

| Mode | First construction ms | Second construction ms | First buffers ms | Process ms |
|---|---:|---:|---:|---:|
| Serial | 774.08 ± 31.61 | .0284 ± .0014 | 3.82 ± .88 | 1,082.84 ± 34.42 |
| Two workers | 788.93 ± 46.39 | .2410 ± .0329 | 4.07 ± .47 | 1,115.64 ± 63.65 |

Each cell is the median ± sample SD of 11 fresh processes after one
warmup per mode. The launch order alternated. The worker time includes
the join. Process time includes host runtime startup, the other probes
and teardown. The first serial link took .0103 ms and its first exchange
took .2401 ms including host initialization of the test bytes. These small
transfers check ownership and ordering. Use [the duplex test](../hardware.md)
for bandwidth. The CLI keeps serial construction.

On a peer-capable pair, measure process time around each invocation.
The first line gives the cold timings in seconds. The next two lines
show how much initialization persists after releasing both contexts.

```sh
pixi run --locked mojo build -I src -I packages/flywheel/src bench/context.mojo -o build/context
for i in $(seq 0 11); do
    modes="serial parallel"
    if [ $((i % 2)) -eq 1 ]; then modes="parallel serial"; fi
    for mode in $modes; do /usr/bin/time -f "%e s" build/context "$mode"; done
done
```

## Reproduce

Prepare the two files as described in the [traffic guide](../traffic.md).
Use an accelerator build and a new checkpoint file per invocation.

```sh
pixi run --locked build
pixi run --locked mojo build -I src -I deps/pyroquet/src -I deps/mojo-snappy/src \
  -I packages/flywheel/src bench/requests.mojo -o build/requests
python tests/compare_requests.py
python bench/bursts.py --threads 64 --window-mib 24 --gpu-tile-mib 384 \
  --gpu-memory-mib 120000 --gpu-stream-keys 100000 --runs 7 --copies 2 \
  --jsonl build/bursts-one.jsonl build/ten--1.pcap build/ten-96.pcap
```

Add `--gpus 2 --gpu-exchange peer` for the pair. Repeat the correctness
check with `--gpus 2 --gpu-exchange staged`. The test compares each CSV
separately with the CPU, checks empty files, valid prefixes and successful
requests after two distinct errors, and protects earlier output. The
[driver](../bursts.py) records executable identities, exact commands,
individual reports, warmups and per-process resource use. It requires a
successful tiled commit and rejects host aggregation.
