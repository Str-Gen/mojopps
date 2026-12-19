# Measuring offline extraction

Use the [traffic workload guide](traffic.md) for reproducible mixed-size
traffic, truncated captures, key skew and connection churn.

For one small capture, start with the CPU. The 5090 won the larger tests,
especially when the same context served multiple inputs. Payload size, key
count, output volume and physical I/O all affect the result.

See [practical ceilings](hardware.md) for native device, host and transfer
probes, peer validation and independent capture scaling.

[Independent requests](results/requests.md) measures four fresh processes,
a combined CLI export and four separate exports with a shared GPU backend.

For large captures, the [four-billion-packet comparison](results/expedition.md)
reports complete process and pipeline times for one and two H200s. The
[ownership measurements](results/ownership.md) compare independent files
with a shared capture. See [network scale](results/network-scale.md) for
captured bytes, original lengths, file sync and limits on extrapolation.

## Diagnosing the resident pipeline

Run the benchmark twice with identical inputs. Use the ordinary run for
throughput. Add `--profile` for serialized timings from the same kernels.

```sh
python bench/run.py build/outsize.pcap --backends gpu --require-gpu --json build/run.json
python bench/run.py build/outsize.pcap --backends gpu --require-gpu --profile --json build/profile.json
```

The `stages` object records wall seconds, including submission and fences.
`read` includes positioned lookahead. `prefetch` includes the pinned upload.
`index_setup` includes any remaining upload and the index buffers. `inspect`,
`copy_meta`, `verify` and `decode` cover speculative windows. The checked
reader uses `host_index` and `stage`, including packet-store growth.
`reserve` includes zeroing the grouping arrays. The grouping and ordering
kernels have separate timers. Tiled reductions include `core`, `sides`,
`ordered` and `close_runs` inside `reduce`. The first two time session
and direction passes. The third times the complete ordered update for
remaining groups. The last times the sweep over installed keys.
Other backends can also include the row counter readback in `reduce`.
`format` measures row projection. `write` includes the writer's work on
full row groups and `close` includes the last flush. `spill` includes
all host recovery. Unused stages report zero.

Fences serialize device work and remove overlap between result readback
and formatting. Never add these timers to the ordinary overlapping phase
totals. The pipeline timer also includes uninstrumented setup and teardown.
`device_init_s` is measured separately before opening the first input.
Single-device tiled jobs can also overlap `frame_s` and `decode_s`
with `group_s` for the preceding tile. Inspect `stream_overlaps` on
the timed command. The count proves that the tasks used separate
streams, but cannot tell how long both engines were busy.
Profiling disables that overlap. Build with `-D MOJOPPS_SERIAL_TILES`
to measure the serial control without profiling fences.

## Comparing builds and runtime policies

`sweep.py` rotates fresh processes, warms each variant once and writes each
sample immediately. Use a new JSONL output path on every run. Compare
variants of the same capture, feature set, output mode and file count.
Check exported values separately with the differential tests. The sweep
rejects changes to counts, host aggregation (unless `--allow-spill`) and
idle second devices in two-device tests. The initial line records the
exact options, executable sizes, SHA-256 digests and process affinity.
For streaming tables, `--allow-spill` admits [tagged oversized runs](results/long-runs.md)
only if the GPU still aggregates packets and every file commits.
Use `skew.py` for direct comparisons with a whole-file retry.

```sh
cat > build/variants.json <<'EOF'
{
  "single": {},
  "mirror": {"gpus": 2},
  "compact": {"gpus": 2, "gpu_routing": "compact"},
  "split": {"gpus": 2, "gpu_routing": "split", "io": "pread"}
}
EOF
python bench/sweep.py build/outsize.pcap build/variants.json \
  --window-mib 32 --threads 32 --jsonl build/scaling.jsonl
```

Set `exe` per entry to compare different binaries. Other per-entry keys
are `io`, `batch`, `threads`, `window_mib`, `gpu_partitions`,
`gpu_memory_mib`, `gpu_stripes`, `gpu_stream_keys`, `gpu_tile_mib`, `gpus`, `gpu_routing`, `gpu_decode` and `gpu_exchange`. Keep both
devices visible in single and dual trials when comparing startup costs.
With `--gpu-routing split`, both this sweep and `run.py --require-gpu`
require successful parallel input on every file. For `--gpu-decode auto`
or `device`, each GPU must decode some records. For `device` no records
may be decoded on the host. For `host`, both input ranges must be
nonempty and all records must use CPU decoding. Each GPU must still
aggregate packets. Record the transport separately. A mapped CPU
header gather and a raw window read can have different bandwidth costs.

For a bounded run on stable, memory-backed input:

```sh
python bench/run.py build/large.pcap --backends gpu --require-gpu \
  --gpu-memory-mib 6200 --gpu-stripes 2 --threads 16 --io mmap
```

Add `--gpu-decode device --io pread` in place of `--io mmap` to test
device compaction and optionally `--gpus 2 --gpu-exchange peer` for two
devices. The driver requires successful routing on every input when
stripes are requested. `--require-gpu` additionally rejects spill. Include counting
and repeated scans in elapsed time, use the unique record count for
throughput, and report `route_visits` for the extra work. Check cache
behavior separately before using this path on a storage device.

## Local results

Measured 2026-12-18 on a Ryzen 9 5950X with 16 host workers and an RTX 5090
on PCIe 4.0 ×16. Linux x86-64, Btrfs, driver 620.85.02, Mojo 1.3.0 and
MAX 26.8.0. The comparison used mojopps `419d154` and the bundled RustiFlow
1.1.0 release build with its default features. [Individual timings](samples.csv)
are in seconds.

Every value below is a median of five measurements after one warm-up per
backend. Each measurement starts a fresh process. The harness rotates the
order, reads the same file and serializes all 203 columns to the null device.
This measures warm input, parsing, flow updates and formatting. Writing a
durable output file incurs additional I/O. Wall time includes process and
device setup. Pipeline time begins after the context is created and ends
after closing the output. Each column has its own median.

| Workload | Packets | Rows | CPU wall (s) | GPU wall (s) | Rust wall (s) | CPU pipeline (s) | GPU pipeline (s) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| short | 4,194,304 | 32,768 | 0.1367 | 0.3439 | 0.1827 | 0.1162 | 0.0687 |
| mix | 4,194,304 | 32,768 | 0.1645 | 0.4040 | 0.2073 | 0.1428 | 0.1170 |
| p1440 | 4,194,304 | 32,768 | 0.2774 | 0.5291 | 0.5688 | 0.1597 | 0.1521 |
| many | 4,194,304 | 131,072 | 0.2776 | 0.4141 | 0.2728 | 0.2568 | 0.1268 |
| huge | 33,554,432 | 262,144 | 1.1344 | 0.7675 | 1.6958 | 1.0472 | 0.4296 |
| outsize | 117,440,512 | 262,144 | 3.2081 | 1.6519 | 5.8005 | 2.9347 | 1.2262 |
| huge-parquet | 33,554,432 | 262,144 | 1.1977 | 0.7977 | 1.7133 | 1.1032 | 0.4565 |
| outsize-none | 117,440,512 | 262,144 | 3.1326 | 1.4633 | — | 2.8511 | 1.0982 |
| short-six | 25,165,824 | 196,608 | 0.6775 | 0.6279 | — | 0.6501 | 0.3564 |

The default output is CSV. The last three rows measure Snappy Parquet,
counting exports without serialization, and six independent short captures
sharing one process. Rust has no equivalent extraction-only or multi-file
invocation in this harness.

- The 10,569,646,104-byte `outsize` input reached **71.10 Mpps** including
  startup, **95.77 Mpps** inside the GPU pipeline. Two key partitions shared
  one packet store. Device kernels indexed 117,254,098 records, decoded all
  packets and performed every flow update.
- In `p1440`, host workers gathered the headers and the GPU processed all
  flow updates. `--require-gpu` checks aggregation. Inspect `host_decoded`
  and `gpu_indexed` to see where each earlier stage ran.
- These generated flows are balanced and interleaved. Traffic with heavy
  keys, irregular timestamps or much higher flow churn can perform
  differently. When the packet store exceeds the device budget, the
  streaming path retains flow state on the host.

## Other hosts

Five-run medians in seconds for the same CSV workloads. Each row uses the
default physical core count. The SLICES machines ran CPU tests only.

| Host | Workers | short CPU | short Rust | huge CPU | huge Rust | outsize CPU | outsize Rust |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Threadripper PRO 9955WX, first | 16 | 0.1037 | 0.1271 | 0.6596 | 1.4997 | 1.8233 | 4.9538 |
| Threadripper PRO 9955WX, second | 16 | 0.1035 | 0.1269 | 0.6653 | 1.4401 | 1.8588 | 4.6901 |
| Core Ultra 7 255H | 16 | 0.1991 | 0.1603 | 1.7163 | 1.6162 | — | — |
| M2 Pro | 12 | 0.1152 | — | — | — | — | — |
| Orin, 6 cores | 6 | 0.4867 | — | — | — | — | — |
| Orin, 12 cores | 12 | 0.2377 | — | — | — | — | — |

The M2 Pro used shared mappings. For `short` with integer `basic` features
it took 0.0826 s on CPU and 0.1584 s on GPU. With the full profile, device
decode and host Float64 statistics took 0.3339 s. The two Orins also ran
device aggregation with the [optional test launcher](../tools/jetson).

## Reproduce

Run from the repository root. Generation uses Python's standard library.
The generator refuses to replace files. Each round visits every key,
alternates direction and advances TCP sequence numbers. Timestamps advance
by one microsecond per packet. IPv4 and IPv6, TCP and UDP are equally
represented. Checksums are zero. The six files take about 22 GB together.

```sh
pixi run --locked build
pixi run --locked reference
python bench/generate.py build/short.pcap --payload 16
python bench/generate.py build/mix.pcap
python bench/generate.py build/p1440.pcap --payload 1440
python bench/generate.py build/many.pcap --flows 131072 --rounds 32 --payload 16
python bench/generate.py build/huge.pcap --flows 262144 --rounds 128 --payload 16
python bench/generate.py build/outsize.pcap --flows 262144 --rounds 448 --payload 16

for name in short mix p1440 many huge outsize; do
    python bench/run.py "build/$name.pcap" --require-gpu --json "build/$name.json"
done
python bench/run.py build/huge.pcap --output parquet --require-gpu
python bench/run.py build/outsize.pcap --backends cpu gpu --output none --require-gpu
python bench/run.py build/short.pcap --backends cpu gpu --copies 6 --require-gpu
```

For a CPU-only host, build with `pixi run --locked build-cpu` and use
`python bench/run.py build/short.pcap --exe build/mojopps-cpu --backends cpu rust`.
The harness checks Mojo record, decoded packet and row counts. Use the
[differential suites](../README.md#verification-and-performance) to compare
field values with RustiFlow. The large synthetic CSV also had a byte-exact
match after sorting, including the header, on both SLICES CPUs and the local
CPU, GPU and Rust reference.

```sh
set -o pipefail
for backend in cpu gpu; do
    build/mojopps --backend "$backend" --stats build/outsize.pcap | LC_ALL=C sort | sha256sum
done
rf-offline-processing/target/release/rustiflow --threads 16 -f rustiflow --header \
    --output csv --export-path build/reference.csv pcap build/outsize.pcap
LC_ALL=C sort build/reference.csv | sha256sum
# 381011d3ee067353b62f6548de06fd597a9aa9e35abb71842dd902c37d85c364
```

[Flywheel](../packages/flywheel/README.md#reproduce-the-throughput-test)
has a separate full-byte read and checksum benchmark for measuring the
storage and transfer path.

## One capture on two devices

Use a fresh JSON path. Keep the same set of visible devices and thread
count on both runs. For a separate single-device startup measurement,
limit device visibility before launching the program.

```sh
for count in 1 2; do
    python bench/run.py build/outsize.pcap --backends gpu --gpus "$count" \
        --window-mib 32 --threads 32 --require-gpu --json "build/single-$count.json"
done
python tests/compare.py --backends gpu --gpus 2 --gpu-exchange peer
uv run --script tests/compare_parquet.py --backends gpu --gpus 2 --row-groups
```

With two GPUs `--require-gpu` checks that each device reduced a nonzero
number of packets and their sum matches the decoded count. It rejects a
correct result with one inactive device, even when all keys happen to
belong to one owner. JSON samples include per-child user and system time,
CPU utilization as a percentage of one logical CPU and peak RSS in bytes.

## Finding record boundaries

[Window measurements](results/restarts.md) compare classic pcap restart
searches on headers, truncated records and several payload patterns.
`bench/index.mojo` checks the decoded packets and scan positions against
the CPU. It measures a resident window. Use the CLI for input bandwidth.

## Measuring tiled updates

[Exact ranks and capture order](results/grouping.md) measures slot lookup,
rank reservation, scatter and bounded repair on the same inputs.
Run `pixi run --locked test-group` for both ranking paths.
[Finishing a tile](results/continuation.md) describes the shutdown copy.
Use `pixi run --locked test-close` for output capacity and clock checks.

[Constant direction offsets](results/directions.md) compares a predecoded
transaction with full CLI timings. The diagnostic `persistent.mojo`
measures repeated grouping and aggregation into a fresh table. It
requires one export per key. Append `csv`, `clean-csv`, `parquet` or
`clean-parquet` to [measure publication separately](results/export.md#publishing-an-unchanged-device-table).
Use separate CLI comparisons for content and throughput from the capture file.

## Aggregating resident packets

To isolate grouping and reduction, preload and decode a synthetic input once.
On a pair the probe stably partitions the input by key before timing.
The complete initial packet store must fit on device zero. With the
117,440,512-record workload above:

```sh
pixi run --locked mojo build -I src -I deps/pyroquet/src \
  -I deps/mojo-snappy/src -I packages/flywheel/src \
  bench/resident.mojo -o build/resident
build/resident build/outsize.pcap 117440512 262144 16 1 9 captured rustiflow none
build/resident build/outsize.pcap 117440512 262144 64 2 9 captured rustiflow csv
```

Arguments are capture path, expected records, expected rows, host workers,
device count, measured repetitions, length policy, feature set (`basic`
or `rustiflow`) and output (`none` or `csv`). Use valid captures only.
The probe checks decoding on device, exact counts, zero spill and work on
each selected GPU. Check content separately with the differential suites.
One warm-up precedes the printed trials. `--profile` adds diagnostic fences.

Every trial runs the production hash table, ordering, flow reducer, scan
and interval scratch allocation, synchronization and export count readback.
Counts-only mode avoids writing result rows. CSV includes device result
materialization, readback and formatting to an already open null sink.
Both exclude process and device startup, reading, decoding, the initial
distinct-key sketch, owner routing and file open/close. Report these as
resident aggregation rates. They do not measure capture ingestion.

### Persistent GPU state

See [the CSV and reducer experiment](results/export.md) for the numerical
checks and trade-offs behind digit emission and per-key state layout.
See the [matched 4.29 billion record runs](results/streaming.md) for
correctness checks, counter readings and scaling at fixed worker counts.

```sh
python bench/run.py capture.pcap --backends gpu --require-gpu --runs 5 \
    --gpu-memory-mib 6200 --gpu-stream-keys 1000000 --gpu-tile-mib 256 \
    --window-mib 16 --threads 16 --io pread
```

When a key limit is supplied both benchmark scripts require successful
streaming on every file, complete device decoding and complete aggregation.
A two-GPU run must also report both readers, both owners and the requested
exchange method. Record `stream_tiles`, `stream_peak_keys` and `stream_promoted`
along with the configured key bound. The tile argument sets a target per
reader. Compare against a stripe count that fits the same budget.

### Flushing small exports

Use a synthetic capture that exports one row per flow ID with every
record decoded. Choose an existing scratch directory on each filesystem
of interest. The [small-file comparison](results/network-scale.md#flushing-the-output-file-and-directory)
used the following settings on Linux.

```sh
build/traffic build/backbone.bin 10000000 8192 -1 interleaved sampled 42 32 >build/sinks.pcap
uv run --script bench/sinks.py build/sinks.pcap --packets 10000000 --rows 8192 \
    --threads 64 --window-mib 24 --gpu-tile-mib 384 --devices 1 2 \
    --length-source wire --gpu-memory-mib 120000 --scratch tmpfs /dev/shm \
    --scratch local build --pause 0.4 --runs 7 --jsonl build/sinks.jsonl
```

The two-device path requires peer access. Each GPU process must commit
a tiled table, decode all packets on device and aggregate without spill.
Before timing, the script builds separate CPU references. It checks every
saved file against the corresponding reference after the sync calls.
CSV comparison assumes single-line rows. Parquet uses the ordered
column digest. Every temporary file lives in a private directory and
the default limit is 32 MiB per file. The script refuses to overwrite
the JSONL log. A pause after each saved file lets unrelated background
writeback progress outside the timer.

Keep trial zero for diagnostics. Measure `total_s` from trial one on.
`wall` covers the child process. The additional `file_s` and
`directory_s` include reopening and closing those descriptors. The
null device supplies a control with both fields zero. These timings
include runtime startup and file publication. They measure sync requests
to completed files on the selected filesystems. Storage durability
depends on the underlying stack.

### Check and summarize results

```sh
python bench/report.py build/trials.jsonl --reference one --traffic build/generation.log
python bench/report.py build/profile.jsonl
pixi run --locked test-report
```

Supply a complete `sweep.py` file and optionally name a one-GPU reference.
Use a matched thread count when reporting scaling. `same_threads` flags
mismatches. For a fixed input, `efficiency` and `pipeline_efficiency` each
divide the two-device packet rate by twice the one-device rate on the
corresponding clock. `max_owner_share_pct` is the larger device's share of
GPU aggregation in the most imbalanced measured trial. Saved streaming
trials have to pass the same commit, decode and spill checks as live runs.
The optional traffic file is stderr from one `build/traffic`
invocation. Counts and byte lengths must match the measured input. Keep
the seed, model and input digest with it since size alone cannot identify
a capture. For repeated copies the byte totals scale with `--copies`.

Rates divide counts by median process or pipeline seconds, with sample
standard deviation reported for both durations. Logical file rate counts
each input once per requested copy, regardless of internal rereads.
Captured and original rates omit pcap record headers. Rows may include
multiple exports for one key. CPU time is a percentage of one logical CPU.
RSS and fallback counts show the maximum across measured samples.

Use [the network scale report](results/network-scale.md) for a worked
conversion from a native generator log and a verified sweep. To vary
assumed input bandwidth, monthly consumption and busy-hour usage, run

```sh
python bench/scale.py build/trials.jsonl build/generation.log --input-gb-s 1 5 10 20 \
  --monthly-gb 306 --peak-hour-gb 1.64 --mean-bytes 64 256 838.49 1500
```

For CSV or Parquet sweeps with exported rows, append `--sink-rows-s 100000 250000`
to model an external consumer. Each input and sink combination uses the
smallest of the measured processing rate, input limit and sink limit at
the observed row density. Omitting `--input-gb-s` models resident input.
These bounds assume perfect overlap and a consumer of the same schema.

For a separate `telemetry.py` run, the same command weights each GPM
observation by its interval. The memory estimate multiplies the observed
fraction of peak by twice the reported memory clock and bus width in bytes.
Check interval coverage and device clock conventions before comparing
this estimate to a measured kernel bandwidth. Unavailable counters stay
null. Device memory is the sampled total, including the reported baseline.
