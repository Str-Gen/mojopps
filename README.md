# mojopps

Turn offline pcap and pcapng captures into bidirectional network flows.
Choose from seven feature sets and write CSV or Snappy-compressed Parquet.
The CLI runs on the CPU by default. A supported GPU can speed up large captures.

## Install the Linux CPU package

On Linux x86-64 with glibc 2.34 or newer, download the
[0.1.0 CPU package](https://github.com/Str-Gen/mojopps/releases/download/v0.1.0/mojopps-0.1.0-h15fe421_0.conda)
and [SHA256SUMS](https://github.com/Str-Gen/mojopps/releases/download/v0.1.0/SHA256SUMS)
to the same directory. With [Pixi](https://pixi.sh/) installed, run

```sh
sha256sum -c SHA256SUMS
pixi global install --path ./mojopps-0.1.0-h15fe421_0.conda -c conda-forge -c https://conda.modular.com/max
mojopps --version
mojopps --help
mojopps capture.pcap > flows.csv
```

Pixi installs the matching Mojo and MAX runtime dependencies. Use `mojopps`
in place of `build/mojopps-cpu` in the examples below. For GPU support or
a build tuned to your processor, build from source.

## Build from source and try a sample capture

Install [Pixi](https://pixi.sh/) and Git on Linux x86-64, Linux AArch64 or
Apple silicon macOS. Pixi installs Mojo 1.3 and MAX 26.8 from the lockfile.
The build fetches the pinned Git submodules. You don't need Python or Rust
to extract flows.

```sh
git clone https://github.com/Str-Gen/mojopps.git
cd mojopps
pixi run --locked build-cpu

sample=rf-offline-processing/rustiflow/tests/data/nmap_tcp_syn_version_two_if.pcapng
build/mojopps-cpu -f basic --stats "$sample" > sample.csv
head -n 3 sample.csv
```

Look for `records 45 packets 45 rows 17` on stderr. The CSV contains a
header and 17 flows. Each row shows the endpoints, protocol, timestamps,
duration and reason the flow closed.

The locally built executable loads Mojo shared libraries from its Pixi
environment. If you move the checkout, recreate the environment and rebuild.

## Export your own captures

```sh
# Write the default 203-column RustiFlow CSV.
build/mojopps-cpu capture.pcap > flows.csv

# Export CIC features as typed Parquet.
build/mojopps-cpu -f cic -o parquet --export-path cic.parquet capture.pcap

# Count flows without writing them.
build/mojopps-cpu -o none --stats capture.pcap
build/mojopps-cpu --help
```

CSV goes to stdout with a header unless you pass `--no-header`. Diagnostics
go to stderr. **Both shell redirection and `--export-path` overwrite existing
files.** Always choose a destination separate from your inputs.

Pass `--` before filenames that start with a dash, for example
`mojopps -- -sample.pcap`. Use `-V` to check the version and `-h` to see
the options available in your build.

Keep captures unchanged while processing. Multiple inputs share one output
header. Each file closes its own flows, even if the next file starts with the
same five-tuple. Use a single input for sessions that span a continuous capture.

## When to use a GPU

Start with the CPU for small files. For large captures or several independent
files, build with a supported accelerator visible to the compiler and select
`--backend gpu`. Passing several files together pays for device setup once.

```sh
pixi run --locked build
build/mojopps --backend gpu --stats --export-path flows.csv a.pcap b.pcapng
```

On a Ryzen 9 5950X and RTX 5090, exporting 4.2 million short packets took
0.14 s on CPU and 0.34 s on GPU. At 33.6 million packets the same comparison
took 1.13 s on CPU and 0.77 s on GPU. These [measurements](bench/README.md#local-results)
include startup and formatting all 203 CSV columns with warm input and output
sent to the null device.

Check `reducer` in the statistics. A value of `gpu` means the GPU aggregated
the flows. `mixed` and `cpu` indicate host work. Compare elapsed time on your
own input, including startup and output. The [execution guide](docs/execution.md)
covers memory limits, [Flywheel](https://github.com/Str-Gen/flywheel) I/O,
two GPUs and the full statistics reference.

## Choose a feature set

Use `-f basic` for a compact flow list. Omit `-f` for the full RustiFlow
statistics. Every feature set supports CSV and Parquet. Add
`--drop-contaminant-features` to select the clean columns.

| Feature set | Full columns | Clean columns | GPU aggregation |
| --- | ---: | ---: | --- |
| `rustiflow` (default) | 203 | 194 | Requires Float64 |
| `basic` | 10 | 5 | Integer |
| `cidds` | 10 | 7 | Integer |
| `cic` | 100 | 96 | Requires Float64 |
| `nfstream` | 71 | 61 | Requires Float64 |
| `custom` | 7 | 6 | Integer ICMP counters |
| `unsw-nb15` | 47 | 39 | CPU application state and ordered lookahead |

The selected feature set determines the per-flow state on both backends.
`nfstream` keeps packet sizes, interarrival times and directional flag
counts. `custom` keeps just the ICMP counters alongside the common session.
Only `rustiflow`, `cic` and `unsw-nb15` retain TCP sequence intervals.

With `--backend gpu`, an accelerator without Float64 can still decode
packets for the detailed schemas. The CPU retains their 64-bit statistics.
UNSW-NB15 tracks HTTP and FTP content, and uses the next 99 completed
connections for contextual features. It requires sufficient timestamp order
to respect the export watermark. A violation is reported as an error.

Rows generally follow shard or device completion order. Compare rows by
value, allowing for floating-point rounding. UNSW-NB15 preserves its required
connection order. Parquet uses required fields, UTC microsecond timestamps
where specified by RustiFlow, Snappy compression and groups of up to 8,192
rows. Column workers gather typed values from the row buffers, compress
each complete column and join before the writer publishes pages in schema
order. See [measurements and checks](bench/results/export.md#gathering-parquet-columns).
The writer uses the pinned [Pyroquet](deps/pyroquet) flat writer and
[mojo-snappy](deps/mojo-snappy) codec.

## Capture and session semantics

- Classic captures support either byte order, microsecond and nanosecond
  timestamps, and modified headers. The pcapng reader handles section byte
  order, interface timestamp resolutions and offsets, enhanced packets and
  simple packets. Obsolete Packet Blocks are rejected.
- The decoder follows the reference's Ethernet, Linux cooked and single VLAN
  framing rules. It extracts IPv4 and IPv6 TCP, UDP and ICMP traffic. It
  skips unsupported protocols, noninitial fragments and incomplete transport
  headers. It does not reassemble IP datagrams.
- The reader warns on a truncated final record and finishes the valid
  prefix. A corrupt record raises an error. An output file can contain a
  valid prefix after an error, so check the exit status. With a healthy
  sink the writer finishes the Parquet footer for completed rows. A failed
  page write stops the writer immediately and can leave an unreadable file.
  If a capture error and an output close error both occur, the capture
  error remains primary and the close failure is reported as a warning.
- Expiration uses the capture clock. Defaults are 3,600 seconds active,
  120 seconds idle and 60 seconds between expiration scans. RustiFlow's
  timeout comparison is strict in whole seconds. Override with
  `--active-timeout`, `--idle-timeout` and `--expiration-check-interval`.
  Zero for the scan interval checks every eligible record.
- `--early-export S` emits cumulative snapshots before closure. Choose a
  positive interval shorter than the active timeout.

### Captures with truncated payloads

`--length-source captured` is the RustiFlow-compatible default. A shorter
capture can change payload counts, TCP sequence history and IPv6 lengths,
even when the flow key is visible.

Use `--length-source wire` for an explicit estimate from original frame
lengths and IP headers. The decoder still checks the captured link, IP,
extension and transport headers. It only infers missing byte counts if
the original frame was longer, the IP extent fits inside that length and
the network-layer size fits the packet representation. An inconsistent
length leaves the captured calculation in place. The original size never
authorizes a memory read. This interpretation assumes accurate lengths
and the same link framing as the full capture. It cannot repair lost
records, missing headers or incorrect length fields.

The estimate is available for Basic, CIDDS, CIC, RustiFlow, NFStream and
Custom, including their clean projections. UNSW-NB15 has separate rules
for declared lengths, complete payload inspection and connection ordering.
Its HTTP and FTP features need the relevant application bytes. The CLI
rejects wire estimation for that schema. See the [traffic guide](bench/traffic.md)
for full, fixed-snap and variable-header experiments.

## Verification and performance

[CI](.github/workflows/ci.yml) runs the Flywheel source and package tests
and the full CPU `check` task on Linux x86-64. The `mojopps-linux-64` artifact
contains the CPU Conda package, its SHA256 checksum and the source commit.
CI installs the package in a fresh Pixi home and checks the sample output
outside the checkout. Accelerator checks require separate hardware.

To reproduce the package build from a Linux x86-64 checkout, run
`pixi run --locked deps` followed by `pixi run --locked -e packaging conda-build`.
The package is written to `build/conda/linux-64/`.

```sh
pixi task list
pixi run --locked check
pixi run --locked check-gpu
# Cross an 8,192-row group boundary for every full and clean schema.
uv run --script tests/compare_parquet.py --backends cpu gpu --row-groups
# Exercise every Linux transport on a compatible filesystem.
python tests/compare_io.py --backends cpu gpu --io auto mmap uring pread direct
```

The CSV and Parquet checks build the [bundled reference](rf-offline-processing/README.md)
with Cargo and its pinned Rust toolchain. Run the checks with Rustup and
`uv` on PATH. The Python harness uses `uv` to run PyArrow, DuckDB and
fastparquet with pinned versions. The I/O checks
can run independently of Rust with `pixi run --locked test-io`. The two
tested Jetson boards needed an optional [MAX 26.8 device
discovery launcher](tools/jetson/README.md).

See the [contributor notes](AGENTS.md) for a code map and the invariants
that the differential suites exercise.

## License

mojopps is licensed under the [Apache License 2.0 with LLVM exceptions](LICENSE)
(`Apache-2.0 WITH LLVM-exception`). The [RustiFlow reference](rf-offline-processing/LICENSE)
and the Git submodules retain their own licenses.
