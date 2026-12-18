# mojopps

Offline, bidirectional flow extraction from pcap and pcapng in Mojo 1.3 and
MAX 26.8. Build on the target machine with Pixi. Rust and Python are only
needed for differential tests.

```sh
pixi run build
build/mojopps --stats --export-path flows.csv capture.pcap
build/mojopps --backend gpu -f cic --export-path cic.csv capture.pcapng
build/mojopps --help
pixi run test
pixi run test-gpu
```

The default is CPU execution and the 203-column RustiFlow CSV with a header
on stdout. An explicit export path overwrites that file. Keep the input
unchanged while it is mapped. Use `--output none --stats` to time extraction
without formatting. For CPU-only deployment use `pixi run build-cpu`.
See [the reference](rf-offline-processing/README.md) for snapshot details.

Supported CSV schemas are basic, cidds, cic, rustiflow, nfstream and custom,
including clean projections. Row order is shard-dependent. Floating point
statistics may vary in the last digits. UNSW-NB15 application tracking,
Parquet, realtime capture and the Rust configuration UI are outside this CLI.
