# Changelog

## [0.1.0](https://github.com/Str-Gen/mojopps/releases/tag/v0.1.0) (2027-01-02)

First release of mojopps, a command-line tool for extracting bidirectional
flows from offline pcap and pcapng captures.

- Export CSV or Snappy-compressed Parquet with seven feature sets, including
  RustiFlow, CIC, NFStream and UNSW-NB15.
- Process several captures in one invocation. Each file closes its own flows.
- Run on the CPU by default. Source builds with accelerator support can use
  one or two GPUs. Check `--stats` to see where aggregation ran.
- Inspect a sample with `mojopps -f basic --stats capture.pcap`. Use
  `mojopps --help` for examples and options available in your build.

The Linux x86-64 CPU package requires glibc 2.34 or newer. Pixi installs
the matching Mojo 1.3.0 and MAX 26.8.0 dependencies. See the
[installation guide](README.md#install-the-linux-cpu-package) for details.
