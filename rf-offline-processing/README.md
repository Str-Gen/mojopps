# RustiFlow reference

This is a source snapshot from RustiFlow commit
`072a3828ca2624d097959ce867c3a0af8c2f315a` (MIT, see LICENSE).
The offline entry point is `rustiflow/src/pcap.rs`. Common wire definitions,
packet features, the sharded table, feature families, exporters and fixtures
are included. The upstream binary shares a crate with realtime commands,
its workspace includes xtask, and the Linux release build script references
both eBPF crates. These build inputs are retained verbatim so the reference
can be compiled without patching it. No Rust code is linked into Mojo.

Run `cargo build --release --locked -p rustiflow` here to build the oracle.
The pinned Rust toolchain is 1.99.0. On Linux the upstream build script
also compiles the realtime programs if it finds `bpf-linker` on PATH. In
that case install `nightly-2026-10-01` with `rust-src` via Rustup, or
build in a shell without `bpf-linker`. Offline processing needs neither
eBPF objects nor elevated privileges.
