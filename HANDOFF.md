# Continue the Mojo datacenter expedition within the existing lease

> **Closed on 19 December 2026.** The original cluster 201 job ended early.
> GPULab recorded `FAILED` at 12:23:34 UTC. The instructions below describe
> the earlier pause. Do not replay the connection, submission or keepalive
> commands. A new reservation requires fresh authorization.
> See the [matched measurements](bench/results/expedition.md) and the
> private continuation report at `~/exp-h200/continue19/REPORT.md` for the
> recovered evidence, verification results and remaining gaps.

Use this file as the continuation prompt. Work as the engineer responsible for the
whole experiment. The goal is to find how much useful offline network analysis
portable native Mojo can deliver on two H200s, while keeping consumer hardware
fast. Push the libraries that make this possible just as hard. You may redesign
algorithms, compare competing prototypes and extract a small reusable library
when two actual consumers justify it. Preserve correctness, ownership, API
quality and maintainability throughout.

## First five minutes

**Resume the existing job. Do not submit a second reservation.** At the pause
on 19 December 2026 around 00:24 UTC the job was running on GPULab cluster 201,
with both H200s idle. It started on 18 December at 16:05:19 UTC. The running
command and requested maximum of 1,434 minutes give a nominal stop around
**19 December 15:59 UTC (16:59 Brussels)**. The scheduler may end it sooner.
The original 24-hour budget does not restart. Compute the remaining time from
the current UTC time and live scheduler state. Start final retrieval by **15:30
UTC** or earlier if the scheduler indicates less time. If the lease has ended,
use the local checkpoints, report that fact and obtain new authorization before
reserving any hardware. Never run old submission scripts to reconnect.

The user paused to use the local Ryzen and RTX machine. Keep substantial builds,
data generation, profiling and benchmarks on GPULab while it is available.
Use local lightweight editing, evidence checks and transfers. Resume heavy
desktop tests when the user has made it available again. Keep private local
files local. Nothing in the following preflight requests hardware.

```bash
export P="$HOME/postdoc/projects" E="$HOME/exp-h200" G="$HOME/gpulab/g"
export M="$P/mojo-packet-processing/mojopps" D="$P/mojods"
export J="$(cat "$E/id")" R="$E/r" H="$E/paused/remote"
date -u
cd "$HOME/gpulab"
cat README.md PROBES.md
./g jobs "$J"
./g ssh --help
./g sftp --help
./g interactive --help
```

If the job is running, use the already tested local SSH helper. `$R` runs
a quoted remote command. `$H` reads a Bash program on stdin, sets the
existing Pixi environment, checks the lease sentinel and enters `/work/fast`.
The normal GPULab SSH and SFTP commands are fallback options. Never print
access material, copy keys into the container or archive the whole local
experiment directory.

```bash
"$H" <<'REMOTE'
date -u
pwd
mojo --version
pixi --version
nvidia-smi --query-gpu=index,name,memory.used,memory.free,utilization.gpu --format=csv
nvidia-smi topo -m
nvidia-smi topo -p2p r
nvidia-smi topo -p2p w
nvidia-smi nvlink -gt d | head -n 8 || true
grep Cpus_allowed_list /proc/self/status
df -h /dev/shm /work
cat /sys/fs/cgroup/memory.current /sys/fs/cgroup/memory.max
stat -c '%s %n' /work/data/above.pcap
sha256sum build/fp8 /work/base/build/c844427 /work/base/build/backbone.bin
REMOTE
cd "$M"
for repo in "$M" "$P/rustiflow" "$D"/{balsa,pyre,io_uring,pyroquet,micromojo,kindling} "$E"/{io_uring,io-perf}; do
    printf '\n%s\n' "$repo"
    git -C "$repo" status --short --branch
    git -C "$repo" log -1 --oneline
done
git submodule status
git -C "$D/io_uring" worktree list
git -C "$D/io_uring" diff --binary | cmp "$E/io.diff" -
(cd "$D/io_uring" && sha256sum --quiet -c "$E/paused/io-existing-untracked.sha256")
tail -n 18 "$E/progress.md"
(cd "$E/results" && sha256sum --quiet -c "$E/paused/results.sha256")
```

`$E/progress.md` is a chronological lab notebook. Its last checkpoint supersedes
earlier queues and intermediate results. Old PIDs, waits, scratch paths, `mv`
and `rm` commands in `$E/commands` are historical. **Read and adapt those
scripts. Never replay them verbatim.** Use fresh names and preserve existing
logs. The original tmpfs on the desktop has been retired. No local benchmark
is waiting for you.

## Ground rules and evidence

Read applicable `AGENTS.md`, README files, tests, benchmark documentation,
manifests, locks, CI and relevant Git history before redesigning anything.
Begin with [mojopps](README.md), [engineering invariants](AGENTS.md),
[benchmark instructions](bench/README.md), [historical samples](bench/samples.csv),
[Flywheel](packages/flywheel/README.md), [hardware probes](bench/hardware.md),
[measured ceilings](bench/machine.md), [traffic](bench/traffic.md) and
[network scale](bench/results/network-scale.md). Review the seven other
reports in `bench/results`. Check each sibling project's own conventions.

Explicitly apply $mojo-migration-12-13, $mojo-parametrics-and-origins,
$mojo-syntax and $mojo-gpu-fundamentals. Read the supporting metaprogramming,
origins, lifetimes and idiomatic Mojo references. Apply $new-modular-project
if creating a genuinely independent library. Use Mojo 1.3.0 (421b1046) and
MAX 26.8.0 everywhere MAX is used. Treat the installed compiler and the local
Modular checkout at `$M/build/modular`, tag `max/v26.8.0` revision
`10bc34d0f7556a865a901890a862fc7d1e4fe06b`, as authoritative. Inspect
`Mojo/stdlib/std` and the MAX GPU host and driver sources. Confirm API
behavior with small programs.

* Leave **Moxie completely untouched**. Leave SLICES and shared drivers alone.
  Do not disrupt other workloads, modify profiling permissions or bypass
  scheduling or container restrictions. Use sudo only inside the authorized
  allocation when genuinely needed.
* Preserve user changes and local commits, especially `$D/io_uring`. Work
  on the clean `$E/io-perf` worktree for library changes. The other migration
  worktree `$E/io_uring` carries an intentionally uncommitted adapted copy
  of the user's work. Keep both. Never reset, clean or stage either user's
  copy. Use separate worktrees to preserve baselines and avoid changing pins.
* Production computation and accelerator communication stay native Mojo/MAX.
  No cuBLAS/Lt, cuDNN, NCCL, cuSPARSE, cuRAND, cuFile, CUDA C++ kernels,
  Triton, CuPy, PyTorch or other vendor compute libraries in release paths.
  Normal driver and Mojo/MAX runtime services are allowed. Respect existing
  host codec contracts. Isolate independent oracles. Inspect dynamic loads,
  imports and symbols using `bench/audit.py`, `readelf` and loader traces.
  Document blind spots including dead paths and stripped or static code.
* Keep portable general-purpose kernels. Derive SIMD widths, warp and block
  dimensions, alignment and shared storage from target properties. Use a
  bounded family of compile-time tiling, unrolling, layout, fusion, numeric
  and feature choices with runtime capability dispatch. Measure compilation,
  binary size, registers, occupancy and numerical behavior. Tensor cores are
  an optional measured specialization with a tested portable fallback.
* Use small traits for real contracts. Audit closure capture, optional
  patterns, interior origins, conditional refinement, pointer APIs, ABI and
  trivial destruction. Hold buffer owners until all asynchronous work ends.
  Join every worker and preserve the original error on failure. Rebuild
  precompiled dependencies and verify source and packaged consumers together.
  Retire obsolete version-only fixtures when appropriate. Keep behavioral,
  ownership, malformed-input and oracle regressions.
* Keep project changes in their own repositories. Ignore generated datasets,
  raw runs, environments, binaries and profiler dumps. Commit coherent,
  reviewed changes with compact evidence, support docs, recipes and tests.
  No pushes, PRs or releases. Keep project-specific code out of `~/gpulab`.

## Remote layout and reproducibility

Cluster 201 supplied 2 × H200 on one host, NV18, read/write peer capability,
143,771 MiB each, driver 580.178.04, PCIe 5 ×16 and two Xeon 8480C NUMA
nodes. The allocation has 64 logical CPUs on 32 cores with asymmetric
locality. Explicit NUMA binding and `io_uring_setup` returned EPERM.
The 8 MiB memlock limit still permitted tested MAX pinned buffers. CPU
perf paranoia was 4. NVML GPM and read-only NVLink counters worked.
The pair delivered about 111 GB/s simultaneous host uploads and 8.24 TB/s
in the device copy microbenchmark. Treat those as workload-specific
ceilings. Consult [machine details](bench/machine.md) before tuning.

The job uses the Pixi 0.85.0 AMD64 image and a bootstrapped environment.
`$E/setup` records installation of Rust 1.99.0 and uv 0.13.12. The local
GPULab reference container was independently updated and tested. Native
interactive request generation had schema and storage issues. The active
job was submitted with interactive access and no storage mounts. It runs
independently of the local SSH session.

* `/work/base` holds the environment, earlier experiments and immutable
  `build/c844427` control. `/work/fast/build/fp8` is the measured `454ddaa`
  packet executable. The sources are `/work/fast/fp8/src`. Its `deps` and
  `packages` links point to `/work/dir`. Avoid mixing older Flywheel sources
  from `/work/base` into current builds. Local `build/c844427` and `build/fp8`
  are separate Ryzen/RTX binaries.
* `$E/code.tgz` preserves the original control. `$E/paused/code.tgz` is a
  capture-free snapshot at `1c04346` with current benchmark code and pinned
  submodule sources, SHA-256 `bb2c804ae06aa331193ecab74721ddb0fd0d3a7f8f735603c2c4bb38063b0da0`.
  `$E/paused/snapshot` shows how to rebuild in a **new directory**.
  Pyroquet `1c8f12c` and mojo-snappy `a7751a5` remain pinned in mojopps.
  Keep separate comparison trees for newer sibling changes. Only the nine
  verified public RustiFlow test captures in `$E/public-files` were separately
  admitted. Never upload real local research, institutional or household data.
* Keep the writable container layer under its effective 10 GB quota regardless
  of `df`. `/work/data` points at `/dev/shm/data`. Private tmpfs was about
  342 GiB used at pause. The **same** 384 GiB cgroup allowance covers tmpfs
  plus working host allocations. Check both memory and disk before staging.
  The large `above.pcap` is 294,844,163,230 bytes. Keep it through the next
  scaling comparison. To free space later remove only identified, reproducible
  experiment inputs after checking active readers. Avoid multi-GB persistent
  captures. Prefer deterministic shards, replay and bounded staging.
* Shared storage can appear as `/project` interactively or `/project_ghent`
  and `/datasets_ghent` in batch jobs. These are shared by everyone. None is
  mounted here. Avoid load tests there, global cache eviction and unnecessary
  scans. Prefer RAM. Any authorized storage probe should be small, incremental,
  throttled and limited to owned scratch. Distinguish warm, eviction-hinted,
  verified cold, direct, RAM, local and shared I/O. Pinned staging still goes
  through host memory.
* `$E/get` copies `/work/results` back to `$E/results`. It does **not** copy
  code. The paused manifest verified 1,500 files. Store each new series in a
  new directory under `/work/results`. Copy source changes locally as you go.
  The older `$E/send` and `$E/build` target `/work/base`. Use an explicit new
  scratch tree instead. Never copy credential helpers with source.

### Ready-to-run checks

```bash
cd "$M"
python bench/report.py "$E/results/fast/above.jsonl" --reference fp8-1 \
    --traffic "$E/results/above-generation"
python bench/scale.py "$E/results/fast/above.jsonl" "$E/results/above-generation" \
    --variant fp8-2 --input-gb-s 1 5 10 20
python "$E/hotstats.py" "$E/results/lateclean/"*.jsonl
"$H" <<'REMOTE'
export TMPDIR=/work/data
exe=$PWD/build/fp8
python tests/compare_long.py --exe "$exe" --limits
for mode in peer staged; do
    python tests/compare_tiled.py --exe "$exe" --gpus 2 --gpu-exchange "$mode"
    python tests/compare_replay.py --exe "$exe" --gpus 2 --gpu-decode device --gpu-exchange "$mode"
done
REMOTE
```

To develop in a separate remote tree, use an unused name and an inspected
archive. This example includes production and benchmark sources. Keep the
existing public fixture set and reference executable for differential tests.

```bash
"$R" 'mkdir /work/resume-01 && tar xzf - -C /work/resume-01' <"$E/paused/code.tgz"
"$H" <<'REMOTE'
cd /work/resume-01
mkdir -p build
/usr/bin/time -f '%e sec %M KiB' mojo build -I deps/pyroquet/src \
    -I deps/mojo-snappy/src -I packages/flywheel/src src/main.mojo -o build/control
stat -c %s build/control
sha256sum build/control
REMOTE
```

## What to beat and what to do next

The original `c844427` fixture has 117,440,512 records, 262,144 bidirectional
flows and 90 bytes per pcap record. Use `python bench/generate.py FILE
--flows 262144 --rounds 448 --payload 16`. The previous published RTX result
was 71.1 Mpps. This session remeasured the original at 81.26 Mpps on the RTX,
37.49 on the Ryzen and 21.30 with the Rust reference. The optimized RTX
achieved 95.25 Mpps wall and 128.35 pipeline including CSV. GPULab's old
single-GPU processes were initialization-sensitive. Read `$E/local-base.json`,
`$E/local-none.json` and `$E/results/base-{0-csv,1-csv,rotated}.json`.
Match device visibility, worker counts, allocation and output policy before
attributing any gain.

The strongest result so far used `454ddaa` on **one capture**, 4,294,967,313
records, 2,097,152 keys, 294.84 GB of synthetic header pcap on tmpfs.
The full RustiFlow CSV went to the null device. All packets were decoded
and aggregated on the GPUs. Device framing covered 99.47%. The sorted CSV
digest was `a6073b5a9de25551996f0d6e42d21989fc02eb6b13ee630055d3d499e0b7a1d7`.

| Large headers | 1 H200 | 2 H200s |
|---|---:|---:|
| Median wall ± sample SD, s | 13.2470 ± 0.1198 | 8.2911 ± 0.1520 |
| Wall Mpps | 324.22 | 518.02 |
| Pipeline Mpps | 349.73 | 625.75 |
| Input and decode, s | 8.3955 | 4.2813 |
| Group, s | 3.2027 | 1.5361 |
| Header pcap GB/s | 22.26 | 35.56 |

Efficiency was 79.89% wall and 89.46% pipeline. Separate per-run telemetry
under `$E/results/fp8-handoff` found approximately 22% whole-process SM busy
and 7% DRAM activity per card on the pair. Peer counters increased by
137.55 GB sent for 137.44 GB of logical exchange and were flat for one card.
The remaining headroom is large. The 3.49 Tbps original-frame equivalent
is a model based on header capture. Full random bodies on three 10M copies
measured **94.76 Gbps** on the pair, with a faster single-card wall time.
[All denominators, limitations and source links](bench/results/network-scale.md)
are part of the baseline.

### 1. Finish the most promising unmerged algorithm

The next experiment is already built. `$E/lateclean/src` differs from `src`
in `long_runs.mojo`, `reduce.mojo` and `tiled.mojo`. Review with `diff -ru src
"$E/lateclean/src"`. Its companion `$E/lateclean/test_handoff.mojo` checks
positions, stable tag groups and malformed tags. The remote equivalents
are `/work/fast/lateclean` and `/work/fast/build/lateclean`. Sources were
hash-checked. Keep this isolated until validated. The local host-only test
passed. The local GPU compile was deliberately stopped to free the desktop.
No local device results for the final candidate are implied.

On the H200 host this build passed 22 one-device long-flow cases, 20 long
and 24 tiled comparisons **per** exchange mode (peer and staged), plus all
sorted CPU digest gates below. Seven measured rotations followed warmup.
These 100M-record, 100k-key, 512 MiB tile workloads deliberately permit
host spill. See `$E/results/lateclean` and `$E/commands/lateFinalH`.

| Family | Host packets | 1 H200 control → candidate Mpps | 2 H200 control → candidate Mpps |
|---|---:|---:|---:|
| Tail | 12.5M | 39.06 → 50.25 | 38.77 → 53.92 |
| Elephant | 50M | 22.48 → 22.19 | 21.43 → 22.35 |

Vary independent hot keys, skew, histories and tile size. Account for extra
host CPU and peak RSS. Recheck the common zero-spill path on `above.pcap`.
Challenge the design with a single huge flow that cannot benefit from
parallel independent owners. Investigate GPU interval merging, segmented
state updates and exact chunk summaries. Preserve TCP ordering and timeout
boundaries. On an available RTX adapt `$E/commands/lateFinalL` to a fresh
private `mktemp -d /dev/shm/mojopps.XXXXXXXX`, replacing the retired path
and old wait lines. Generate one large input at a time. Repeat bounded
tests, sanitizers, all projections and the large controls. Retain the
smallest justified change with an API and tests. A workload-specific
regression may warrant a bounded dispatch choice or rejection.

### 2. Attack the dominant input and startup costs

First separate process startup, context construction, staging allocation,
registration, input transfer, framing, scatter, exchange, aggregation,
materialization and publication. Use `--stats` for path proof. Collect
fenced `--profile` and telemetry separately. Test context initialization
serially versus concurrent first touch, then a reusable warm service across
independent captures with strict state reset. Test a tiny initial header
read instead of refilling a 24 MiB window at offset zero on every range.
Inspect `ingest.mojo`, `framing.mojo` and Flywheel lifetimes. Measure reusable
or lazy index scratch, staging and capacity hints from a previous verified
tile. Keep checked growth and a low-memory fallback.

Then compare device-resident indexing, parallel restart discovery, fused
decode/classification/owner routing, narrower packet metadata, SoA or hybrid
records, hierarchical prefix compaction, radix tiling and cooperative probing.
Measure cache, atomics, divergence and register pressure. Try stable segmented
scans, warp-cooperative processing of hot flows and bounded persistent queues
where profiles point. Reconsider materialization, host copy count and CSV or
Parquet serialization. Preserve the portable fallback. Earlier second-DMA
queues, larger live tiles and global-memory state references failed to win
consistently. Read [framing](bench/results/framing.md), [restart filtering](bench/results/restarts.md),
[direction specialization](bench/results/directions.md), [streaming](bench/results/streaming.md)
and [publication](bench/results/export.md) before repeating them.

For the big control use 64 host threads, `--io pread --window-mib 24
--gpu-memory-mib 120000 --gpu-tile-mib 12288 --length-source wire
-f rustiflow --output csv --header --stats`, with `--gpu-stream-keys 2097152`
for one GPU or `--gpus 2 --gpu-exchange peer --gpu-stream-keys 1100000` for
two. Time with `--export-path /dev/null` after independent output gates.
Use `$E/results/fast/plan.json`, `$E/commands/fpH2` and `$E/commands/fp8finish`
as references. Keep `build/fp8` immutable.

### 3. Test scale, realistic traffic and two-device execution

* Compare independent captures, deterministic parallel decode plus routing,
  host bidirectional-key partitioning, compact on-device exchange and persistent
  owner state across tiles. Vary strong scaling at fixed total work and weak
  scaling at fixed work per card. Report `T2 / (2 × T1)` separately for
  process and pipeline. Measure merge cost, both owner loads, skew, cross-device
  fences, independent kernels, simultaneous H2D, GPU transfers in both directions
  and overlap. Verify with NVLink counters before and after plus a staged
  negative control. A visible second GPU alone proves nothing about the path.
* Cross packet counts of 10M, 100M, 500M, 1B and several billion with
  independently varied flow counts. Test around signed and unsigned 32-bit
  boundaries, output offsets, workspace sums and byte multiplications. Exercise
  both fully resident and bounded paths. Move from 10M repeated full frames
  to one 100M or larger full capture after freeing enough private RAM.
  Use `/work/indexlab/build/traffic4 /work/base/build/backbone.bin 100000000
  1000000 0 interleaved sampled 42 32 random` with stdout directed to a fresh
  private file and generation stderr saved under results. The same generator
  with `4294967313 2097152 -1 interleaved sampled 42 32` recreates the
  large header input. Budget about 295 GB. Check the totals against
  `$E/results/above-generation`.
* Cover minimum frames, mixed sizes, long payloads, several snap lengths,
  IPv4/IPv6, TCP/UDP/ICMP, bursts, churn, short and long keys, skew, heavy
  tails, direction patterns, app traffic, long TCP histories and invalid
  prefixes. Use public aggregate CAIDA metadata or explicitly authorized
  public captures. Measure dropped records and changed or missing fields.
  `--length-source captured` is the compatibility default. `wire` is opt-in
  for six projections. Compare full and truncated outputs column by column
  with `tests/compare_visibility.py`. Document flags, extensions, options,
  original-length consistency and missing HTTP/FTP payload visibility.
* Grow the result table in `bench/results/network-scale.md` using matched
  controls for compute-only, end-to-end headers, full frames, full feature
  extraction, CSV, typed Parquet, durable storage and modeled live ingestion.
  Report Mpps, captured and original Gbps, rows and flows/s, peak memory,
  CPU usage, GPU activity and achieved bandwidth, spill and indexing rates.
  Update the [CAIDA](https://www.caida.org/catalog/datasets/100g_trace_stats/),
  [BIPT](https://www.bipt.be/file/cc73d96153bbd5448a56f19d925d05b1379c7f21/0e56f103b2eff289e54f35848a8653edcff91f88/mededeling-status-elektronische-communicatie-en-tv-markt-2025.pdf#page=32)
  and [OpenVault](https://openvault.com/wp-content/uploads/2025/05/OVBI_1Q25.pdf#page=10)
  assumptions if better comparable measurements are available. Show how
  packet size, household demand and flow distribution change each estimate.

### 4. Correctness gates for every design

Treat RustiFlow offline semantics as the oracle. Preserve all seven schemas,
full and clean projections, CSV precision, typed Parquet, pcap and pcapng,
complete bidirectional keys after hash lookup, per-key order, sequence wrap,
out-of-order segments, retransmissions, FIN/RST, active and idle timeouts,
early exports, scan clocks from skipped packets, UNSW global ordering,
lookahead, application fields and valid-prefix output after errors. Include
true collisions, malformed records, timestamps moving backwards, allocator
failure, forced CPU and low-memory paths. Never publish speculative rows
until the chain and owner capacities are verified.

Use the existing differential suite plus property, random, boundary and
lifetime tests. Sorted whole-CSV digests check row content. Test required
ordering separately. Prove what executed with `--stats` and
`bench/run.py --require-gpu`. Label mixed runs explicitly and inspect each
owner. Use compute-sanitizer memcheck, initcheck, synccheck and racecheck
where supported. Include repeated initialization, destruction, error and
cancellation. Check CPU-only and alternate target compilation where practical.

```bash
cd "$M"
pixi run --locked check
pixi run --locked check-gpu
pixi run --locked build-cpu
python tests/compare.py --exe build/mojopps-cpu --backends cpu
python tests/compare_lengths.py --exe build/mojopps-cpu --backends cpu
python tests/compare_multi.py --help
python tests/compare_long.py --exe build/mojopps --limits
python tests/compare_tiled.py --exe build/mojopps
python tests/compare_replay.py --exe build/mojopps
uv run --script tests/compare_parquet.py --exe build/mojopps --backends gpu --tiled --row-groups
```

Run these in the appropriate available environment. On a pair repeat
the GPU differential tests with two owners, peer and staged transport,
including explicit device replay. The committed packet revision passed
the local locked checks, CPU-only comparisons, 69 typed cases, 20 replay,
24 tiled and eight small sanitizer configurations. See `$E/fp8`,
`$E/results/fast` and `$E/commands/fpChecks`. Rerun after changing code.

## Upgrade every participating framework

Treat each project as a product. Keep the toolchain synchronized across
manifests, locks, scripts, docs, CI and package recipes. Review the existing
commits and verification evidence below before investing in new work. Test
real consumers together. Avoid adding GPU paths to CPU libraries without
an end-to-end benefit.

### Flywheel and io_uring

Flywheel lives at `$M/packages/flywheel`. `dfb2d21` introduced a typed
two-context `DeviceLink`, `aeb3d0b` integrated transport into mojopps and
`e002c7a` added registered `HostWindow` storage. Packet routing and micromojo
both consume the transport. Its verified duplex probe reached about 737 GB/s
peer and 50 GB/s staged. See the [package guide](packages/flywheel/README.md)
and [probes](bench/hardware.md). Test smaller messages, dependency events,
backpressure, slot reuse, concurrent readers, double/triple buffering,
NUMA-local first touch, async cleanup and failure injection. Compare mmap,
positioned reads, opportunity for shared mappings, queue depth, batching,
direct I/O alignment and registered pages. Determine whether a genuine
storage-to-device path exists using supported native interfaces. Prove its
data path or leave the question open.

`$D/io_uring` remains at `eb1c7d7` with the user's three local commits,
tracked edits and untracked tests intact. The `mojo-1.3` branch at `4d9d12e`
fixes iterator termination as well as migration. The clean `registered-windows`
branch at `cebea14` adds `WindowReader`, registered files and buffers, fallback,
borrow protection, real partial submissions, cancellation and benchmarking.
`pixi run --locked test` and `test-package` passed in the corresponding
environments. Review `$E/io-perf/bench/README.md`, `$E/io-final`, the UAPI
checks and cleanup tests. Expand short read, zero progress, failure, cancel
and lifetime coverage. Look for an optional Flywheel adapter with one ABI
definition. Test real io_uring on authorized local Linux when available.
The GPULab container can verify fallback only.

### Balsa and Pyre

Balsa `c29192a → b3aa16b → c030a59 → 1bd7aa5` has the migration,
origin-tracked packed Treelite views and bulk span copies. Review
`docs/benchmarks/packed-views.md`. Locked checks, docs, source and packaged
consumers, Treelite 4.6.1 and 4.8.1 interoperability, eight framework imports
and conda builds passed. Benchmark validation, loading, editing, writer
round trips, full numerical type coverage and memory. Test a direct Pyre
consumer of checked borrowed views with explicit storage lifetime and
compare with owned materialization.

Pyre `a2f29a6 → ccf0680 → 1de0c80` includes reproducible Balsa/NuMojo
preparation, Kindling generation, two-device row sharding, CPU FP64
interleaving and cached output slots. Read `tools/prepare_balsa.py`,
`docs/first-prediction.md` and `docs/gpu-benchmarking.md`. The pinned Balsa
base plus patch and NuMojo 0.12.0 build `mojo130_cc7517d_2` make builds
reproducible. Test newer Balsa in isolation before changing either pin.
Locked `check-all`, GPU and packaged workers and conda builds passed.
The 1,024-tree, 131,072-row case reached about 95.5% strong and 99.3%
weak efficiency. Review `$E/replicas.py` with `$E/results/replicas-h200`
and `replicas-h200-large`, `$E/pyFirstSummary.py` and `$E/genperf.py`.
Remote trees include `/work/pyre-pair`, `/work/pfirst` and `/work/integrated`.

Sweep balanced, irregular and deep ensembles across tree count, width,
precision, batch and features. Test layout, divergence, cooperative traversal,
CPU vectorization, queue depth and staged versus resident input. Separate
cold model preparation, warm inference and complete ingestion. Use independent
GTIL and framework references. Integrate with projected Parquet or Balsa
only with checked types, missing values and output order.

### Pyroquet

PR #1 at `1c8f12c` already migrated to Mojo 1.3. Preserve the existing
qualification and all recorded nonpasses. `830ce9c` added bounded parallel
numeric column materialization, `2a767dd` checked dictionary batches and
unrolled gathers, `bedd8e9` froze the locked loader and `73fb1c5` added
worker-aware validation, paired measurements and evidence tests. The original
ordinary and large release checks returned `qualified_with_recorded_nonpasses`.
The new code passed focused assertion-on/off, package, independent real-data
and profiling checks. **Repeat both full release qualifications on the new
revision** when local resources permit. Run `pixi run --locked check-release`
and `pixi run --locked check-release-large`. Keep older results.

Read `tests/large_files/README.md`, ignored `docs/private/h200-expedition.md`
and the existing qualification docs. Keep project investigation reports
private. Use `build/oracle-uv/bin/python`, PyArrow, DuckDB and fastparquet.
`$E/impala.py` independently found a definition-level discrepancy in
`customer.impala.parquet` even though all three readers agreed on the
decoded values. Keep its unresolved classification until the format
evidence justifies a change. Preserve nulls versus NaNs, signed zero,
floating bits, metadata, physical and logical types and timestamps.

The private `build/exp-h200` loader cohorts and `curve3`, `curve5`, `curve6`
results contain experiments on projection width, positioned reads and
header size. Exclude contaminated `curve4`. Test guarded short page probes,
parallel read/decode, Snappy, transposition, filtering, large row groups,
writer throughput, reusable output buffers and optional Flywheel staging.
Keep codec FFI isolated, validate malformed pages and measure total time
through the actual consumer before using an accelerator. All real
Parquet inputs stay local.

### micromojo and Kindling

micromojo `b6468aa → cfe75ce → 95bc8b5` migrated tensor, graph and kernel
ownership and added an optional two-replica FP32 gradient exchange via
Flywheel. Read `benchmarks/data_parallel.md`. The CPU, GPU and package
suites, H200 and RTX comparisons, independent CPU numerical oracle,
unequal minibatches, SGD, AdamW and replay tests established the control.
See `$E/check`, `$E/results/grad-perf.csv`, `$E/results/grad-tests.log`,
`$E/results/audit-grad.json`, `$E/mgrep.py` and `/work/pair-training`.
Compare complete step throughput, memory reuse, gradients, convergence and
repeated seeds. Analyze the existing `micro-{gpu,cpu}-*` logs before
new runs. Investigate matmul, reductions, fusion, normalization, attention,
layout transforms, forward/backward, optimizer steps, gradient bucketing
and overlap. Test larger data-parallel and model-parallel designs with
native reductions. Retain a numerically verified portable path.

Kindling `26c2d5f → e4ca762 → 929b9e2 → c9133a5` now supports deterministic
caller-owned ranges, joined CPU generation and optional MAX device fills.
Check `test`, `test-package`, `test-parallel`, `test-gpu` and `test-max-package`
in the locked environment. Review `$E/kgreport.py`, `$E/kg7-dev-*`,
`$E/results/kg-h*` and the Pyre `gen-integrated-*.details.json` checks.
Test bitwise agreement across offset, odd tail, worker count, seed, device
and shard boundaries. Benchmark direct device batches with real consumers.
Explore shared generation for Pyre, micromojo, Pyroquet and network tests
where it fits. Keep unrelated traffic semantics independent.

### RustiFlow and GPULab

`$P/rustiflow` is a read-only reference at `072a3828`. Preserve mojopps's
bundled revision and its fixtures. Match flags, input, features, timeouts,
thread counts and sinks. The large 1B constant-size run matched RustiFlow's
sorted output. Keep those comparisons distinct from header length inference.

`~/gpulab` has no Git root. The earlier reference files are backed up in
`$E/gpulab-original`. The new image definitions target Mojo 1.3 and MAX 26.8.
`g session-request` renders a validated request offline. The nine launcher
tests passed via `uv run --offline --locked python -m unittest test_launch`.
Improve general tooling only where useful. Do not start another job or
publish images. Preserve the local project-specific scripts separately.

## Working method and final delivery

Allocate remaining time according to evidence. A reasonable plan with
roughly 15 hours left is 1 hour for resumption and prototype checks, 4 for
input and single-capture scaling, 3 for device and storage work, 4 for
cross-project improvements and 2 for integrated regression and reporting.
Keep at least 30 minutes for retrieval and release. Shorten this plan to the
actual lease. Work independently on code and analysis while builds run.
Keep final measurements free of unrelated load.

For each change, measure the control, profile the dominant resource, state
one falsifiable hypothesis, prototype, verify results and remeasure. Use
warmups and at least five measured repetitions, preferably seven rotated
trials or more if noisy. Preserve excluded trials and reasons. Give medians
and sample SD, environment, dependencies, commands and input identities.
Check bounds against the measured machine ceilings. Separate compilation,
initialization, registration, storage, H2D, exchange, compute, D2H,
serialization, output writes and complete wall time. Account for overlap.
Record failures and rejected experiments as carefully as successes.

Deliver an executive summary, hardware ceilings, baseline and optimized
mojopps results, multi-GPU design and scaling, migration and verification
matrix for every project, network-scale table and sensitivities, optimization
history, remaining bottlenecks, reproducibility guide, scoped local commits
and cleanup status. Separate measurements, theoretical bounds, estimates
and hypotheses. Document any remaining gaps explicitly.

### Before ending the lease

1. Stop only your own workers and finish all writes. Save changed sources,
   manifests, commands, environment identities, benchmark logs and checksums
   locally. Verify that every wanted item outside `/work/results` is already
   safe. Run `"$E/get"`. Check the newest files independently, for example
   with the following commands in the same local shell as the preflight.

   ```bash
   manifest=$(mktemp "$E/lease-final.XXXXXXXX")
   "$R" 'cd /work/results && find . -type f -print0 | LC_ALL=C sort -z | xargs -0 sha256sum' >"$manifest"
   test -s "$manifest" && (cd "$E/results" && sha256sum --quiet -c "$manifest")
   ```

2. Remove only experiment-owned temporary data once verified. Never delete
   shared files or other users' data. Preserve reproducible local baselines,
   logs, source and the protected io_uring worktrees.
3. **Only at the end of the continuation**, confirm the job identifier and
   remove this job's private keepalive marker with `"$R" 'rm -f /tmp/running'`.
   Check `"$G" jobs "$J"` until terminal. If necessary consult `"$G" --help`
   for the supported cancellation command for that exact job. Report actual
   release status. If it already expired, verify scheduler state and state
   what survived. Do not claim successful cleanup without evidence.
