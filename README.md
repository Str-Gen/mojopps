# mojopps

Extract bidirectional flows from offline pcap and pcapng captures in Mojo 1.3
and MAX 26.8. The CPU and GPU backends share one packet decoder, TCP session
model and set of output projections. The executable runs without Python or
Rust. [Flywheel](https://github.com/Str-Gen/flywheel) provides the reusable file-to-accelerator
path. The [RustiFlow snapshot](rf-offline-processing/README.md) supplies a
reference executable for differential tests.

## Start here

Build with Pixi on Linux x86-64, Linux AArch64 or macOS on Apple silicon.
The locked build fetches the three Git submodules when missing. A GPU build
needs a supported accelerator visible to the compiler. To deploy without
an accelerator, run `pixi run --locked build-cpu` and use `build/mojopps-cpu`.

```sh
pixi run --locked build
build/mojopps --help

# Run the included example on the CPU.
build/mojopps -f basic --stats rf-offline-processing/rustiflow/tests/data/nmap_tcp_syn_version_two_if.pcapng

# Export the full 203-column RustiFlow schema.
build/mojopps --stats --export-path flows.csv capture.pcap
build/mojopps --backend gpu --stats -o parquet --export-path flows.parquet capture.pcap

# Reuse one device context and write one header for independent captures.
build/mojopps --backend gpu -f cic --export-path cic.csv a.pcap b.pcapng
```

The included example should report 45 records, 45 packets and 17 rows.
For typical small captures, CPU startup is faster. With larger captures or
several files per process the GPU can amortize initialization. See the
[timings and commands](bench/README.md) for measured crossover points.

The default is CPU execution and CSV with a header on stdout. An explicit
`--export-path` **overwrites** its destination. Use `--no-header` to omit the
CSV names. Use `-o parquet` for typed binary output, preferably with an
explicit path. Use `-o none --stats` to count exports without serializing them.
Diagnostics go to stderr. A literal `pcap` before the file list is optional.

Keep input files unchanged during processing. Each file closes its own flows,
even when the next file starts with the same five-tuple. Process a continuous
capture as one file if sessions must span its entire duration.

## Output

Select a feature set with `-f`. Each supports CSV, Parquet and RustiFlow's
`--drop-contaminant-features` projection.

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

## How work is assigned

`--stats` reports record, packet and output row counts. The following fields
explain the execution path. The file and flow counters sum over inputs,
while the batch and partition counts report maxima.

| Field | Meaning |
| --- | --- |
| `io`, `transfer` | File transport and host/device memory path for the last input |
| `gpu_indexed` | Records indexed through verified accelerator segment chains |
| `host_decoded`, `gpu0_decoded`, `gpu1_decoded` | Records inspected by each decoder, including rejected frames |
| `split_records`, `clocks_s` | Records from successful parallel reads and time to reconcile their scan events |
| `gpu_packets` | Decoded packets whose flow updates ran on the GPU |
| `reducer` | Where flow aggregation ran, reported as `cpu`, `gpu` or `mixed` |
| `gpu0_packets`, `gpu1_packets`, `host_packets` | Packets reduced by each device and the host |
| `gpu_compacted` | Input records split into two stable owner sequences |
| `peer_bytes`, `staged_exchange_bytes` | Logical payload by inter-device transport |
| `stream_staging_bytes`, `stream_staging_slots` | Maximum retained host payload and slot count per active direction for a tiled link. Bytes include both directions. Peer transfers use zero. |
| `stream_split_runs`, `stream_ordered_runs` | GPU key ranges completed by the direction passes, or requiring an ordered update for at least one packet. Each range counts once per tile. |
| `stream_partial_runs` | Subset of ordered ranges with a nonempty prefix processed by the direction passes. |
| `stream_overlaps` | Number of tiles reduced alongside the following read on a separate stream. Only completed files count. |
| `exchange_s`, `group_s`, `publish_s` | Wall time in exchange, grouping through count retrieval, and reduction through publication |
| `gpu_partitions` | Disjoint key passes over the device packet buffer, zero with the CPU flow table |
| `lanes`, `workers`, `max_batch` | Compiled UInt32 SIMD width, host worker count and largest actual batch |
| `seconds`, `Mpps` | Time from opening the input to closing the output, and millions of decoded packets per second |
| `frame_s`, `decode_s` | Host framing and decode stages, including transfers and device indexing in the latter |

Use [fenced profiling](bench/README.md#diagnosing-the-resident-pipeline)
with `--profile` to investigate individual resident stages. This changes
overlap and implies `--stats`.

**CPU.** The compiler specializes the `Decoder`, `Metrics` and `Ranges`
traits. SIMD operations compare addresses, mix the two endpoints and update
feature vectors. The compiler's vector width determines decode tiles and
prefetch distance. Entry size controls the number of shards. Workers claim
independent shards as they finish. Each shard receives packets in capture
order. `--threads N` defaults to the physical core count, capped at 256.
The CPU grows batches when the active flow table grows. `--batch N` fixes
the record limit and disables this adaptation.

**GPU.** Dense little-endian microsecond pcap windows can be indexed on the
accelerator. A [warp searches each segment](bench/results/restarts.md#combining-search-and-inspection)
for the earliest plausible header. Its leader follows the record lengths.
A second kernel can repair an isolated bad guess by restarting
at the preceding segment's end. It reads the original guesses from a separate
buffer, so corrections never propagate unchecked. Every segment must join
its predecessor exactly. Workgroups validate links and compute local ranks.
A [second scan](bench/results/framing.md) verifies capacity and supplies
global ranks before any packet write. The host replays timestamps only
for ranges that can trigger a scan. Ambiguous boundaries use the checked
host reader. When payload
bytes dominate, host workers can gather just the 64-byte packet metadata.
Device kernels group by the full bidirectional key, restore capture order
within each group and run one state machine per group. Grouping and decoding
use the target's warp width. Host formatting overlaps return transfers.

The resident planner sizes its packet store, hash arrays, scan events, TCP
history and output waves from free device memory and compiled type sizes.
It budgets the old and new stores together only while growing. A single
resident pass can address up to 2³⁰ records, keeping the one-based hash
slots and their sentinels distinct in a 32-bit index. With `--stats`,
`resident_budget` shows the initial byte and record limits. The
`resident_records` line reports the actual count, allocated packet bytes,
remaining free memory, hash capacity hint and number of passes before
reduction. Large captures use a fixed-size sketch of bidirectional hashes
to size the table. The hint can differ from the actual number of keys.
Allocation bounds still assume every record may need its own group and
TCP history entry. Only full endpoint comparisons determine membership.
Use `--gpu-memory-mib N` to lower the resident flow budget. This excludes
device context, driver caches and I/O buffers. `--gpu-partitions N` sets a
minimum of 1 to 128 passes, in powers of two. Passes reuse one packet store.
Keys with more than 4,096 packets or excessive hash collisions stay together
on host workers, with all capture-wide expiration events preserved. When the
packet store cannot fit, processing switches to windowed GPU decode and a
streaming CPU table. CPU memory usage still depends on the active flows.

**Bounded GPU aggregation.** For a stable, seekable file that exceeds
the packet store, try `--backend gpu --gpu-stripes N` (1 to 128). Each of
one or two GPUs takes up to N complete hash ranges, one at a time. A
counting pass finds the largest range before any output is published.
Further nonempty rounds reread the file. A stripe retains capture order
and sees all expiration scans. `--gpu-partitions` can still split the
grouping work *within* a stripe. The two options control different
allocations.

- With `--gpu-decode auto` or `host`, the CPU counts and distributes the
  packets. Auto I/O selects mmap. Both devices receive only their own
  packets from the host. Every nonempty round follows the count.
- With `--gpu-decode device`, the first GPU decodes and selects records.
  Stable block ranks give each retained packet its position. The host
  computes block offsets and projects scan events. A second GPU receives
  only its compacted packets via the selected `--gpu-exchange` path.
  Both GPUs reduce their own keys. Prefer a windowed input such as pread
  for parallel device framing. During counting, this path tries to
  retain the first pair of stripes, sized from the initial record width
  and bounded by the device budget. A poor estimate or too little
  remaining workspace discards that pair. The exact counts then size
  an ordinary replay, with no partial outputs. Transfer counters include
  packets sent during any discarded attempt on a successfully routed file.

The record count and pass totals use native 64-bit integers. Within a stripe
each device can hold at most 2³¹ − 1 packets, subject to the budget. The
planner can split a large hash table into extra grouping passes without
rereading that stripe. At most 2³² − 1 scan events fit on the device.

This trades repeated reads for a smaller device working set. Prefer
memory-backed or local inputs. The host needs batch storage, the scan
history and space for spilled flows. The largest stripe, scratch buffers
and all scans must fit. When preflight fails, the ordinary windowed
reader handles the file from the beginning with a streaming CPU table.
Heavy keys and collision spill follow the usual rules. Stripes do not
support UNSW or compact/split routing. Explicit peer or staged exchange
requires two GPUs and device decoding.

In `--stats`, check `routed_files` against `files`. `gpu_stripes` gives the
configured count for successful files (zero if none). `route_visits` includes
the counting pass and all rereads of those files. `records` and the decode
counters count each input record once. `gpu_indexed` describes device framing
during the counting pass. Check `gpu_packets` and `host_packets` separately
to see where aggregation happened.

**Single-pass GPU state.** For large classic little-endian microsecond
pcaps with a known upper bound on distinct flows, try the following.

```sh
build/mojopps --backend gpu --gpu-stream-keys 1000000 --gpu-tile-mib 256 \
  --window-mib 16 --gpu-memory-mib 6200 --stats --output csv \
  --export-path flows.csv capture.pcap
```

This opt-in path keeps one state per complete bidirectional key on its
owning device. Each input tile reuses the table and discards its temporary
packet store. A capture clock update reaches even a flow absent from that
tile. Add `--gpus 2` to read two adjacent ranges concurrently and route
them in capture order. The per-reader tile target must be a multiple of
the window size. Omit it to derive a target from the remaining budget.
Automatic I/O uses positioned reads. Use a positive scan interval and at
least one host worker per device. This path selects device decoding and
split routing on a pair. It cannot combine with mmap, stripes, extra hash
partitions or UNSW.

Size the table for the maximum number of *distinct keys per device per
file*, including closed flows. Leave room for ownership skew. CSV and
Parquet reserve two output slots per key in a shared per-device arena.
Count-only execution accumulates tile totals without reserving any rows.
With `--stats`, `stream_fixed` gives the permanent device bytes per owner
and `tile_limit` bounds records per reader. Check that `stream_files`
equals `files`. The counters include completed tiles, peak keys on one
owner and promotions to full TCP history storage.

Each reader can reuse its framing scratch between tiles of one capture.
The previous valid record count guides the next allocation. It never
determines a boundary or limits how many packets the reader accepts.
[Small-tile measurements](bench/results/streaming.md#resuming-a-reader)
include changing record density, full frames and header-only captures.

On one GPU with at least two workers, the next tile can be read and
decoded while a second stream groups and reduces the previous tile.
The caller queues grouping before starting the reader and reducer.
The reader gets half the workers, rounded down. The rest can handle
long runs on the host. A tight budget, an unavailable second stream or
`--profile` keeps the stages serial. The reader can reuse its scratch
after the previous read has completed. Each packet buffer stays live
until its own reduction finishes. Check [overlap measurements](bench/results/streaming.md#overlapping-tiles)
for the memory and timing tradeoff.

For a two-device input the second range starts at a speculative record
boundary. If the preceding reader disagrees, the new reader discards
that range and rereads it from the exact position. Check `stream_repairs`
for such retries and `discarded_records` for their discarded decoded
prefixes. Normal record counters count each record once.

The second reader recovers its clock once it has the first reader's
final deadline. Each GPU block finds the latest timestamp in a group
of records, four per thread. That lets the reader skip whole groups.
If two groups cross a deadline within 32,768 records of each other and
there is spare memory, the reader gathers up to 1 MiB of timestamps at
a time. It checks every candidate group in input order. See the
[clock measurements](bench/results/ownership.md#recovering-the-second-readers-clock).

For detailed features one lane updates the shared session, TCP histories
and combined statistics in capture order. It records a direction bit for
each packet it accepts. Two other lanes then update their own directions
in the same order. A possible close or timeout sends the remaining
packets to a single lane, starting with the uncertain packet. The check
includes the final scan even if a skipped record triggered it. Early
export keeps the entire run ordered. See [the tiled results](bench/results/continuation.md#interrupting-a-direction-pass).

When a key has over 4,096 packets in a tile, its owner lends just that
run and its saved TCP state to the CPU. The CPU preserves capture order
within each feature and returns the state before the next expiration
scan. Independent keys can use separate workers. For a single hot key,
the two directions can run alongside session and combined feature updates
when no packet or scan can end the session or trigger an export.
The same key can resume on the GPU in the next tile. In `--stats`,
`stream_host_runs` counts these handoffs across all tiles, and
`host_packets` counts the packets processed by the CPU. With `--profile`,
`spill_s` is part of `group_s`. See [skew measurements](bench/results/long-runs.md).

The transaction publishes rows only after the final tile. A malformed
range, insufficient capacity, excessive collision chain or more than
253 oversized keys per owner in one tile can cause a retry using the
ordinary streaming CPU table. A `stream_rejected` line reports the reason and the
number of completed tiles. State codes 1, 2 and 3 indicate the key table,
TCP history pool and output arena respectively. Increase the key limit
for the first two, or use stripes for captures with frequent exports.
An output error after publication begins propagates directly.

**Two devices.** Use `--backend gpu --gpus 2` to distribute a resident
capture. Each bidirectional key
belongs to one hash pass and one device. Grouping and reduction run concurrently.
Each device owns one result arena. The host drains them in turn into a
single writer and retries an overflowing wave before committing it. The default is one GPU.

- `--gpu-routing mirror` (default) copies all initialized records to
  the second device. Both use the same ordinals and scan events.
- `--gpu-routing compact` uses hierarchical prefix sums to pack records
  in capture order. It sends only records owned by the second device.
  Both owners see every expiration scan, including scans after their
  last packet. With one nonempty partition or insufficient scratch it
  uses the mirror path. Check `gpu_compacted` and the transfer counters.
  Compaction reduces transfer bytes but adds passes over the packet store.
- `--gpu-routing split` lets both devices read and decode concurrently.
  It requires a segmentable classic pcap of at least two windows, a
  positive scan interval, a windowed transport and at least two workers.
  It divides the reader threads between two ranges. The first must end
  exactly at the proposed restart. The second reconstructs expiration
  events from the first range’s final clock, including rejected frames
  and nonmonotone timestamps. The devices exchange the remote part of
  each range and join them in file order. Under balanced ownership they
  compact their own records to opposite ends of the original input
  allocations and use the space left for incoming records. Under skew
  they can allocate separate destinations. Look for `reuse` in the
  `split_owners` line. The budget counts the full retained allocations.
  If a boundary, input or memory
  check fails, the ordinary reader retries before any row is published.
  Check `split_records` to distinguish a retry. Here `decode_s` includes
  framing on both readers measured together. Individual profiling
  counters may overlap across readers.

`--gpu-exchange auto` checks bidirectional peer capability, then uses
device buffer copies or bounded host staging. Use `peer` to require
both directions or `staged` to exercise the fallback. The byte counts
describe the selected API. [Measure link traffic](bench/hardware.md#two-devices)
to confirm the physical data path. Two devices must be visible. Streaming and UNSW retain
their ordinary host reduction semantics. Use `--stats` to see the actual
work split. Ordering kernels can overlap other work, so the timings are
host phases, not accumulated kernel durations.

**Decoder.** On the resident path, `--gpu-decode auto` can gather
headers on the CPU when payloads dominate a batch. Choose `host` to
send decoded metadata or `device` to send raw windows for GPU decoding.
Both allow GPU aggregation. Inspect `host_decoded`, `gpu0_decoded`,
`gpu1_decoded` and `range1_records` to distinguish decoder placement
from range assignment. These choices do not force a file to fit the
resident workspace or change which schemas use it.

**I/O.** `--io auto` uses memory mapping on CPU and on unified devices. On
discrete GPUs it tries Linux io_uring and falls back to positioned reads.
If the first batch has at least 1,024 records averaging over 320 bytes,
the resident path with multiple host workers can switch to a mapping and
transfer only packet metadata. Each later batch can still use device decode.
Explicit I/O choices always keep the selected transport.
`--window-mib N` controls the staged window size, default 8 MiB.
Large positioned reads use up to `--threads` workers, including the
fallback when the kernel denies io_uring. Use one worker for serial reads
on a shared filesystem. Explicit `mmap`, `pread`, `uring` and `direct` modes are available. Direct mode
requests Linux `O_DIRECT` and requires filesystem support. The discrete
path stages through registered host pages where available and transfers
once per raw window. It does not perform storage-to-VRAM peer DMA.
See [Flywheel's API and measurements](deps/flywheel/README.md).

## Verification and performance

[CI](.github/workflows/ci.yml) runs the Flywheel source and package tests
and the full CPU `check` task on Linux x86-64. The `mojopps-linux-64` artifact
contains the CPU executable in a tarball, its SHA256 checksum and the source
commit. Accelerator checks require separate hardware.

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
