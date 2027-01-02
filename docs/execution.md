# How work is assigned

[Back to the CLI guide](../README.md)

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

Use [fenced profiling](../bench/README.md#diagnosing-the-resident-pipeline)
with `--profile` to investigate individual resident stages. This changes
overlap and implies `--stats`.

## CPU

The compiler specializes the `Decoder`, `Metrics` and `Ranges`
traits. SIMD operations compare addresses, mix the two endpoints and update
feature vectors. The compiler's vector width determines decode tiles and
prefetch distance. Entry size controls the number of shards. Workers claim
independent shards as they finish. Each shard receives packets in capture
order. `--threads N` defaults to the physical core count, capped at 256.
The CPU grows batches when the active flow table grows. `--batch N` fixes
the record limit and disables this adaptation.

## GPU

Dense little-endian microsecond pcap windows can be indexed on the
accelerator. A [warp searches each segment](../bench/results/restarts.md#combining-search-and-inspection)
for the earliest plausible header. Its leader follows the record lengths.
A second kernel can repair an isolated bad guess by restarting
at the preceding segment's end. It reads the original guesses from a separate
buffer, so corrections never propagate unchecked. Every segment must join
its predecessor exactly. Workgroups validate links and compute local ranks.
A [second scan](../bench/results/framing.md) verifies capacity and supplies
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

## Bounded GPU aggregation

For a stable, seekable file that exceeds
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

## Single-pass GPU state

For large classic little-endian microsecond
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
[Small-tile measurements](../bench/results/streaming.md#resuming-a-reader)
include changing record density, full frames and header-only captures.

On one GPU with at least two workers, the next tile can be read and
decoded while a second stream groups and reduces the previous tile.
The caller queues grouping before starting the reader and reducer.
The reader gets half the workers, rounded down. The rest can handle
long runs on the host. A tight budget, an unavailable second stream or
`--profile` keeps the stages serial. The reader can reuse its scratch
after the previous read has completed. Each packet buffer stays live
until its own reduction finishes. Check [overlap measurements](../bench/results/streaming.md#overlapping-tiles)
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
[clock measurements](../bench/results/ownership.md#recovering-the-second-readers-clock).

For detailed features one lane updates the shared session, TCP histories
and combined statistics in capture order. It records a direction bit for
each packet it accepts. Two other lanes then update their own directions
in the same order. A possible close or timeout sends the remaining
packets to a single lane, starting with the uncertain packet. The check
includes the final scan even if a skipped record triggered it. Early
export keeps the entire run ordered. See [the tiled results](../bench/results/continuation.md#interrupting-a-direction-pass).

When a key has over 4,096 packets in a tile, its owner lends just that
run and its saved TCP state to the CPU. The CPU preserves capture order
within each feature and returns the state before the next expiration
scan. Independent keys can use separate workers. For a single hot key,
the two directions can run alongside session and combined feature updates
when no packet or scan can end the session or trigger an export.
The same key can resume on the GPU in the next tile. In `--stats`,
`stream_host_runs` counts these handoffs across all tiles, and
`host_packets` counts the packets processed by the CPU. With `--profile`,
`spill_s` is part of `group_s`. See [skew measurements](../bench/results/long-runs.md).

The transaction publishes rows only after the final tile. A malformed
range, insufficient capacity, excessive collision chain or more than
253 oversized keys per owner in one tile can cause a retry using the
ordinary streaming CPU table. A `stream_rejected` line reports the reason and the
number of completed tiles. State codes 1, 2 and 3 indicate the key table,
TCP history pool and output arena respectively. Increase the key limit
for the first two, or use stripes for captures with frequent exports.
An output error after publication begins propagates directly.

## Two devices

Use `--backend gpu --gpus 2` to distribute a resident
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
describe the selected API. [Measure link traffic](../bench/hardware.md#two-devices)
to confirm the physical data path. Two devices must be visible. Streaming and UNSW retain
their ordinary host reduction semantics. Use `--stats` to see the actual
work split. Ordering kernels can overlap other work, so the timings are
host phases, not accumulated kernel durations.

## Decoder

On the resident path, `--gpu-decode auto` can gather
headers on the CPU when payloads dominate a batch. Choose `host` to
send decoded metadata or `device` to send raw windows for GPU decoding.
Both allow GPU aggregation. Inspect `host_decoded`, `gpu0_decoded`,
`gpu1_decoded` and `range1_records` to distinguish decoder placement
from range assignment. These choices do not force a file to fit the
resident workspace or change which schemas use it.

## I/O

`--io auto` uses memory mapping on CPU and on unified devices. On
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
See [Flywheel's API and measurements](../deps/flywheel/README.md).
