# Four billion packets across two cards

On one warm 294.84 GB file, **the pair exported 278,748 rows/s at
570.88 Mpps**. One H200 handled 401.71 Mpps. A single input is a harder
scaling problem than [two independent files](ownership.md). The readers
have to agree on time, keep both directions of each connection together
and return state in capture order. The file lived in private shared
memory. The time includes complete CSV formatting to the null device.

The combined prototype predates the current source. Later checks
kept [bounded routing](ownership.md#direct-scatter-after-ranking),
changed [clock recovery](ownership.md#recovering-the-second-readers-clock)
and added [interrupted direction passes](continuation.md#interrupting-a-direction-pass)
and [earlier grouping submission](streaming.md#grouping-before-the-reader-join).
The allocation ended before the new combination could run on H200.

## What changed

We used one copy of the large [restart workload](restarts.md#crossing-the-32-bit-record-count).
Each row shows seven fresh processes after one warmup, rotated within
the same sweep. Times are medians, with sample standard deviations for
the two main clocks. Both GPU counts use 64 host threads, 24 MiB pread
windows, 12,288 MiB tiles per reader and 120,000 MiB per device. The
table reserves 2,097,152 keys on a single device or 1,100,000 per owner
on the pair. All plans use the full RustiFlow schema with a header and
wire lengths.

| Plan | Wall s | Pipeline s | Wall Mpps | Pipeline Mpps | Group s | Export s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Base × 1 | 13.3720 ± 0.1192 | 12.4549 ± 0.0738 | 321.19 | 344.84 | 3.204 | 0.412 |
| Base × 2 | 8.1880 ± 0.2422 | 6.8203 ± 0.2098 | 524.54 | 629.74 | 1.542 | 0.441 |
| Split × 1 | 12.0126 ± 0.1228 | 11.0040 ± 0.0815 | 357.54 | 390.31 | 1.851 | 0.340 |
| Split × 2 | 7.9573 ± 0.2789 | 6.3232 ± 0.3015 | 539.75 | 679.24 | 0.930 | 0.383 |
| Overlap × 1 | 10.6916 ± 0.0900 | 9.7092 ± 0.0778 | 401.71 | 442.36 | 1.863 | 0.323 |
| Peer × 2 | 7.5235 ± 0.2694 | 6.0717 ± 0.1708 | 570.88 | 707.37 | 0.926 | 0.400 |
| Staged × 2 | 8.9960 ± 0.2288 | 7.6182 ± 0.2124 | 477.43 | 563.78 | 0.926 | 0.373 |

* Base uses the prior executable from `454ddaa`. Remeasuring it accounts
  for variation since the [earlier run](network-scale.md#different-workloads-have-different-ceilings).
* Split uses the [two-pass continuation](continuation.md) in `80f147b`,
  with a zero overlap counter, before the final field-count assertions.
  The change cut grouping time by 42% on one GPU and 40% on the pair.
  This comparison includes intervening changes to grouping, routing
  scratch, the host path and export.
* The last three rows use the same experimental executable. It combines
  `dc4a50b` with a two-reader prototype that ranks large ranges in
  parallel, writes local and outgoing packets directly into reserved
  space when possible, and checks timestamps in blocks of eight steps
  per thread block. One card overlapped 22 previous reductions with the next read
  across 23 tiles. Both two-card paths used 12 tiles. All 48,234,496
  single-card and 25,165,824 paired key runs took the direction split.
  The staged path retained 32 MiB across three transfer slots.

Throughput rose 25.1% on one card and 8.8% with two relative to the
matched base. At fixed total work the peer pair reached 71.06% wall
efficiency and 79.95% pipeline efficiency. These are rates divided by
twice the corresponding single-card rate. The base reached 81.66%
and 91.31%. Most of the new overlap benefits the single-card run.
The two-card comparison alone cannot isolate the effect of packing.

## Where the time went

Frame and Decode cover reading, framing, upload and decoding. The pair
reports the elapsed time for both readers under Decode. Clock resolves scan
events across the split. Move includes ownership checks, routing, waits
and transfer. Group includes updating persistent state. Publish covers
the timed export path. Init covers device setup. Stage entries are
individual medians in seconds. Their intervals can overlap. They exclude
some process startup, allocation and shutdown costs, so adding them
does not reconstruct wall time. CPU cores are process CPU time divided
by elapsed time. Peak MiB is the maximum observed process RSS in the
seven measured trials. Index counts records framed on the GPU.

| Output | Plan | Init s | Frame s | Decode s | Clock s | Move s | Group s | Publish s | Cores | Peak MiB | Index % |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| CSV | Overlap × 1 | 0.608 | 0.173 | 8.966 | 0.000 | 0.000 | 1.863 | 0.323 | 16.62 | 337.75 | 99.66 |
| CSV | Peer × 2 | 0.920 | 0.000 | 4.159 | 0.037 | 0.428 | 0.926 | 0.400 | 19.12 | 459.95 | 99.65 |
| CSV | Staged × 2 | 0.778 | 0.000 | 4.335 | 0.038 | 1.783 | 0.926 | 0.373 | 16.44 | 463.71 | 99.65 |
| None | Overlap × 1 | 0.544 | 0.170 | 8.954 | 0.000 | 0.000 | 1.854 | 0.000 | 16.11 | 203.00 | 99.66 |
| None | Peer × 2 | 0.843 | 0.000 | 4.171 | 0.037 | 0.467 | 0.903 | 0.000 | 18.37 | 360.50 | 99.65 |
| None | Staged × 2 | 0.759 | 0.000 | 4.160 | 0.037 | 1.770 | 0.902 | 0.000 | 15.77 | 395.50 | 99.65 |
| Parquet | Overlap × 1 | 0.546 | 0.180 | 9.063 | 0.000 | 0.000 | 1.860 | 0.556 | 16.65 | 381.50 | 99.66 |
| Parquet | Peer × 2 | 0.843 | 0.000 | 4.310 | 0.037 | 0.429 | 0.926 | 0.603 | 18.43 | 507.64 | 99.65 |
| Parquet | Staged × 2 | 0.824 | 0.000 | 4.436 | 0.037 | 1.803 | 0.926 | 0.613 | 15.87 | 510.97 | 99.65 |

Every packet decoded and reduced on a GPU. The two readers decoded
2,147,474,172 and 2,147,493,141 records. After routing, the two owners
processed 2,148,851,719 and 2,146,115,594 packets. Both reader and owner
counts sum to 4,294,967,313. The larger owner exceeded a signed 32-bit
counter and handled 50.032% of packets. Neither repair nor a host run
occurred. Each owner retained at most 1,049,244 keys.

### Observations outside the timing sweep

Separate runs sampled NVML and GPM at 50 ms intervals. Peak device
memory includes about 0.60 GiB idle. RX is average sampled PCIe receive
traffic. DRAM estimates use observed activity and nominal bus width at
the reported clock. The estimates cover startup and idle intervals.
Short peaks can be missed.

| Output and GPU | Peak GiB | SM busy | Occupancy | DRAM active | Est. GB/s | RX GB/s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| CSV Overlap × 1 GPU 0 | 41.55 | 24.35% | 8.65% | 7.63% | 367 | 29.13 |
| CSV Peer × 2 GPU 0 | 36.67 | 17.34% | 7.14% | 6.66% | 321 | 22.00 |
| CSV Peer × 2 GPU 1 | 36.67 | 17.72% | 6.93% | 6.58% | 317 | 21.98 |
| CSV Staged × 2 GPU 0 | 36.67 | 14.17% | 5.79% | 5.42% | 261 | 28.04 |
| CSV Staged × 2 GPU 1 | 36.67 | 15.40% | 6.43% | 5.92% | 285 | 27.05 |
| Parquet Overlap × 1 GPU 0 | 41.55 | 22.99% | 8.18% | 7.25% | 349 | 30.26 |
| Parquet Peer × 2 GPU 0 | 36.67 | 17.32% | 6.82% | 6.37% | 306 | 21.44 |
| Parquet Peer × 2 GPU 1 | 36.67 | 17.54% | 7.14% | 6.67% | 321 | 20.77 |

GPM DRAM intervals covered 96.2–99.7% of wall time. Compare these
rates with the [independent memory and link probes](../machine.md).
The modest SM activity and the large decode time leave room for better
input handling. The difference between CSV and Parquet wall time covers
the whole process, so it cannot identify a codec cost by itself.

For CSV, `nvidia-smi nvlink -gt d` before and after the peer run gave
137,529,005,056 bytes sent and 137,529,004,032 received across both
GPUs. Count the send side once. The useful payload was 137,438,727,744
bytes. The unexplained excess is 0.066%. Parquet had 137,529,010,176
bytes sent and 137,529,005,056 received for the same useful payload.
Both single-card runs recorded zero link traffic. The staged CSV
control also recorded zero, while the application reported the entire
137,438,727,744-byte exchange via host memory.

### Content and path checks

For each CSV build and GPU count we hashed the sorted output including
the header. All seven matched the CPU on the same captured bytes.
For Parquet, separately written files for the CPU, one card, peer
and staged each contained 2,097,152 distinct flow IDs. The 203 sorted
columns matched in name, type and values. The files occupied 605, 570,
577 and 577 MB respectively. Publication order can change compression
and row group boundaries. These checks cover one export per key on this
fixture. The [ordering and visibility tests](../traffic.md#what-is-visible-after-truncation)
cover different questions.

| Check | SHA-256 |
| --- | --- |
| Sorted CSV | `a6073b5a9de25551996f0d6e42d21989fc02eb6b13ee630055d3d499e0b7a1d7` |
| Typed manifest | `c288cbcc637a4532541c3e5a329815ff7039cf3a286606d70c8b7bba2f1db3fb` |
| Input distribution | `90e32e20cf0d179ae5e4b2b3056753d8fa54e648d86113079a7194fde5581abe` |
| Base executable | `bc68b6edcc134acb8b29928eba712b80b1901d2bf563384871bb787857327881` |
| Split executable | `13745ac034fe5f556ead3c836a6d04a412e1b966f37d27d075eb897b4839dd3e` |
| Combined executable | `db79e4385855dc9483c8dd762855fc39274e04812fc6ce521acd347a7b2eb820` |

Before timing, the ELF, symbol and loader checks in `bench/audit.py`
found no listed vendor compute dependencies on 10M headers on any of
the three combined paths. They cannot exclude unexercised branches
or identify all stripped or statically linked code.

### Repeat on a new build

Use the [machine description](../machine.md), Mojo 1.3 and MAX 26.8.
Generate one file per the [recipe](../traffic.md). Reserve enough
temporary disk for the input, checked outputs and sort. Use fresh
paths. Compare each plan's output with the CPU digest first, and time
a fresh process without a profiler. The sweep writes to the null device.
For the no-output run, it still constructs and counts the completed
features. To check a typed export independently, run

```sh
uv run --script bench/column_digest.py --packets 4294967313 --rows 2097152 \
  --json build/manifest.json build/cpu.parquet
uv run --script bench/column_digest.py --expect build/manifest.json build/peer.parquet
```

A single-build plan for `build/plans.json` looks like this.

```json
{
  "single": {"gpu_memory_mib":120000,"gpu_stream_keys":2097152,"gpu_tile_mib":12288},
  "peer": {"gpus":2,"gpu_exchange":"peer","gpu_memory_mib":120000,"gpu_stream_keys":1100000,"gpu_tile_mib":12288},
  "staged": {"gpus":2,"gpu_exchange":"staged","gpu_memory_mib":120000,"gpu_stream_keys":1100000,"gpu_tile_mib":12288}
}
```

```sh
for output in csv none parquet; do
  python bench/sweep.py build/above.pcap build/plans.json --exe build/mojopps \
    --threads 64 --window-mib 24 --io pread --length-source wire \
    --output "$output" --runs 7 --jsonl "build/$output.jsonl"
  python bench/scale.py "build/$output.jsonl" build/above-generation --variant peer
done
```

Use [the network table](network-scale.md) for conversion to byte rates.
The local experiment archive retains the exact intermediate sources,
commands, executable hashes and individual observations in the continuation
workspace and the `above4` results.
Changing the source or the mix of plans changes the experiment.
