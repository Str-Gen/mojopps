# Traffic workloads

Build the bounded native generator on any of the supported CPU targets.
It writes binary pcap on stdout and byte totals on stderr. Redirect into
a new file on private scratch. Use the same seed, number of keys and
packet count to reproduce each prefix of the same original frames.

```sh
pixi run --locked build-traffic
python tests/check_traffic.py
set -C
build/traffic - 100000 4096 96 interleaved paired 42 8 >build/example.pcap
```

The first argument selects a model. A dash gives six equally probable
protocol classes and uniform target lengths from 64 to 1,514 bytes. For
the backbone model, review the [CAIDA public data agreement](https://www.caida.org/about/legal/aua/caida_pub_aua.html).
Only public aggregate statistics are needed. The first command retrieves
ten small files, verifies each SHA-256 digest and writes a local sampling
table. Omit `--fetch` to rebuild from the cache offline.

```sh
python bench/trace_model.py build/backbone.bin --fetch
python tests/check_traffic.py --model build/backbone.bin
set -C
for snap in 0 64 96 128 256 -1; do
  build/traffic build/backbone.bin 10000000 100000 "$snap" interleaved sampled 42 16 >"build/ten-$snap.pcap"
done
```

The remaining arguments are logical record count (positive), key space
(up to 16,777,216 and at most the record count), snap length, workload,
direction policy, 32-bit seed and CPU workers (1 to 256). A positive snap
length retains at most that many bytes per frame. Zero saves the whole
frame. Minus one saves exactly the Ethernet, IP and base transport headers.
All variants preserve the original length in each pcap record. Original
and captured totals exclude the 16-byte record headers and 24-byte file
header. File bytes include both. The chosen key space is an upper bound
on active keys. Flow expiration and protocol rules can change row counts.

To generate one shard, append the zero-based start and exclusive stop
after the worker count. Keep the same logical count and parameters for all
shards. Each starts with a new pcap file header and emits exactly the
records at those global ordinals, including the same timestamps, lengths
and direction history. The byte and record totals describe the emitted
interval. Independent processing of these shards would reset flow state.

An optional final argument selects payload bytes. The default `fill` repeats
`0xa5`. Use `zero` for runs of padding or `random` for deterministic SplitMix64
words. The latter reserves 2,048 words per record, starting at counter
`2048 * ordinal + seed + 1`. Record ordinals are global even when writing
a shard. This lets a framing benchmark vary the number of plausible record
starts inside the payload while keeping every header and length unchanged.
These patterns model byte content only. The `apps` workload has its own
messages and accepts only `fill`.

```sh
set -C
build/traffic build/backbone.bin 10000000 100000 0 interleaved sampled 42 16 random >build/random.pcap
build/traffic build/backbone.bin 10000000 100000 96 interleaved sampled 42 16 0 1000 random >build/prefix.pcap
```

```sh
# Inspect just the 34 records straddling a 32-bit ordinal.
build/traffic - 4294967313 2097152 -1 interleaved sampled 42 4 \
  4294967279 4294967313 >build/boundary.pcap
```

All modes use the same upper bound for logical records. The last 65,536
record epoch of the burst workload must start at a valid unsigned 32-bit
pcap second. This allows `((2**32 - 1 - 1700000000) // 2 + 1) * 65536`
records and keeps all byte totals within a signed 64-bit integer.
Wire sequence and acknowledgment fields still wrap at 32 bits.

| Workload | Key and packet behavior |
| --- | --- |
| interleaved | One packet per key per round |
| churn | Consecutive packets from one key before proceeding to the next |
| tail | 50%, 25%, 12.5% and 12.5% of the records distributed over approximately 90%, 9%, 0.9% and 0.1% of keys, respectively. Requires at least 1,000 keys |
| elephant | Every other packet uses the same key. Requires at least two keys |
| minimum | IPv4 TCP, UDP and ICMP at 64 bytes |
| mtu | 1,514 bytes per Ethernet frame |
| apps | Alternating HTTP and FTP request and response examples over TCP |
| history | TCP sequence wraparound and repeated sequence ranges |
| bursts | Eight consecutive visits to a key, 65,536-record bursts every two seconds |

Append a hot key count to `elephant` or `history`, for example
`elephant-8` or `history-17`. Even ordinals cycle through the first
N keys and odd ordinals through all remaining keys. Require 1 ≤ N < FLOWS.
This varies the number of independent hot keys at a fixed 50% share
for even record counts. `elephant-1` reproduces `elephant` byte for byte.
Plain `history` still cycles through all keys equally.

`paired` alternates directions and `sampled` uses each class's measured
directional share with a deterministic initial phase. Both use a fixed
size per direction of each key. This allows independent generation of any
batch, including its TCP sequence and acknowledgment numbers. Checksums
are zero, as in an offload capture. The default timestamp step is one
microsecond per ten packets. Checksum offload, constant filler bytes,
simplified application exchanges and regular timestamps limit realism.
The family, protocol, size and direction marginals inform the generator.
It does not replay a real traffic stream or model measured connection
lifetimes, loss, encryption, or payload compressibility.

## Source and reconstruction

The CAIDA UCSD [100G Anonymized Two-Way Traffic Packet Header Traces
Metadata](https://catalog.caida.org/dataset/passive_100g_metadata) from
January 15, April 16, August 20, October 15 and November 19, 2026,
both directions. The [December 10 summary](https://www.caida.org/catalog/datasets/100g_trace_stats/)
and its [data file](https://www.caida.org/catalog/datasets/100g_trace_stats/metadata/trace-stats.json)
identify these as the 2026 pairs through November with matching duration
and zero reported packet loss on both sides. The all-traffic mean is
838.49 bytes, using total bytes divided by total packets across both
directions of all five pairs.

On 19 December the public summary still had generation date 2026-12-10
and SHA-256 `e014812d43be13f43283551afaaef5ab4f04f5122eff3a8992567e5efbd716ef`.
Group the 2026 entries by capture timestamp, require both directions with
equal duration and zero loss, then sum both counters before dividing.
The five pairs total 276,145,322,570 packets and 231,544,707,164,587 bytes.
Individual means ranged from 779.60 bytes in January to 896.71 in November.

The six TCP, UDP and ICMP classes used here account for 272,641,391,144
packets with a mean of 842.87 bytes. The sampling table has 16,384
equal-weight quantiles for each class and direction. The generator clamps
the sampled length to the required header minimum and 16,384-byte maximum.
Use the generator's actual totals for rates. Public statistics stay in
the ignored build directory. Follow CAIDA's citation and publication
notification terms if publishing results.

## What is visible after truncation?

Build the reference and the generator first. Use a private scratch directory
for the temporary inputs. The following test compares CSV fields from one
lifetime per key. It checks every captured-length output against RustiFlow,
then compares the six supported wire estimates to the corresponding full
output. Add `--backend gpu` to repeat on the accelerator. UNSW still uses
the CPU application parser.

```sh
pixi run --locked build
pixi run --locked reference
pixi run --locked build-traffic
for mode in interleaved apps history; do
    python tests/compare_visibility.py --family "$mode" \
      --model build/backbone.bin \
      --rust rf-offline-processing/target/release/rustiflow \
      >"build/$mode-visibility.jsonl"
done
```

The first JSON line describes the full file. Each subsequent line gives a
snap length, schema, policy, byte counts and per-column differences. The
comparison counts missing and additional keys separately. Changed cells
refer only to matched keys. Fewer differing columns need not mean better
results if a shorter snap lost many flows.

In one 65,536-record run with the model above, 2,048 keys, 32 rounds and
seed 42, original frames totalled 54,576,101 bytes. The exact headers
used 3,459,584 bytes. Including pcap framing the file fell from
55,624,701 to 4,508,184 bytes (91.9% smaller).

| Prefix | File bytes | Records decoded | Wire estimates matching full rows and counts |
|---|---:|---:|---:|
| Exact base headers | 4,508,184 | 65,536 | 6 of 6 |
| 48 bytes | 4,194,328 | 13,376 | 0 of 6 |
| 64 bytes | 5,242,904 | 62,080 | 0 of 6 |
| 74 bytes | 5,863,190 | 65,536 | 6 of 6 |
| 96 bytes | 6,993,695 | 65,536 | 6 of 6 |
| 128 bytes | 8,424,488 | 65,536 | 6 of 6 |
| 192 bytes | 11,036,879 | 65,536 | 6 of 6 |

The exact cutoff here is specific to untagged Ethernet with no options or
extension headers. A VLAN tag, additional encapsulation, IPv4 options,
IPv6 extensions and TCP options can all increase the prefix needed to
identify endpoints and payload boundaries. Neither a snap length nor
the original length can reconstruct arbitrary missing headers.

With complete headers and the default captured-length behavior, these
were the differences from the full mixed capture. A changed column means
at least one matched key differed.

| Schema | Changed columns | Information to retain |
|---|---:|---|
| Basic | 0 of 10 | Tuple, timestamps, control flags and shutdown events |
| CIDDS | 1 of 10 | Also the IP length used in byte totals |
| CIC | 21 of 100 | Lengths and payload sizes, TCP sequence and acknowledgment history, window and flags |
| RustiFlow | 34 of 203 | Lengths, header and payload bounds, rates, bulk state, TCP history, ICMP details |
| NFStream | 13 of 71 | Per-direction lengths for byte totals and size moments |
| Custom | 0 of 7 | Flow key and ICMP type and code |
| UNSW-NB15 | 0 of 47 on this mixed input | Application bytes can be essential even if lengths are known |

The `apps` control carries valid fixed-length HTTP messages and complete
FTP lines, including any padding inside the declared body or line.
Truncating to base headers changed `trans_depth`, `ct_flw_http_mthd` and
`res_bdy_len` on 1,024 HTTP flows, and `is_ftp_login` and `ct_ftp_cmd`
on 1,024 FTP flows. The parser needs complete relevant segments. Missing
entire flows can also change the ordered lookahead counts for surviving
neighbors. Wire estimation is rejected for UNSW. Retain the default
captured-length policy for comparisons with RustiFlow on the same input.

## Repeatable workload matrix

Build the generator and model above. Use a private local scratch directory
with enough space for one capture and a temporary sort. These commands
refuse to overwrite the JSONL file.

```sh
python bench/families.py --scratch /dev/shm --jsonl build/families.jsonl --copies 3
python bench/families.py --scratch /dev/shm --jsonl build/pair.jsonl --copies 3 \
    --dual --threads 32 --dual-threads 64 --window-mib 24
```

The default matrix varies one or more of packet length, direction,
cardinality, churn, burst frequency, sequence history, skew and application
mix. See `CASES` in `families.py` for the exact combinations. Most cases
use header truncation with the wire length policy. The minimum-size and
application cases retain the payload. The default projection is RustiFlow.
Use `--families mixed short churn tail elephant --output none` for a
counting control. The header and data rows from one copy are sorted and
hashed byte-for-byte on the CPU and each GPU configuration before timing.
This additional comparison depends on GNU sort. Each measured process
opens the same independent input three times with the example settings.
CPU mapping and GPU positioned reads share a warm file. GPU runs force
device decoding and record every spill. The pair also requires a working
peer path. After a warm-up, the harness rotates the configurations for
five trials, logging complete process costs and stage counters separately.
CSV and Parquet timing includes encoding to the null device. Use a real
destination separately when measuring output storage.

See the [measured traffic matrix](results/families.md) for the effect of
flow cardinality, process startup, serialization and partial host spill.
