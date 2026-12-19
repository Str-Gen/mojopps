# Updating and exporting full RustiFlow rows

The local RTX 5090 and Ryzen 5950X used [the reference environment](../machine.md).
A CPU profile of the million-flow CSV case with `perf record -e cycles:u -F 401`
attributed 21% of sampled cycles to the standard float writer and 18% to
the integer helper. Only 3.9% were in the Dragonbox decimal conversion.
The writer now keeps that conversion and emits pairs of digits into one
reserved byte range. Mojo 1.3 exposes the conversion through a private
module. Recheck `tests/test_decimal.mojo` when upgrading the compiler.

## Timing

Median seconds ± sample SD and wall Mpps, nine rotated processes after a
warmup per variant. Both use a 24,576 MiB workspace, pread with 16 MiB
windows and 16 workers. Full CSV goes to `/dev/null`. Row publication includes
result transfers, CPU formatting and the output calls. It overlaps some
of the transfers with formatting. These are warm file reads.

| Workload | Variant | Wall s | Publish s | Mpps |
|---|---|---:|---:|---:|
| Original 117,440,512 | `841ef8a` | 1.2965 ± 0.0186 | 0.1278 | 90.58 |
| Original | Fractional digits only | 1.2744 ± 0.0196 | 0.0947 | 92.16 |
| Original | Fractional and integer digits | 1.2588 ± 0.0168 | 0.0962 | 93.30 |
| Original | Local fixed buffer with public Writer | 1.6280 ± 0.0347 | 0.4618 | 72.14 |
| Mixed 100,000,000 | `841ef8a` | 1.4846 ± 0.0318 | 0.4633 | 67.36 |
| Mixed | Fractional digits only | 1.3569 ± 0.0234 | 0.3198 | 73.70 |
| Mixed | Fractional and integer digits | 1.3557 ± 0.0286 | 0.3178 | 73.76 |
| Mixed | Local fixed buffer with public Writer | 2.5303 ± 0.0459 | 1.4845 | 39.52 |

An earlier nine-process rotation measured the combined writer at 93.23
and 73.87 Mpps versus 89.90 and 66.71 Mpps in the control. Only inlining
and packing short integers gave 89.29 and 66.75 Mpps. Most of the gain
is from the fractional path. The combined version shares the digit loop
and was 3,499,760 bytes, versus 3,511,096 for the fractional change alone.
Those builds took 12.81 and 12.90 s, respectively, in single build trials.

Each candidate produced the same sorted CSV bytes including the header
as the control on each family. The unit test covers integral values,
non-finite and subnormal numbers, notation boundaries and randomized
IEEE 754 encodings. The timestamp and typed Parquet paths are unchanged.

## Ordered reduction prototype

A separate experiment split each persistent tile's reducer into session
validation, event counters and independent whole-flow, forward and reverse
time series. A mid-run export sent that key to the original reducer. On the
mixed input an Nsight Systems trace reported 255 registers per thread for
the original continuation kernel versus 110–123 for the three new kernels.
The original ran for 133.59 ms, the three new kernels for 120.67 ms in total.
The end-of-tile close sweep was a separate launch in both cases.

The prototype passed 24 streaming cases and both large sorted-output
comparisons. Across nine repetitions mixed grouping declined from 183.2
to 171.5 ms, yet total rates were 67.37 and 67.62 Mpps. The original trace
gave 90.60 and 89.30 Mpps. This did not justify the extra kernels and a
second implementation of the history and event update rules.

## Reproduction

Build the baseline from `841ef8a` and the revised program in separate
checkouts with the pinned submodules. Save each executable under the
names below. Use the same [traffic model](../traffic.md) on both sides.
`$RAM` denotes a private memory-backed directory. The original file was
on the local filesystem in warm cache.

```bash
set -euo pipefail
export LC_ALL=C
pixi run --locked test-decimal
pixi run --locked build-traffic
python bench/generate.py build/original.pcap --flows 262144 --rounds 448 --payload 16
build/traffic build/backbone.bin 100000000 1000000 -1 interleaved sampled 42 16 \
    >"$RAM/mixed.pcap" 2>"$RAM/generation"
for name in original mixed
do
    path=build/original.pcap
    keys=262144
    tile=12288
    length=captured
    if [[ $name == mixed ]]; then
        path="$RAM/mixed.pcap"
        keys=1000000
        tile=1536
        length=wire
    fi
    for exe in old new
    do
        "build/$exe" --backend gpu --io pread --window-mib 16 --threads 16 \
            --gpu-stream-keys "$keys" --gpu-tile-mib "$tile" --gpu-memory-mib 24576 \
            --header --stats -f rustiflow --output csv --length-source "$length" "$path" \
            | sort -S 2G | sha256sum >"build/$exe-$name.sha"
    done
    cmp "build/old-$name.sha" "build/new-$name.sha"
    cat >"build/$name.json" <<JSON
{
  "old": {"exe":"build/old","gpu_stream_keys":$keys,"gpu_tile_mib":$tile,"gpu_memory_mib":24576},
  "new": {"exe":"build/new","gpu_stream_keys":$keys,"gpu_tile_mib":$tile,"gpu_memory_mib":24576}
}
JSON
    python bench/sweep.py "$path" "build/$name.json" --threads 16 --io pread \
        --window-mib 16 --output csv --length-source "$length" --runs 9 \
        --jsonl "build/$name.jsonl"
    python bench/report.py "build/$name.jsonl"
done
```

## Paired H200 writer control

The [same 64-worker host](../machine.md) ran `841ef8a` and `9713b60`
in rotated order with 24 MiB pread windows, 120000 MiB per device and
peer exchange on the pair. Every sorted CSV SHA-256 matched the earlier
one- and two-device results. Use the same input paths, output sink and
variants as above, with the following overrides. The key bound is per
device. All files were in private tmpfs.

| Input | Records | Keys on one / two | Tile MiB | Length | Trials per variant |
|---|---:|---:|---:|---|---:|
| Original | 117,440,512 | 262144 / 160000 | 12288 | captured | 7 |
| Mixed | 100,000,000 | 1000000 / 550000 | 1536 | wire | 7 |
| [Large balanced](streaming.md) | 4,294,967,313 | 2097152 / 1100000 | 12288 | wire | 5 |

Enter `gpus: 2` and `gpu_exchange: "peer"` in the additional JSON
variants. The large case uses the [same command and generator as the tile
experiment](streaming.md#matched-follow-up-at-larger-tile-sizes).
One warmup preceded each set of measured runs. Wall times include device
initialization. Pipeline rates use the median internal timer. All
records decoded, with zero host packets throughout.

| Input | GPUs | Writer | Wall s ± SD | Publish s | Wall Mpps | Pipeline Mpps |
|---|---:|---|---:|---:|---:|---:|
| Original | 1 | Original | 1.4839 ± 0.0470 | 0.1019 | 79.14 | 189.96 |
| Original | 1 | Pairs | 1.5259 ± 0.1170 | 0.0975 | 76.96 | 189.43 |
| Original | 2 | Original | 1.7603 ± 0.0714 | 0.1380 | 66.72 | 216.69 |
| Original | 2 | Pairs | 1.8376 ± 0.1161 | 0.1239 | 63.91 | 208.46 |
| Mixed | 1 | Original | 1.5553 ± 0.0614 | 0.2242 | 64.30 | 148.62 |
| Mixed | 1 | Pairs | 1.6081 ± 0.1188 | 0.1841 | 62.19 | 152.73 |
| Mixed | 2 | Original | 1.8684 ± 0.0837 | 0.2733 | 53.52 | 161.78 |
| Mixed | 2 | Pairs | 1.8695 ± 0.1242 | 0.2557 | 53.49 | 164.76 |
| Large | 1 | Original | 15.2939 ± 0.1132 | 0.5127 | 280.83 | 300.34 |
| Large | 1 | Pairs | 15.0629 ± 0.1856 | 0.3813 | 285.14 | 305.17 |
| Large | 2 | Original | 9.3775 ± 0.2953 | 0.5966 | 458.01 | 529.73 |
| Large | 2 | Pairs | 9.2555 ± 0.2807 | 0.4533 | 464.04 | 551.67 |

Publication fell by 24% on the large two-device run. Total elapsed time
fell by only 1.3%, smaller than the observed run-to-run SD. Even on this
large input the writer is a small portion of the total. The shorter
H200 runs do not establish a wall-time gain. The strongest evidence for
keeping the writer is the million-key consumer test and lower publication
times. For the large input the new code reaches 81.4% strong scaling on
wall time and 90.4% using the pipeline timer.

## Publishing an unchanged device table

The optional final argument to [the resident probe](../persistent.mojo)
selects `csv`, `clean-csv`, `parquet` or `clean-parquet`. It reduces the
capture once, requires one row per key and republishes the same device
results. Each trial opens a new null sink, allocates host scratch, copies
the rows, formats them, writes them and closes the sink. Staging cleanup
is timed. Trial zero warms the writer and the last trial fences the phases
for diagnosis. Exclude both from throughput. The ordinary invocation still
measures grouping and reduction.

```sh
pixi run --locked mojo build -I src -I deps/pyroquet/src \
  -I deps/mojo-snappy/src -I packages/flywheel/src bench/persistent.mojo \
  -o build/persistent
build/persistent build/headers.pcap 100000000 1000000 100000000 64 9 wire csv
```

The [100M mixed header fixture](windows.md) produced one million full
RustiFlow rows on one H200. Times below are medians ± sample SD across
nine publications per process. Program order was shuffled. Each process
used 64 workers on the same host. Individual rows of this table are
separate experiments, so their differences do not add.

| Change from the pair-digit writer | Full CSV ms | Clean CSV ms |
|---|---:|---:|
| Control | 136.33 ± 17.86 | 105.60 ± 10.37 |
| Write UTC directly | 132.89 ± 17.02 | |
| Dotted addresses and flag letters | 134.30 ± 25.07 | |
| Empty statistics and eight short flag counters | 123.34 ± 16.66 | |
| All three changes | 101.74 ± 10.16 | 100.37 ± 22.97 |
| Eight digits per division alone | 141.07 ± 19.76 | |
| All changes including eight digits | 105.15 ± 9.56 | 90.50 ± 9.91 |

The combined three changes gave 9.83 million full rows/s. None of the
small individual differences establishes a repeatable gain on its own.
The longer division path added code and gave no clear advantage for
full rows. The writer keeps pairs of digits. In a separate scheduling
sweep with the eight-digit prototype, reducing each worker's batch
from 512 to 32 rows raised the median from 105.56 to 352.11 ms.
Doubling to 1024 gave 108.35 ms. Subdividing 512 rows into two, four
or eight tasks took 116.14, 111.08 and 114.22 ms. The batch stays at 512.

All six candidate builds matched the full sorted CPU CSV on a separate
10M-record input. The experiment used the earlier general formatter for
years outside 0000..9999. The final implementation emits a signed prefix
and then the same fixed-width suffix for all years. `pixi run --locked
test-text` checks expanded years, fractional seconds, IPv4-mapped addresses
and single- and multi-digit counts. The typed UTC column still receives
the original signed microseconds. The control published full Parquet
in 635.73 ± 33.45 ms. A null device measures the cost of producing the
bytes and submitting writes, excluding durable media.

## Gathering Parquet columns

The earlier writer copied fixed fields to a second row-major matrix and
appended string values on one thread. A transpose and a separate pool of
compression tasks followed. Varying the transpose alone from one to eight
columns per task took 657–703 ms for a million full rows on the H200 host.
The fastest revision removed the intermediate matrix.

Each buffer now contributes a consecutive interval of rows. Check the
numeric width and expected row count, then build separate indexes of
length-prefixed strings. Validate even the last buffer before modifying
the first column. Each task gathers either one string column or a small
group of adjacent numeric columns, treating doubles and timestamps as
64-bit words. Its columns belong to that task until compression finishes.
The single writer then emits pages in schema order. An incomplete group
stays open across batches, including switches between CPU and GPU rows.

The following experiment used the [resident probe](../persistent.mojo)
above with `parquet` or `clean-parquet` in place of `csv`, 64 host
workers, one H200 and 1,000,000 result rows. Values are median ± sample
SD for nine timed publications after a warm-up. Input, grouping and
process startup are outside this interval. Both variants use the same
Snappy codec and null output device.

| Column gathering | Full ms | Clean ms |
|---|---:|---:|
| Original matrix and separate compression | 657.16 ± 22.22 | 603.52 ± 18.75 |
| Direct, one numeric column per task | 316.21 ± 15.64 | |
| Direct, two | 287.17 ± 25.48 | |
| Direct, four | 253.00 ± 26.31 | 234.71 ± 21.89 |
| Direct, eight | 295.76 ± 20.40 | |

Four adjacent fields reached 3.95 million full rows/s. With 16, 32 and
48 workers the four-column medians were 417.55, 297.51 and 257.97 ms.
The implementation caps the numeric group at the target's UInt64 SIMD
width. It uses a scalar tail. Strings have their own tasks.

For a separate complete CLI test each process read the same 100M-header
capture three times and wrote full typed output. Both GPUs remained
visible. Each setting ran once for warm-up and seven times in rotation.
The pair used peer exchange. All records were decoded and aggregated on
device. The common sorted CSV matched the CPU before timing.

| H200s | Matrix wall s | Direct wall s | Matrix → direct wall Mpps | Direct pipeline Mpps |
|---|---:|---:|---:|---:|
| 1 | 3.9574 ± 0.1210 | 2.8623 ± 0.0255 | 75.81 → 104.81 | 172.02 |
| 2 | 4.0515 ± 0.1479 | 2.7951 ± 0.0774 | 74.05 → 107.33 | 188.08 |

These are matched prototypes with common split flow updates and an
experimental text formatter. The direct prototype indexed strings in
the GPU result formatting workers. The integrated version checks the
buffers inside the writer and uses it for CPU shard batches too.
Reproduce the two-device workload with the [100M fixture](windows.md).
Use one GPU and omit the exchange option for the single-device run.

```sh
python bench/run.py build/headers.pcap --backends gpu --gpus 2 \
  --gpu-exchange peer --require-gpu --io pread --threads 64 --window-mib 24 \
  --gpu-stream-keys 1000000 --gpu-tile-mib 6144 --gpu-memory-mib 120000 \
  --length-source wire --features rustiflow --output parquet --copies 3 --runs 7
```

`pixi run --locked test-pages` compares complete bytes for one, two, seven
and 32 workers against serial output, then checks row order, UTF-8, UTC
microseconds, NaN payloads and negative zero in PyArrow. It mixes single
buffers, empty ranges and parallel batches over four groups. A malformed
final buffer after a full group's worth of valid rows must leave the
sink at its initial magic bytes. The differential tests separately check
all projections against RustiFlow and three readers.

### Checking the shared writer

Moving the string index into the writer lets CPU shards use the same
ordered batch interface. The question was how much of the gain would
survive checking the entire batch before collecting any column. A second
pair of prototypes differed only in `device.mojo`, `table.mojo` and
`parquet.mojo`. Both used the same experimental routing and compact flow
state. The shared writer here predates the final optional row count,
worker guard and range arithmetic checks.

On one H200, the resident publication probe used one million rows from
100M header records, a null sink and nine trials after warmup. These
are milliseconds per export, median ± sample SD. The worker-only index
is the earlier prototype measured again in the same session.

| Projection | Workers | Matrix | Worker-only index | Shared writer |
|---|---:|---:|---:|---:|
| Full Parquet | 64 | 661.54 ± 31.87 | 275.99 ± 18.78 | 270.06 ± 19.47 |
| Clean Parquet | 64 | 616.33 ± 35.62 | 259.98 ± 14.22 | 254.33 ± 17.78 |
| Full Parquet | 16 | 716.25 ± 7.64 | 414.13 ± 9.06 | 456.62 ± 4.81 |
| Full CSV | 64 | 101.10 ± 10.02 | 129.93 ± 16.62 | 112.89 ± 20.61 |

For fresh processes use the command above with 3,072 MiB tiles and
600,000 keys per owner on the pair. Keep one million keys on one card.
The CPU case uses a single 10M-header file with 100,000 keys, automatic
I/O (mapped here) and the same 64 workers. The sorted full CSV matched
the CPU before the timed runs. Both peer and staged transport passed
82 typed comparisons apiece. The table gives wall seconds over seven
rotations after warmup, including startup, input and writing to the
null sink.

| Device | Full Parquet, matrix | Full Parquet, shared | Full CSV, matrix | Full CSV, shared |
|---|---:|---:|---:|---:|
| CPU | 0.3809 ± 0.0140 | 0.3345 ± 0.0121 | 0.2959 ± 0.0107 | 0.3048 ± 0.0112 |
| One H200 | 3.7466 ± 0.0934 | 2.6664 ± 0.1214 | 2.1977 ± 0.0578 | 2.3300 ± 0.1146 |
| Two H200s | 3.9449 ± 0.1259 | 3.0451 ± 0.1281 | 2.4664 ± 0.0722 | 2.5317 ± 0.0853 |

The writer helped all three Parquet cases. The CSV medians moved in the
opposite direction. For one H200 the CSV pipeline processed 227.2 and
231.7 Mpps respectively. Keep the process cost in comparisons even when
the difference originates outside the timed pipeline. At 16 workers
the shared writer gave up 42.5 ms to the earlier index. The common checks
and CPU reuse justify keeping a single implementation.

### Check a large typed export by column

For a synthetic full RustiFlow workload with exactly one output per key,
compare CPU and device exports in a separate run. This example expects
the mixed 100M-header fixture with a million keys. Use the same length
source on every run. Put the files on private scratch with adequate space.

```sh
uv run --script bench/column_digest.py build/cpu.parquet \
    --rows 1000000 --packets 100000000 --json build/reference.json
uv run --script bench/column_digest.py --expect build/reference.json \
    build/one.parquet build/peer.parquet build/staged.parquet
```

The check sorts unique flow IDs once per file. It reads a column at a
time and hashes physical and logical type descriptions, field order and
the values in the common ID order. It retains all timestamp and floating
point bits, including signed zeros and NaN payloads. The manifest includes
the total of the positive packet counts. File compression, worker output
order and row group sizes may differ. The digest includes machine byte
order. It rejects empty files, nulls and repeated IDs. Use the
ordinary three-reader test for projections without IDs, early exports,
reopened flows, order-sensitive workloads and approximate comparisons.
`pixi run --locked test-pages` exercises both byte-exact publication and
the independent column check.
