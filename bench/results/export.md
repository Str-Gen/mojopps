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
