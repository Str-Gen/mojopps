# How much traffic did we process?

In the first 19 December 2026 measurement, a pair of H200s read a 294.84 GB
header capture from memory, decoded all 4,294,967,313 records and
formatted 2,097,152 RustiFlow rows in **8.2911 ± 0.1520 seconds**. The
process wrote CSV to the null device. This is **518.02 Mpps**, or 35.56
GB/s of pcap input including record headers. The capture represented
3.620 TB of original frames. Its packet data arrived at 218.19 Gbps in
captured bytes and represented 3,493.14 Gbps of original frame lengths.

The run demonstrates offline analysis with warm input. There was no
NIC, durable output, or shared filesystem on this path. A frame's
original length can recover certain statistics. It cannot reveal
discarded application bytes, encapsulations or missing header options.

## One large file with the combined prototype

In the matched seven-plan comparison on a 4,294,967,313-packet input
with 2,097,152 keys, the fastest CSV plan handled **570.88 Mpps on two H200s**. Read the
[matched controls, stage times and hardware counters](expedition.md)
for this later experiment. It combines single-card overlap with a
two-card routing prototype. The control reported 524.54 Mpps in the
same rotation. The following three output sweeps each used one warmup
and seven measured processes per plan. Times are median ± sample SD.
CSV and Parquet include encoding to the null device. None computes
features for the same completed rows with output disabled.

All rates below use complete wall time except the pipeline column.
Cap counts bytes present in the capture excluding record headers.
Wire counts original frame lengths, with no Ethernet overhead added.

| Output | Plan | Wall s | Pipeline s | Wall Mpps | Pipeline Mpps | pcap GB/s | Cap Gbps | Wire Gbps | Rows/s |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| CSV | Overlap × 1 | 10.6916 ± 0.0900 | 9.7092 ± 0.0778 | 401.71 | 442.36 | 27.58 | 169.20 | 2708.83 | 196,149 |
| CSV | Peer × 2 | 7.5235 ± 0.2694 | 6.0717 ± 0.1708 | 570.88 | 707.37 | 39.19 | 240.45 | 3849.53 | 278,748 |
| CSV | Staged × 2 | 8.9960 ± 0.2288 | 7.6182 ± 0.2124 | 477.43 | 563.78 | 32.78 | 201.09 | 3219.41 | 233,121 |
| None | Overlap × 1 | 10.2295 ± 0.1479 | 9.2948 ± 0.0662 | 419.86 | 462.08 | 28.82 | 176.84 | 2831.20 | — |
| None | Peer × 2 | 7.0069 ± 0.1041 | 5.6225 ± 0.1854 | 612.96 | 763.89 | 42.08 | 258.17 | 4133.33 | — |
| None | Staged × 2 | 8.1620 ± 0.2137 | 6.9262 ± 0.1393 | 526.21 | 620.10 | 36.12 | 221.64 | 3548.36 | — |
| Parquet | Overlap × 1 | 10.9974 ± 0.1023 | 10.0719 ± 0.0699 | 390.54 | 426.43 | 26.81 | 164.49 | 2633.51 | 190,695 |
| Parquet | Peer × 2 | 7.8489 ± 0.2420 | 6.4645 ± 0.2382 | 547.20 | 664.39 | 37.56 | 230.48 | 3689.91 | 267,190 |
| Parquet | Staged × 2 | 9.2768 ± 0.1503 | 7.9585 ± 0.1116 | 462.98 | 539.67 | 31.78 | 195.00 | 3121.96 | 226,065 |

The peer pair achieved 73.00%, 71.06% and 70.06% wall efficiency
for no output, CSV and Parquet respectively. The corresponding
pipeline figures were 82.66%, 79.95% and 77.90%. The full CSV result
represents 4.13 million average fixed lines or 1.06 million busy-hour
households under the [assumptions below](#from-bytes-to-households).
It takes 39.19 GB/s of these header records and an output consumer
able to accept 278,748 rows/s to sustain that measured process rate.
For example, a 250,000-row/s sink would bound this workload at
512 Mpps. A 25 GB/s source would lower that bound to 364.17 Mpps.
These estimates assume the pipeline overlaps all of its external I/O.

## Different workloads have different ceilings

The earlier CLI figures below use seven rotated fresh processes after warmup.
See [restart experiments](restarts.md) for standard deviations, exact
capture parameters, digests and control revisions. All records decoded,
every packet reduced on a GPU and no packets spilled on these inputs.
All rows use the full RustiFlow schema. The original fixture uses captured
lengths. The modeled workloads opt in to `--length-source wire`.

| Metric | RTX 5090 | 1 × H200 | 2 × H200 |
|---|---:|---:|---:|
| Original 117.44M fixture, wall Mpps | 95.25 | — | — |
| Mixed headers, 100M per copy, wall Mpps | 78.98 | 111.43 | 110.71 |
| Same headers, pipeline Mpps | 103.00 | 180.16 | 216.03 |
| Large headers, 4.295B, wall Mpps | — | 324.22 | 518.02 |
| Large headers, pipeline Mpps | — | 349.73 | 625.75 |
| Full random frames, 10M × 3, wall Mpps | 13.70 | 14.97 | 14.08 |
| Full random frames, pipeline Mpps | 15.64 | 27.17 | 37.28 |
| Full random frames, wall Gbps | 92.22 | 100.77 | 94.76 |
| Representative header run, pcap GB/s | 5.42 | 22.26 | 35.56 |
| Representative header run, captured Gbps | 33.26 | 136.56 | 218.19 |
| Representative header run, original Gbps equivalent | 532.53 | 2,186.29 | 3,493.14 |
| Average Belgian fixed-line equivalents | 571,688 | 2,347,045 | 3,749,988 |
| Residential busy-hour equivalents | 146,121 | 599,896 | 958,483 |
| Full RustiFlow CSV rows/s, representative headers | 789,831 | 158,311 | 252,942 |
| Peak process RSS across those trials, MiB | 295 | 336 | 462 |
| Sampled peak device usage, GiB per GPU | — | 28.29 | 25.57 and 25.60 |

Dashes indicate missing matched observations for these builds. For the
representative rows the RTX ran 100M headers with one million keys, and
the H200s ran the large capture with 2,097,152 keys. This difference
in exports per packet strongly affects the rates. The 100M H200 cells
repeat the input three times in a single process with independent state.
The RTX uses one copy. Compare GPU counts within the same H200 workload.
The 4.295B capture reached 79.89% wall and 89.46% pipeline efficiency.
The two-card full-frame input paid more startup cost than it saved during
processing. Measure a larger single full capture before projecting a
sustained full-payload rate. A [resident reducer](directions.md) alone
reached 805 and 1,006 Mpps on mixed headers on the RTX and one H200
respectively. That clock omits decoding, result download and serialization.

For the large run the generated original mean was 842.90 bytes, with
52.65 bytes preserved and 16 bytes of pcap framing per packet. The file
was 92.01% smaller than its full-length counterpart. Consult the
[visibility tests](../traffic.md#what-is-visible-after-truncation)
before applying this ratio to another schema or packet mix. Six schemas
matched the complete synthetic rows with complete base headers and the
length option on the test family. UNSW application features require more
information. The large output digest also matched the CPU on the same
header capture. A CPU match alone cannot prove equivalence to a
hypothetical full capture.

## Flushing the output file and directory

One H200 was faster than two on this smaller input. The combined
prototype above read 10M interleaved sampled headers with 8,192
keys from tmpfs and exported one complete 203-field row per key.
The input contained 527,568,360 captured bytes and 8,387,648,212
original frame bytes. Its file size was 687,568,384 bytes.
SHA-256 was
`0aaa628acdf61c7d5cdd495f382b8fa7b84f6121bd3ba706ed2eeb50cb967990`.

The [sink probe](../README.md#flushing-small-exports) rotated fresh
processes across 12 cases. For files the timer includes the child,
reopening and syncing the completed file and syncing its directory.
Checks and removal ran outside the timer. Every saved CSV matched
the sorted CPU bytes. Every saved Parquet file matched all sorted
typed CPU values. The probe measured seven rounds after one warmup.
The table reports median ± sample SD and derives rates from the
median total. File sync excludes the directory, which added a median
0.03–0.04 ms. A null device has no sync step.

| Format | GPUs | Sink | Total s | File sync ms | Mpps | Cap Gbps | Wire Gbps | Rows/s | CPU % | Peak MiB |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| CSV | 1 | Null | 0.8965 ± 0.0220 | — | 11.15 | 4.71 | 74.85 | 9,138 | 141.0 | 210.0 |
| CSV | 1 | tmpfs | 1.0089 ± 0.0933 | 0.040 ± 0.010 | 9.91 | 4.18 | 66.51 | 8,120 | 133.3 | 210.0 |
| CSV | 1 | Overlay | 1.1032 ± 0.0884 | 6.201 ± 0.256 | 9.06 | 3.83 | 60.83 | 7,426 | 128.2 | 211.8 |
| CSV | 2 | Null | 1.4119 ± 0.0826 | — | 7.08 | 2.99 | 47.52 | 5,802 | 116.4 | 346.5 |
| CSV | 2 | tmpfs | 1.1604 ± 0.1070 | 0.043 ± 0.003 | 8.62 | 3.64 | 57.83 | 7,060 | 129.2 | 346.5 |
| CSV | 2 | Overlay | 1.2293 ± 0.0839 | 5.812 ± 0.582 | 8.13 | 3.43 | 54.58 | 6,664 | 125.3 | 346.5 |
| Parquet | 1 | Null | 0.9340 ± 0.0323 | — | 10.71 | 4.52 | 71.84 | 8,771 | 141.6 | 213.5 |
| Parquet | 1 | tmpfs | 1.0571 ± 0.0596 | 0.040 ± 0.015 | 9.46 | 3.99 | 63.48 | 7,749 | 135.4 | 213.5 |
| Parquet | 1 | Overlay | 1.1074 ± 0.0345 | 2.609 ± 0.271 | 9.03 | 3.81 | 60.59 | 7,397 | 131.5 | 213.5 |
| Parquet | 2 | Null | 1.3975 ± 0.0422 | — | 7.16 | 3.02 | 48.01 | 5,862 | 123.2 | 346.5 |
| Parquet | 2 | tmpfs | 1.2387 ± 0.0301 | 0.040 ± 0.004 | 8.07 | 3.41 | 54.17 | 6,613 | 129.7 | 346.5 |
| Parquet | 2 | Overlay | 1.2262 ± 0.0286 | 2.508 ± 0.352 | 8.16 | 3.44 | 54.72 | 6,681 | 130.0 | 346.5 |

Each CSV had 9,842,820 bytes. Median Parquet sizes ranged from
2.23 to 2.26 MB. No aggregation spilled. One GPU indexed 96.34% of
records on device. Two indexed 92.68% and owned 5,004,887 and
4,995,113 packets, with 320,016,000 peer bytes. CPU is the median
child utilization relative to one logical CPU. Peak is the maximum
child RSS. The trials had no concurrent device sampler.

Device setup alone varied from 0.61 to 0.95 s across these medians.
That variation exceeds the sync cost. In particular, the two-device
null runs spent longer in setup than the runs writing files. Subtracting
total times would give a misleading cost for storage. The container
reported overlayfs. Successful sync requests to a reopened file and
directory cannot establish its backing medium, recovery after power
loss, or a sustained storage rate. A tmpfs file is volatile.

## Hardware evidence

Separate observations on the earlier build used `bench/telemetry.py`
at 50 ms intervals. NVML reports device-wide memory including about
0.60 GiB at idle. A sampled peak may miss a short allocation. Weighted
GPM intervals covered 98.5%, 97.7% and 99.9% of process time. The
instrumented runs are excluded from the throughput table's time samples.

| Run | SM busy | Occupancy | DRAM activity | Estimated DRAM GB/s |
|---|---:|---:|---:|---:|
| Single, GPU 0 | 29.49% | 8.53% | 7.25% | 349 |
| Pair, GPU 0 | 22.38% | 7.43% | 7.12% | 343 |
| Pair, GPU 1 | 22.36% | 7.23% | 6.90% | 332 |

Bandwidth uses reported activity, bus width and memory clock. These
whole-process estimates include startup and host work. They are far
below the [sustained copy probe](../machine.md). High scaling efficiency
on this input coexists with considerable unused GPU capacity. The
dominant timed stage was input and decode at 4.281 s on two devices,
followed by grouping at 1.536 s. Overlap and separate medians prevent
summing stage times to reconstruct the process duration.

Read `nvidia-smi nvlink -gt d` immediately before and after each run.
The single-device deltas were zero. Across the pair, outgoing bytes
summed to 137,549,009,920 versus 137,438,727,744 useful bytes reported
by the application and zero staged bytes. Both opposite receive counters
agreed within 4 KiB. Count each direction once. The extra 0.08% is
unattributed. A separate ELF and dynamic-loader check of the peer path on
10M headers found no prohibited symbols or loaded libraries. This check
covers the exercised paths and visible symbols.

## From bytes to households

Use decimal units. Original Gbps equals wall Mpps × mean original bytes
× 0.008. We use generator totals for each input. The [CAIDA public
metadata](https://www.caida.org/catalog/datasets/100g_trace_stats/)
yielded 838.49 bytes across the [five matched bidirectional traces](../traffic.md#source-and-reconstruction).
The model selects six protocol classes. Neither the backbone mean nor
the synthetic key distribution establishes a residential traffic mix.

* [BIPT's 2025 market report, page 32](https://www.bipt.be/file/cc73d96153bbd5448a56f19d925d05b1379c7f21/0e56f103b2eff289e54f35848a8653edcff91f88/mededeling-status-elektronische-communicatie-en-tv-markt-2025.pdf#page=32)
  gives 306 GB/month per fixed broadband line. Multiply by 8 and 12 and
  divide by 365 × 86,400 to obtain 0.932 Mbps. A line need not be a household.
* [OpenVault Q1 2025, figure 7](https://openvault.com/wp-content/uploads/2025/05/OVBI_1Q25.pdf#page=10)
  reports 1.544 GB downstream and 0.096 GB upstream in the 9 pm hour.
  Together these average 3.644 Mbps. This separate residential population
  supplies a busy-hour scenario. It does not measure Belgian peaks.
  [Q1 2026](https://openvault.com/wp-content/uploads/2026/05/OVBI_1Q26_ltrudeau.pdf#page=6)
  separates fiber and DOCSIS medians. Those values cannot replace the
  residential mean or be summed to infer a combined peak.
* At [OpenVault Q3 2026's 695.6 GB/month](https://openvault.com/wp-content/uploads/2026/11/3Q26_OVBI_Report-Final.pdf#page=4)
  the earlier 518.02 Mpps run corresponds to about 1.65 million monthly
  subscribers. At a hypothetical 5 Mbps busy hour it represents 699,000.

Holding 518.02 Mpps fixed, means of 64, 256, 838.49 and 1,500 bytes
represent 265, 1,061, 3,475 and 6,216 Gbps. These are arithmetic
sensitivities. The measured full-body rates show why packet rate changes
with captured size. Key skew matters too. On a different 100M workload
with 512 MiB tiles and 50M packets in one hot flow, the pair delivered
21.43 Mpps with half the packets reduced on the host. See
[long-flow handoffs](long-runs.md) for the selection rules.

Assuming perfect overlap and the large header mix, input limits of
1, 5, 10 and 20 GB/s bound processing to 14.57, 72.83, 145.67 and
291.34 Mpps. A capture device delivering 10 GB/s of these pcap records
could therefore represent at most 982 Gbps of original frames on this
path. Live capture would also have to sustain header selection, ordering,
timestamping, loss handling and export. No live line rate was measured.

The output rate can impose a tighter bound. The 4.295B input generated
488.28 rows per million packets. A hypothetical consumer accepting
100,000 rows/s therefore limits the combined path to 204.8 Mpps even
with unlimited input. At 10 GB/s of input the lower 145.67 Mpps limit
still applies. By comparison, the 100M-header workload exports 10,000
rows per million packets. The same consumer could accept at most 10 Mpps
of that workload. A row is an export event and a key can produce several.

## Reproduce the conversions

Follow [the input and sweep recipe](restarts.md#reproducing-the-workloads).
Retain generator stderr for one copy, the model and seed, the input
identity and the complete unprofiled JSONL sweep. For the large input
use [the large tile settings](restarts.md#crossing-the-32-bit-record-count).

```sh
python bench/scale.py build/trials.jsonl build/generation.log --input-gb-s 1 5 10 20
pixi run --locked test-report
```

Pass `--variant` to select one plan entry, `--mean-bytes` for a packet
size sensitivity, or `--monthly-gb` and `--peak-hour-gb` for other
populations. Use `--sink-rows-s 100000` for the output example above.
The calculator requires a complete sweep with at least five
measured trials and every input record decoded. It reports host work
separately. Verify file hashes and output equivalence before quoting rates.
