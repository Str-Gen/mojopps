# How much traffic did we process?

At the 19 December 2026 checkpoint, a pair of H200s read a 294.84 GB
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

## Different workloads have different ceilings

All CLI figures below use seven rotated fresh processes after warmup.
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

## Hardware evidence

Separate single observations on the large fixture used `bench/telemetry.py`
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
  the largest header run corresponds to about 1.65 million monthly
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
