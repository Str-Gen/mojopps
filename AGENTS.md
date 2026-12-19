# Working on mojopps

Start with [the CLI guide](README.md) and `pixi task list`. The two Pixi
manifests lock Mojo 1.3 and MAX 26.8. The root build initializes missing
submodules. After switching revisions, `git submodule status` shows whether
the checked-out dependencies match the pinned commits.

## Code map

- `src/main.mojo` selects the backend, output schema and memory plan.
  `options.mojo` parses the command line and aggregates file statistics.
  `capture.mojo` frames the input. `framing.mojo` accelerates a subset of
  classic pcap. The CPU and GPU both use `packet.mojo` to decode packets.
- `session.mojo`, `features.mojo` and `history.mojo` hold shared flow logic.
  Host execution uses `table.mojo`. Device execution uses `device.mojo`,
  `group.mojo` and `reduce.mojo`. The UNSW application parser and lookahead
  live in `application.mojo` and `unsw.mojo`.
- `schema.mojo` names columns. `export.mojo` projects values into a common
  writer for CSV and typed Parquet. Check both full and clean projections.
  `decimal_bytes.mojo` uses Mojo 1.3’s internal Dragonbox conversion. On
  compiler upgrades run `pixi run --locked test-decimal` before timing CSV.
  Keep the `Metrics` choice in sync with exported fields. If a new schema
  needs TCP intervals, check storage in both `Entry` and the GPU workspace,
  plus the CPU/GPU update paths and Float64 capability guard.
- `packages/flywheel` builds independently. Its small transport API is
  documented in [the package guide](packages/flywheel/README.md).
- `rf-offline-processing` is the [upstream reference snapshot](rf-offline-processing/README.md).
  Its revision and original fixtures make differential tests reproducible.

## Invariants worth checking

- A speculative frame boundary is usable only when its predecessor ends
  there. Fall back before publishing a row if indexing is ambiguous.
- Frame.extent combines a bounded captured length and optional record
  flags. Use `captured()` for pointer bounds. Never extend reads to an IP
  or wire length. Check inference separately with `tests/compare_lengths.py`.
- Compare complete bidirectional keys after hashing. Preserve capture order
  within a key and apply scan events from every record, even skipped packets.
  The UNSW watermark additionally orders completed connections across keys.
- A registered allocation must stay at the same address through queued work
  and deferred unregistration. Drain reads before reusing a Flywheel slot.
- Use `--stats` to check which path ran. For a device-only reduction test,
  `bench/run.py --require-gpu` rejects partial or complete host aggregation.
  With `--gpus 2` it also requires work on both devices. Validate exchange
  policies in `src/exchange.mojo` with the [native probes](bench/hardware.md).
  Run the differential scripts with `--backends gpu --gpus 2` on a pair.
  Add `--gpu-routing compact` for the stable split in `partition.mojo`.
  `--gpu-routing split` also parallelizes `ingest.mojo`. Reconcile
  clocks before projecting events onto both owners. A failed speculative
  read must replay the original descriptor before emitting any rows.
  Run `pixi run --locked test-clock` when changing the scan summaries or
  their readback. A maximum can skip work. Only an actual record in
  capture order can advance the deadline. Account for the maxima and
  any extra timestamp buffer together.
  Run `python tests/compare_multi.py` for repeated and trailing scans,
  collisions and host spill on both peer-capable and staged paths.

- Run `pixi run --locked test-framing` after changes to segment inspection
  or rank calculation. Its chain test covers adjacent false starts across
  a block boundary, a short destination and reuse after refusal.
  The warp must agree on the first plausible header before its leader
  walks the chain. Check the same windows with
  `-D MOJOPPS_SCALAR_RESTARTS` for the one-lane search.
  Every lane participates in block scans. Reject
  the whole segment chain before any packet write on a bad link or
  insufficient room. The host may read ranks or reuse the scratch only
  after the stream has completed.

- Run `python tests/compare_replay.py` on one GPU and add `--gpus 2`
  on a pair. In `replay.mojo`, count complete key ranges and reserve for
  the largest owner before emitting anything. Keep the histograms and
  scatter in the same worker order, project every clock event, and keep
  sketch rank bits independent of the bits that choose an owner.
  Repeat with `--gpu-decode device` to check `device_replay.mojo` and
  both `--gpu-exchange peer` and `--gpu-exchange staged` on a pair.
  Both implementations obey the same `Distributor` contract. The device
  path must validate capacities before scattering, flush partial counters
  before overflow and fence transfers before reusing batch scratch.
  The leading pair retained during device counting needs exact checks
  against the histogram. Charge its full allocation to the budget, even
  when the valid prefix is smaller. On rejection replay from byte zero.

- Run `python tests/compare_tiled.py` and add `--gpus 2 --gpu-exchange peer`
  or `--gpus 2 --gpu-exchange staged` on a pair. Add `--tiled` to
  `tests/compare_parquet.py` for the six GPU schemas. In `tiled.mojo`,
  keep one exclusive link per capture. Drain it before resizing staging
  or returning from an exchange. Add `--require-staging-overlap` to the
  two-device staged test to require multiple slots on the large fixture.
  Keep the global scan threshold across tiles. Only a final file boundary
  can force shutdown. Every `Cursor` in `continuation.mojo` owns its state
  and intervals across tile launches. Probe immutable old representatives
  only. Each new representative is unique within a grouped tile. Include
  promotions, temporary stores and result arrays in `ledger.mojo` memory
  accounting. Reject a speculative file before the first published row.
  Run `pixi run --locked test-long` and repeat `tests/compare_long.py`
  with both exchanges. In `long_runs.mojo`, tags 3 through 255 each
  identify one verified key in this tile. Reuse only the unused tails
  of groups and order, align gather destinations for Packet, and return
  host state before the tile sweep. Include newly bound long keys in
  the final close grid even for a single tile. Run `pixi run --locked test-close`
  for both final copy paths. Only a leader can close the cursor or claim
  a row. All lanes must reach the shuffle, including rejected keys and
  the partial final group. Changes to `--stats`
  must keep benchmark gates strict for untagged fallback.

- Use `python tests/compare_tiled.py --require-split` after changing
  detailed statistics or session boundaries. Keep `_copy_core` and
  `side_runs` in sync with `Detailed.add[False]`, `Cursor.track` and
  `Direction.update`. Only the core pass touches interval histories and
  cross-direction bulks on the split path. Reuse spill tags only after
  `resume` has consumed them. An ordered suffix begins at the first
  uncertain packet. Its cursor must include the last accepted ordinal
  and both direction histories. Check the last scan even when the last
  packet of a key predates that scan.

- Use `python tests/compare_tiled.py --require-overlap --require-split`
  on one GPU with two available streams. A pending tile still owns its
  packets and scan positions. Only its fenced read scratch can move to
  the next tile. Reserve both packet allocations for reader growth, join
  both tasks on a refusal or exception and publish only after validation.
  The serial control uses `-D MOJOPPS_SERIAL_TILES`.

## Quick checks

```sh
pixi run --locked test-io                 # CPU, no Rust toolchain required
pixi run --locked check                   # CPU plus Rust and three Parquet readers
pixi run --locked check-gpu               # requires an accelerator
pixi run --manifest-path packages/flywheel/pixi.toml --locked test
```

Use `mojo format` in the locked environment on changed Mojo files.
The [benchmark guide](bench/README.md) explains how to generate local test
data under the ignored `build/` directory and compare equivalent outputs.
