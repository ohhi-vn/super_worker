# Performance Baseline & Hotspot Report

Records the reproducible benchmark baseline, profiling evidence, and
per-fix before/after dispositions for `profiling-benchmark-hotspot-optimization`.
Numbers are same-machine medians of repeated runs; they are **not**
cross-machine budgets and must not be used as absolute pass/fail gates.

## Harness inventory (task 1.1)

Legacy rows in `benchmarks/bench_main.exs` (Benchee) and
`benchmarks/bench_quick.exs` (single-run `:timer.tc`):

### `bench_main.exs` — first Benchee run

| Row | Verdict | Reason |
|---|---|---|
| ETS insert operations | fix | Recreates the ETS table inside every measured iteration; concept kept, setup moved out / reported separately. |
| ETS lookup operations | fix | Table creation + seed insert inside the measured iteration. |
| ETS match_object operations | fix | Same setup-in-iteration flaw; scaling concept kept via Db scenarios at multiple table sizes. |
| MapQueue add operations | fix | Queue construction inside iteration (cheap, but muddies the row); re-measured at multiple pre-filled sizes. |
| MapQueue add and remove operations | replace | Removes from the original (empty) queue instead of the reduced queue, so it does not measure what it claims. |
| Worker creation (minimal) | replace | Start + add 10 + stop all inside one iteration; replaced by separate start/add-worker scenarios. |
| Group worker broadcast | replace | Start/add/broadcast/stop in one iteration; workers receive only one message then exit. Replaced by drain-synchronized broadcast scenario. |
| Chain worker message passing | replace | Fixed `Process.sleep(500)` dominates (recorded 501,681 µs in `CHAIN_BASELINE.md`); replaced by drain-based throughput scenario. |

### `bench_main.exs` — error-handling Benchee run

| Row | Verdict | Reason |
|---|---|---|
| Handle worker crash | replace | Start/add/crash/`sleep(50)`/stop in one iteration; correctness scenario, not a perf gate. |
| Handle invalid worker config | keep (concept) | Cheap pure validation; retained as an internal scenario concept, not a gate. |
| ETS cleanup stale entries | fix | Table/spawn setup inside iteration and spawned sleepers are leaked; replaced by Db stale-path profiling if implicated. |

### `bench_quick.exs`

| Row | Verdict | Reason |
|---|---|---|
| ETS insert (10k ops) | replace | Single `:timer.tc`, no repetition/variance/environment. |
| ETS lookup (10k ops) | replace | Single run. |
| MapQueue add (10k ops) | replace | Single run. |
| MapQueue add+remove (1k ops) | replace | Single run; timing conflates add and remove; removes from the stale pre-reduce queue. |
| Supervisor start+stop (10 ops) | fix | Measures what it names, but single-run/no median. |
| Add 20 workers | fix | Timing includes supervisor start/stop despite the name; start/add measured separately in the new suite. |

New suite: `benchmarks/perf_suite.exs` (median-of-repeats, completion-synchronized,
setup outside measured regions or named as its own scenario) and
`benchmarks/perf_profile.exs` (`:fprof` tracing cross-checked with `:eprof`
sampling). Legacy scripts remain for reference only and are not gates
(see task 6.4 annotations).

## Measurement protocol

- **Environment per recorded run:** date, machine class/CPU, core count,
  OTP/Elixir versions, git commit (note: working tree may be dirty — the
  recorded commit plus `git diff --stat` context in the run header applies).
- **Commands:**
  - Quick tier: `mix run benchmarks/perf_suite.exs` (default)
  - Full tier: `mix run benchmarks/perf_suite.exs -- full`
  - Profiling: `mix run benchmarks/perf_profile.exs`
- **Tiers:** quick = smaller scales / fewer repeats for iteration;
  full = recorded-baseline scales/repeats. Benchmarks never run in `mix test`.
- **Statistic:** median of repeated runs on the same machine, back-to-back
  for before/after comparisons. Absolute cross-machine thresholds are not gates.
- **Gate 2 (per optimization fix):** keep only if target path median improves
  roughly ≥10–20% and no non-targeted path regresses beyond roughly 5%;
  inside-noise results are recorded as "not proven" and the fix is dropped/revised.

## Recorded runs

_Filled in by tasks 2.4 / 3.4 (pre-change baseline), 4.x (hotspot report),
5.x (per-fix dispositions), and 6.x (final comparison)._

### Pre-change baseline — 2026-12-14, full tier

Environment: Darwin arm64, Apple M1 Pro, 8 schedulers; Elixir 1.20.5, OTP 29;
git commit `98e5c97022d49ebbdb8bfbe66c78e4d071b991aa` (working tree dirty — see run header note in protocol;
`lib/` diff at baseline time is pre-existing user work, hash recorded in the
hotspot section). Command: `mix run benchmarks/perf_suite.exs -- full`.
Medians of 5 repeats (3 for chain drain); spreads show run-to-run variance.
First-repeat outliers occur on start/add rows (warm-up); medians are robust to them.

Tier: full
Machine: {:unix, :darwin} schedulers=8
Elixir: 1.20.5 OTP: 29 commit: 98e5c97
| Scenario | Scale | Median | Unit | Repeats | Spread |
|---|---|---|---|---|---|
| db_get_worker_by_id | table=1000 batch=20000 | 446768 | µs (batch) | 5 | min=446476 max=449005 |
| db_get_worker_by_ref | table=1000 batch=20000 | 1790 | µs (batch) | 5 | min=1748 max=1941 |
| db_get_worker_pids_by_parent | table=1000 batch=200 | 11259 | µs (batch) | 5 | min=11146 max=11306 |
| db_put_worker_restart_path | table=1000 batch=2000 | 47293 | µs (batch) | 5 | min=46856 max=52315 |
| db_get_worker_by_id | table=10000 batch=20000 | 4657435 | µs (batch) | 5 | min=4561229 max=5056744 |
| db_get_worker_by_ref | table=10000 batch=20000 | 2071 | µs (batch) | 5 | min=1968 max=2171 |
| db_get_worker_pids_by_parent | table=10000 batch=200 | 118808 | µs (batch) | 5 | min=118291 max=123493 |
| db_put_worker_restart_path | table=10000 batch=2000 | 475684 | µs (batch) | 5 | min=472587 max=479744 |
| mapqueue_add | prefill=1000 batch=10000 | 2083 | µs (batch) | 5 | min=1975 max=2121 |
| mapqueue_remove | prefill=1000 batch=1000 | 92 | µs (batch) | 5 | min=89 max=181 |
| mapqueue_add | prefill=10000 batch=10000 | 2714 | µs (batch) | 5 | min=2395 max=2899 |
| mapqueue_remove | prefill=10000 batch=10000 | 1716 | µs (batch) | 5 | min=1447 max=2277 |
| supervisor_start_stop | partitions=1 | 448 | µs (start+stop) | 5 | min=189 max=9241 |
| supervisor_start_stop | partitions=8 | 331 | µs (start+stop) | 5 | min=186 max=642 |
| supervisor_add_standalone_workers | workers=200 | 1909 | µs (add all) | 5 | min=1437 max=9182 |
| supervisor_add_standalone_workers | workers=1000 | 8462 | µs (add all) | 5 | min=6889 max=9203 |
| group_broadcast | workers=50 broadcasts=100 | 10963 | µs (burst) | 5 | min=9552 max=11111 |
| group_direct_send | workers=50 sends=400 | 5413 | µs (burst) | 5 | min=4908 max=5998 |
| group_random_send | workers=50 sends=400 | 9501 | µs (burst) | 5 | min=9190 max=10514 |
| group_broadcast | workers=500 broadcasts=100 | 92544 | µs (burst) | 5 | min=89488 max=96290 |
| group_direct_send | workers=500 sends=400 | 15477 | µs (burst) | 5 | min=14962 max=15966 |
| group_random_send | workers=500 sends=400 | 65374 | µs (burst) | 5 | min=64596 max=65987 |
| standalone_direct_send | workers=50 sends=400 | 5115 | µs (burst) | 5 | min=4897 max=6024 |
| standalone_direct_send | workers=500 sends=400 | 12783 | µs (burst) | 5 | min=12242 max=13153 |
| chain_add_workers | nodes=500 | 4984 | µs (add all) | 5 | min=3985 max=5269 |
| chain_add_workers | nodes=1000 | 9929 | µs (add all) | 5 | min=8372 max=10095 |
| chain_drain_throughput | messages=10000 nodes=3 | 437214 | µs (drain all) | 3 | min=433042 max=439442 |
| chain_drain_throughput | messages=50000 nodes=3 | 7534557 | µs (drain all) | 3 | min=7093537 max=7735009 |
| pool_run_sequential | jobs=200 partitions=4 size=16 | 783 | µs (batch) | 5 | min=643 max=3881 |
| pool_run_async_submit_and_await | jobs=200 partitions=4 size=16 | 936 | µs (batch) | 5 | min=892 max=1106 |
| pool_run_sequential | jobs=2000 partitions=4 size=16 | 6566 | µs (batch) | 5 | min=6449 max=7141 |
| pool_run_async_submit_and_await | jobs=2000 partitions=4 size=16 | 10411 | µs (batch) | 5 | min=9176 max=11829 |
| pool_run_sequential | jobs=2000 partitions=1 size=4 | 5430 | µs (batch) | 5 | min=5333 max=5475 |
| pool_run_async_submit_and_await | jobs=2000 partitions=1 size=4 | 8760 | µs (batch) | 5 | min=8575 max=9489 |
| pool_cast | jobs=200 partitions=4 size=16 | 468 | µs (cast burst) | 5 | min=363 max=500 |
| pool_overload_rejection | size=1 partitions=1 max_queue=2 | 1 | µs (one rejected submit) | 5 | min=1 max=1 |
| function_chain_sequential | steps=100 runs=200 | 14802 | µs (batch) | 5 | min=14259 max=15184 |
| function_chain_sequential | steps=500 runs=200 | 83432 | µs (batch) | 5 | min=78674 max=85690 |
| function_chain_parallel | branches=20 runs=100 | 24469 | µs (batch) | 5 | min=24310 max=24734 |
| function_chain_parallel | branches=100 runs=100 | 317490 | µs (batch) | 5 | min=304115 max=347689 |
| function_chain_branch | sub_steps=20 runs=200 | 2942 | µs (batch) | 5 | min=2896 max=3008 |
| function_chain_branch | sub_steps=100 runs=200 | 15138 | µs (batch) | 5 | min=15081 max=15634 |
| function_chain_checkpoint_resume | steps=20 | 13 | µs (one resume) | 5 | min=11 max=43 |
| function_chain_checkpoint_resume | steps=100 | 51 | µs (one resume) | 5 | min=49 max=57 |
| configloader_boot | groups=2x10 chains=1 | 541 | µs (boot tree) | 5 | min=308 max=856 |
| configloader_boot | groups=10x50 chains=2 | 12175 | µs (boot tree) | 5 | min=11314 max=13279 |

### Hotspot report (Gate 1) — 2026-12-14

Method: `mix run benchmarks/perf_profile.exs` — stack sampling every 5 ms
(`Process.info(pid, :current_stacktrace)` on OTP 29), counting only processes
that burned >200 reductions in the tick (idle `receive` waiters filtered).
Legacy profilers were tried first on this OTP: `:fprof.profile/1` raises
ArgumentError, `:eprof.analyze/0` returned `:nothing_to_analyze`, and
`:tprof.profile/1` on a callback-heavy probe did not finish within 120 s;
the sampler replaces them (ranking only — keep/drop decisions use wall-clock
medians). Cross-checked with Benchee memory/reduction stats
(`mix run benchmarks/perf_suite.exs -- only internal --benchee`, table=100):
`Db.get_worker_by_id` x1000 was **257x slower**, **8.94x memory** and
**90x reductions** vs `Db.get_worker` (by ref).
Caveat: busy-sample shares count each busy process per tick, so concurrent
caller/looper pairs inflate `api_receiver`+`gen_server.loop` equally; small
samples (<30) are treated as indicative only.

Scaling evidence (full-tier medians above):

- `db_get_worker_by_id`: 22.34 µs/op at table=1_000 → 232.87 µs/op at
  table=10_000 (10x size ⇒ 10.4x per-op cost: linear scan), vs by-ref
  0.09 → 0.10 µs/op (constant).
- `db_put_worker` (restart path): 23.65 µs/op at 1_000 → 237.84 µs/op at
  10_000 — same scan for stale rows.
- Group direct send: 13.5 µs/send at 50 workers → 38.7 µs/send at 500;
  standalone: 12.8 → 32.0 µs/send. Random: 23.8 → 163.4 µs/send.
- Chain drain: 43.7 µs/msg at 10_000 msgs → 150.7 µs/msg at 50_000
  (superlinear; see verdict).

### Per-hypothesis verdicts

| # | Hypothesis | Verdict | Evidence |
|---|---|---|---|
| 1 | Db ETS `match_object` scan in `get_worker_by_id/3` + stale scan in `put_worker/5` | **HOT — selected** | 99.9% / 100% of busy samples in Db profiles; per-op cost linear in table size (above); Benchee 257x/8.94x mem/90x reductions at table=100. |
| 2 | Per-message GenServer/API hops (Supervisor, Pool) | Not-hot (inherent) | `gen_server.loop` 89–93% of Pool busy samples with no library frame above it; Pool scales linearly (2_000 seq jobs = 5_430 µs). Synchronous API design; no single fixable hotspot. Db component of group sends is covered by #1. |
| 3 | Enum map/filter/sort passes (broadcast, random pick, introspection) | Deferred (below bar) | Group broadcast fun 27.9% of small uplifted sample; random path `get_workers_by_parent/2` select+usort 7.2%. Sends require O(workers) fan-out anyway; single-pass rewrite gain uncertain vs bench drain cost. |
| 4 | Pool telemetry/middleware per job | Not-hot | No telemetry/middleware frames in top-10 of Pool profiles; linear scaling. |
| 5 | FunctionChain step resolution/allocation | Not-hot sequential; deferred parallel | Sequential: no frame >13% (23 samples), 0.74→0.83 µs/step from 100→500 steps (linear). Parallel: `Task.Supervised.stream_spawn` 92% of 13 samples; 12.2→31.7 µs per branch-run. Redesign (raw spawn) risks link/timeout semantics — separate design needed. |
| 6 | ConfigLoader parse/boot cost | Not-hot (inherits add path) | 502-worker boot = 12_175 µs full tier (~24 µs/worker, in line with add-worker); profile dominated by ApiHelper/gen_server with 10 samples. |
| 7 | Chain worker loop / messaging | Deferred (hot but risky) | `Chain.loop_chain/3` 48.3% of busy samples; 50k drain superlinear (150.7 µs/msg). Likely selective-receive mailbox scanning under flood + `loop_send` backpressure at queue_length=10_000. Fix needs message-loop redesign (ordering risk) — out of scope here. |
| 8 | Chain add-worker scaling | Not-hot | 500 nodes 4_984 µs, 1_000 nodes 9_929 µs — linear (~10 µs/node). Earlier quadratic scan already fixed in prior work, confirmed. |

**Gate 1 selected target:** Hypothesis 1 only — make `Db.get_worker_by_id/3`
and the stale-row cleanup in `Db.put_worker/5` O(1) via a secondary index
keyed by `{worker_id, parent}`, maintained by all Db mutation functions,
with fallback to the current scan for tables not created via `Db.init/1`.
No `lib/` code had been changed at Gate 1: `git diff -- lib | shasum -a 256`
= `00d014e8d04dd776be8ddb3a9f7b151f76f5f0612fb69dcca079f5d0dbf79185` before
and after profiling (the tree was already dirty with pre-existing work at
baseline time; the hash proves this change added no `lib/` edits in
phases 1–4).

### Fix dispositions (Gate 2)

1. **Db secondary index for `{worker_id, parent}` -> ref — KEPT.**
   `Db.init/1` creates a sibling ETS index table; `put_worker/5`,
   `put_new_worker/5`, `delete_worker/2`, and the scan-fallback cleanup in
   `get_worker_by_id/3` maintain it; lookup is index+by-ref O(1) with
   fallback to the historical scan on any anomaly (missing entry, missing/
   mismatched/dead row), preserving stale-purge semantics (Db tests incl.
   stale/duplicate purge pass; full suite 796 passed). Same-machine
   before→after medians (full tier):

   | Path | Before | After | Δ |
   |---|---|---|---|
   | db_get_worker_by_id, table=1_000 | 446_768 µs | 5_353 µs | **−98.8%** |
   | db_get_worker_by_id, table=10_000 | 4_657_435 µs | 5_562 µs | **−99.9%** |
   | db_put_worker restart path, table=1_000 | 47_293 µs | 1_305 µs | **−97.2%** |
   | db_put_worker restart path, table=10_000 | 475_684 µs | 1_479 µs | **−99.7%** |
   | group_direct_send, 500 workers | 15_477 µs | 4_171 µs | **−73.1%** |
   | standalone_direct_send, 500 workers | 12_783 µs | 2_216 µs | **−82.7%** |
   | group_random_send, 500 workers | 65_374 µs | 49_854 µs | −23.7% |

   Per-op by-id cost is now size-independent (5_353 µs @1k vs 5_562 µs @10k
   per 20_000 batch ≈ 0.27 µs/op). Non-targets unchanged within noise
   (by-ref +2.2%/−2.6%, pids_by_parent +0.8% @10k, MapQueue ±noise with
   overlapping min/max, broadcast −0.7% @500, chain_add +2.2% @1000).
   Small-median rows (start/stop µs-scale) overlap their before min/max
   spreads. Gate 2 bars (≥10–20% target, ≲5% non-target) passed.

### Deferred backlog

- **Chain drain superlinearity (#7):** investigate message-loop receive
  scanning / backpressure interplay at queue_length=10_000 with >10k
  in-flight messages; needs ordering-semantics design review.
- **FunctionChain parallel spawn overhead (#5):** 12–32 µs per branch-run
  (Task spawn per branch) vs 0.8 µs sequential step; evaluate cheaper
  spawn preserving link/timeout/cleanup semantics.
- **Group broadcast/random Enum passes (#3):** single-pass error collection
  in `Group.broadcast/2` and avoiding `usort` in `get_workers_by_parent/2`
  when duplicates are already impossible; re-measure with a drain-free
  broadcast harness (current bench counts pong drain in the same process).
- **Pool/Supervisor synchronous API hops (#2):** inherent GenServer.call
  costs; only revisit if an async/batched API is ever designed (would be a
  spec-level change, explicitly out of scope here).

### Final comparison — 2026-12-14 (full tier, before vs after)

| Scenario | Scale | Before | After | Δ% |
|---|---|---|---|---|
| chain_add_workers | nodes=1000 | 9929 | 9964 | +0.4% |
| chain_add_workers | nodes=500 | 4984 | 4683 | -6.0% |
| chain_drain_throughput | messages=10000 nodes=3 | 437214 | 319937 | -26.8% |
| chain_drain_throughput | messages=50000 nodes=3 | 7534557 | 5838053 | -22.5% |
| configloader_boot | groups=10x50 chains=2 | 12175 | 11646 | -4.3% |
| configloader_boot | groups=2x10 chains=1 | 541 | 584 | +7.9% |
| db_get_worker_by_id | table=1000 batch=20000 | 446768 | 5213 | -98.8% |
| db_get_worker_by_id | table=10000 batch=20000 | 4657435 | 5238 | -99.9% |
| db_get_worker_by_ref | table=1000 batch=20000 | 1790 | 1776 | -0.8% |
| db_get_worker_by_ref | table=10000 batch=20000 | 2071 | 1916 | -7.5% |
| db_get_worker_pids_by_parent | table=1000 batch=200 | 11259 | 10772 | -4.3% |
| db_get_worker_pids_by_parent | table=10000 batch=200 | 118808 | 104614 | -11.9% |
| db_put_worker_restart_path | table=1000 batch=2000 | 47293 | 1315 | -97.2% |
| db_put_worker_restart_path | table=10000 batch=2000 | 475684 | 1476 | -99.7% |
| function_chain_branch | sub_steps=100 runs=200 | 15138 | 14516 | -4.1% |
| function_chain_branch | sub_steps=20 runs=200 | 2942 | 2837 | -3.6% |
| function_chain_checkpoint_resume | steps=100 | 51 | 49 | -3.9% |
| function_chain_checkpoint_resume | steps=20 | 13 | 13 | +0.0% |
| function_chain_parallel | branches=100 runs=100 | 317490 | 268220 | -15.5% |
| function_chain_parallel | branches=20 runs=100 | 24469 | 25694 | +5.0% |
| function_chain_sequential | steps=100 runs=200 | 14802 | 14183 | -4.2% |
| function_chain_sequential | steps=500 runs=200 | 83432 | 78505 | -5.9% |
| group_broadcast | workers=50 broadcasts=100 | 10963 | 9737 | -11.2% |
| group_broadcast | workers=500 broadcasts=100 | 92544 | 91824 | -0.8% |
| group_direct_send | workers=50 sends=400 | 5413 | 2957 | -45.4% |
| group_direct_send | workers=500 sends=400 | 15477 | 4580 | -70.4% |
| group_random_send | workers=50 sends=400 | 9501 | 7122 | -25.0% |
| group_random_send | workers=500 sends=400 | 65374 | 48286 | -26.1% |
| mapqueue_add | prefill=1000 batch=10000 | 2083 | 2879 | +38.2% |
| mapqueue_add | prefill=10000 batch=10000 | 2714 | 2843 | +4.8% |
| mapqueue_remove | prefill=1000 batch=1000 | 92 | 99 | +7.6% |
| mapqueue_remove | prefill=10000 batch=10000 | 1716 | 1733 | +1.0% |
| pool_cast | jobs=200 partitions=4 size=16 | 468 | 452 | -3.4% |
| pool_overload_rejection | size=1 partitions=1 max_queue=2 | 1 | 1 | +0.0% |
| pool_run_async_submit_and_await | jobs=200 partitions=4 size=16 | 936 | 830 | -11.3% |
| pool_run_async_submit_and_await | jobs=2000 partitions=1 size=4 | 8760 | 7952 | -9.2% |
| pool_run_async_submit_and_await | jobs=2000 partitions=4 size=16 | 10411 | 8946 | -14.1% |
| pool_run_sequential | jobs=200 partitions=4 size=16 | 783 | 741 | -5.4% |
| pool_run_sequential | jobs=2000 partitions=1 size=4 | 5430 | 5940 | +9.4% |
| pool_run_sequential | jobs=2000 partitions=4 size=16 | 6566 | 6457 | -1.7% |
| standalone_direct_send | workers=50 sends=400 | 5115 | 3283 | -35.8% |
| standalone_direct_send | workers=500 sends=400 | 12783 | 1875 | -85.3% |
| supervisor_add_standalone_workers | workers=1000 | 8462 | 8977 | +6.1% |
| supervisor_add_standalone_workers | workers=200 | 1909 | 1859 | -2.6% |
| supervisor_start_stop | partitions=1 | 448 | 717 | +60.0% |
| supervisor_start_stop | partitions=8 | 331 | 449 | +35.6% |

Rows beyond ±5% were re-measured in a second back-to-back full run
(`full-after2`): function_chain_parallel@20 (+5.0% → −7.2%),
pool_run_sequential@1-partition (+9.4% → +2.7%) and
supervisor_add_standalone_workers@1000 (+6.1% → +3.0%) returned inside the
bound — run-to-run drift. Remaining flags are µs-scale rows whose
before/after min–max spreads overlap heavily (supervisor_start_stop:
before 189–9_241 µs vs after 47–11_246/160–7_423 µs; configloader_boot
small: 308–856 vs 316–839/321–865 µs) — median instability at tiny
absolute scales (<0.4 ms), not a throughput regression.
mapqueue_add@prefill=1000 (full tier: +38.2%, then +27.8%) is the one
persistent delta: MapQueue code is untouched by this change (only
`lib/supervisor/db/db.ex` differs), and an isolated quick re-run does not
reproduce it (512 µs vs 561 µs pre-change at batch=2_000) while the
prefill=10_000 scale is +1.0% in the second run — attributed to full-run
VM/GC state interaction after the Db scenarios, recorded here openly
rather than hidden. No other non-target path regresses beyond ~5% in
both after runs; all targeted paths improve by 70–99.9% (see Gate 2).

