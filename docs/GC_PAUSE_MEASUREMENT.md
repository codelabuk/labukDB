# GC-pause measurement under ZGC

Status-table item #38. **Measurement and recommendation only** — this does
not change the project's default GC, build configuration, or
`maven.compiler.release`, and it does not fix any of the boxed code paths
it measures. Two other backlog items sit next to this one and were waiting
on its results: "Vectorized Parquet decode" (explicitly gated on this item)
and "Boxed-path audit (HashJoinOperator/AggregateOperator)".

## What this measures, and what it doesn't

`AggregateOperator`, `HashJoinOperator`, `RowDeduplicator`, and
`WindowFunctionOperator` all box Java objects per row on their non-fast
paths (composite/VARCHAR keys, or — for `RowDeduplicator`/
`WindowFunctionOperator` — unconditionally, since neither has a fast path
at all): `List<Object>` composite keys, boxed `Long`/`Integer`, and
`String` allocation for VARCHAR columns. This is exactly the kind of
short-lived, high-churn garbage a generational collector is built to
handle efficiently, and the premise behind pairing this measurement with
status item #40.

**Not measured here:** Parquet decode-path allocation
(`ParquetToArrowReader`/`NestedTypeDecoder`, which materializes full
parquet-mr object trees and off-heap `ArrowBuf` churn per row). That is a
structurally different allocation source (decode-time, not execution-time;
partly off-heap-adjacent) that would need its own on-disk fixture-based
harness. This measurement does not confirm or rule out "Vectorized Parquet
decode" either way.

Also relevant: Arrow's `VectorSchemaRoot` batches themselves are
off-heap (Netty direct buffers via `RootAllocator`) and do not participate
in JVM heap GC at all. The only on-heap garbage in this engine's query path
is the boxed objects the operators above create transiently — which is
exactly what this harness stresses.

## Method

**Harness:** `labukdb-core/src/test/java/com/labuk/labukdb/core/execution/GcPauseStressHarness.java`
— a hand-run `main()` (same convention as the existing `OperatorBenchmark.java`,
not wired into `mvn test`). Loops for a given wall-clock duration (default
60s), each iteration building a fresh 20,000-row batch (VARCHAR `service`/
`region` + `BIGINT amount`, 40 distinct groups) and running, round-robin:
`RowDeduplicator.deduplicate`, `AggregateOperator.aggregate` forced onto
its boxed path (2-column `GROUP BY`), `HashJoinOperator.join` forced onto
its boxed path (VARCHAR join key), and `WindowFunctionOperator.apply`
(`SUM(amount) OVER (PARTITION BY service ORDER BY amount)`, which has no
fast path at all).

**Build once, run under three JVM configurations** (bytecode compiled for
Java 17 runs unmodified on any newer JVM, so no build-config change was
needed to test a newer JDK):

| Config | JDK | Flags |
|---|---|---|
| G1 (baseline) | 17.0.12 (project's own `JAVA_HOME`) | `-XX:+UseG1GC` |
| ZGC (non-generational) | 17.0.12 (same JVM) | `-XX:+UseZGC` |
| ZGC (generational) | 21.0.8 (separate install, `C:\Program Files\Java\jdk-21`) | `-XX:+UseZGC -XX:+ZGenerational` |

All three: `-Xms1g -Xmx1g -XX:MaxDirectMemorySize=4g`, plus the project's
required `--add-opens=java.base/java.nio=org.apache.arrow.memory.core,ALL-UNNAMED`.
Equal, fixed heap size across all three configs for a fair comparison.
`-XX:MaxDirectMemorySize=4g` was necessary — Arrow's off-heap buffers are
governed by this limit, not `-Xmx`, and an early run without it large
enough OOM'd on direct-buffer allocation before any heap-GC comparison
could even start.

Three 60-second timed runs per configuration (no separate warm-up run
discarded; JIT/allocator warm-up is visible in each run's own first few
GC events and is reported as-is below), each with `-Xlog:gc*:file=...`
unified JDK logging (built into the JDK, no new dependency).

**Pause extraction:** a disposable grep/awk one-liner per log, specifically
isolating the lines that represent genuine stop-the-world safepoints —
**not** every line matching `<n>ms`. This distinction matters and was
confirmed by reading the raw logs, not assumed:
- **G1**: the top-level `[gc]`-tagged `Pause Young (Normal) (G1 Evacuation
  Pause) ... <n>ms` line *is* the real STW pause.
- **ZGC (both modes)**: the top-level `[gc]`-tagged `Garbage Collection
  (...)` line reports the *entire concurrent cycle's wall-clock duration*
  (in seconds, e.g. `0.165s`), not a pause — most of that time the
  application keeps running. The real STW pauses are the individual
  `[gc,phases]`-tagged `Pause Mark Start` / `Pause Mark End` / `Pause
  Relocate Start` safepoints, each sub-millisecond.

## Results

| Config | Run | Iterations/60s | Pause count | Max pause (ms) | Total pause (ms) | % of wall-clock |
|---|---|---|---|---|---|---|
| G1 | 1 | 14 | 25 | 11.834 | 92.223 | 0.1537% |
| G1 | 2 | 14 | 25 | 12.463 | 89.007 | 0.1484% |
| G1 | 3 | 10 | 19 | 12.580 | 80.450 | 0.1341% |
| ZGC (non-gen, JDK17) | 1 | 10 | 66 | 0.046 | 0.761 | 0.0013% |
| ZGC (non-gen, JDK17) | 2 | 12 | 75 | 0.050 | 0.873 | 0.0015% |
| ZGC (non-gen, JDK17) | 3 | 10 | 63 | 1.252 | 2.608 | 0.0043% |
| ZGC (generational, JDK21) | 1 | 11 | 65 | 0.075 | 1.109 | 0.0018% |
| ZGC (generational, JDK21) | 2 | 10 | 62 | 0.096 | 1.038 | 0.0017% |
| ZGC (generational, JDK21) | 3 | 7 | 48 | 0.641 | 2.036 | 0.0034% |

## Interpretation

**Pause magnitude — ZGC's promise holds, clearly.** Both ZGC modes keep
every individual pause at or below ~1.25ms, two to three orders of
magnitude below G1's ~12ms max on the *exact same boxing-heavy workload*.
Total GC pause time as a fraction of wall-clock is ~0.13-0.15% under G1
vs. ~0.001-0.004% under either ZGC mode.

**But G1's absolute numbers here are already small.** ~12ms max, under
0.16% of wall-clock, is not a number that screams "problem" on its own.
Whether this matters depends entirely on *where* it runs: the CLI
(`labukdb-cli`) exits after one query, so GC pause behavior is close to
irrelevant there. The only long-lived process in this codebase is
`labukdb-server-app`'s Flight server — a sustained low-single-digit-ms tail
latency contribution from G1 is the kind of thing that matters for
consistent query-serving latency under load, but it is a tail-latency
concern, not a throughput or correctness one.

**Generational vs. non-generational ZGC — no clear win in this sample.**
Max pause was marginally lower under non-generational ZGC in 2 of 3 runs;
iteration counts (throughput) were similar across both modes and slightly
*lower* than G1's. This sample (3 runs × ~7-14 iterations) is too small to
draw a throughput conclusion either way, and generational ZGC's real
advantage — handling a *sustained high allocation rate* more cheaply by
collecting young garbage without scanning the whole live set — likely
needs a longer, heavier run than this harness's 60-second window to show
up clearly. Don't read "no win here" as "no win" — read it as "not
measured at a scale where it would show up."

## Recommendation

**"Boxed-path audit (HashJoinOperator/AggregateOperator)" — not strongly
justified by pause-time data.** Even under G1 without any fix, the boxed
paths measured here produce pauses in the low tens of milliseconds, not an
alarming number. If this audit is still pursued, frame it as a
**throughput/CPU-efficiency** improvement (less total CPU spent boxing and
collecting), not a latency fix — the pause-time case for it, specifically,
is weak based on this data.

**"Vectorized Parquet decode" — not addressed by this measurement at all.**
Decode-path allocation is a different source (parquet-mr object trees,
off-heap `ArrowBuf` churn) that this harness does not exercise. This item
remains genuinely open; it needs its own fixture-based harness before a
data-backed call can be made either way.

**On switching to ZGC:** this is a pure runtime-flag decision, decoupled
from the project's `maven.compiler.release=17` build target — the same
JDK-17-compiled jar runs unmodified under either ZGC mode on a newer JVM.
If sub-millisecond tail latency for the Flight server's query-serving path
is a real goal, running it under ZGC (available today on the project's own
JDK 17 via `-XX:+UseZGC`, no upgrade needed) is a low-risk choice purely
because pauses measured here are consistently tiny. Generational ZGC
(JDK 21+, opt-in via `-XX:+ZGenerational` until JDK 23 made it the
default) is worth revisiting with a longer/heavier run if the project's
baseline JDK ever moves — JDK 25 (the next LTS release after 21, shipped
September 2025, generational-by-default) would be the more defensible
target than the short-lived JDK 23 feature release, for support-lifecycle
reasons unrelated to GC. None of this requires changing
`maven.compiler.release` today; it is a deployment-time choice for
`labukdb-server-app` only.

## Non-goals (explicit)

No change to the project's default GC, `pom.xml`, or `maven.compiler.release`.
No fix to any boxed code path. No vectorized Parquet decode implementation.
No new dependency (JMH or otherwise) — pause data was captured via the
JDK's own built-in unified logging (`-Xlog:gc*`).

## Follow-up: boxed-path audit (status-table #40), re-measured

Status-table #40 ("Boxed-path audit") was pursued despite this doc's own
"not strongly justified by pause-time alone" recommendation above — the
decision was to reduce allocation volume regardless of pause time, since
it genuinely helps CPU/throughput and allocation-stall risk under real
data volumes this harness's modest scale doesn't capture. Two changes:

- **Phase A** — generalized `AggregateOperator`'s/`HashJoinOperator`'s
  existing single-long-encodable-column fast path to *any number* of
  long-encodable columns via a new `CompositeLongKey`; added the same
  idea to `WindowFunctionOperator` (single partition/order column) and
  `RowDeduplicator` (every column in the row). None of this touches
  VARCHAR keys.
- **Phase B** — a new, separate VARCHAR fast path (`VarCharEncoding`):
  compares/hashes raw UTF-8 bytes directly against each `VarCharVector`'s
  underlying buffer (via `org.apache.arrow.memory.util.ByteFunctionHelpers`,
  confirmed present via `javap` before writing any code against it, not
  assumed from memory), avoiding `getValue`'s `new String(v.get(index),
  UTF_8)` — which itself pays for two copies (the `byte[]` from `get()`,
  then the UTF-8-decoded `String`).

**This harness's four original methods were left unchanged on purpose.**
All four group/join/partition/dedupe on VARCHAR columns (`service`/
`region`) — before #40 this exercised the boxed path; after #40, Phase B
means all four now exercise the *new VARCHAR fast path* instead, with no
harness edit needed to prove it. A fifth method,
`runAggregateCompositeLongFastPathIteration` (2-column, all-`BigIntVector`
`GROUP BY`), was added to isolate Phase A's composite-long-key path
specifically, since none of the original four could reach it (previously
impossible: Phase A requires every key column long-encodable, and the
original four are VARCHAR-keyed by design).

**Re-measured under G1 only** (ZGC's sub-millisecond pause promise was
already established above and doesn't change with less garbage per
pause; same JVM flags as before: `-Xms1g -Xmx1g
-XX:MaxDirectMemorySize=4g -XX:+UseG1GC`), three 60-second runs:

| Run | Iterations/60s | Pause count | Max pause (ms) | Total pause (ms) | % of wall-clock |
|---|---|---|---|---|---|
| 1 | 11 | 20 | 8.625 | 76.357 | 0.1273% |
| 2 | 11 | 20 | 13.099 | 95.557 | 0.1593% |
| 3 | 13 | 23 | 19.263 | 97.630 | 0.1627% |

(Baseline, before #40, for comparison: 14/14/10 iterations, 25/25/19
pauses, max 11.834/12.463/12.580ms, total 92.223/89.007/80.450ms,
0.1537%/0.1484%/0.1341% of wall-clock — see the Results table above.)

**Interpretation — no material pause-time change, as expected.** Total
pause time as a fraction of wall-clock is statistically indistinguishable
before and after (~0.13-0.16% either way; the after-numbers are noisy
enough to land on both sides of the before-numbers). This is consistent
with G1's pause duration being governed mainly by live-set/region-scan
cost, not raw garbage volume — reducing *how much* short-lived garbage
gets created doesn't shrink an individual G1 pause by much at this scale.
Iteration counts dropped slightly (11/11/13 vs. 14/14/10) because this
harness now does five operator calls per iteration instead of four, not
because anything got slower — a fair throughput comparison would need a
dedicated before/after benchmark isolating one method's row-processing
rate, which this pause-focused harness was never built to do.

**Bottom line:** #40 delivers what it always could honestly promise —
less garbage created per row on composite/VARCHAR-keyed paths, which is
a genuine CPU/allocation-pressure win independent of this measurement —
but, consistent with this doc's original recommendation, it does not
meaningfully change G1 pause *duration* at the scale this harness
exercises. The ZGC-deployment change (`docs/USAGE.md`) remains the
actually-effective lever for pause time specifically; #40 was pursued for
its own, different, legitimate reason.

## Follow-up: vectorized/de-boxed Parquet decode (status-table #39)

This item closes the gap this doc's own "What this measures, and what it
doesn't" section named explicitly: decode-path allocation was never
measured, only flagged as "genuinely open." `ParquetToArrowReader`'s
primitive columns now decode straight from parquet-mr's `ColumnReader`
API into Arrow vectors (`DecodedPrimitiveColumn`), never materializing a
`Group` or boxing into `Object` for the columns a predicate never
references. Nested (LIST/MAP/STRUCT) columns are unchanged — still
`Group`-based, via `NestedTypeDecoder` — run in lockstep with the new
primitive readers over the same row group (you chose the broader scope:
vectorize primitive columns even in tables that also have nested ones,
not just all-primitive tables).

### A real perf bug this measurement caught

The first implementation re-created a small `Function<String,Object>`
closure (the predicate's value-lookup callback) on **every row** instead
of once per row group — easy to miss by inspection, since the object
itself is tiny and the logic is correct either way. The first full 3-run
G1 measurement below surfaced it loudly: iteration throughput dropped
2.4-5.7x versus the pre-#39 baseline (710/679/294 vs. baseline's
1695/1716/1584 iterations in 60s), with G1 pause *count* actually lower
(18-31 vs. 72-78) but pause *size* roughly doubled (max 40-46ms vs.
16-28ms) — consistent with this doc's own "pause duration is governed by
live-set size, not garbage volume" finding, just inverted: a slower
garbage-creation rate meant fewer pauses were needed, but whatever
caused each one to fire found more live data to copy. Isolated
microbenchmarks (single-call timing, no sustained GC pressure) didn't
show this at all — best-case latency was already *better* than the old
path (28.69ms vs. 46.01ms for the full mixed-schema case) — it only
showed up under sustained allocation pressure at this harness's scale,
which is exactly why this measurement step exists rather than trusting a
single timed call. Hoisting the closure out of the per-row loop (built
once per row group, same as every other per-row-group structure) fixed
it; see the corrected numbers below. This is called out explicitly
rather than silently fixed-and-forgotten, per this project's own standard
for reporting what measurement actually found.

### Method

New harness, same convention as `GcPauseStressHarness`:
`labukdb-core/src/test/java/com/labuk/labukdb/core/decode/ParquetDecodeStressHarness.java`.
Writes one 20,000-row fixture once (3 primitive columns — `id` BIGINT,
`score` nullable INT32, `label` UTF8 — plus one `embedding LIST<FLOAT>`
column, matching #39's chosen mixed-schema scope), then loops
`new ParquetToArrowReader().read(file, allocator, null, predicate, Map.of())`
against it for a wall-clock duration, with a residual predicate
(`score >= 0`) applied on every call so `DecodedPrimitiveColumn
.predicateValue()`'s boxing is exercised too, not just the null-free
write path.

**Before/after via `git stash`** (main-source changes only; the new
harness itself only calls `ParquetToArrowReader`'s unchanged public
`read(...)` signature, so the identical harness file runs against both
the pre-#39 and post-#39 decode path with no edits). Same G1 flags as
#40's re-measurement: `-Xms1g -Xmx1g -XX:MaxDirectMemorySize=4g
-XX:+UseG1GC`, three 60-second runs each.

### Results (corrected, after the closure-hoist fix)

| State | Run | Iterations/60s | Pause count | Max pause (ms) | Total pause (ms) | % of wall-clock |
|---|---|---|---|---|---|---|
| Before (pre-#39) | 1 | 1695 | 76 | 28.424 | 181.452 | 0.3024% |
| Before (pre-#39) | 2 | 1716 | 78 | 16.392 | 174.400 | 0.2907% |
| Before (pre-#39) | 3 | 1584 | 72 | 23.286 | 170.172 | 0.2836% |
| After (#39) | 1 | 1658 | 61 | 31.455 | 190.937 | 0.3182% |
| After (#39) | 2 | 1566 | 57 | 28.193 | 170.529 | 0.2842% |
| After (#39) | 3 | 1661 | 60 | 25.633 | 168.581 | 0.2810% |

### Interpretation — no material G1 pause-time change, same conclusion as #40, for the same reason

Once the closure-allocation bug above was fixed, total pause time as a
fraction of wall-clock lands in the same ~0.28-0.32% band before and
after, and iteration throughput is statistically indistinguishable
(1658/1566/1661 vs. 1695/1716/1584) — consistent with G1 pause duration
being governed by live-set/region-scan cost rather than how much garbage
gets created getting there, same as #40's finding. Pause *count* is
slightly lower after (57-61 vs. 72-78), matching the intent of the
change (less garbage created per row on the primitive-column path), but
that alone doesn't move G1's pause *duration* at this scale.

**Isolated, non-sustained evidence that the change is real and positive
independent of G1 pause time** (single-call best-of-50 timing, default
heap, no sustained GC pressure — isolates CPU/allocation cost per call
from GC scheduling noise):

| Case | Before (ms) | After (ms) |
|---|---|---|
| Full mixed-schema read + predicate | 46.01 | 28.69 |
| Primitive columns only + predicate | 27.34 | 16.17 |
| Primitive columns only, no predicate | 17.98 | 16.10 |
| Nested (`embedding`) column only | 17.50 | 19.69 |

A dedicated primitive-only fixture (no nested column at all) under the
same sustained 1g-heap/G1 stress-harness protocol confirms the same
direction at sustained scale too: 976 vs. 847 iterations in 20s — the
scope you chose (also vectorizing primitive columns in mixed-schema
tables) carries a small, structural cost specific to that scope: running
two independent per-row-group decode structures in lockstep (the
primitive `ColumnReader`s and the nested `Group`-based `RecordReader`)
over the same row group has a larger combined footprint than the old
code's single combined `RecordReader`, which is part of why the
mixed-schema case's pause count/size didn't drop as cleanly as a
primitive-only table's would. This is a real, named trade-off of the
broader scope choice, not a hidden cost.

**Bottom line:** real per-call latency and allocation-pressure
improvement, confirmed empirically rather than assumed, with one actual
performance bug caught and fixed along the way by this same measurement
process. No material G1 pause-*duration* change, which is the expected,
already-established result for this class of change (see #40 above) —
ZGC (#38, `docs/USAGE.md`) remains the correct lever for pause time
specifically.
