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
