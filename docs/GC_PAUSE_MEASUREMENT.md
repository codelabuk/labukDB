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
