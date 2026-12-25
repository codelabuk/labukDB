# labukDB — Architecture

Diagrams live under [`docs/diagrams/`](diagrams/) — Mermaid, rendered
natively by GitHub, no plugin needed. See [`docs/README.md`](README.md)
for the index.

---

## What this is

A from-scratch Java lakehouse engine that reads and writes both
**Delta Lake** and **Apache Iceberg** tables — the transaction log,
pruning, Parquet encode/decode, and the write path (append, upsert/MERGE
by key, compaction, vacuum, table creation, multi-writer concurrency)
are implemented directly against each format's real on-disk protocol,
not delegated to `delta-rs`, `delta-kernel`, DuckDB, or Spark. The one
deliberate exception is Iceberg's own commit/manifest machinery:
`iceberg-core` (the official Apache library) handles manifest-list/
manifest-file parsing directly, rather than hand-rolling Avro parsing
the way `log/` hand-rolled Delta's JSON log — Iceberg's metadata surface
is materially larger than Delta's, and re-deriving it from scratch
wasn't judged worth the effort relative to what it would teach.

Usable as an embedded Java library with no server (the DuckDB model), or
as a standalone Arrow Flight server any language with a Flight client
binding can connect to (the Postgres model) — both from the same
`labukdb-core` engine. A SQL layer sits on top of both, with a real
two-table join.

## Why this shape

Three decisions drive the whole layout:

1. **Stay Delta-protocol-compatible rather than invent a new format.**
   labukDB writes the same `_delta_log` protocol it reads — a table it
   writes stays readable by Spark, DuckDB, `delta-rs`, or Databricks, and
   a Spark-written table stays readable by labukDB. This turns "build a
   database" into "build a writer for a log format already understood as
   a reader."
2. **One `TableFormat` abstraction over both formats.** `format/TableFormat`
   normalizes a Delta or Iceberg snapshot to the same shape (schema,
   partition spec, file list), so `planner/`, `decode/`, and the SQL
   engine serve both without caring which one they're looking at.
3. **Keep the embeddable core dependency-light.** `labukdb-core` has no
   Flight/gRPC dependency — embedding it in-process doesn't pull in
   Netty/gRPC just because the project also offers a server mode.

## Two access modes, one engine

| Mode | Shape | Analogous to |
|---|---|---|
| Embedded library | Add `labukdb-core` (+ format modules) as a Maven dependency, call the Java API in-process | DuckDB — the engine lives inside your JVM process |
| Flight server | Run `labukdb-server-app`, connect from any language with an Arrow Flight binding | Postgres/MySQL — a separate process, network protocol |

## Modules

| Module | Packages | Depends on | Produces |
|---|---|---|---|
| `labukdb-core` | `log/`, `planner/`, `decode/`, `encode/`, `execution/`, `format/`, `query/`, `logical/`, `catalog/`, `storage/` | — | embeddable library jar |
| `labukdb-format-iceberg` | `IcebergTableFormat` (reads); `IcebergTableWriter`/`IcebergTableMerger`/`IcebergCompactor`/`IcebergVacuum`/`IcebergManifestCompactor` (writes/maintenance); `IcebergFileStats` (real column bounds, write + read side); path-based (`HadoopTables`) or catalog-based (`Catalog`/`TableIdentifier`, including REST catalogs via `IcebergRestConfiguration`) | `labukdb-core`, `iceberg-core` | library jar — optional for a pure `labukdb-core` embedder, required by `cli`/`flight` |
| `labukdb-flight` | `flight/` — `GetFlightInfo`/`DoGet`/`DoPut`/`ListFlights` | `labukdb-core`, `labukdb-format-iceberg` | library jar |
| `labukdb-server-app` | bootstraps `LabukDbServerApp` | `labukdb-core`, `labukdb-flight` | shaded standalone server jar |
| `labukdb-cli` | `cli/` — the `labukdb` binary | `labukdb-core`, `labukdb-format-iceberg` | shaded CLI executable |

The dependency direction is one-way: `labukdb-core` never depends on
`labukdb-format-iceberg`. Format *detection* (`DetectedFormat`) lives in
`core`, since it only needs `TableLocation`; actually *constructing* an
`IcebergTableFormat` happens in `cli`/`flight`, the first layer that can
see both modules.

## The engine, package by package

**`log/`** — Delta's commit log. `CommitLogReader` parses one commit
file into actions (`add`/`remove`/`metaData`/`protocol`);
`SnapshotManager` replays them into a `Snapshot` — the live file set and
schema at one version, cached incrementally so a streaming table doesn't
need a full replay on every query. On the write side: `CommitWriter`
(atomic versioned commits with optimistic-concurrency retry — see
[Concurrent writes](#concurrent-writes)), `TableCreator` (writes a
brand-new table's version-0 commit), `TableMerger` (upsert/MERGE by key),
`Compactor` (bin-packs a partition's small files into one, as a
non-data-changing commit), `Vacuum` (deletes the bytes of files a
past commit already removed, once they're past a retention window —
7 days by default, matching real Delta's own), and `OrphanFileCleaner`
(deletes real Parquet files the log never mentioned at all, not even
as a `remove` tombstone — the realistic cause is a writer that wrote
its data file, per every write path's own write-then-commit order, and
then never successfully committed; same retention-window safety as
`Vacuum`, so a genuinely in-flight writer's not-yet-committed file is
never mistaken for an orphan).

**`planner/`** — decides which files can be skipped without opening
them: partition pruning (exact match on partition values already in the
log, no I/O) and file-stats pruning (range check on the min/max stats
the log already carries, no I/O). Fail-open throughout — anything it
can't decide, it keeps, since wrongly skipping a file loses real data
and wrongly keeping one only wastes a read.

**`decode/`** — Parquet bytes to Arrow vectors. Per surviving file:
row-group pruning via the Parquet footer (opens the file, footer only),
then decodes only the requested columns while applying the residual
filter row-by-row, fused into one pass — a row that fails the filter is
never materialized into an Arrow vector at all. Handles nested types
(`LIST`/`MAP`/`STRUCT`, any nesting depth), `DECIMAL`, and Spark's legacy
`INT96` timestamp encoding.

**`encode/`** — the write-side mirror of `decode/`: Arrow to Parquet, and
an Arrow `Schema` to each format's own schema representation
(`ArrowToDeltaSchema`, `ArrowToIcebergSchema`). `FileStatsCollector`
computes the `numRecords`/`minValues`/`maxValues`/`nullCount` stats every
`AddFile` carries — real Delta's own shape, confirmed against a genuine
Spark-produced commit, not guessed — which is what `planner/`'s file-stats
pruning above actually prunes on for a table this project itself wrote.
Min/max is collected for the primitive types `HashJoinOperator`/
`AggregateOperator` already handle elsewhere (`Int`/`BigInt`/`Float4`/
`Float8`/`Bit`/`VarChar`/`TimeStampMicro`); `DECIMAL` and nested
(`LIST`/`MAP`/`STRUCT`) columns get no min/max — a named gap, not a silent
one, and already safe: a column with no min/max is treated exactly like a
file with no stats at all, "can't prune, keep it."

**`execution/`** — the operators that run once a query needs more than a
plain filtered scan: `AggregateOperator` (`GROUP BY` plus `SUM`/`COUNT`/
`MIN`/`MAX`/`AVG`), `SortLimitOperator` (`ORDER BY`/`LIMIT`, built on
`arrow-algorithm`'s sort primitives rather than hand-rolled comparison
logic), `HashJoinOperator` (equi-joins — `INNER`/`LEFT`/`RIGHT`/`FULL`,
any number of tables chained left-deep — classic hash build/probe, with
a true fan-out on a duplicate build-side key and standard SQL null-key
semantics), and `CombinedQueryExecutor` (decode,
concatenate, then optionally aggregate and optionally sort/limit — what
any query that can't be answered file-by-file needs, since a `GROUP BY`,
a global `ORDER BY ... LIMIT`, and a join all need to see every
surviving row before producing a result).

`SortLimitOperator` handles a global `ORDER BY`/`LIMIT` entirely
in memory; `CombinedQueryExecutor` switches to `SpillableSortExecutor`
instead once a query's surviving file count exceeds
`SpillableSortExecutor.MIN_FILES_FOR_SPILL` (4) — each file is sorted
and (if a `LIMIT` is given) truncated independently, then the resulting
sorted runs are combined via a genuine streaming k-way merge bounded to
roughly `MERGE_FAN_IN (8) * streamChunkRows` rows of peak memory,
regardless of total data size (see bug table #13 for the full history
of that merge's design, including a non-streaming approach that was
built, found mathematically insufficient, and replaced). **Named
trade-off (bug table #14), not hidden**: the spill decision is file
*count*, not actual data size — a handful of unusually large files
(each well past what one file's own in-memory sort can comfortably
hold) won't spill today, while many small files spill even though their
combined size might easily fit in memory. File count was cheap to check
without opening anything; a size-based trigger would need either file
metadata size or upfront stats, neither consulted for this decision
today — a real, scoped improvement for later, not a correctness issue
(a non-spilled sort of genuinely too much data risks an `OutOfMemoryException`
under extreme skew, same risk every in-memory sort has, not something
this engine newly introduces).

**`format/`** — the `TableFormat` interface (`latest()`/`atVersion()`/
`atTimestamp()`, returning a normalized snapshot) that both
`DeltaTableFormat` and `IcebergTableFormat` implement, plus
`DetectedFormat`, which auto-detects which one a table location holds by
probing for `_delta_log/` versus `metadata/`.

**`query/`** — `SqlQueryTranslator` parses real `SELECT` text (via
`jsqlparser`, not a hand-rolled grammar — parser theory isn't one of this
project's own from-scratch learning goals) straight into the engine's
own already-executable structures: `Predicate`, `AggregateSpec`,
`SortKey`, and a join clause.

**`logical/`** — a `LogicalPlan` tree (`TableScan`/`Filter`/`Aggregate`/
`Sort`/`Limit`/`Project`/`Join`) and a small rule-based optimizer
(`PushFilterIntoScan`, `PushProjectIntoScan`) that absorbs a `WHERE`
clause directly onto its scan and prunes columns down to what a query
actually needs. One resolution path serves Delta, Iceberg, and
REST-catalog Iceberg alike — including a join, where each side resolves
completely independently, which is what lets a Delta table join an
Iceberg table as a consequence of that independence rather than a
specifically-built feature.

**`catalog/`** — `TableCatalog` maps a short name to a table location,
persisted to `~/.labukdb/catalog.json`. No format tag is stored per
entry; each consumer detects format at query time via `DetectedFormat`,
not at registration time, so a Delta table and an Iceberg table can be
registered side by side under different names.

**`storage/`** — `TableLocation` resolves local disk, S3/MinIO
(`s3a://`), and ADLS Gen2 (`abfss://`) through one entry point, by URI
scheme — see [Storage backends](#storage-backends).

## Write path: it's an LSM tree, at file granularity

`CommitWriter` + `Compactor` are structurally an LSM tree, just applied
to whole files instead of individual rows — the same shape Delta,
Iceberg, Hudi, and IOx (underneath InfluxDB 3.0) all share:

| Classic LSM (RocksDB/Cassandra) | labukDB (file-level LSM) |
|---|---|
| Memtable (in-memory sorted writes) | `WriteBuffer` |
| WAL (durability before flush) | `WriteBuffer`'s WAL |
| SSTable (immutable file) | a committed Parquet file |
| Compaction (merge small SSTables) | `Compactor` |
| Tombstone / merge-on-read | `remove` actions in the commit log |

**Why `WriteBuffer` earns its place**: without it, every write would
flush straight to one new Parquet file plus one new commit. Under
frequent small writes — the exact pattern a time-series/metrics
ingestion workload produces — that's a tiny file and a log entry per
call, and `Compactor` would be permanently fighting a losing battle
instead of doing periodic cleanup. `WriteBuffer` buffers per table in
memory, backed by a WAL for crash durability, and only flushes to
`CommitWriter` when a size or time threshold is hit (128 MB or 60
seconds, whichever comes first). It also serves reads directly — a query
sees its own very recent, not-yet-flushed writes by checking the buffer
alongside committed files, the classic LSM "check the memtable, then the
SSTables" read path.

`WriteBuffer`'s WAL stays local-disk-only even for a remote table — it's
server-internal durability staging, never part of the Delta protocol or
visible to any other reader, so redirecting it to S3/MinIO would trade
away the latency/cost reason it exists in the first place.

## Concurrent writes

labukDB inherits Delta's own answer to concurrency rather than inventing
one — optimistic concurrency control (OCC):

1. A writer reads the latest version `V`.
2. Builds its change set (add/remove actions) against that snapshot.
3. Attempts to commit as `V+1` via an **atomic create-if-absent** write
   of `_delta_log/<V+1>.json` — this must fail, not silently overwrite,
   if the file already exists.
4. Success: done. Failure (someone else won the race for `V+1`):
   re-read the new latest version and check whether the winning commit's
   actions actually conflict with this writer's read/write set. No real
   conflict: rebase and retry as `V+2`. Real conflict: fail the
   transaction and surface it to the caller.
5. Bounded retries with randomized backoff, to avoid livelock under
   contention.

The algorithm is mechanical; the actual risk is step 3's atomic
create-if-absent, and it is **not uniform across storage backends**:

| Backend | Atomic create-if-absent | Status |
|---|---|---|
| Local disk | `Files.createFile(path, CREATE_NEW)` | Reliable — a real atomic filesystem operation |
| Real AWS S3 | Conditional PUT (`If-None-Match: *`), native since late 2024 | Implemented; not independently verified against a real AWS endpoint from this project |
| MinIO (this project's actual S3-compatible deployment) | Same code path as S3 | **Confirmed not atomic under real concurrency.** An isolated 8-thread test calling the underlying create-if-absent operation simultaneously on the identical key found all 8 "succeeded," zero conflicts detected |
| ADLS Gen2 | Create-without-overwrite-first, native | Implemented; not independently verified against a real ADLS endpoint, and given the MinIO finding, not assumed correct without the same kind of test |

Real Delta Lake OSS historically needed an external coordinator (a
DynamoDB table) for S3 specifically, before S3 gained native conditional
writes — this project rediscovered exactly why, on a real third-party
S3-compatible store. The mitigation is an **opt-in external lock**
(`LockProvider`, with `DynamoDbLockProvider` as the shipped
implementation), engaged via `CommitWriter.forLocation(location,
lockProvider)`.

**Fails closed by default for the confirmed-unsafe shape.** Constructing
a `CommitWriter`/`IcebergTableWriter` against a remote location with an
explicit custom S3-compatible endpoint (the exact MinIO-style deployment
above, found broken) and no lock now throws `UnsafeRemoteWriteException`
instead of silently proceeding — this used to only log a warning
(`RemoteWriteSafetyWarning`), which meant a deliberate, documented
single-writer deployment and an accidental multi-writer one looked
identical. A caller now picks one of two explicit paths: engage a real
lock, or call `CommitWriter.forLocationSingleWriterOnly(location)` /
`IcebergTableWriter.forLocationSingleWriterOnly(location)` to state out
loud that this table will only ever have one writer (this project still
has no way to *detect* an actual concurrent writer — only the
configuration shape that's confirmed risky — so the single-writer
promise is still on the caller, same as before, just no longer a silent
default). Local tables, and remote tables on the default AWS/ADLS
credential chain (not confirmed unsafe by this project — see the table
above), are unaffected either way. The lock's recovery algorithm mirrors
real Delta's own `BaseExternalLogStore` approach: a commit claims an
incomplete lock entry before writing, writes the file, then marks the
entry complete; the next writer recovers any stuck entry for the version
it's about to attempt before proceeding. Validated against real MinIO
and a real DynamoDB-compatible backend — the same concurrent-writer
scenario that loses updates without the lock passes cleanly with it
engaged, for plain appends, `TableMerger`, and `Compactor` alike.

Iceberg's own writer has the identical class of bug on the same storage:
`iceberg-core`'s default `LockManager` is a per-JVM in-memory map, and
Iceberg's rename-based commit isn't atomic on S3A — real concurrent
writers can both "succeed" with no conflict detected. The mitigation is
the same shape: an opt-in `DynamoDbLockManager` implementing Iceberg's
own `LockManager` extension point, validated against real MinIO the same
way.

**Scope, stated precisely**: this is a mitigation for non-compliant
S3-compatible object storage, not a universal multi-cloud requirement.
Real AWS S3, real Google Cloud Storage, and real Azure Blob Storage/ADLS
are all documented as providing atomic conditional writes natively — a
real cloud deployment should likely never need to configure a
`LockProvider` at all. It exists for self-hosted or non-compliant
storage, where this project found the gap is real.

**Known limitation, not solved**: recovery is write-path-only — the next
writer repairs a stuck prior entry before proceeding, not a read-path
proactive recovery. A table abandoned mid-write and never written to
again before the lock entry's TTL expires stays unrecovered (real
Delta's own design carries the identical limitation). Every writer of a
given table must also agree on using the same `LockProvider`, or none at
all.

## SQL engine

A `SELECT` runs through a real logical-plan intermediate representation,
not string-matched directly against the request: `SqlQueryTranslator`
parses the text, `LogicalPlanBuilder` builds a `LogicalPlan` tree
(`TableScan`/`Filter`/`Aggregate`/`Sort`/`Limit`/`Project`, plus `Join`
when two tables are involved), a rule-based optimizer absorbs filters
onto their scan and prunes columns, and `LogicalPlanExecutor` resolves
the optimized plan into files to scan — one path for Delta, Iceberg, and
REST-catalog Iceberg alike.

**Supported today**: `SELECT <col> | <AGGFUNC>(<col>) AS <alias> FROM
<table> [WHERE ...] [GROUP BY ...] [ORDER BY ...] [LIMIT n]`, with
`=`/`!=`/`<`/`<=`/`>`/`>=`/`IN`/`LIKE`/`AND`/`OR` predicates and
`COUNT`/`SUM`/`AVG`/`MIN`/`MAX` aggregates — and joins across any
number of tables, `INNER`/`LEFT`/`RIGHT`/`FULL`, each resolved as a
left-deep chain, including combined with `GROUP BY`/`ORDER BY`/`LIMIT`
on the joined result. Every column reference must be table-qualified
once a join is present. Each table resolves independently, through the
same per-format detection a single-table query uses — which is why a
Delta table can join an Iceberg table with no format-specific join
code, in any position in the chain. For an `INNER` step, the hash
table is built from whichever side has fewer total file bytes (a cheap
byte-size heuristic, not real cardinality-based costing); `LEFT`/
`RIGHT`/`FULL` keep a fixed, correctness-driven build side instead
(`RIGHT` itself is resolved by delegating to the `LEFT` implementation
with every argument swapped, inside `HashJoinOperator` — the tree never
needs to represent it specially).

**Non-equi `ON` conditions**: done, live-verified against real MinIO.
`ON` may AND-combine a non-equi comparison (`!=`/`<`/`<=`/`>`/`>=`)
alongside its equi key(s) — e.g. `ON a.id = b.id AND a.amount >
b.threshold`. At least one equi comparison is still required in every
step's `ON`: `HashJoinOperator` only ever builds a hash index from an
equi key, with no nested-loop fallback, so a purely non-equi `ON` (zero
equi conditions) is rejected at translation time with a clear error.
A non-equi condition is never pushed into file-stats pruning (it
compares two columns, not a column against a constant, so none of the
existing `Predicate`-shaped range-pruning machinery applies to it) —
`HashJoinOperator` evaluates it directly against each equi-matched
candidate pair, immediately after the hash probe and before any
type-specific emission decision. Treating a residual-failing candidate
exactly like "no hash match at all" (rather than adding new per-type
logic) is what makes this fall correctly out of every existing branch:
`INNER` drops it, `LEFT`/`FULL` null-pad and preserve the probe row,
`FULL`'s second unmatched-build-side pass still picks up a build row
whose every candidate failed the residual, and `RIGHT`'s delegation to
`LEFT` swaps each residual's two columns and flips its operator
alongside the usual root/key/alias swap (`a.x > b.y`, read with the
sides reversed, is `b.y < a.x`, not `b.y > a.x`).

`IN (SELECT ...)`, `NOT IN (SELECT ...)`, `EXISTS (SELECT ...)`, and
`NOT EXISTS (SELECT ...)` are decorrelated at translation time into an
ordinary `JoinType.SEMI`/`ANTI`/`NOT_IN` step, appended after every
explicit `JOIN` — the same left-deep chain machinery runs it, no new
execution concept. `SEMI` emits a probe row at most once if it has any
match; `ANTI`/`NOT_IN` emit it at most once if it has none; neither
ever fans out on a duplicate build-side key, and neither includes the
build (subquery) side's columns in the output. `NOT_IN` is `ANTI` plus
standard SQL's `NOT IN` NULL-poisoning rule: if the subquery's result
column contains even one `NULL`, a probe row that matches nothing is
suppressed rather than emitted, since `x NOT IN (...)` is `UNKNOWN`
(excluded), not `TRUE`, in that case — a dedicated type rather than a
flag on `ANTI`, because `NOT EXISTS` genuinely has no such rule (a
`NULL` correlation column just makes that one candidate row's own
condition `UNKNOWN`, never poisons the outer existence check). A
subquery must be a single plain table
(no `JOIN`/`GROUP BY`/`ORDER BY`/`LIMIT` inside it, no further nested
`IN`/`EXISTS`); correlation to an outer table must be a plain
`AND`-combined `inner.col = outer.col` equality, the same shape
discipline a real `JOIN ... ON` already enforces. Once any such
subquery is present, every column in the query must be
table-qualified, same as a real `JOIN` already requires — one
consistency rule, not two. A scalar subquery *is* allowed inside this
same filter (e.g. `EXISTS (SELECT 1 FROM b WHERE b.id = a.id AND b.x =
(SELECT MAX(c.y) FROM c))`) — `JoinStep` carries its own
`scalarSubqueries` list, found by the same filter-splitting walk that
extracts correlation keys, scoped to the subquery's own alias only
(not the top-level outer query's — a doubly-correlated subquery two
levels up isn't supported). `QueryCommand.resolveScalarSubqueries`
resolves a step's own list exactly like a top-level one, since its
`outerTableAlias()` is already that step's `rightAlias()`.

A scalar subquery used as a comparison operand (`WHERE x OP (SELECT
...)`) runs once, before the outer plan is built, and its single value
is substituted into an ordinary `Predicate.Comparison` —
`QueryCommand.resolveScalarSubqueries`'s job, not `SqlQueryTranslator`'s
(no `TableFormat`/`TableLocation` access there). The inner query is
translated by recursing straight back into the same top-level logic a
normal query uses, so a group-by-less aggregate
(`(SELECT MAX(y) FROM b)`, the most common real-world shape) works for
free, and correlation to the outer query is rejected as a side effect
of that reuse — no special-casing needed. Nesting is handled the same
way: a scalar subquery's own inner query is itself resolved
recursively before its plan is built. A subquery resolving to zero
rows, or whose one cell is `NULL`, makes the whole outer query zero
rows (`x OP NULL` is never `true`, for any operator); more than one row
is a genuine runtime error, not resolved by taking the first. A
group-by-less aggregate scalar subquery over zero matching files
(e.g. `(SELECT SUM(y) FROM b)` when `b` has no data) resolves without
ever touching `CombinedQueryExecutor` (which can't materialize a
schema-less empty result) — the zero-row result is a pure function of
the aggregate function alone, matching `AggregateOperator.Accumulator`'s
own existing zero-row convention: `SUM` is `0.0` (this engine's
convention, not SQL-standard `NULL`), `COUNT` is `0`, `AVG`/`MIN`/`MAX`
are `NULL` and correctly short-circuit the outer query to zero rows via
the same path any other `NULL` scalar subquery result already uses.

**Not supported**, stated as current scope boundaries: `CROSS`/
`NATURAL` joins, a purely non-equi `ON` with zero equi keys at all
(a non-equi condition AND-combined alongside at least one equi key
*is* supported — see above), cost-based join *order*
(which tables join first is exactly what the SQL text said, never
reordered — only the build/probe *side* within an already-fixed step
is heuristic), a `WHERE` condition on the non-preserved side of
`LEFT`/`RIGHT` or on either side of `FULL` (rejected with a clear error
at translation time — pre-filtering it would silently change which rows
get null-padded; a condition on the preserved side works normally), a
wholly uncorrelated `EXISTS`/`NOT EXISTS`
with no shared column to any outer table at all (`HashJoinOperator`
always needs at least one key), a scalar subquery with its own `JOIN`
or `GROUP BY` inside it, a computed
`SELECT` expression combined with `GROUP BY`/an aggregate, or used
inside a `UNION` branch or a derived table (either its inner query or
the outer query's own computed columns — see the dedicated paragraph
below), window functions, and generic `NOT`/`IS NULL` (`Predicate` has
no generic negation by design). `COUNT(*)` specifically is rejected in
favor of `COUNT(column)` (non-null values of that column), matching
the aggregate operator's own semantics rather than introducing a
second meaning for `COUNT`. `LEFT`/`FULL` and 3+-way chains (including a Delta→Delta→Iceberg
mixed-format chain, keying a later step off an earlier step's table
rather than the base table) are live-verified against real MinIO, same
as `INNER`; `IN`/`EXISTS`/`NOT IN`/`NOT EXISTS` subqueries are
live-verified against real MinIO too (correlated `EXISTS`/
`NOT EXISTS`, uncorrelated `IN`, a scalar subquery nested inside an
`EXISTS` subquery's own filter, `NOT IN`'s NULL-poisoning rule, and a
group-by-less aggregate scalar subquery over zero matching files),
same standard.

**Computed `SELECT` expressions** (`a + b AS total`): done, live-verified
against real MinIO, for a top-level single-table or join query. Arithmetic
only (`+`/`-`/`*`/`/`, recursively nested, e.g. `(a + b) * 2`) over plain
columns and numeric literals — no `CASE`, no scalar functions, no string
concatenation. An alias is required (a computed expression has no natural
name). `ComputedExpr`/`ComputedColumnSpec` (a small expression tree, not
a new `LogicalPlan` variant) are evaluated by the new
`ComputedColumnOperator`, always promoting to `double` regardless of the
operands' declared types — one simple encoding path, same reasoning
`DecimalCodec` already uses elsewhere. `NULL` propagates through any
arithmetic operation exactly like standard SQL (either operand `NULL`
makes the whole (sub)expression `NULL`); dividing by a non-null zero is a
genuine runtime error (`ArithmeticException`), never silently `Infinity`/
`NaN`. Computed columns always print after every plain `SELECT` column,
regardless of their original position in the `SELECT` list (avoids
tracking interleaved column order — a named simplification, not an
oversight) and always force full materialization, bypassing the
single-table streaming fast paths, the same way `GROUP BY`/`ORDER BY`
already do. For a single-table query, a computed expression's own operand
columns are decoded even when neither is otherwise in the plain `SELECT`
list: `Project` gained a new `extraColumnsNeeded` field (not a new
`LogicalPlan` variant), unioned into `PushProjectIntoScan`'s existing
pruning set. A join needs no such change — `PushProjectIntoScan` already
decodes every column on both sides of a join (see above), so a computed
expression's operands are always already present. Never combinable with
`GROUP BY`/an aggregate (rejected at translation time: a computed
expression's own meaning — "evaluate this row's arithmetic" — and an
aggregate's — "collapse many rows into one" — don't compose without a
richer expression language this increment doesn't add). Parsing supports
this shape anywhere any other `SELECT` item is accepted (including inside
a `UNION` branch or a derived table's inner/outer query), but execution is
deliberately narrower: those three shapes reject a non-empty
`computedColumns` with a clear error at execution time rather than
silently dropping it — a named scope boundary for this increment, not an
oversight, the same "parses structurally, rejected at the layer that
actually executes it" pattern a scalar subquery's own shape restrictions
already use.

**`UNION`/`UNION ALL`**: done, live-verified against real MinIO.
`SqlQueryTranslator.translateAny` is the dedicated UNION-aware entry
point (`translate` itself still rejects it) — each branch is an
ordinary, independently-translated `SqlQuery` (own table or join chain,
own `WHERE`/`GROUP BY`/aggregates/`ORDER BY`/`LIMIT`, own subqueries),
so a branch may itself be a cross-format Delta↔Iceberg join with zero
new code. `QueryCommand` resolves and fully materializes each branch
independently (no streaming fast path — a branch's result has to be
held in memory to concatenate with its siblings regardless) and
concatenates them via `VectorSchemaRootAppender`; plain `UNION` (not
`ALL`) additionally runs a new whole-row `RowDeduplicator` pass over the
combined result. Not supported yet, named plainly: an `ORDER BY`
trailing the whole chain (applying to the combined result, outside any
one branch's own parentheses — a per-branch `ORDER BY` is unaffected),
and `INTERSECT`/`EXCEPT` (jsqlparser parses all four set operations into
the same shape; only `UNION` is implemented). A mixed `UNION`/
`UNION ALL` chain is rejected — every operation in one chain must be
the same kind.

**Derived table in `FROM`** (`FROM (SELECT ...) AS alias`): done,
live-verified against real MinIO. The inner query is translated
independently via the same single-query logic every top-level `SELECT`
gets, so it may itself be a join, have its own `WHERE`/`GROUP BY`/
aggregates/`ORDER BY`/`LIMIT`, or its own subqueries, all for free.
`QueryCommand` resolves and materializes it first (the exact same
`materializeForUnion` a `UNION` branch already uses), then applies the
*outer* query's own `WHERE`/`GROUP BY`/aggregates/`ORDER BY`/`LIMIT` on
top of that already-in-memory result — the `WHERE` step needed a
genuinely new piece, the new `PredicateFilterOperator`, since nothing
else in this engine evaluates a `Predicate` against an already-decoded
result; every other `WHERE` reaches a real Parquet decode instead. An
alias is required. Not supported yet, named plainly: a derived table
combined with an explicit `JOIN` (on either side — jsqlparser accepts
this as a valid parse) or with an outer `IN`/`EXISTS`/scalar subquery
condition, both rejected with a clear error at translation time.
Separately, this surfaced (did not introduce) a pre-existing, engine-wide
limitation: a plain-column `SELECT item AS alias` is silently ignored
everywhere, not just here — `buildFlatShape`/`requireQualifiedColumnName`
both only ever use the column's own (bare or fully-qualified) name, never
`SelectItem.getAlias()`. A derived table's outer query must therefore
reference an inner column by its real exposed name (bare for a plain
single-table inner query, `alias.column`-qualified if the inner query is
itself a join) — an aggregate's own `AS alias` is unaffected, since that
one is already honored.

## Type system

`DECIMAL` (`Decimal128`, precision ≤ 38), the standard numeric/string/
boolean primitives, and `LIST`/`MAP`/`STRUCT` nested to any depth, read
and write, on both formats — `Types.StructType`/`Types.MapType` on the
Iceberg side, self-similar nested JSON on the Delta side. The leaf
primitive kinds a nested position bottoms out in are float, double,
int32, int64, and string; `DECIMAL`/timestamp/boolean leaves *inside* a
nested position are the one named gap — not wired, to avoid a schema
that builds but a reader that can't actually decode it.

## Storage backends

Local disk, S3/MinIO, and ADLS Gen2 all resolve through `TableLocation`
by URI scheme — no config file; the CLI and Flight server read connector
settings from environment variables automatically whenever a location
uses a remote scheme.

| Backend | Environment variables | Verification |
|---|---|---|
| Local disk | *(none)* | Exercised throughout |
| MinIO | `MINIO_ENDPOINT`, `MINIO_ACCESS_KEY`, `MINIO_SECRET_KEY` | **Live-verified** — the only remote backend actually stress-tested against a real deployment, across reads, writes, concurrency, the SQL engine, and joins |
| Real AWS S3 | *(none specific — falls back to Hadoop's default credential chain)* | Implemented, not independently verified against a real AWS endpoint |
| ADLS Gen2 | `ADLS_STORAGE_ACCOUNT`, `ADLS_AUTH_TYPE`, matching key/OAuth vars | Implemented, not independently verified against a real ADLS endpoint |
| Iceberg REST catalog | `ICEBERG_REST_URI`, plus warehouse/auth vars | Live-verified against a real `tabulario/iceberg-rest` server plus real MinIO storage, full write-then-read round trip |
| Remote OCC lock (opt-in) | `DYNAMODB_LOCK_TABLE`, `DYNAMODB_REGION`, `DYNAMODB_ENDPOINT`, `DYNAMODB_ACCESS_KEY`/`_SECRET_KEY` | Live-verified against both real AWS DynamoDB semantics and a self-hosted `amazon/dynamodb-local` container |

## Known scope boundaries

Stated plainly, as the current edges of the system rather than a
prioritized backlog:

- **Single process, single node.** No distributed query execution, no
  distributed ingestion fleet. Everything in this codebase runs on one
  machine.
- **Checkpoint reading and writing, both live-verified against real
  Spark** — `CheckpointReader` is confirmed correct against a genuine
  local Spark 3.5.3 + Delta 3.0.0-produced checkpoint (copied in as a
  permanent fixture, `CheckpointReaderRealSparkFixtureTest`), and
  `CheckpointWriter`/`Checkpointer` (new) write a checkpoint real Spark
  reads back correctly in turn — confirmed by a direct round trip: a
  table built entirely by this project's own `TableCreator`/`CommitWriter`,
  checkpointed by `Checkpointer`, opened by a real local Spark session,
  same row count and values. That round trip surfaced and fixed a real
  gap: `MetadataAction` was missing the Delta protocol's required
  `metaData.format` struct (`{"provider":"parquet","options":{}}`) —
  Spark's own Delta reader throws a `NullPointerException` without it,
  on *any* labukDB-written table, checkpointed or not (the same class
  backs JSON commits too). Not yet verified: multi-part checkpoints
  (`CheckpointWriter` always writes single-part; reading multi-part was
  already supported and remains fixture-only) and an automatic
  checkpoint cadence (checkpointing is an explicit, callable operation —
  same convention as `Vacuum`/`Compactor` — not wired into `CommitWriter`
  on any schedule).
- **No SQL-over-Flight** — a Flight client builds the JSON query shape
  directly; SQL text is a CLI-only entry point today.
- **No authentication or access control** on the Flight server.
- **`LabukDbServerApp` now shuts down gracefully, closing a real gap**:
  `FlightServer.close()` shuts down its own gRPC executor but never
  awaits it, only the underlying `io.grpc.Server` (confirmed by
  disassembling `arrow-flight-core` — the same gap `flight.FlightIntegrationTest`
  first found as an intermittent "Memory was leaked by query" flake, and
  worked around in its own teardown). The server binary had no shutdown
  hook at all before this — a `SIGTERM`/Ctrl+C just killed the JVM
  outright, so the race couldn't manifest, but neither could an
  in-flight request finish cleanly first. Now: an explicit executor
  backs the gRPC server, and a registered shutdown hook triggers the
  close, then blocks the JVM's exit until the main thread's own full
  cleanup (bounded-awaiting that executor) actually finishes —
  live-proven under real concurrent Flight load by
  `LabukDbServerAppShutdownTest`, not just inferred safe from the test
  suite's own teardown fix.
- **`DoAction`/`DoExchange`** are unimplemented on the Flight surface —
  no CREATE TABLE RPC, no push-based tailing.
- **No persistent catalog beyond the local JSON file** — no Hive
  Metastore, Glue, or Nessie integration.
- **No cost-based query optimization** — two rule-based rewrites
  (filter pushdown, column pruning), nothing resembling a real
  statistics-driven planner. The one exception is narrow: an `INNER`
  join step picks its hash-build side by comparing total file bytes —
  a cheap heuristic, not cardinality estimation, and it never reorders
  *which* tables join first.
