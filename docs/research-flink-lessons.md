# Research: what DbspNet could learn from Apache Flink

Status: **research notes, nothing built.** Written 2026-11-27 against the tree at `4bb5a02`.

The material about Flink comes from general knowledge of the system, not from reading its source,
so check specifics (FLIP numbers, operator names, configuration keys) against the Flink docs before
relying on them. Statements about DbspNet and ivm-bench cite repo files.

## 0. TL;DR

- **Most of Flink's lessons are operational, not about incremental computation.** On incremental
  correctness DBSP's algebra is the stronger foundation: Flink SQL's retraction handling is a
  well-known source of trouble. Flink has spent a decade on checkpointing, upgrades, time-based state
  cleanup and data skew, and several of those match open DbspNet work.
- **The two worth looking at first** are incremental checkpoints (§1.1) and event-time temporal
  joins (§2). The temporal join is a direct match for the SCD-2 idiom at the centre of ivm-bench.
- **Don't copy** Flink SQL's state TTL or its retraction patch-up operators (§1.8).
- **Next step for temporal joins:** measure on batch 1 how much time and allocation the 17 SCD-2
  range joins and their LAG feeders take, and how much of that is retract/re-emit churn (§2.4),
  before designing anything. That needs the batch-1 setup, which isn't on the current machine.

## 1. Lessons, ranked by relevance

### 1.1 Incremental checkpoints

Flink's RocksDB state backend checkpoints incrementally. RocksDB stores state as immutable sorted
files, so a checkpoint uploads only the files created since the last one. Older files are shared
between checkpoints and reference-counted. Flink later added a "changelog" state backend (FLIP-158),
which logs state changes continuously so a checkpoint costs about the same however large the state
is.

**Relevance.** DbspNet's spine is the same structure of immutable batches. The memory notes record
about 18.7s of checkpoint cost per ivm-bench batch, and Feldera writes no checkpoints in ivm-bench at
all. `docs/design-layering-review.md` names reference counting and GC over shared files as upcoming
durable-state work. Flink's design is the closest worked example of all three. Related DbspNet docs:
`docs/design-durable-state.md`, `docs/design-incremental-persistence.md`.

### 1.2 Event-time temporal joins

`FOR SYSTEM_TIME AS OF` joins each event against the version of a slowly changing table that was
valid at the event's time, keeping only the versions the watermark still needs. This is the shape of
the SCD-2 joins in ivm-bench. §2 covers it in detail.

### 1.3 Specialized windowed operators

Flink SQL recognizes patterns and swaps in operators that keep only what they need and drop state
when a window closes:

- **Window TVFs:** `TUMBLE`, `HOP`, `CUMULATE` and `SESSION`, plus window join, window top-N and
  window deduplication.
- **Deduplication:** `ROW_NUMBER() … = 1` ordered by time becomes a keep-first-row or keep-last-row
  operator.

**Relevance.** The memory notes list unbounded HOP GC and gated session windows as open levers.
`CUMULATE` isn't implemented. Flink's window operators show how state can be released when a window
closes.

### 1.4 Upgrading a query without losing its state

Flink's lesson is that a planner change can silently make saved state incompatible. Its answer for
SQL is `COMPILE PLAN` (FLIP-190): serialize the compiled plan, then restore later from that plan
rather than recompiling the SQL.

**Relevance.** DbspNet's snapshot fingerprint check is the same problem.
`docs/design-durable-identity.md` deferred stable operator IDs, and the front-end split plan
(`docs/design-sql-frontend-split.md` §5.1) just ran into the fingerprint issue. Flink's approach is
a strong precedent if checkpoints ever need to survive a compiler change.

### 1.5 Changelog modes at the sinks

Flink's planner works out, per operator, whether the stream is insert-only, upsert by a key, or full
retraction. It then prefers the cheapest mode a sink accepts: for a keyed sink, it sends one upsert
instead of a −old/+new pair.

**Relevance.** DbspNet's Z-set weights make the inside of the engine simpler, but
`docs/design-connectors.md` still has to decide what reaches external systems. Flink's three modes
and its inference of upsert keys are a ready vocabulary for that.

### 1.6 Data skew

Flink has two-phase ("local-global") aggregation, which pre-aggregates before the shuffle, and it
splits distinct aggregates to spread hot keys.

**Relevance.** The exchange arc (design §15) found barrier coordination, not data movement, to be
DbspNet's ceiling on Nexmark. But a skewed key on real data puts all its work on one worker, which is
a different failure. Pre-aggregating before the exchange is cheap for linear aggregates.

### 1.7 Lesser lessons

- **Idle inputs hold back watermarks.** A partition that stops sending holds back the watermark for
  everyone. Flink added an idleness setting and watermark alignment for this. Once DbspNet takes
  partitioned inputs through the connector layer, a stalled partition would similarly block its
  lateness-based GC.
- **Disaggregated state.** Flink 2.0 moved state to remote object storage with asynchronous access
  (ForSt). Relevant if the bounded-memory work ever moves beyond spilling to local disk.

### 1.8 What not to copy

- **State TTL in Flink SQL** (`table.exec.state.ttl`) evicts state after a fixed time and accepts
  wrong results afterwards. DbspNet's exact, watermark-driven GC (LATENESS, temporal filters) is the
  better design.
- **Retraction handling.** Flink SQL needs many patch-up operators to repair update streams, such as
  `ChangelogNormalize` and `SinkUpsertMaterializer`, and has a known problem with non-deterministic
  updates. DbspNet avoids all of that by working with weighted Z-sets throughout.
- **Distribution and backpressure.** Flink's network flow control solves problems DbspNet doesn't
  have as a single-process, lockstep (synchronous BSP) engine.

## 2. Temporal joins and SCD-2

### 2.1 Flink's four kinds of join

Flink SQL distinguishes joins by how much state they keep:

| Kind | State kept |
|:--|:--|
| Regular join | Both sides, forever |
| Interval join (`a.t BETWEEN b.t - X AND b.t + Y`) | Only rows still within the interval of the watermark, Flink's measure of how far event time has progressed |
| **Temporal join** (`FOR SYSTEM_TIME AS OF`) | Versions of the right side that are still needed |
| Lookup join | Nothing; it queries an external table at processing time |

### 2.2 Event-time temporal joins

```sql
SELECT o.*, r.rate
FROM orders o
JOIN currency_rates FOR SYSTEM_TIME AS OF o.order_time AS r
  ON o.currency = r.currency
```

**Semantics.** The right side must be a versioned table: it has a primary key and an event-time
column, so it's effectively a history of versions per key. Each left row joins the version of its
key that was valid at the left row's time, meaning the latest version whose timestamp is at or
before it. Validity is half-open, [this version's time, next version's time). No end-date column is
stored. Only inner and left outer joins are allowed, and the join must be an equality on the
versioned table's key. Flink can also derive a versioned table from a deduplication pattern: a view
of `ROW_NUMBER() OVER (PARTITION BY key ORDER BY t DESC) = 1` over a changelog.

**Execution.** The operator keeps two things per key:

- Left rows not yet covered by the watermark. A version with an earlier timestamp could still
  arrive, so it can't answer them yet.
- The right side's versions, sorted by time.

When the watermark advances, it emits results for the left rows it has passed. It then discards every
right version except the latest one at or before the watermark, plus anything newer. The output is
insert-only and never retracted. State stays bounded: per key, roughly one version plus whatever is
newer than the watermark.

**What it gives up.** Data that arrives behind the watermark is dropped. A retroactive change, such
as a corrected historical version or a deleted one, doesn't revise output already emitted. The
bounded state comes from assuming that history only grows forward in time.

**In other systems.** The SQL standard has no such construct. The closest equivalent is `ASOF JOIN`,
found in DuckDB, Snowflake and ClickHouse. Feldera may support ASOF joins too; check before relying
on that.

### 2.3 How it maps onto the ivm-bench SCD-2 idiom

A temporal join is SCD-2 with the end date left implicit. ivm-bench spells the same thing out in two
steps (`docs/ivm-bench-gap-analysis.md`):

1. **Six silver models end-date their versions** (`accounts:42`, `customers:42`, `companies:22`,
   `securities:22`, `financials:34`, `trades_history:25`):
   ```sql
   LAG(effective_timestamp) OVER (PARTITION BY key ORDER BY effective_timestamp DESC, <tiebreakers>)
     - INTERVAL '0.001' SECOND        -- end_timestamp
   ```
2. **Seventeen `BETWEEN` range joins across 11 models** consume those intervals:
   ```sql
   ON s.key = c.key AND pts BETWEEN c.effective_timestamp AND c.end_timestamp
   ```

Together these mean exactly `JOIN c FOR SYSTEM_TIME AS OF pts ON s.key = c.key`, which is also what
an `ASOF JOIN` expresses. The gap analysis calls this idiom "the structural spine of the workload".

### 2.4 What a dedicated operator would buy DbspNet

DbspNet runs the two steps as written. A LAG operator (`PartitionedOffsetOp`) computes
`end_timestamp`. Then an equi-join on the key evaluates the `BETWEEN` condition as a residual, a
filter applied to each candidate pair inside the join (`IncrementalJoinCore.JoinInto`). That
pushdown was the SF=3 out-of-memory fix. Three costs remain, and a temporal-join operator would
remove each:

1. **Probing every version.** For a key with V versions, each fact is tested against all V of them.
   With versions indexed by time, finding the right one is a single ordered lookup, O(log V).
2. **Write amplification when a version is added.** This is probably the bigger cost, but it hasn't
   been measured. A new version at time t changes the previous version's row: its `end_timestamp`,
   and usually `is_current`. Changing that row retracts and re-inserts it, so the join retracts and
   re-emits every fact matched to the previous version. Only facts at or after t actually changed
   versions. For a long-lived customer with many trades, that's a lot of wasted work. A temporal join
   touches only the facts in [t, next version's time).
3. **A dependency on the ε trick.** `- INTERVAL '0.001' SECOND` turns a half-open interval into a
   closed one, which only works if timestamps are no finer than milliseconds. With microsecond
   timestamps, an event between `next − 1ms` and `next` matches no version at all. That's a property
   of the dbt idiom, not of DbspNet, and it may never occur in TPC-DI data. But DbspNet reads some
   timestamps at microsecond precision (the `CAST(BIGINT AS TIMESTAMP)` finding in the gap
   analysis), so the gap is real. A half-open operator has no gap.

### 2.5 Copy Flink's data structure, not its correctness model

DBSP has to be exactly incremental for any input change, including retroactive inserts and deletes of
versions. Flink's model of append-only input and dropping late data wouldn't be acceptable here. A
fully incremental version is still natural:

- **State:** both sides indexed per key and ordered by time.
- **A right-side change at time t for key k** affects only left rows of k in
  [t, next version's time). Retract their old matches and emit the new ones.
- **A left-side change** is one ordered lookup.

That's the same "affected-range recompute" `PartitionedWindowAggregateOp` already does. Bounded state
then comes from DbspNet's existing mechanism rather than Flink's assumption: under `LATENESS`,
versions superseded before the frontier and left rows below it can be dropped. So DbspNet would get
Flink-like bounded state and also exact retractions.

### 2.6 Getting from ivm-bench SQL to the operator

The dbt SQL won't say `FOR SYSTEM_TIME AS OF`, so there are two routes:

1. **Add `ASOF JOIN` syntax.** Cheap, and useful for hand-written queries, but it doesn't help
   ivm-bench.
2. **Recognize the idiom in the optimizer**, the way `RankTopK` recognizes a rank with a filter. The
   conditions to verify:
   - the end column is `LAG(start)` over a partition equal to the join key, ordered by
     `start DESC`;
   - the join condition is `ts BETWEEN start AND end`;
   - the current version's open end (NULL or a sentinel date) is handled;
   - the tie-breakers match. Same-timestamp versions need a deterministic winner, which is where the
     tie-breaker columns in those `ORDER BY` clauses come in. (The earlier "SCD-2 same-timestamp
     tie" divergence from Feldera turned out to be Feldera's delete rows; net, the views match. See
     the gap analysis.)

   Recognizing a pattern like this is fragile. The payoff is the 17 joins at the centre of the
   workload, but only if the cost is really in those joins.

### 2.7 Before designing the operator

Measure on batch 1:

- how much of the time and allocation is in these 17 joins and their LAG feeders;
- how much is the retract/re-emit churn from §2.4, item 2.

That needs the batch-1 setup, which isn't on the current machine.
