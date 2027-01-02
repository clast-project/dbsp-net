# Design: comparing outer rows with a scalar that moves (#165)

**Status (2027-01-02): decided, A (both, option 1 first). Option 1, the pushdown of outer-only predicates (§8) and option 2 are
built: for uncorrelated scalars in another form than §7 expected (§10), for correlated ones as an order within each key (§11).**

```sql
SELECT o.id, o.amt FROM o WHERE o.amt * 1000000 > (SELECT SUM(i.qty) FROM i)
```

The scalar is joined to every outer row and the filter runs above the join. When the scalar moves, the join
retracts and re-inserts every outer row, and the filter drops or cancels almost all of them. With 1M rows a table,
a 100-row tick takes about 0.3 s serial and 0.05 s at W=12: as long as the bulk load, to change a few dozen rows.

**Recommendation: build both, option 1 first.** Option 1 (filter inside the join) takes any predicate, keeps today's
state, and makes these ticks 6–12× cheaper. Option 2 (outer rows ordered by the compared value) makes them
proportional to the change (a 100-row tick: 0.1–0.2 ms serial, 0.4 ms at W=12) for about 15 MiB more state per 1M rows, but only
for comparisons. Option 1 is the fallback option 2 needs.

Out of scope: a scalar in the output, where every row really changes, and a predicate that reads no outer column,
which already runs inside the subquery (option 3, #166).

## 1. The options

Both replace the join, and the filter and projection above it, by one operator. The scalar must not be read above.

**Option 1: filter inside the join.** State is the join's own two traces. When a key's scalar moves from `s` to `s'`,
read every outer row of the key, evaluate the predicate with `s` and with `s'`, and emit the row only if the two
differ. Rows changed in the tick are evaluated with `s'`. The cost of a move is still a scan of the outer side,
but it builds no row and nothing flows above.

**Option 2: outer side ordered by the compared value.** For `f(outer) <op> g(scalar)`, the rows that pass are those whose
`f` lies in an interval. A move changes the interval, and the operator reads only the rows between the old and the
new threshold. This replaces the join's outer trace; it is not a second copy. Two layouts were tried:

- *runs*: sorted, immutable runs of the engine's trace blocks, ordered by (key hash, `f`, row hash), merged by
  the same rule as today's traces, without decoding rows;
- *chunks*: `OrderedPartitionStore`, which the window operators already use.

## 2. Measurements

M4 Pro, native macOS, Server GC, DATAS off, structural compile, 1M rows a table, medians of 3 runs (2 for
"200k-row ticks"). A tick's size is the rows it changes over both tables; its time is the mean step. Prototypes
are swapped into the built circuit (`ScalarCompareJoinPrototypes.cs`). Every arm ended with the same view. The
prototypes' error handling was corrected after these runs (§3); `gt_sum` and `gt_jump`, timed again, ran slower in
every arm but `gt_sum`'s 100-row runs, today's unchanged engine most of all (up to 30%), and rank the same.

```
DOTNET_GCDynamicAdaptationMode=0 DOTNET_TC_CallCountingDelayMs=0 \
  dotnet run --project src/DbspNet.Benchmarks -c Release -- scalarpar proto gt_sum 0,12 3
```

**Ticks that move the scalar** (ms, serial / W=12):

| shape | tick | today | 1: filter | 2: runs | 2: chunks |
|---|--:|--:|--:|--:|--:|
| `gt_sum`: the query above, 999 distinct values | 100 | 303 / 55 | 30 / 4.7 | **0.09 / 0.43** | 2.8 / 0.70 |
| | 10k | 303 / 48 | 34 / 6.1 | **2.6 / 1.7** | 60 / 10 |
| `gt_fine`: ~1M distinct values | 100 | 317 / 56 | 47 / 7.1 | **0.09 / 0.41** | 1.4 / 0.72 |
| | 10k | 315 / 51 | 51 / 8.4 | **2.6 / 1.7** | 51 / 10 |
| `gt_corr_big`: correlated, 4 groups | 100 | 377 / 114 | 49 / 13 | **0.17 / 0.40** | 1.5 / 0.86 |
| | 10k | 380 / 104 | 56 / 16 | **6.2 / 2.3** | 54 / 16 |
| `gt_jump`: 80% of the rows really change | 100 | 531 / 124 | 271 / 82 | 282 / 90 | 298 / 91 |
| `gt_merge`: 200k-row ticks, runs merge fully | 200k | 608 / 121 | 202 / 63 | **72 / 39** | 137 / 60 |

**Ticks where little or nothing moves** (ms, serial / W=12), to see what ordinary changes pay:

| shape | tick | today | 1: filter | 2: runs | 2: chunks |
|---|--:|--:|--:|--:|--:|
| `gt_still`: the scalar never moves | 100 | 0.065 / 0.33 | 0.062 / 0.34 | 0.044 / 0.32 | **1.4** / 0.60 |
| | 10k | 4.3 / 1.5 | 4.1 / 1.5 | 2.8 / 1.2 | **50 / 8.4** |
| `gt_corr_small`: correlated, 5 rows per group | 100 | 0.44 / 0.51 | 0.38 / 0.51 | 0.38 / 0.50 | 0.40 / 0.44 |
| | 10k | 41 / 12 | 33 / 8.8 | 33 / 6.9 | 36 / 7.5 |

**Bulk step** (ms) **and live state after it** (MiB), serial / W=12:

| shape | | today | 1: filter | 2: runs | 2: chunks |
|---|---|--:|--:|--:|--:|
| `gt_sum` | bulk | 306 / 168 | 198 / 114 | 370 / 159 | 555 / 191 |
| | live | 224 / 244 | 224 / 244 | 239 / 260 | 240 / 261 |
| `gt_fine` | bulk | 314 / 178 | 209 / 115 | 374 / 124 | 475 / 177 |
| | live | 224 / 244 | 224 / 244 | 240 / 260 | 241 / 261 |
| `gt_corr_big` | bulk | 527 / 326 | 363 / 223 | 457 / 274 | 530 / 316 |
| | live | 242 / 252 | 242 / 252 | 257 / 267 | 243 / 253 |
| `gt_corr_small` | bulk | 1958 / 376 | 1600 / 289 | 1637 / 268 | 1890 / 439 |
| | live | 337 / 367 | 337 / 367 | 352 / 381 | **651 / 674** |

- **Option 1 removes the churn, not the scan.** It costs 30–50 ns per outer row per move. The prototype boxes the
  cells it reads and evaluates the whole predicate twice; evaluating `f` once would help, but it stays linear.
- **Option 2 on runs costs what the change costs.** At W=12 a 100-row tick is the coordination floor (§9.6 of
  design-structural-parallel.md). Ordinary ticks pay nothing for the order. The extra state is about 16 bytes
  a row; 8 are the stored `f`, the rest was not traced.
- **Its bulk load is the weak point:** serial about 20% slower than today on `gt_sum` and `gt_fine`, whose runs vary by
  15%; within 5% or faster on the other four shapes.
- **Chunks are not worth reusing.** Each changed row decodes and rewrites a 512-row chunk, so a 10k-row tick with an
  unmoved scalar goes from 4 to 50 ms, and many small groups double the state.
- **When most rows really change, no option helps much:** about 2× serial, 1.4–1.5× at W=12.

## 3. Semantics

Both prototypes were checked tick by tick against answers computed from the raw rows, not from the plan:
`scalarpar check 60` runs 14 queries × 60 seeds of up to 40 ticks, serial and at W=1, 2 and 4. All agree. Three cases came from review of
the first version, which failed them: a raising empty value, a raising projection, and weighted scalar rows. Four bugs planted in the
prototypes (an off-by-one threshold and range, a NULL scalar ignored, errors not deferred) were each caught.

**NULL and empty scalars.** An empty subquery reads NULL, or `EmptyValue` in a correlated one (0 for `COUNT(*)`).
A comparison with NULL passes no row. For option 1 NULL is just another value. For option 2 it is the empty
interval, so a scalar that becomes NULL retracts exactly the rows that passed. An outer row whose `f` is NULL
never passes and need not be stored. Outer rows with a NULL correlation key bypass the join, as today, and go
through the plain filter with `EmptyValue`.

**Predicates that raise.** A step must fail only on a pair (outer row, scalar) in its new state.

- Option 1 also meets pairs that are in neither state: a row deleted in the tick the scalar moves, or an insert
  and its delete in runs not merged yet. It must hold the error and raise it only if the pair's weights do not
  cancel. `DeferredResidualErrors` does this for join residuals already. The check catches its absence.
- The projection above the filter now runs before weights cancel, so in both options its errors are held the same
  way: a deleted row may pass the new scalar for a moment and raise in `SELECT 12 / o.amt`.
- `EmptyValue` can raise too (`SELECT 12 / COUNT(*)`). It may be computed only for an outer row with no inner row, and
  its error belongs to that row. Option 1 holds it per row; option 2 does not take such a scalar.
- In option 2, `f` is evaluated once, when the outer row changes, and raises there, as today. `g` must not be able to
  raise: rows whose `f` is NULL are not stored, so nothing would show that an error in `g` applies to one. That is
  `ScalarPredicatePushdown.CannotRaise`; other predicates take option 1.

**Weighted scalar rows.** Both options read the scalar as one row of weight 1. `SingleRowGuard` ensures that, except
under `DBSPNET_SIGNED_INPUTS`, where it lets through rows such as (1, +1), (2, −1), and today's join cancels their
terms. There, a subquery whose rows may have negative weights (`PlanWeightPositivity`) must keep today's
plan. Option 3 has the same rule.

**Correlated scalars.** Both work per key, on the partition of today's join. They matter when groups are
large (`gt_corr_big`); with five rows per group there is nothing to save. No threshold on group size is needed.

## 4. W > 1

Nothing new is exchanged. Uncorrelated: the scalar is broadcast and each worker orders the outer rows it already
holds. Correlated: both sides go by the key, as today, and the output keeps today's partition claim. A few large groups
leave workers idle: with four groups, today and option 1 gain only 3–4× at W=12. Option 2 makes that harmless,
because little work is left. A re-shard places outer rows as today (`BroadcastLeftPlacement`, #145, or the key).

## 5. Checkpoints

Not prototyped. Neither option needs new information in a checkpoint.

- **Option 1** keeps the join's two traces and could write the same two files.
- **Option 2** can write the outer rows as an ordinary trace, since `f` is computed from the row, but must sort on
  restore. That is part of the bulk step above: at most 0.37 s for 1M rows, serial, uncorrelated. It also gives up
  lazy restore for this trace. Writing the runs in order, with `f`, keeps lazy restore and is a new format.

Either way an older checkpoint of an affected program is refused unless `migrate` handles it. Option 1 is folded in when
the circuit is built (§7), so the plan fingerprint still matches and the operator fingerprint is what refuses. Which of
the two option 2 changes depends on how it is built. No release exists yet, so this costs nothing before the first one,
and a migration step after it.

## 6. What each covers

| predicate | option 1 | option 2 |
|---|:-:|:-:|
| `f(outer) >, >=, <, <=, = g(scalar)`, `g` cannot raise | yes | yes |
| the same, `g` or the empty value may raise (`100 / (SELECT COUNT(*) …)`) | yes | no |
| signed inputs, and the subquery's rows may have negative weights | no: today's plan | no: today's plan |
| `BETWEEN` two scalars, or one scalar compared twice | yes | possible (an interval), not prototyped |
| both sides mixed (`o.amt - (SELECT …) > o.b`), `OR` with an outer predicate | yes | no |
| a comparison in the select list | possible: emit when the result differs | possible |

Option 2 needs `f` to have an order that fits the run's 64-bit column. The prototype does BIGINT. INTEGER, DATE,
TIME, TIMESTAMP and DOUBLE map to 64 bits; DECIMAL does when its scaled value fits. VARCHAR and wider DECIMAL
take option 1. DECIMAL matters: `amt > (SELECT AVG(amt) …)` is a common form of this query.

In both, an `AND`ed predicate on outer columns alone first moves below the join, if it cannot raise (§8).

## 7. Decision

| | effort | gain on a moving scalar | risk |
|---|---|---|---|
| **A. Both, option 1 first** (recommended) | two PRs | 6–12×, then proportional to the change | two paths to test |
| B. Option 1 only | small: state and its trace exist | 6–12×; ticks stay linear in the outer side | low |
| C. Option 2 only | the larger: ordered runs, restore, spilling | proportional; other predicates unchanged | the ordered trace |

**Decided 2026-12-25: A.** PR 1 adds the operator for option 1. It folds the filter and projection into the join
when the circuit is built, not with a new plan node. The pushdown of outer-only predicates changes plans and gets
its own PR. PR 2 adds an ordered outer trace for eligible comparisons. It should extend `BlockedIndexedTrace` with
an order within a key rather than add a third store, so that merging, spilling and checkpoints are shared; that this
fits is an expectation, not something the prototype shows.

Still to do for either: the typed compiler, the spine trace family (which would keep today's plan), LATENESS
garbage collection for correlated keys, memory accounting, and the Linux container run. Tests should compare with
raw rows, as `scalarpar check` does: the batch evaluator runs the rewritten plan and cannot catch a wrong rewrite.

## 8. Predicates on outer columns alone (2026-12-26)

`WHERE o.g = 1 AND o.amt > (SELECT …)` stored every row of `o` in the join and dropped the `g <> 1` ones above it. The
optimizer now moves such conjuncts below the join (`PlanOptimizer.PushFilterPastScalarJoin`), for uncorrelated and
correlated scalars, and on below whatever feeds the outer side.

**What moves.** A top-level conjunct that reads only the join's input and cannot raise
(`ScalarPredicatePushdown.CannotRaise`): comparisons, `AND` / `OR` / `NOT`, `IS NULL`, `IN` lists, `CASE`, `COALESCE`,
casts that always fit. Arithmetic, `LIKE` and other functions stay above. A conjunct also stays if a column it reads is
computed by an expression that may raise: further down it would hold that expression, and could meet rows another
join drops. Where several scalar joins are stacked, a conjunct that reads only a lower one's scalar moves below the
upper ones.

**Errors.** No new one can appear. One can disappear: a dropped row no longer reaches the other conjuncts, so
`12 / o.amt > (SELECT …) AND o.amt <> 0` does not fail on a zero. SQL leaves that order open (design-data-errors.md).

**When nothing is left above.** If the whole filter moves and nothing reads the scalar, the join is still folded, with no
filter; otherwise each move would re-emit every row. That also folds an unread scalar with no filter at all.

**Checkpoints.** The plan changes, so an older checkpoint of an affected program is refused by its plan fingerprint. It has
to be: its join holds rows the new plan would never retract. A program whose scalar nothing reads keeps its plan but gets another
operator, and is refused by the operator fingerprint. Others are unaffected, and the golden corpus has no such
program. Checked by restoring checkpoints written by the build before this one, serial and at W=3, with the stamp
accepted. There is no release to migrate from yet.

**Re-shard.** A filter moves no row, so the stored rows are placed as before: by the input's claim, on worker 0, or where the
table's split sends their deletes (`ReshardBroadcastJoinTests`, the `*_prefiltered` cases).

**Measured** as in §2 with `scalarpar scale <shape> 12 5`: two processes of 5 runs per build, interleaved, before → after.
The predicate keeps 1 row in 4, except in `and_all`, where it keeps all. Every arm of a process ended with the same view.

| shape | | serial | W=12 |
|---|---|--:|--:|
| `and_sum`: `g = 1 AND amt * 1000000 > (SELECT SUM …)` | live, MiB | 126 → 56 | 132 → 63 |
| | bulk, ms | 156 → 118 | 108 → 138 |
| | 100-row tick, ms | 62 → 7.5 | 9.7 → 1.5 |
| | 10k-row tick, ms | 65 → 9.2 | 11 → 2.4 |
| `and_corr`: the same, correlated, 5 rows per group | live, MiB | 239 → 159 | 256 → 177 |
| | bulk, ms | 1387 → 974 | 246 → 177 |
| | 100-row tick, ms | 0.35 → 0.27 | 0.45 → 0.43 |
| | 10k-row tick, ms | 30 → 24 | 7.4 → 5.9 |
| `and_shown`: the scalar is selected, `g = 1` outside | live, MiB | 158 → 88 | 169 → 99 |
| | bulk, ms | 263 → 159 | 131 → 105 |
| | 100-row tick, ms | 421 → 186 | 75 → 38 |
| `and_unread`: nothing reads the scalar | live, MiB | 150 → 81 | 161 → 91 |
| | bulk, ms | 183 → 143 | 107 → 141 |
| | 100-row tick, ms | 26 → 3.6 | 4.2 → 0.94 |
| `and_all`: the predicate drops nothing | live, MiB | 224 → 224 | 244 → 244 |
| | bulk, ms | 213 → 261 | 116 → 127 |
| | 100-row tick, ms | 63 → 30 | 10 → 4.6 |

- **The slower W=12 bulk steps are a collection that moved.** One of about 40 ms now falls inside the step of `and_sum` and
  `and_unread`, which allocate 34% and 14% less. With the gen0 budget fixed for both builds
  (`DOTNET_GCgen0size=0x60000000`, one process of 5 runs) no step has a pause, and they read 121 → 108 and 120 → 113 ms.
- **A predicate that drops nothing costs a filter pass on the bulk load:** 232 → 259 ms serial (+12%) and 132 → 138 ms
  at W=12 with that budget. Its ticks are twice as fast, because a scan no longer evaluates it for each row and scalar.
- **With no filter a move now scans nothing (2026-12-27, after the table).** Every row passes with any scalar, so the join
  reads its outer rows only when the scalar was or becomes an error, which must fail the step for the rows still there.
  `and_unread` goes from 7.6 to 0.20 ms serial and 2.0 to 0.49 ms at W=12 on 100-row ticks, and from 9.8 to 2.4 and 3.2 to
  2.0 ms on 10k-row ones. Its bulk step allocates 21 MiB less. These are from an i9-12900K on Windows, the settings of §2,
  two processes of 5 runs per build, so they do not compare with the table, which predates the change. No other shape
  there has an empty filter.

## 9. A correlated scalar that may raise (2026-12-28, #183)

A correlated subquery has a group for every key of its own table, and `6 / COUNT(e.d)` failed the step for a key no
outer row has. The scalar is now computed where the outer rows are: the join's right side is the aggregate alone, and
`CorrelatedScalarSubqueryJoinPlan.Value` is the scalar over its columns. `FilteredScalarJoinOp` computes it for a key
that has outer rows, holds an error until it knows whether an outer row is left with it, and reads the key's outer rows
only if the value moved, so `SUM(x) / COUNT(*)` costs nothing when its parts move and the quotient does not. A
predicate that would move into the subquery (`ScalarPredicatePushdown`) moves into `Value` instead.

**Where.** A subquery whose select list may raise (not `CannotRaise`) and that has no GROUP BY of its own. All others
keep their plan. With a GROUP BY of its own there may be no group or several, which the projection's rows show.

**State.** The right trace holds the aggregates in place of the scalar, one row per key as before. `Value` is part of
the plan's fingerprint only when it is set (`FingerprintedWhenSet`), so only the queries whose plan changed refuse an
older checkpoint.

## 10. The outer side in the order of the compared value (2027-01-01)

Option 2 for uncorrelated scalars. §7 expected an order *within* a key in `BlockedIndexedTrace`, but its freeze, merges and
gathers all rely on the value-hash order there. Instead the join's one, empty key is replaced: the outer trace is keyed by a
**bucket** of `f(outer)`, and the bucket is also the key's hash (`ScalarOrder`). Runs are sorted by hash, so they are sorted by
bucket, and a move is a range of hashes (`BlockedIndexedTrace.ProbeRange`). Merging, spilling and checkpoints are unchanged.

**Buckets.** The nearest REAL to the value, as an integer that compares alike. The conversion keeps the order, so a row
whose answer changes lies between the buckets of the two thresholds. One more bucket is read at each end, since two types
may round one value differently. Every row read still goes through the whole filter with both scalars, as in option 1, so
a coarse bucket costs time and never an answer. All numeric and date/time types have buckets. A REAL has 24 significant bits: values that
share more (timestamps within about two minutes) share a bucket.

**Which filters** (`ScalarComparisonOrder`). Every conjunct that reads the scalar compares the same `f` with it by `<`, `<=`, `>`,
`>=` or `=`, and no other conjunct may raise. Otherwise, and for VARCHAR, INTERVAL and the spine traces, the
plan is option 1's. `BETWEEN` two subqueries is two joins: the upper is ordered if the rest of the filter cannot raise, and a
move of the lower still re-emits its rows.

**Errors** stay the filter's. `g(scalar)` may raise, unlike in §6: such a move reads every row, those with a NULL `f` too, which
are stored for that. A row whose `f` raises would be read at every move.

**Bulk load.** A change of 4,096 rows or more is sorted into runs directly (`IntegrateDistinct`); one that arrives in blocks,
262,144 rows at a time.

**Checkpoints and re-shards.** The left file's key is the bucket, so the operator fingerprint refuses an older checkpoint of an
affected program. The codec orders what it writes by the trace's hash (`CreateOrderedIndexedZSetTraceCodec`), which a re-shard
needs; placement goes by the row, as before. A codec factory without that method keeps option 1.

**Correlated scalars** need another form, since 32 bits of hash do not hold a key and an order: §11.

**Measured** with `scalarpar scale gt_sum,gt_merge 12 2`, and `SCALAR_ORDER=0` for option 1: i9-12900K, Windows, 1M rows a table, the
GC settings of §2, one process of 2 runs per arm, so small differences mean nothing. Option 1 → ordered; every view identical.

| shape | | serial | W=12 |
|---|---|--:|--:|
| `gt_sum` | 100-row tick, ms | 45 → 0.20 | 6.3 → 0.48 |
| | 10k-row tick, ms | 48 → 4.4 | 8.6 → 3.0 |
| | bulk, ms | 330 → 617 | 276 → 352 |
| | live, MiB | 112 → 116 | 129 → 133 |
| `gt_merge` | 200k-row tick, ms | 323 → 144 | 61 → 49 |
| | bulk, ms | 316 → 696 | 199 → 356 |

**The bulk load is the price:** about twice option 1's serial, 1.3-1.8 times at W=12, for sorting the rows by value. In `gt_sum` seven
moves of the scalar repay it, serial. A scalar that never moves does not.

### Correlated scalars: two prototypes (#250, 2027-01-01)

The first, *within-key*, is now built (§11). What follows is the comparison that chose it.

**Recommendation: an order within the key, not a wider hash, built before the first release, though it need not be next.** Such a
query can come at any time, and its author would see only a slow engine. The change affects what a checkpoint holds or how it is
restored: before the first release an older checkpoint of an affected program can be refused, and after it that
probably takes a migration step (§5).

Both were put inside `FilteredScalarJoinOp`, with the buckets and ranges above, and compared with today's engine:

- *within-key*: merges can already keep a key's rows in the order of the value hash their block stores. The trace stores the
  bucket there instead, and its freeze always sorts by it. Merges barely change, and no state is added.
- *wide*: runs sorted by 64 bits, the key's hash above the bucket. The prototype keeps the other 32 bits in an array beside
  each block, about 4 MiB per 1M rows. In the engine's own hash they would touch every trace.

Medians of 3-5 runs in ms, today → within-key / wide. The machine and GC settings are those of the table above, 1M rows a table,
every final view identical. W=12 bulk differences under about 10% mean little.

| | | serial | W=12 |
|---|---|--:|--:|
| 4 large groups | 100-row tick | 75 → 0.27 / 0.19 | 22 → 0.47 / 0.48 |
| | 10k-row tick | 74 → 4.7 / 4.1 | 21 → 2.5 / 2.3 |
| | bulk | 586 → 749 / 779 | 441 → 499 / 497 |
| 4 large groups, 999 distinct values | 200k-row tick | 271 → 154 / 115 | 105 → 59 / 45 |
| 1,000 groups of 1,000 | 100-row tick | 2.9 → 0.40 / 0.38 | 1.0 → 0.44 / 0.42 |
| | bulk | 1028 → 1129 / 1151 | 343 → 386 / 351 |
| 200k groups of 5, process 1 | 10k-row tick | 40 → 41 / 39 | 8.0 → 8.0 / 7.4 |
| | bulk | 2159 → 2319 / 2301 | 451 → 459 / 514 |
| the same, process 2 | 10k-row tick | 40 → 41 / 39 | 8.0 → 8.1 / 7.4 |
| | bulk | 2080 → 2228 / 2222 | 429 → 457 / 459 |
| TPC-DS Q1's core, 4 stores | 100-row tick | 25 → 0.45 / 0.44 | 7.2 → 0.56 / 0.58 |
| | bulk | 1441 → 1523 / 1671 | 422 → 453 / 449 |

- **Small groups** pay about 7% more on a serial bulk load with either, and nothing measurable on ticks. Groups of 30 already
  gain 10-17% on serial ticks of 100 rows or more (within-key).
- **Large groups** pay 23-30% more on a serial bulk load (within-key), which two to four ticks that move the scalar repay.
- **Wide is faster only where much merges:** entries that share a bucket are decoded to be told apart in the within-key order.

**Queries of this form.** TPC-DS Q1 (returns above 1.2 times the store's average), Q30 and Q81 (the state's) and Q6 (the item
category's). Q1 and the core of Q6 compile to this operator. The row above is Q1's aggregate and comparison without its dimension
joins, on synthetic data. No workload run here is known to depend on it, which is why it need not be next.

**Checked** as in §3, with `>=`, `<` and `=` added for correlated scalars: serial and at W=1, 2 and 4 against the raw rows, and bugs
planted in each prototype were caught. The full suite was not run.

**Not prototyped:** checkpoints, re-shards, spilling, and LATENESS garbage collection. A block read from a file computes the
row's ordinary hash, so a restore must compute the bucket instead.

## 11. Correlated scalars: an order within each key (2027-01-02, #250)

The outer trace keeps the join's key, and each key's rows are in the order of the buckets of §10 (`ScalarOrder.WithinKey`). The
filters that qualify, the ranges a move reads and the bucket read at each end are those of §10.

**The trace.** A run in canonical order (design-bounded-memory.md §5.24) already has a key's entries together, by ascending value
hash, which each block stores. A block format may now name another number to store there (`ITraceBlockFormat.ValueOrder`): here
the bucket. A freeze of such a trace always sorts. Merges read the stored number, so they keep the order as they are.

**A move** searches each run (`BlockedIndexedTrace.ProbeWithin`): the key's span once, then the start of each range by binary search
over blocks and within one. A span of up to 8 entries in one block is read whole. Keys that share a hash are mixed in its span, so there
every entry is tested.

**What still reads the whole key:** a scalar that is an error before or after the move, a comparison whose ranges cannot be told
(§10), and a trace without blocks.

**Checkpoints and re-shards.** The files have the columns they had; only the order within a key is new. Everything that writes one
keeps it (`CreateValueOrderedIndexedZSetTraceCodec`), and a block read back computes the bucket from the cells it needs. The operator
fingerprint refuses an older checkpoint of an affected program. The background compactor does not know the order, so a chain
written by a trace without blocks is not compacted; it is rewritten whole once it is too long to extend. A codec factory without that
method keeps option 1.

**Spilling.** A block dropped from memory leaves its buckets there, 4 bytes an entry, and the search reads those. So a move loads, in
each run, the blocks with rows in its ranges and the first and last of the key, which tell that the span is one key's. A restored block
computes its buckets when it is first loaded, so the first search after a restore may load more. Memory reports count the buckets;
the block cache's limit, which is for what it can drop, does not.
A bulk change that arrives in blocks is in the order of its value hashes: it is decoded, 262,144 rows at a time, not adopted.

**Limits.** Rows of one key that share a bucket are decoded in a merge to be told apart, so a large key whose rows nearly all have
one value merges more slowly. The operator drops no state for LATENESS, as before; the trace's own floors go by key and still work.

**Measured** with `scalarpar scale gt_corr_big 12 3` and `gt_corr_small`, and `SCALAR_ORDER=0` for option 1: machine, rows and GC settings
of §10, medians of 3 runs in one process per arm. Option 1 → ordered, ms; every view identical, and live state the same.

| | | serial | W=12 |
|---|---|--:|--:|
| 4 large groups | 100-row tick | 70 → 0.22 | 21 → 0.51 |
| | 10k-row tick | 71 → 5.0 | 23 → 2.6 |
| | bulk | 597 → 768 | 436 → 499 |
| 200k groups of 5 | 100-row tick | 0.50 → 0.47 | 0.48 → 0.45 |
| | 10k-row tick | 42 → 44 | 8.6 → 8.9 |
| | bulk | 2140 → 2423 | 470 → 510 |

**The bulk load is the price** again: serial, 29% more for large groups, which three ticks that move the scalar repay, and 13% more for
small ones, which have nothing to gain (the prototype measured 7%). Their ticks differ by no more than the runs do.

**Checked.** Each comparison against the raw rows, in groups larger than the search's cutoff, in small runs that merge, with and without
blocks, serial and at W=3; `scalarpar check`; and the trace's search against a scan of all it was given, with keys that share a hash,
both ways of merging and a floor. Checkpoints and re-shards go from a trace with or without blocks to either. Mutants
`within-key-order-*`.
