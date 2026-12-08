// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
namespace DbspNet.Sql.Optimizer;

/// <summary>
/// Process-wide opt-in for <b>projection pushdown through a join</b> — the
/// column-liveness rule <see cref="PlanOptimizer"/> documents as "not yet applied:
/// general top-down column liveness across joins" (docs/design-row-representation.md
/// §21 — the term-2 / whole-row-hash lever the §18 aggregate-input narrowing cannot
/// reach because it sits <i>above</i> the join).
/// </summary>
/// <remarks>
/// <para><b>The cost it attacks.</b> An <c>IncrementalJoinOp</c> stores each input
/// side as an <c>IndexedZSet&lt;joinKey, storedRow&gt;</c> whose inner Z-set is keyed
/// by the <b>whole stored row</b>, re-hashed on every <c>MergeInPlace</c> integrate
/// and re-touched by the cross-product probe (§14.2). With no column-liveness rule the
/// full source row is stored even when only a few of its columns are live above the
/// join — e.g. q4's join stores all ~10 auction and ~7 bid columns when only
/// <c>{id,category,date_time,expires}</c> and <c>{auction,price,date_time}</c> are read
/// by the aggregate, residual, and equi-key. The <c>reprbench</c> idx microbench prices
/// this at 40–58% of the join-trace per-row cost (§21).</para>
/// <para><b>Why it is unconditionally sound</b> (unlike <see cref="NonLinearNarrowingMode"/>'s
/// MIN/MAX non-negativity envelope). The rule drops only columns <i>no</i> consumer reads
/// (not the parent, not the join's combine/residual/equi-key). Two stored rows that are
/// identical on the kept columns but differ on a dropped one produce <b>identical</b> join
/// output rows — the dropped column appears in no output — so they consolidate to the same
/// weight in the output Z-set whether collapsed before the join (pruned) or after. The join
/// is bilinear and no aggregator reads the dropped column <i>through</i> the join (the
/// aggregate's argument columns are kept, being referenced above), so there is no
/// value-presence hazard. Holds for arbitrary <i>signed</i> Z-sets — this is ordinary
/// relational projection pushdown, valid by construction — for INNER joins under a Project.
/// <b>Not under an Aggregate, over signed inputs:</b> the exact MIN, MAX, COUNT(DISTINCT) and
/// NULLable SUM test presence per <i>row</i>, and two join rows that differ only in a pruned
/// column, at +1 and -1, cancel once narrowed. So under <c>DBSPNET_SIGNED_INPUTS</c> an
/// Aggregate(Join) is pruned only by <c>NarrowAggregateInput</c>'s non-negativity rule (found by
/// the random-program oracles, docs/design-robustness.md Phase 1).</para>
/// <para><b>Outer joins (no residual) are pruned too, and that half is conditional.</b>
/// Narrowing a NULL-padded side merges rows whose weights then sum, so a key whose
/// integrated rows have cancelling signs looks unmatched and its preserved rows get padded.
/// It is exact whenever no integrated row weight is negative — true of every well-formed
/// table — the same envelope as G's NULLable SUM, accepted on the same terms
/// (docs/design-state-representation.md §9.6). Narrowing a preserved side is exact. The prize
/// is a fan-out outer join whose padded columns are unused: the padded side narrows to its
/// key and the fan-out becomes a weight multiply (ivm-bench fact_market_history: −37% batch-1
/// step, −45% allocation).</para>
/// <para><b>Default ON</b> (§21 gate: q4 −50% W=1 / 2.93–4.19× W=8, q3 preserved, full-±1
/// PBT proves soundness). Read at <see cref="PlanOptimizer.Optimize"/> time;
/// <see cref="ThreadStaticAttribute"/> so concurrent compiles cannot observe each other's
/// value. No plan/compiler signature change (dodges the typed-compiler reflection gotcha).
/// Benchmarks set it <c>false</c> to A/B the full-row baseline;
/// the rest of the seam family (<c>NonLinearNarrowingMode</c> / <c>DeltaPoolMode</c>) stays
/// default-off because those are conditionally sound, this one is not.</para>
/// </remarks>
internal static class JoinColumnPruningMode
{
    // Stored as the INVERSE of an opt-out flag: a [ThreadStatic] field's zero value is
    // observed per thread and a field initializer never runs on threads other than the one
    // that first touches the type, so "on" must be the zero/default state to default to true
    // robustly across threads. Enabled exposes the inverse so all call sites and the
    // benchmark A/B toggles keep their natural sense.
    [ThreadStatic]
    private static bool _disabledOnThisThread;

    /// <summary>
    /// When true (the default), <c>PruneJoinInputs</c> inserts narrowing projections on an
    /// INNER join's inputs, and an outer join's with no residual, dropping every column no
    /// consumer (parent, combine, residual, equi-key) reads. Set false to A/B the full-row
    /// baseline. Thread-static.
    /// </summary>
    internal static bool Enabled
    {
        get => !_disabledOnThisThread;
        set => _disabledOnThisThread = !value;
    }
}
