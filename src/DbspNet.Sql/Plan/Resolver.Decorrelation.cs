// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System;
using System.Collections.Generic;
using System.Linq;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Optimizer;
using DbspNet.Sql.Parser.Ast;
using DbspNet.Sql.TypeSystem;

namespace DbspNet.Sql.Plan;

/// <summary>
/// Decorrelation of a subquery that reads columns of the query it is nested in. SQL evaluates it once for each outer
/// row; the plan evaluates it once for all of them and joins the result back. There are two ways:
/// <list type="bullet">
/// <item>every outer column it reads is equated with one of its own in its WHERE: the equalities become the keys of the
/// join, and the subquery is evaluated for every value of its own columns (<c>TryDecorrelateOnEqualities</c>);</item>
/// <item>otherwise it is evaluated for the values the outer rows have (<see cref="Domain"/>).</item>
/// </list>
/// </summary>
public sealed partial class Resolver
{
    /// <summary>The name of the CTE of <see cref="ReadTwice"/>. It is only for messages: SQL's names are not looked up among
    /// these, and a plan refers to the <see cref="CteRef"/> itself.</summary>
    private const string OuterRowsName = "$outer";

    /// <summary>
    /// The subquery of an <c>EXISTS</c> or <c>IN</c>, resolved in <paramref name="scope"/>, as a plan that reads no
    /// column of the query around it: the outer values it reads in front of its own columns, and the keys that join
    /// each back to the outer rows, <paramref name="outerRows"/>. A read of a query further out stays, as that query's
    /// column to the query around.
    /// </summary>
    private static (LogicalPlan Plan, IReadOnlyList<SemiJoinEqui> CorrelationKeys) DecorrelateSubqueryPlan(
        LogicalPlan subPlan, LogicalPlan outerRows, OuterScope scope)
    {
        if (FindAllCorrelations(subPlan).Count == 0)
        {
            return (subPlan, []);
        }

        if (TryDecorrelateOnEqualities(subPlan, scope) is { } onEqualities)
        {
            return onEqualities;
        }

        var domain = new Domain(subPlan, outerRows, scope);
        return (domain.Push(subPlan), domain.Keys);
    }

    /// <summary>
    /// The same for a scalar subquery: also the index of its value, and the value of an outer row that has no row in the
    /// plan where that is not NULL (<see cref="EmptyScalar"/>). It has at most one row for each key, or a filter that
    /// raises (<see cref="SingleRowGuard"/>). A value that the join computes
    /// (<see cref="CorrelatedScalarSubqueryJoinPlan.Value"/>) there is only on equalities: the domain has the values of
    /// the outer rows and no other. Null when the subquery reads no column of the query around it, and so has one value
    /// for all of its rows.
    /// </summary>
    private static (LogicalPlan Plan, IReadOnlyList<SemiJoinEqui> CorrelationKeys, int ScalarColumnIndex, ResolvedExpression? EmptyValue,
        ResolvedExpression? Value)?
        DecorrelateScalarSubqueryPlan(LogicalPlan subPlan, LogicalPlan outerRows, OuterScope scope)
    {
        var reads = FindAllCorrelations(subPlan);
        if (reads.Count > 0 && TryDecorrelateScalarOnEqualities(subPlan, scope) is { } onEqualities)
        {
            return onEqualities;
        }

        if (!reads.Any(i => i < scope.Local.Count))
        {
            return null;
        }

        var domain = new Domain(subPlan, outerRows, scope);
        var width = domain.Keys.Count;
        if (subPlan is ProjectPlan { Input: AggregatePlan { GroupKeys.Count: 0 } aggregate } project
            && project.Projections.All(p => ExpressionRewriter.CollectCorrelationIndices(p.Expression).Count == 0))
        {
            // The common shape, an aggregate without GROUP BY: grouped by the domain and no more. An outer value without
            // a group gets its value at the join, as on equalities.
            var groups = domain.Group(aggregate);
            return (domain.PushProjection(project, groups), domain.Keys, width, EmptyScalar(groups, project.Projections[0].Expression), null);
        }

        var pushed = domain.Push(subPlan);
        return (
            SingleRowGuard.AtMostOneRowPerKey(subPlan, []) ? pushed : SingleRowGuard.Wrap(pushed, [.. Enumerable.Range(0, width)]),
            domain.Keys,
            width,
            null,
            null);
    }

    /// <summary>
    /// <paramref name="plan"/>, the rows some subqueries are about to be joined to, as a plan to be read more than once:
    /// where one of them is decorrelated by the values these rows have (<see cref="Domain"/>), they are read for the
    /// values too, and a CTE computes them once for both. Rows that take no state to compute are only filtered and
    /// projected again.
    /// </summary>
    /// <remarks>Sharing the plan itself would not do: the optimizer rewrites a node for the one that reads it, and the
    /// two read different columns.</remarks>
    private LogicalPlan ReadTwice(
        LogicalPlan plan,
        IReadOnlyDictionary<string, CteRef> cteScope,
        OuterScope scope,
        List<(SqlQuery Query, bool IsScalar)> subqueries)
    {
        return IsStateless(plan) || !subqueries.Exists(s => ReadsTheDomain(s, cteScope, scope))
            ? plan
            : new CteScanPlan(new CteRef(OuterRowsName, plan), plan.Schema);

        static bool IsStateless(LogicalPlan p) => p switch
        {
            ScanPlan or CteScanPlan => true,
            FilterPlan f => IsStateless(f.Input),
            ProjectPlan pr => IsStateless(pr.Input),
            UnionAllPlan u => u.Branches.All(IsStateless),
            _ => false,
        };
    }

    /// <summary>Whether a subquery resolved in <paramref name="scope"/> is decorrelated by the values the rows of the
    /// query around it have.</summary>
    private bool ReadsTheDomain(
        (SqlQuery Query, bool IsScalar) subquery, IReadOnlyDictionary<string, CteRef> cteScope, OuterScope scope)
    {
        if (!ResolveAhead(subquery.Query, cteScope, scope).Any(i => i < scope.Local.Count))
        {
            return false;
        }

        var plan = _resolvedAhead[subquery.Query].Plan;
        return subquery.IsScalar
            ? TryDecorrelateScalarOnEqualities(plan, scope) is null
            : TryDecorrelateOnEqualities(plan, scope) is null;
    }

    /// <summary>Whether a subquery resolved in <paramref name="scope"/> reads a column of a query further out than the one
    /// around it, which then reads it too.</summary>
    private bool ReadsFurtherOut(
        (SqlQuery Query, bool IsScalar) subquery, IReadOnlyDictionary<string, CteRef> cteScope, OuterScope scope) =>
        ResolveAhead(subquery.Query, cteScope, scope).Any(i => i >= scope.Local.Count);

    /// <summary>
    /// The conjuncts of a WHERE that hold no subquery, in front of those that do: taken out of
    /// <paramref name="conjuncts"/>, or out of <paramref name="temporalBounds"/> if they compare with NOW(), and applied
    /// to <paramref name="plan"/>. Then the subqueries are evaluated only for
    /// the values of rows that pass them, and where one brings in a value of a query further out, the rows are linked
    /// to that query already. One that may raise an error stays, since another may keep a row from it.
    /// </summary>
    private static LogicalPlan FilterFirst(
        LogicalPlan plan, List<Expression> conjuncts, List<TemporalHalfBound> temporalBounds, OuterScope? outer)
    {
        var first = new List<ResolvedExpression>();
        conjuncts.RemoveAll(c =>
        {
            if (SubqueriesIn(c).Count > 0)
            {
                return false;
            }

            var resolved = ResolveScalarExpression(c, plan.Schema, null, outer);
            if (resolved.Type is not SqlBooleanType || !CannotRaiseForAnyOuterRow(resolved))
            {
                return false;
            }

            first.Add(resolved);
            return true;
        });
        var filtered = first.Count == 0 ? plan : new FilterPlan(plan, ExpressionRewriter.AndAll(first));
        var bounds = temporalBounds.FindAll(b => CannotRaiseForAnyOuterRow(b.TimeKey));
        temporalBounds.RemoveAll(bounds.Contains);
        return ApplyTemporalFilters(filtered, bounds);
    }

    /// <summary>The subqueries of an expression, those within them aside.</summary>
    private static List<(SqlQuery Query, bool IsScalar)> SubqueriesIn(Expression e)
    {
        var exists = new List<ExistsExpression>();
        var ins = new List<InSubqueryExpression>();
        CollectNonWhereBooleanSubqueries(e, exists, ins);
        var scalars = new List<SubqueryExpression>();
        CollectSubqueriesIntoExcludingBound(
            e,
            scalars,
            exists.Distinct().ToDictionary(x => x, _ => default(BooleanSubqueryBinding)!),
            new Dictionary<InSubqueryExpression, BooleanSubqueryBinding>());
        return
        [
            .. exists.Select(x => (x.Subquery.Query, false)),
            .. ins.Select(x => (x.Subquery.Query, false)),
            .. scalars.Select(x => (x.Query, true)),
        ];
    }

    /// <summary><see cref="ScalarPredicatePushdown.CannotRaise"/>, an outer column being a value like one of the row's.</summary>
    private static bool CannotRaiseForAnyOuterRow(ResolvedExpression e) =>
        ScalarPredicatePushdown.CannotRaise(ExpressionRewriter.Rewrite(e, c => c, r => new ResolvedColumn(0, r.Type)));

    /// <summary>
    /// The domain of a correlated subquery: the distinct combinations of the columns it reads of the query around it, over
    /// the rows of that query. <see cref="Push(LogicalPlan)"/> evaluates the subquery for every combination at once, as a
    /// plan of ordinary nodes with the combination in front of the rows the subquery has for it (the dependent join of
    /// Neumann and Kemper, "Unnesting Arbitrary Queries", moved down to where the values are read). <see cref="Keys"/>
    /// join the result to the outer rows, NULL to NULL: a subquery is evaluated for a NULL as for any other value.
    /// </summary>
    /// <remarks>
    /// Where the values are read, the subquery's rows are joined to the domain on the equalities there are between the
    /// two; without one, every combination would be needed with every row, and the subquery is refused by the name of the
    /// column. So its state is that of the rows that have a partner in the domain, and a change of the outer rows touches
    /// only the subquery's rows of the values that come or go.
    /// <para>Only the columns of the query around are in the domain. What the subquery reads of a query further out is,
    /// for the query around, a read of its own, and is decorrelated with it.</para>
    /// </remarks>
    private sealed class Domain
    {
        private readonly Dictionary<int, int> _column = [];
        private readonly OuterScope _scope;
        private readonly LogicalPlan _values;
        private readonly Schema _schema;
        private readonly ReadsMemo _reads;
        private readonly Dictionary<LogicalPlan, LogicalPlan> _pushed = new(ReferenceEqualityComparer.Instance);
        private readonly Dictionary<CteRef, CteRef> _pushedCtes = new(ReferenceEqualityComparer.Instance);
        private readonly OuterReads _farther;

        // The innermost node being pushed that reads the domain, for the message of a refusal.
        private LogicalPlan _reader;

        /// <param name="subPlan">The subquery, resolved in <paramref name="scope"/>.</param>
        /// <param name="outerRows">The rows of the query around it.</param>
        /// <param name="scope">What the subquery sees outside itself.</param>
        public Domain(LogicalPlan subPlan, LogicalPlan outerRows, OuterScope scope)
        {
            _scope = scope;
            _reader = subPlan;
            _farther = new OuterReads(scope);
            _reads = new ReadsMemo(_column.ContainsKey);
            int[] outer = [.. FindAllCorrelations(subPlan).Where(i => i < scope.Local.Count).Order()];
            var items = new List<ProjectionItem>(outer.Length);
            var columns = new List<SchemaColumn>(outer.Length);
            var keys = new List<SemiJoinEqui>(outer.Length);
            for (var m = 0; m < outer.Length; m++)
            {
                _column[outer[m]] = m;
                var value = scope.Value(outer[m]);
                items.Add(new ProjectionItem(value, "$d" + m));
                columns.Add(new SchemaColumn("$d" + m, value.Type));
                keys.Add(new NullSafeSemiJoinEqui(value, m, value.Type));
            }

            _schema = new Schema(columns);
            _values = new DistinctPlan(new ProjectPlan(outerRows, items, _schema));
            Keys = keys;
        }

        /// <summary>Each of the domain's columns against the outer column it holds. None where the subquery reads only
        /// queries further out: then it is one for all rows of the query around.</summary>
        public IReadOnlyList<SemiJoinEqui> Keys { get; }

        private int Width => _schema.Count;

        /// <summary><paramref name="p"/> for every combination of the domain: the combination's columns, then
        /// <paramref name="p"/>'s.</summary>
        public LogicalPlan Push(LogicalPlan p)
        {
            if (Width == 0)
            {
                return _farther.Of(p);
            }

            // A node with two parents stays one node.
            if (!_pushed.TryGetValue(p, out var pushed))
            {
                pushed = Push(p, []);
                _pushed[p] = pushed;
            }

            return pushed;
        }

        /// <summary>
        /// The rows of <paramref name="p"/> that pass <paramref name="where"/>, conjuncts over its columns, for every
        /// combination. A conjunct goes down to where the domain is joined, since an equality is a key there, past what
        /// keeps the columns it reads; one that may raise an error stays where it is.
        /// </summary>
        private LogicalPlan Push(LogicalPlan p, IReadOnlyList<ResolvedExpression> where)
        {
            if (!Reads(p))
            {
                return Join(_farther.Of(p), where) ?? throw Unlinked(where);
            }

            var around = _reader;
            _reader = p;
            var pushed = PushReader(p, where);
            _reader = around;
            return pushed;
        }

        private LogicalPlan PushReader(LogicalPlan p, IReadOnlyList<ResolvedExpression> where)
        {
            switch (p)
            {
                case FilterPlan f:
                    return Above(where, CannotRaiseForAnyOuterRow, below =>
                        Push(f.Input, [.. ExpressionRewriter.SplitAnd(f.Predicate), .. below]));
                case ProjectPlan pr:
                    ResolvedExpression OfInput(ResolvedExpression c) => ExpressionRewriter.SubstituteViaProjection(c, pr.Projections);
                    return Above(where, c => CannotRaiseForAnyOuterRow(OfInput(c)), below =>
                        PushProjection(pr, PushOrShare(pr.Input, [.. below.Select(OfInput)])));
                case TemporalFilterPlan t:
                    return Above(where, CannotRaiseForAnyOuterRow, below =>
                        t with { Input = PushOrShare(t.Input, below), TimeKey = Shift(t.TimeKey), Schema = Widen(t.Schema) });
                case SemiJoinPlan sj:
                    return Above(where, CannotRaiseForAnyOuterRow, below => PushSemiJoin(sj, below));
                case ScalarSubqueryJoinPlan s:
                    return Above(where, c => ReadsOnly(c, s.Input), below => PushScalars(s, below));
                case CorrelatedScalarSubqueryJoinPlan cs:
                    return Above(where, c => ReadsOnly(c, cs.Input), below => PushScalarJoin(cs, below));
                case JoinPlan j:
                    return PushJoin(j, where);
            }

            return Above(where, static _ => false, _ => p switch
            {
                AggregatePlan a => PushAggregate(a),
                DistinctPlan d => new DistinctPlan(Push(d.Input)),
                UnionAllPlan u => new UnionAllPlan([.. u.Branches.Select(Push)], Widen(u.Schema)),
                DifferencePlan diff => new DifferencePlan(Push(diff.Left), Push(diff.Right)),
                CteScanPlan c => new CteScanPlan(Pushed(c.Cte), Widen(c.Schema)),
                TopKPlan => throw Refused(p, "below a LIMIT"),
                PartitionedTopKPlan or PartitionedRankPlan or WindowAggregatePlan or WindowOffsetPlan => throw Refused(p, "below a window function"),
                _ => throw new InvalidOperationException($"internal: no domain below {p.GetType().Name}"),
            });
        }

        private LogicalPlan PushOrShare(LogicalPlan p, IReadOnlyList<ResolvedExpression> where) =>
            where.Count == 0 ? Push(p) : Push(p, where);

        // The conjuncts that may go below do; the others filter what comes out.
        private LogicalPlan Above(
            IReadOnlyList<ResolvedExpression> where,
            Func<ResolvedExpression, bool> mayGoBelow,
            Func<List<ResolvedExpression>, LogicalPlan> push)
        {
            var goesBelow = where.ToLookup(mayGoBelow);
            var pushed = push([.. goesBelow[true]]);
            return goesBelow[false].Any()
                ? new FilterPlan(pushed, ExpressionRewriter.AndAll([.. goesBelow[false].Select(Shift)]))
                : pushed;
        }

        private static bool ReadsOnly(ResolvedExpression conjunct, LogicalPlan input) =>
            CannotRaiseForAnyOuterRow(conjunct)
            && ExpressionRewriter.CollectColumnIndices(conjunct).All(i => i < input.Schema.Count);

        /// <summary>
        /// The rows of <paramref name="rows"/>, which read no column of the domain, that pass <paramref name="where"/>, for
        /// every combination: the conjuncts of their own filter them, the others join them to the domain. One that reads a
        /// query further out is evaluated on the joined rows: they are linked to that query where the domain's are. Null
        /// where no equality links the rows to the domain.
        /// </summary>
        private LogicalPlan? Join(LogicalPlan rows, IReadOnlyList<ResolvedExpression> where)
        {
            // A comma is ON TRUE.
            if (rows is JoinPlan { JoinType: JoinType.Inner, EquiKeys.Count: 0, Residual: null or ResolvedLiteral { Value: true } } product
                && JoinSideBySide(product, where) is { } joinedBySide)
            {
                return joinedBySide;
            }

            var own = where.Where(c => ExpressionRewriter.CollectCorrelationIndices(c).Count == 0).ToList();
            var filtered = own.Count == 0 ? rows : new FilterPlan(rows, ExpressionRewriter.AndAll(own));
            var linking = where.Except(own, ReferenceEqualityComparer.Instance).Cast<ResolvedExpression>().ToList();
            return linking.Count > 0 ? JoinOfWhere(_values, filtered, [.. linking.Select(Shift)]) : null;
        }

        /// <summary>
        /// Tables without a key between them, of which an equality links one to the domain: that one is joined to the domain
        /// first, and the other to the result, where what links it to either is its key (<c>FROM b, c WHERE b.g = a.g AND
        /// c.g = a.g</c>). So the rows of the two are not paired with each other for every value there is. Null where
        /// neither is linked by itself.
        /// </summary>
        private LogicalPlan? JoinSideBySide(JoinPlan product, IReadOnlyList<ResolvedExpression> where)
        {
            var w = Width;
            var leftCount = product.Left.Schema.Count;
            var rightCount = product.Right.Schema.Count;
            var ofLeft = where.Where(c => IsOf(c, i => i < leftCount)).ToList();
            var ofRight = where.Where(c => IsOf(c, i => i >= leftCount)).ToList();
            if (Join(product.Left, ofLeft) is { } left)
            {
                return With(left, ofLeft, product.Right, ofRight, OfRightAlone, Shift);
            }

            if (Join(product.Right, [.. ofRight.Select(OfRightAlone)]) is not { } right)
            {
                return null;
            }

            // [domain, right, left]
            var joined = With(
                right, ofRight, product.Left, ofLeft, static e => e,
                e => Moved(e, i => i < leftCount ? w + rightCount + i : w + i - leftCount, r => Value(r, 0)));
            return ProjectColumns(
                joined, [.. Enumerable.Range(0, w), .. Enumerable.Range(w + rightCount, leftCount), .. Enumerable.Range(w, rightCount)]);

            static bool IsOf(ResolvedExpression conjunct, Func<int, bool> side) =>
                CannotRaiseForAnyOuterRow(conjunct) && ExpressionRewriter.CollectColumnIndices(conjunct).All(side);

            static ResolvedExpression Moved(ResolvedExpression e, Func<int, int> column, Func<ResolvedCorrelationRef, ResolvedExpression> outer) =>
                ExpressionRewriter.Rewrite(e, c => new ResolvedColumn(column(c.Index), c.Type), outer);

            ResolvedExpression OfRightAlone(ResolvedExpression e) => Moved(e, i => i - leftCount, static r => r);

            // What the first join has not applied joins the other side to it, one that may raise as its residual: it is
            // evaluated for the rows the keys leave.
            LogicalPlan With(
                LogicalPlan first, List<ResolvedExpression> ofFirst, LogicalPlan other, List<ResolvedExpression> ofOther,
                Func<ResolvedExpression, ResolvedExpression> alone, Func<ResolvedExpression, ResolvedExpression> over)
            {
                var own = ofOther.Except(ofFirst, ReferenceEqualityComparer.Instance).Cast<ResolvedExpression>()
                    .Where(c => ExpressionRewriter.CollectCorrelationIndices(c).Count == 0).ToList();
                var filtered = own.Count == 0 ? other : new FilterPlan(other, ExpressionRewriter.AndAll([.. own.Select(alone)]));
                var rest = where.Except([.. ofFirst, .. own], ReferenceEqualityComparer.Instance).Cast<ResolvedExpression>().Select(over).ToList();
                return rest.Count == 0
                    ? new JoinPlan(first, filtered, JoinType.Inner, [], null, first.Schema.Concat(filtered.Schema))
                    : JoinOfWhere(first, filtered, rest)
                        ?? new JoinPlan(first, filtered, JoinType.Inner, [], ExpressionRewriter.AndAll(rest), first.Schema.Concat(filtered.Schema));
            }
        }

        private LogicalPlan PushJoin(JoinPlan j, IReadOnlyList<ResolvedExpression> where)
        {
            // The conjuncts of an inner join's ON that read the domain are conjuncts of the WHERE.
            if (j is { JoinType: JoinType.Inner, Residual: { } on } && Reads(on))
            {
                var conjuncts = ExpressionRewriter.SplitAnd(on);
                var own = conjuncts.Where(c => !Reads(c)).ToList();
                return Push(
                    j with { Residual = own.Count == 0 ? null : ExpressionRewriter.AndAll(own) },
                    [.. conjuncts.Where(Reads), .. where]);
            }

            return Above(where, static _ => false, _ => PushJoin(j));
        }

        private LogicalPlan PushJoin(JoinPlan j)
        {
            var w = Width;
            var leftCount = j.Left.Schema.Count;
            var left = Reads(j.Left);
            var right = Reads(j.Right);

            // The left side reads the domain, and has it in front: [domain, left, right].
            if (!right && j.JoinType is JoinType.Inner or JoinType.LeftOuter && (left || j.JoinType == JoinType.LeftOuter))
            {
                return new JoinPlan(
                    Push(j.Left),
                    _farther.Of(j.Right),
                    j.JoinType,
                    [.. j.EquiKeys.Select(e => e with { LeftIndex = e.LeftIndex + w })],
                    j.Residual is null ? null : Shift(j.Residual),
                    Widen(j.Schema),
                    j.AllowNullKeys);
            }

            // The right side does: [left, domain, right], and the domain is moved to the front.
            if (!left && j.JoinType is JoinType.Inner or JoinType.RightOuter)
            {
                var residual = j.Residual is null
                    ? null
                    : ExpressionRewriter.Rewrite(
                        j.Residual, c => c.Index < leftCount ? c : new ResolvedColumn(c.Index + w, c.Type), r => Value(r, leftCount));
                var joined = new JoinPlan(
                    _farther.Of(j.Left),
                    Push(j.Right),
                    j.JoinType,
                    [.. j.EquiKeys.Select(e => e with { RightIndex = e.RightIndex + w })],
                    residual,
                    new Schema([.. j.Schema.Columns.Take(leftCount), .. _schema.Columns, .. j.Schema.Columns.Skip(leftCount)]),
                    j.AllowNullKeys);
                return ProjectColumns(
                    joined,
                    [
                        .. Enumerable.Range(leftCount, w),
                        .. Enumerable.Range(0, leftCount),
                        .. Enumerable.Range(leftCount + w, j.Right.Schema.Count),
                    ]);
            }

            if (j.JoinType != JoinType.Inner)
            {
                // Its rows without a partner are other ones for each combination.
                throw Refused(j, "on the side of an outer join that is filled up with NULLs, or in its ON");
            }

            // Both do: [domain, left, domain, right], and the join matches the combinations too, NULL to NULL. A join
            // matches NULLs in all its keys or in none, so its own keys drop theirs beforehand.
            var pushedLeft = Push(j.Left);
            var pushedRight = Push(j.Right);
            if (!j.AllowNullKeys)
            {
                pushedLeft = NonNull(pushedLeft, j.EquiKeys.Select(e => e.LeftIndex + w));
                pushedRight = NonNull(pushedRight, j.EquiKeys.Select(e => e.RightIndex + w));
            }

            var both = new JoinPlan(
                pushedLeft,
                pushedRight,
                JoinType.Inner,
                [
                    .. _schema.Columns.Select((c, m) => new JoinEquality(m, m, c.Type)),
                    .. j.EquiKeys.Select(e => new JoinEquality(e.LeftIndex + w, e.RightIndex + w, e.KeyType)),
                ],
                j.Residual is null
                    ? null
                    : ExpressionRewriter.Rewrite(
                        j.Residual, c => new ResolvedColumn(c.Index + (c.Index < leftCount ? w : 2 * w), c.Type), r => Value(r, 0)),
                pushedLeft.Schema.Concat(pushedRight.Schema),
                AllowNullKeys: true);
            return ProjectColumns(
                both, [.. Enumerable.Range(0, w + leftCount), .. Enumerable.Range(2 * w + leftCount, j.Right.Schema.Count)]);
        }

        /// <summary><paramref name="project"/> over <paramref name="input"/>, its input pushed.</summary>
        public ProjectPlan PushProjection(ProjectPlan project, LogicalPlan input) => new(
            input,
            [.. Items(), .. project.Projections.Select(i => i with { Expression = Shift(i.Expression) })],
            Widen(project.Schema));

        /// <summary><paramref name="a"/> grouped by the domain too. Without a GROUP BY of its own it has a row also over no
        /// rows, which the groups lack for a combination without any (<see cref="EmptyGroup"/>).</summary>
        public AggregatePlan Group(AggregatePlan a) => new(
            Push(a.Input),
            [.. References(), .. a.GroupKeys.Select(Shift)],
            [.. a.Aggregates.Select(c => c.Argument is { } argument ? c with { Argument = Shift(argument) } : c)],
            Widen(a.Schema));

        // The combinations of the domain less those that have a group get the row over no rows.
        private LogicalPlan PushAggregate(AggregatePlan a)
        {
            var groups = Group(a);
            if (a.GroupKeys.Count > 0)
            {
                return groups;
            }

            var missing = new DifferencePlan(_values, new ProjectPlan(groups, Items(), _schema));
            return new UnionAllPlan(
                [groups, new ProjectPlan(missing, [.. Items(), .. EmptyGroup(groups)], groups.Schema)], groups.Schema);
        }

        private SemiJoinPlan PushSemiJoin(SemiJoinPlan sj, List<ResolvedExpression> where)
        {
            var reads = Reads(sj.Subquery);
            return new SemiJoinPlan(
                PushOrShare(sj.Input, where),
                reads ? Push(sj.Subquery) : _farther.Of(sj.Subquery),
                [.. reads ? OwnKeys() : [], .. Shift(sj.EquiKeys, reads ? Width : 0)],
                sj.IsAnti);
        }

        // Subqueries without a key: one that reads the domain has a value for each combination.
        private LogicalPlan PushScalars(ScalarSubqueryJoinPlan s, List<ResolvedExpression> where)
        {
            var plan = PushOrShare(s.Input, where);
            foreach (var subquery in s.Subqueries)
            {
                var schema = new Schema([.. plan.Schema.Columns, s.Schema[plan.Schema.Count - Width]]);
                plan = Reads(subquery)
                    ? new CorrelatedScalarSubqueryJoinPlan(plan, Push(subquery), [.. OwnKeys()], Width, schema)
                    : new ScalarSubqueryJoinPlan(plan, [_farther.Of(subquery)], schema);
            }

            return plan;
        }

        private CorrelatedScalarSubqueryJoinPlan PushScalarJoin(CorrelatedScalarSubqueryJoinPlan cs, List<ResolvedExpression> where)
        {
            var reads = Reads(cs.Subquery);
            return cs with
            {
                Input = PushOrShare(cs.Input, where),
                Subquery = reads ? Push(cs.Subquery) : _farther.Of(cs.Subquery),
                CorrelationKeys = [.. reads ? OwnKeys() : [], .. Shift(cs.CorrelationKeys, reads ? Width : 0)],
                ScalarColumnIndex = cs.ScalarColumnIndex + (reads ? Width : 0),
                Value = cs.Value is null ? null : ExpressionRewriter.ShiftColumnIndices(cs.Value, reads ? Width : 0),
                Schema = Widen(cs.Schema),
            };
        }

        // The rows of the query around, read by a subquery in it (ReadTwice): still computed once.
        private CteRef Pushed(CteRef cte)
        {
            if (!_pushedCtes.TryGetValue(cte, out var pushed))
            {
                pushed = new CteRef(cte.Name, Push(cte.Plan));
                _pushedCtes[cte] = pushed;
            }

            return pushed;
        }

        private bool Reads(LogicalPlan p) => _reads.In(p);

        private bool Reads(ResolvedExpression e) => _reads.In(e);

        /// <summary><paramref name="e"/> over a pushed plan: its columns behind the domain's, its outer columns the
        /// domain's.</summary>
        private ResolvedExpression Shift(ResolvedExpression e) =>
            ExpressionRewriter.Rewrite(e, c => new ResolvedColumn(c.Index + Width, c.Type), r => Value(r, 0));

        // Keys of a join of a pushed input with a subquery whose own columns start at `at`.
        private IEnumerable<SemiJoinEqui> Shift(IReadOnlyList<SemiJoinEqui> keys, int at) =>
            keys.Select(k => k with { OuterKey = Shift(k.OuterKey), InnerColumnIndex = k.InnerColumnIndex + at });

        /// <summary>The outer column <paramref name="r"/> reads, where the domain's columns start at <paramref name="at"/>.</summary>
        private ResolvedExpression Value(ResolvedCorrelationRef r, int at) =>
            _column.TryGetValue(r.OuterIndex, out var column) ? new ResolvedColumn(at + column, r.Type) : _scope.Value(r.OuterIndex);

        private Schema Widen(Schema schema) => _schema.Concat(schema);

        private List<ProjectionItem> Items() =>
            [.. _schema.Columns.Select((c, m) => new ProjectionItem(new ResolvedColumn(m, c.Type), c.Name))];

        private IEnumerable<ResolvedExpression> References() => _schema.Columns.Select((c, m) => new ResolvedColumn(m, c.Type));

        /// <summary>The domain in front of a pushed input against the domain in front of a pushed subquery.</summary>
        private IEnumerable<SemiJoinEqui> OwnKeys() =>
            _schema.Columns.Select((c, m) => new NullSafeSemiJoinEqui(new ResolvedColumn(m, c.Type), m, c.Type));

        private static LogicalPlan NonNull(LogicalPlan p, IEnumerable<int> keys)
        {
            var nullable = keys.Where(i => p.Schema[i].Type.Nullable)
                .Select(i => (ResolvedExpression)new ResolvedIsNull(
                    new ResolvedColumn(i, p.Schema[i].Type), Negated: true, new SqlBooleanType(false)))
                .ToList();
            return nullable.Count == 0 ? p : new FilterPlan(p, ExpressionRewriter.AndAll(nullable));
        }

        private ResolveException Refused(LogicalPlan reader, string where) =>
            OuterReadRefused(_scope, FindAllCorrelations(reader).Where(_column.ContainsKey).Min(), where);

        // Named by what reads the domain at the rows, or beside them.
        private ResolveException Unlinked(IReadOnlyList<ResolvedExpression> where)
        {
            var read = where.SelectMany(ExpressionRewriter.CollectCorrelationIndices).Where(_column.ContainsKey).ToList();
            var name = NameOf(_scope, (read.Count > 0 ? read : FindAllCorrelations(_reader).Where(_column.ContainsKey)).Min());
            return new ResolveException(
                $"a correlated subquery reads the outer column '{name}', "
                + "but no equality (own column = outer column) links the rows it reads there to the outer query: "
                + "it would need every combination of the two, which is not supported");
        }
    }

    /// <summary>
    /// The reads of outer columns in a plan resolved in <paramref name="scope"/>, seen from the query around it: a column
    /// further out is a read of that query's own. The columns of that query itself are <see cref="Domain"/>'s.
    /// </summary>
    private sealed class OuterReads(OuterScope scope)
    {
        private readonly ReadsMemo _reads = new(static _ => true);
        private readonly Dictionary<LogicalPlan, LogicalPlan> _moved = new(ReferenceEqualityComparer.Instance);
        private readonly Dictionary<CteRef, CteRef> _movedCtes = new(ReferenceEqualityComparer.Instance);

        public LogicalPlan Of(LogicalPlan p)
        {
            if (!_moved.TryGetValue(p, out var moved))
            {
                moved = _reads.In(p) ? Moved(RankTopK.MapChildren(p, Of)) : p;
                _moved[p] = moved;
            }

            return moved;
        }

        public ResolvedExpression Of(ResolvedExpression e) => ExpressionRewriter.Rewrite(e, c => c, r => scope.Value(r.OuterIndex));

        // Every kind of node that may hold an outer column; the clauses of the others refuse one (WithoutOuterReads).
        private LogicalPlan Moved(LogicalPlan p) => p switch
        {
            FilterPlan f => f with { Predicate = Of(f.Predicate) },
            ProjectPlan pr => pr with { Projections = [.. pr.Projections.Select(i => i with { Expression = Of(i.Expression) })] },
            JoinPlan { Residual: { } on } j => j with { Residual = Of(on) },
            AggregatePlan a => a with
            {
                GroupKeys = [.. a.GroupKeys.Select(Of)],
                Aggregates = [.. a.Aggregates.Select(c => c.Argument is { } argument ? c with { Argument = Of(argument) } : c)],
            },
            SemiJoinPlan sj => sj with { EquiKeys = Of(sj.EquiKeys) },
            CorrelatedScalarSubqueryJoinPlan cs => cs with { CorrelationKeys = Of(cs.CorrelationKeys) },
            CteScanPlan c => c with { Cte = Of(c.Cte) },
            _ => p,
        };

        private List<SemiJoinEqui> Of(IReadOnlyList<SemiJoinEqui> keys) => [.. keys.Select(k => k with { OuterKey = Of(k.OuterKey) })];

        private CteRef Of(CteRef cte)
        {
            if (!_movedCtes.TryGetValue(cte, out var moved))
            {
                moved = new CteRef(cte.Name, Of(cte.Plan));
                _movedCtes[cte] = moved;
            }

            return moved;
        }
    }

    /// <summary>Which nodes read an outer column that <paramref name="which"/> takes, themselves or below: each node is
    /// looked at once.</summary>
    private sealed class ReadsMemo(Func<int, bool> which)
    {
        private readonly Dictionary<LogicalPlan, bool> _known = new(ReferenceEqualityComparer.Instance);

        public bool In(LogicalPlan p)
        {
            if (!_known.TryGetValue(p, out var reads))
            {
                VisitNode(p, e => reads |= In(e), child => reads |= In(child));
                _known[p] = reads;
            }

            return reads;
        }

        public bool In(ResolvedExpression e) => ExpressionRewriter.CollectCorrelationIndices(e).Any(which);
    }
}
