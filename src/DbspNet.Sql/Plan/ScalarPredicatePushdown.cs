// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System;
using System.Collections.Generic;
using System.Linq;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Expressions;
using DbspNet.Sql.Optimizer;
using DbspNet.Sql.Parser.Ast;
using DbspNet.Sql.TypeSystem;

namespace DbspNet.Sql.Plan;

/// <summary>
/// Evaluates a predicate that reads scalar subqueries and no outer column, such as
/// <c>(SELECT COUNT(*) FROM i) &gt; 0</c>, inside the subquery, and joins the boolean to the outer rows
/// instead of the scalar (issue #165). A joined value that moves retracts and re-inserts every outer row
/// it is joined to; the boolean moves only when the predicate's answer does.
///
/// <para><b>What moves.</b> The largest boolean subexpressions that read only scalar columns, where:</para>
/// <list type="bullet">
/// <item>evaluating it cannot raise (<see cref="CannotRaise"/>): inside the subquery it runs even when there
/// is no outer row, or when a CASE would have skipped it;</item>
/// <item>it does not hide an error in the scalar itself, as in <c>COALESCE(TRUE, (SELECT 1 / COUNT(*) FROM i)
/// &gt; 0)</c>: the two projections fuse, so the scalar must be read whatever the row holds
/// (<see cref="AlwaysReadsTheScalar"/>);</item>
/// <item>nothing else reads its scalars: otherwise the scalar must be joined anyway, and the boolean would
/// only add a second join, with a second copy of the outer side;</item>
/// <item>an empty subquery still gives the predicate's value over NULL, see below;</item>
/// <item>its scalars are all uncorrelated, or it reads a single correlated one;</item>
/// <item>with <c>DBSPNET_SIGNED_INPUTS</c>, no row of the subquery can have a negative weight. The predicate maps
/// different scalar rows to one boolean, and weights that cancel there would look like an empty subquery.</item>
/// </list>
///
/// <para><b>Empty subqueries.</b> The join gives an outer row NULL when the subquery has no row, which stood
/// for the scalar and now stands for the predicate. That is right when the predicate is NULL over NULL. A
/// predicate typed NOT NULL (<c>IS NULL</c>, <c>COALESCE(s, 0) &gt; 0</c>) is never NULL itself, so NULL can
/// only mean an empty subquery and the reader replaces it. A nullable predicate that is not NULL over NULL
/// (<c>s IS NULL OR s &gt; 5</c>) moves only into a subquery that always has a row. A correlated join has
/// <see cref="CorrelatedScalarSubqueryJoinPlan.EmptyValue"/> for this, and takes any predicate. Where the join computes
/// the scalar (<see cref="CorrelatedScalarSubqueryJoinPlan.Value"/>), it computes the predicate over it instead.</para>
///
/// <para><b>Several scalars.</b> <c>(SELECT COUNT(*) FROM i) &gt; (SELECT COUNT(*) FROM j)</c> joins the
/// scalars to each other first, onto one that always has a row.</para>
/// </summary>
internal static class ScalarPredicatePushdown
{
    /// <summary>
    /// Rewrite <paramref name="joined"/>, the scalar subquery joins layered on <paramref name="input"/>, and
    /// <paramref name="readers"/>, the only expressions that read the columns those joins append. The input's
    /// columns keep their indices.
    /// </summary>
    public static (LogicalPlan Joined, IReadOnlyList<ResolvedExpression> Readers) Apply(
        LogicalPlan input, LogicalPlan joined, IReadOnlyList<ResolvedExpression> readers)
    {
        var layers = Layers.Of(input, joined);
        if (layers.ScalarCount == 0)
        {
            return (joined, readers);
        }

        var pushed = Choose(layers, readers);
        if (pushed.Count == 0)
        {
            return (joined, readers);
        }

        var replacements = new Dictionary<ResolvedExpression, ResolvedExpression>(ReferenceEqualityComparer.Instance);
        var newJoined = layers.Rebuild(pushed, replacements, out var newIndex);
        return (newJoined, readers.Select(Rewrite).ToList());

        ResolvedExpression Rewrite(ResolvedExpression e) =>
            replacements.TryGetValue(e, out var replacement) ? replacement
            : e is ResolvedColumn c && newIndex.TryGetValue(c.Index, out var at) ? c with { Index = at }
            : ExpressionRewriter.MapChildren(e, Rewrite);
    }

    // The predicates to push. A scalar read outside the one predicate that reads it is blocked, and the
    // search repeats: a smaller predicate inside a dropped one may still be free of blocked scalars.
    private static List<ResolvedExpression> Choose(Layers layers, IReadOnlyList<ResolvedExpression> readers)
    {
        var reads = new Dictionary<int, int>();
        foreach (var reader in readers)
        {
            ExpressionRewriter.CountColumnReferences(reader, reads);
        }

        var blocked = new HashSet<int>();
        while (true)
        {
            var found = new List<ResolvedExpression>();
            foreach (var reader in readers)
            {
                Collect(reader, layers, blocked, found);
            }

            var newlyBlocked = false;
            foreach (var predicate in found)
            {
                var own = new Dictionary<int, int>();
                ExpressionRewriter.CountColumnReferences(predicate, own);
                foreach (var (scalar, count) in own)
                {
                    newlyBlocked |= count != reads[scalar] && blocked.Add(scalar);
                }
            }

            if (!newlyBlocked)
            {
                return found;
            }
        }
    }

    private static void Collect(ResolvedExpression e, Layers layers, HashSet<int> blocked, List<ResolvedExpression> found)
    {
        if (IsCandidate(e, layers, blocked))
        {
            found.Add(e);
            return;
        }

        ExpressionRewriter.MapChildren(e, child =>
        {
            Collect(child, layers, blocked, found);
            return child;
        });
    }

    private static bool IsCandidate(ResolvedExpression e, Layers layers, HashSet<int> blocked)
    {
        if (e.Type is not SqlBooleanType || e is ResolvedColumn)
        {
            return false;
        }

        var columns = ExpressionRewriter.CollectColumnIndices(e);
        if (columns.Count == 0
            || columns.Any(c => !layers.IsScalar(c) || blocked.Contains(c))
            || (columns.Count > 1 && columns.Any(layers.IsCorrelated))
            || !CannotRaise(e)
            || (columns.Count == 1 && layers.ScalarMayRaise(columns.First()) && !AlwaysReadsTheScalar(e))
            || (SignedInputsMode.Enabled && !columns.All(c => PlanWeightPositivity.IsNonNegative(layers.Subquery(c)))))
        {
            return false;
        }

        return columns.Count == 1 && layers.IsCorrelated(columns.First())
            || columns.Any(c => AlwaysHasARow(layers.Subquery(c)))
            || (columns.Count == 1 && (!e.Type.Nullable || OverNull(e, layers) is null));
    }

    /// <summary>The predicate's value when each scalar it reads is NULL.</summary>
    private static object? OverNull(ResolvedExpression predicate, Layers layers) =>
        ExpressionCompiler.CompileScalar(layers.Substitute(predicate, c => NullOf(c.Type)))([]);

    private static ResolvedLiteral NullOf(SqlType type) => new(LiteralKind.Null, null, type.WithNullable(true));

    /// <summary>An aggregate without GROUP BY has one row even over no input.</summary>
    private static bool AlwaysHasARow(LogicalPlan plan) => plan switch
    {
        AggregatePlan a => a.GroupKeys.Count == 0 && a.Aggregates.Count > 0,
        ProjectPlan p => AlwaysHasARow(p.Input),
        ScalarSubqueryJoinPlan s => AlwaysHasARow(s.Input),
        _ => false,
    };

    /// <summary>
    /// Whether <paramref name="e"/> evaluates without a data error whatever its columns hold. Wider than
    /// <see cref="PlanOptimizer.MayRaise"/>, which guards rewrites of every query: the casts a comparison
    /// inserts to reach its common type must pass here, or <c>SUM(x) &gt; 0</c> would not move. A
    /// correlation reference reads an outer column, so it does not pass.
    /// </summary>
    internal static bool CannotRaise(ResolvedExpression e) => e switch
    {
        ResolvedColumn or ResolvedLiteral => true,
        ResolvedBinary { Operator: BinaryOperator.Equal or BinaryOperator.NotEqual or BinaryOperator.Less
            or BinaryOperator.LessEqual or BinaryOperator.Greater or BinaryOperator.GreaterEqual
            or BinaryOperator.And or BinaryOperator.Or } b => CannotRaise(b.Left) && CannotRaise(b.Right),
        ResolvedUnary { Operator: UnaryOperator.Not } u => CannotRaise(u.Operand),
        ResolvedIsNull n => CannotRaise(n.Operand),
        ResolvedInList l => CannotRaise(l.Probe) && l.Values.All(CannotRaise),
        ResolvedCaseWhen c => c.Whens.All(w => CannotRaise(w.Condition) && CannotRaise(w.Result))
            && (c.ElseResult is null || CannotRaise(c.ElseResult)),
        ResolvedFunctionCall { FunctionName: "coalesce" } f => f.Arguments.All(CannotRaise),
        ResolvedCast c => CannotRaise(c.Operand) && (c.Safe || CastAlwaysFits(c) || ConstantCastFits(c)),
        _ => false,
    };

    /// <summary>
    /// Whether evaluating <paramref name="e"/>, which reads one scalar, always evaluates it and lets its error
    /// out. Several scalars are joined below the predicate, and no projection fuses across that join.
    /// CASE and COALESCE evaluate their first operand only, and so does the typed compiler's AND / OR when that
    /// decides the answer; a safe cast swallows the error.
    /// </summary>
    private static bool AlwaysReadsTheScalar(ResolvedExpression e) => e switch
    {
        ResolvedColumn => true,
        ResolvedBinary { Operator: BinaryOperator.And or BinaryOperator.Or } b => AlwaysReadsTheScalar(b.Left),
        ResolvedBinary b => AlwaysReadsTheScalar(b.Left) || AlwaysReadsTheScalar(b.Right),
        ResolvedUnary u => AlwaysReadsTheScalar(u.Operand),
        ResolvedIsNull n => AlwaysReadsTheScalar(n.Operand),
        ResolvedInList l => AlwaysReadsTheScalar(l.Probe),
        ResolvedCaseWhen c => AlwaysReadsTheScalar(c.Whens[0].Condition),
        ResolvedFunctionCall { FunctionName: "coalesce" } f => AlwaysReadsTheScalar(f.Arguments[0]),
        ResolvedCast c => !c.Safe && AlwaysReadsTheScalar(c.Operand),
        _ => false,
    };

    // Every value of the source type has a value in the target type.
    private static bool CastAlwaysFits(ResolvedCast cast) =>
        cast.NarrowIntegerBits == 0 && (cast.Operand.Type, cast.Type) switch
        {
            (SqlNullType, _) => true,
            (SqlIntegerType, SqlIntegerType or SqlBigintType or SqlRealType or SqlDoubleType) => true,
            (SqlBigintType, SqlBigintType or SqlRealType or SqlDoubleType) => true,
            (SqlRealType, SqlRealType or SqlDoubleType) => true,
            (SqlDoubleType, SqlDoubleType) => true,
            (SqlIntegerType, SqlDecimalType d) => d.Precision - d.Scale >= 10,
            (SqlBigintType, SqlDecimalType d) => d.Precision - d.Scale >= 19,
            (SqlDecimalType s, SqlDecimalType d) => d.Scale >= s.Scale && d.Precision - d.Scale >= s.Precision - s.Scale,
            (SqlDecimalType, SqlRealType or SqlDoubleType) => true,
            (SqlVarcharType, SqlVarcharType) => true,
            (SqlBooleanType, SqlBooleanType) => true,
            (SqlDateType, SqlDateType or SqlTimestampType) => true,
            (SqlTimeType, SqlTimeType) => true,
            (SqlTimestampType, SqlTimestampType) => true,
            _ => false,
        };

    // A cast of a literal, as a comparison or CAST('2026-01-01' AS DATE) makes: try it.
    private static bool ConstantCastFits(ResolvedCast cast)
    {
        if (cast.Operand is not ResolvedLiteral)
        {
            return false;
        }

        try
        {
            ExpressionCompiler.CompileScalar(cast)([]);
            return true;
        }
        catch (Exception e) when (e is FormatException or ArithmeticException or ArgumentException or InvalidOperationException)
        {
            return false;
        }
    }

    /// <summary>The joins <see cref="Resolver"/> layered on an input, or on a CTE of it: the correlated ones from the
    /// bottom up, one column each, then one join for all the uncorrelated.</summary>
    private sealed class Layers
    {
        private readonly LogicalPlan _input;
        private readonly List<CorrelatedScalarSubqueryJoinPlan> _correlated = [];
        private readonly IReadOnlyList<LogicalPlan> _uncorrelated = [];
        private readonly Schema _schema;

        private Layers(LogicalPlan input, LogicalPlan joined)
        {
            _schema = joined.Schema;
            var plan = joined;
            if (!ReferenceEquals(plan, input) && plan is ScalarSubqueryJoinPlan s)
            {
                _uncorrelated = s.Subqueries;
                plan = s.Input;
            }

            while (!ReferenceEquals(plan, input) && plan is CorrelatedScalarSubqueryJoinPlan layer)
            {
                _correlated.Insert(0, layer);
                plan = layer.Input;
            }

            _input = plan;
        }

        public static Layers Of(LogicalPlan input, LogicalPlan joined) => new(input, joined);

        public int ScalarCount => _correlated.Count + _uncorrelated.Count;

        private int FirstScalar => _input.Schema.Count;

        private int FirstUncorrelated => FirstScalar + _correlated.Count;

        public bool IsScalar(int column) => column >= FirstScalar;

        public bool IsCorrelated(int column) => column >= FirstScalar && column < FirstUncorrelated;

        public LogicalPlan Subquery(int column) =>
            IsCorrelated(column) ? _correlated[column - FirstScalar].Subquery : _uncorrelated[column - FirstUncorrelated];

        /// <summary>Whether a projection the predicate would fuse with may raise. That covers a correlated
        /// scalar's EmptyValue too: it is the subquery's top projection over constants.</summary>
        public bool ScalarMayRaise(int column) =>
            (IsCorrelated(column) && _correlated[column - FirstScalar].Value is not null)
            || ProjectionMayRaise(Subquery(column), [IsCorrelated(column) ? _correlated[column - FirstScalar].ScalarColumnIndex : 0]);

        // Follows the columns down to what computes them. The optimizer moves a filter below a projection, so
        // the projections on both sides of it fuse. Nothing fuses across another node; a CTE or view
        // reference, which may be compiled in place, is below SingleRowGuard's join.
        private static bool ProjectionMayRaise(LogicalPlan plan, HashSet<int> columns) => plan switch
        {
            FilterPlan f => ProjectionMayRaise(f.Input, columns),
            ProjectPlan p => columns.Any(c => !CannotRaise(p.Projections[c].Expression))
                || ProjectionMayRaise(
                    p.Input, columns.SelectMany(c => ExpressionRewriter.CollectColumnIndices(p.Projections[c].Expression)).ToHashSet()),
            _ => false,
        };

        /// <summary><paramref name="e"/>, which reads only scalar columns, with each replaced.</summary>
        public ResolvedExpression Substitute(ResolvedExpression e, Func<ResolvedColumn, ResolvedExpression> with) =>
            e is ResolvedColumn c ? with(c) : ExpressionRewriter.MapChildren(e, child => Substitute(child, with));

        /// <summary>The joins with <paramref name="predicates"/> evaluated in the subqueries. Adds what each
        /// predicate reads as to <paramref name="replacements"/>; <paramref name="newIndex"/> maps the scalar
        /// columns that are left.</summary>
        public LogicalPlan Rebuild(
            List<ResolvedExpression> predicates,
            Dictionary<ResolvedExpression, ResolvedExpression> replacements,
            out Dictionary<int, int> newIndex)
        {
            var byScalar = new Dictionary<int, ResolvedExpression>();
            foreach (var predicate in predicates)
            {
                foreach (var scalar in ExpressionRewriter.CollectColumnIndices(predicate))
                {
                    byScalar[scalar] = predicate;
                }
            }

            newIndex = [];
            var plan = _input;
            for (var i = 0; i < _correlated.Count; i++)
            {
                var layer = _correlated[i];
                var column = FirstScalar + i;
                newIndex[column] = column;
                var type = layer.Schema[column].Type;
                if (byScalar.TryGetValue(column, out var predicate))
                {
                    var empty = EmptyValue(layer, predicate);
                    layer = layer.Value is { } value
                        ? layer with { Value = Substitute(predicate, _ => value), EmptyValue = empty }
                        : layer with { Subquery = Project(layer, predicate), EmptyValue = empty };
                    type = predicate.Type.WithNullable(true);
                    replacements[predicate] = Reader(predicate, column);
                }

                plan = layer with { Input = plan, Schema = plan.Schema.Concat(HiddenColumn(column, type)) };
            }

            if (_uncorrelated.Count == 0)
            {
                return plan;
            }

            var subqueries = new List<LogicalPlan>(_uncorrelated.Count);
            var schema = plan.Schema;
            for (var column = FirstUncorrelated; column < _schema.Count; column++)
            {
                LogicalPlan subquery;
                if (!byScalar.TryGetValue(column, out var predicate))
                {
                    newIndex[column] = schema.Count;
                    subquery = Subquery(column);
                }
                else if (replacements.ContainsKey(predicate))
                {
                    // Joined where the predicate's first scalar was.
                    continue;
                }
                else
                {
                    replacements[predicate] = Reader(predicate, schema.Count);
                    subquery = Evaluate(predicate, schema.Count);
                }

                subqueries.Add(subquery);
                schema = schema.Concat(HiddenColumn(schema.Count, subquery.Schema[0].Type.WithNullable(true)));
            }

            return new ScalarSubqueryJoinPlan(plan, subqueries, schema);
        }

        // Resolver.IsHiddenSubqueryColumn knows these by name.
        private static Schema HiddenColumn(int index, SqlType type) => new([new SchemaColumn($"$sub{index}", type)]);

        /// <summary>What the outer query reads for <paramref name="predicate"/>, joined at
        /// <paramref name="column"/>: of the predicate's own type, so a view's schema does not change.</summary>
        private ResolvedExpression Reader(ResolvedExpression predicate, int column)
        {
            var joined = new ResolvedColumn(column, predicate.Type.WithNullable(true));
            return predicate.Type.Nullable
                ? joined
                : BuiltinScalarFunctions.ResolveCoalesce(
                    [joined, new ResolvedLiteral(LiteralKind.Boolean, OverNull(predicate, this), predicate.Type)]);
        }

        // The correlated subquery with its scalar column replaced by the predicate over it.
        private ProjectPlan Project(CorrelatedScalarSubqueryJoinPlan layer, ResolvedExpression predicate)
        {
            var schema = layer.Subquery.Schema;
            var items = new List<ProjectionItem>(schema.Count);
            var columns = new List<SchemaColumn>(schema.Count);
            for (var i = 0; i < schema.Count; i++)
            {
                var c = schema[i];
                var read = new ResolvedColumn(i, c.Type);
                var item = i == layer.ScalarColumnIndex ? Substitute(predicate, _ => read) : read;
                items.Add(new ProjectionItem(item, c.Name, c.Qualifier));
                columns.Add(i == layer.ScalarColumnIndex ? c with { Type = item.Type.WithNullable(true) } : c);
            }

            return new ProjectPlan(layer.Subquery, items, new Schema(columns));
        }

        // The predicate over the scalar's value for an outer row with no inner row. As before, an error in
        // that value raises only where a row is padded.
        private ResolvedExpression EmptyValue(CorrelatedScalarSubqueryJoinPlan layer, ResolvedExpression predicate) =>
            Substitute(predicate, c => layer.EmptyValue ?? NullOf(c.Type));

        // The predicate over its uncorrelated scalars, as a one-column subquery.
        private ProjectPlan Evaluate(ResolvedExpression predicate, int column)
        {
            var scalars = ExpressionRewriter.CollectColumnIndices(predicate).Order().ToList();
            if (scalars.Count > 1)
            {
                // First the one that always has a row: the others are joined to it, NULL when empty.
                var first = scalars.First(c => AlwaysHasARow(Subquery(c)));
                scalars.Remove(first);
                scalars.Insert(0, first);
            }

            var source = Subquery(scalars[0]);
            if (scalars.Count > 1)
            {
                var schema = source.Schema;
                foreach (var scalar in scalars.Skip(1))
                {
                    schema = schema.Concat(HiddenColumn(schema.Count, Subquery(scalar).Schema[0].Type.WithNullable(true)));
                }

                source = new ScalarSubqueryJoinPlan(source, scalars.Skip(1).Select(Subquery).ToList(), schema);
            }

            var over = Substitute(predicate, c =>
            {
                var at = scalars.IndexOf(c.Index);
                return new ResolvedColumn(at, source.Schema[at].Type);
            });
            var name = $"$sub{column}";

            // Nullable even if the predicate is not: the typed compiler builds the joined row from this schema,
            // and must be able to pad it.
            return new ProjectPlan(
                source, [new ProjectionItem(over, name)], new Schema([new SchemaColumn(name, over.Type.WithNullable(true))]));
        }
    }
}
