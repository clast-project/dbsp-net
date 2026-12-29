// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Collections.Generic;
using System.Linq;
using DbspNet.Sql.Plan;
using DbspNet.Sql.TypeSystem;
using BinOp = DbspNet.Sql.Parser.Ast.BinaryOperator;

namespace DbspNet.Sql.Optimizer;

/// <summary>
/// Structural manipulation of <see cref="ResolvedExpression"/> trees —
/// helpers the optimizer uses for predicate pushdown and projection
/// composition. Every routine is pure and returns a new tree; nothing is
/// mutated.
/// </summary>
internal static class ExpressionRewriter
{
    /// <summary>
    /// Split a top-level <c>AND</c> conjunction into its conjuncts. Nested
    /// ANDs flatten, so <c>(a AND b) AND c</c> yields <c>[a, b, c]</c>.
    /// Non-AND expressions yield a single-element list.
    /// </summary>
    public static List<ResolvedExpression> SplitAnd(ResolvedExpression expr)
    {
        var result = new List<ResolvedExpression>();
        Walk(expr, result);
        return result;

        static void Walk(ResolvedExpression e, List<ResolvedExpression> acc)
        {
            if (e is ResolvedBinary { Operator: BinOp.And } b)
            {
                Walk(b.Left, acc);
                Walk(b.Right, acc);
            }
            else
            {
                acc.Add(e);
            }
        }
    }

    /// <summary>
    /// Combine a list of conjuncts into a single <c>a AND b AND …</c>
    /// expression (left-associative). Throws on an empty list.
    /// </summary>
    public static ResolvedExpression AndAll(IReadOnlyList<ResolvedExpression> conjuncts)
    {
        if (conjuncts.Count == 0)
        {
            throw new ArgumentException("AndAll requires at least one conjunct", nameof(conjuncts));
        }

        var result = conjuncts[0];
        for (var i = 1; i < conjuncts.Count; i++)
        {
            var nullable = result.Type.Nullable || conjuncts[i].Type.Nullable;
            result = new ResolvedBinary(
                BinOp.And, result, conjuncts[i], new SqlBooleanType(nullable));
        }

        return result;
    }

    /// <summary>Collect every distinct column index referenced by the expression.</summary>
    public static HashSet<int> CollectColumnIndices(ResolvedExpression expr)
    {
        var set = new HashSet<int>();
        VisitColumns(expr, i => set.Add(i));
        return set;
    }

    /// <summary>How many times each column index is referenced, added into <paramref name="counts"/>.</summary>
    public static void CountColumnReferences(ResolvedExpression expr, Dictionary<int, int> counts) =>
        VisitColumns(expr, i => counts[i] = counts.GetValueOrDefault(i) + 1);

    /// <summary>
    /// Whether <paramref name="inner"/> had better stay a projection of its own under <paramref name="outer"/>. Put in for
    /// the columns that read it, an expression is computed as often as it is read. For a small one that is cheaper than a row in
    /// between, but layers of them (x + x over x + x) double with each, in the time to compile them and in that of every row.
    /// </summary>
    public static bool IsBetterApart(IEnumerable<ResolvedExpression> outer, IReadOnlyList<ProjectionItem> inner) =>
        Repeated(outer, inner).Values.Sum() > MostRepeated;

    /// <summary>
    /// The columns of <paramref name="inner"/> that the conjuncts of a filter above it had better read as they are; none where
    /// the whole filter can go below. Small ones do not count as long as they do not add up to too much, so that a conjunct
    /// that reads only those goes below. What stays above reads the others as often as before, so when the optimizer comes by
    /// again and asks for that alone, it does not move bit by bit after all.
    /// </summary>
    public static HashSet<int> BetterReadAsTheyAre(ResolvedExpression filter, IReadOnlyList<ProjectionItem> inner)
    {
        var repeated = Repeated([filter], inner);
        if (repeated.Values.Sum() <= MostRepeated)
        {
            return [];
        }

        var small = repeated.Values.Where(IsSmall).Sum() <= MostRepeated;
        return [.. repeated.Where(r => !small || !IsSmall(r.Value)).Select(r => r.Key)];

        static bool IsSmall(long nodes) => nodes <= MostRepeated / 10;
    }

    // The nodes that are computed for each column that is read more than once, if it is put in. Columns and literals are free.
    private static Dictionary<int, long> Repeated(IEnumerable<ResolvedExpression> outer, IReadOnlyList<ProjectionItem> inner)
    {
        var uses = new Dictionary<int, int>();
        foreach (var e in outer)
        {
            CountColumnReferences(e, uses);
        }

        return uses.Where(u => u.Value > 1 && inner[u.Key].Expression is not (ResolvedColumn or ResolvedLiteral))
            .ToDictionary(u => u.Key, u => (long)u.Value * Size(inner[u.Key].Expression));
    }

    // Far beyond what a query has that nobody generated, so that those keep their plans, and what is saved of them.
    private const int MostRepeated = 1_000;

    /// <summary>How many nodes <paramref name="expr"/> has.</summary>
    internal static int Size(ResolvedExpression expr)
    {
        var size = 0;
        Visit(expr, _ => size++);
        return size;
    }

    // Calls `visit` once per ResolvedColumn occurrence (not correlation refs, which index
    // into the OUTER schema; the decorrelator walks those via CollectCorrelationIndices).
    private static void VisitColumns(ResolvedExpression e, Action<int> visit) =>
        Visit(e, node =>
        {
            if (node is ResolvedColumn c)
            {
                visit(c.Index);
            }
        });

    // Calls `visit` for each node, a parent before its children and those in evaluation order.
    private static void Visit(ResolvedExpression e, Action<ResolvedExpression> visit)
    {
        visit(e);
        switch (e)
        {
            case ResolvedBinary b:
                Visit(b.Left, visit);
                Visit(b.Right, visit);
                break;
            case ResolvedUnary u:
                Visit(u.Operand, visit);
                break;
            case ResolvedIsNull isn:
                Visit(isn.Operand, visit);
                break;
            case ResolvedCast cast:
                Visit(cast.Operand, visit);
                break;
            case ResolvedFunctionCall fn:
                foreach (var a in fn.Arguments)
                {
                    Visit(a, visit);
                }

                break;
            case ResolvedInList il:
                Visit(il.Probe, visit);
                foreach (var v in il.Values)
                {
                    Visit(v, visit);
                }

                break;
            case ResolvedCaseWhen ce:
                foreach (var w in ce.Whens)
                {
                    Visit(w.Condition, visit);
                    Visit(w.Result, visit);
                }

                if (ce.ElseResult is not null)
                {
                    Visit(ce.ElseResult, visit);
                }

                break;
        }
    }

    /// <summary>
    /// Collect the set of outer-column indices referenced by
    /// <see cref="ResolvedCorrelationRef"/> nodes in the expression. Used
    /// by the decorrelator to identify which outer columns a correlated
    /// subquery depends on.
    /// </summary>
    public static HashSet<int> CollectCorrelationIndices(ResolvedExpression expr)
    {
        var set = new HashSet<int>();
        Walk(expr, set);
        return set;

        static void Walk(ResolvedExpression e, HashSet<int> acc)
        {
            switch (e)
            {
                case ResolvedCorrelationRef r:
                    acc.Add(r.OuterIndex);
                    break;
                case ResolvedBinary b:
                    Walk(b.Left, acc);
                    Walk(b.Right, acc);
                    break;
                case ResolvedUnary u:
                    Walk(u.Operand, acc);
                    break;
                case ResolvedIsNull isn:
                    Walk(isn.Operand, acc);
                    break;
                case ResolvedCast cast:
                    Walk(cast.Operand, acc);
                    break;
                case ResolvedFunctionCall fn:
                    foreach (var a in fn.Arguments)
                    {
                        Walk(a, acc);
                    }

                    break;
                case ResolvedInList il:
                    Walk(il.Probe, acc);
                    foreach (var v in il.Values)
                    {
                        Walk(v, acc);
                    }

                    break;
                case ResolvedCaseWhen ce:
                    foreach (var w in ce.Whens)
                    {
                        Walk(w.Condition, acc);
                        Walk(w.Result, acc);
                    }

                    if (ce.ElseResult is not null)
                    {
                        Walk(ce.ElseResult, acc);
                    }

                    break;
            }
        }
    }

    /// <summary>
    /// <paramref name="expr"/> with each direct child replaced by <paramref name="map"/> of it, called in
    /// evaluation order; an expression without children is returned as it is.
    /// </summary>
    public static ResolvedExpression MapChildren(ResolvedExpression expr, Func<ResolvedExpression, ResolvedExpression> map) =>
        expr switch
        {
            // `with`, not a fresh node: keeps the dialect flags stamped at resolve time.
            ResolvedBinary b => b with { Left = map(b.Left), Right = map(b.Right) },
            ResolvedUnary u => u with { Operand = map(u.Operand) },
            ResolvedIsNull isn => isn with { Operand = map(isn.Operand) },
            ResolvedCast cast => cast with { Operand = map(cast.Operand) },
            ResolvedFunctionCall fn => fn with { Arguments = fn.Arguments.Select(map).ToList() },
            ResolvedInList il => il with { Probe = map(il.Probe), Values = il.Values.Select(map).ToList() },
            ResolvedCaseWhen ce => ce with
            {
                Whens = ce.Whens.Select(w => new ResolvedCaseClause(map(w.Condition), map(w.Result))).ToList(),
                ElseResult = ce.ElseResult is null ? null : map(ce.ElseResult),
            },
            _ => expr,
        };

    /// <summary><paramref name="expr"/> with each column replaced by <paramref name="column"/>'s result and each
    /// correlation reference by <paramref name="correlation"/>'s.</summary>
    public static ResolvedExpression Rewrite(
        ResolvedExpression expr,
        Func<ResolvedColumn, ResolvedExpression> column,
        Func<ResolvedCorrelationRef, ResolvedExpression> correlation)
    {
        return Map(expr);

        ResolvedExpression Map(ResolvedExpression e) => e switch
        {
            ResolvedColumn c => column(c),
            ResolvedCorrelationRef r => correlation(r),
            _ => MapChildren(e, Map),
        };
    }

    /// <summary>
    /// Shift every column index in the expression by <paramref name="delta"/>.
    /// Used when pushing a predicate past a join into the right-side input:
    /// join-output columns [leftCount, leftCount + rightCount) need to
    /// become [0, rightCount) before being applied to the right input.
    /// </summary>
    public static ResolvedExpression ShiftColumnIndices(ResolvedExpression expr, int delta)
    {
        return expr switch
        {
            ResolvedColumn c => new ResolvedColumn(c.Index + delta, c.Type),
            // `with`, not a fresh node: keeps the dialect flags stamped at resolve time.
            ResolvedBinary b => b with
            {
                Left = ShiftColumnIndices(b.Left, delta),
                Right = ShiftColumnIndices(b.Right, delta),
            },
            ResolvedUnary u => new ResolvedUnary(
                u.Operator, ShiftColumnIndices(u.Operand, delta), u.Type),
            ResolvedIsNull isn => new ResolvedIsNull(
                ShiftColumnIndices(isn.Operand, delta), isn.Negated, isn.Type),
            ResolvedCast cast => cast with { Operand = ShiftColumnIndices(cast.Operand, delta) },
            ResolvedFunctionCall fn => fn with { Arguments = ShiftArgs(fn.Arguments, delta) },
            ResolvedInList il => new ResolvedInList(
                ShiftColumnIndices(il.Probe, delta),
                ShiftArgs(il.Values, delta),
                il.IsNegated,
                il.Type),
            ResolvedCaseWhen ce => new ResolvedCaseWhen(
                ShiftClauses(ce.Whens, delta),
                ce.ElseResult is null ? null : ShiftColumnIndices(ce.ElseResult, delta),
                ce.Type),
            // Correlation refs index OUTER columns, not local ones — shifting
            // a local-column delta past them is a no-op.
            ResolvedCorrelationRef => expr,
            _ => expr,
        };

        static List<ResolvedExpression> ShiftArgs(IReadOnlyList<ResolvedExpression> args, int d)
        {
            var list = new List<ResolvedExpression>(args.Count);
            foreach (var a in args)
            {
                list.Add(ShiftColumnIndices(a, d));
            }

            return list;
        }

        static List<ResolvedCaseClause> ShiftClauses(IReadOnlyList<ResolvedCaseClause> whens, int d)
        {
            var list = new List<ResolvedCaseClause>(whens.Count);
            foreach (var w in whens)
            {
                list.Add(new ResolvedCaseClause(
                    ShiftColumnIndices(w.Condition, d),
                    ShiftColumnIndices(w.Result, d)));
            }

            return list;
        }
    }

    /// <summary>
    /// Rewrite every <see cref="ResolvedColumn"/>(i) reference to
    /// <see cref="ResolvedColumn"/>(<paramref name="remap"/>[i]).
    /// Used when inserting a narrowing projection that re-indexes
    /// its parent's input column space — every column index
    /// referenced by the expression must be present in the remap
    /// (no -1 sentinels).
    /// </summary>
    public static ResolvedExpression RemapColumnIndices(ResolvedExpression expr, int[] remap)
    {
        return expr switch
        {
            ResolvedColumn c => c.Index < 0 || c.Index >= remap.Length || remap[c.Index] < 0
                ? throw new ArgumentException(
                    $"RemapColumnIndices: column {c.Index} not covered by remap (length {remap.Length})",
                    nameof(remap))
                : new ResolvedColumn(remap[c.Index], c.Type),
            // `with`, not a fresh node: keeps the dialect flags stamped at resolve time.
            ResolvedBinary b => b with
            {
                Left = RemapColumnIndices(b.Left, remap),
                Right = RemapColumnIndices(b.Right, remap),
            },
            ResolvedUnary u => new ResolvedUnary(
                u.Operator, RemapColumnIndices(u.Operand, remap), u.Type),
            ResolvedIsNull isn => new ResolvedIsNull(
                RemapColumnIndices(isn.Operand, remap), isn.Negated, isn.Type),
            ResolvedCast cast => cast with { Operand = RemapColumnIndices(cast.Operand, remap) },
            ResolvedFunctionCall fn => fn with { Arguments = RemapArgs(fn.Arguments, remap) },
            ResolvedInList il => new ResolvedInList(
                RemapColumnIndices(il.Probe, remap),
                RemapArgs(il.Values, remap),
                il.IsNegated,
                il.Type),
            ResolvedCaseWhen ce => new ResolvedCaseWhen(
                RemapClauses(ce.Whens, remap),
                ce.ElseResult is null ? null : RemapColumnIndices(ce.ElseResult, remap),
                ce.Type),
            ResolvedCorrelationRef => expr,
            _ => expr,
        };

        static List<ResolvedExpression> RemapArgs(IReadOnlyList<ResolvedExpression> args, int[] remap)
        {
            var list = new List<ResolvedExpression>(args.Count);
            foreach (var a in args)
            {
                list.Add(RemapColumnIndices(a, remap));
            }

            return list;
        }

        static List<ResolvedCaseClause> RemapClauses(IReadOnlyList<ResolvedCaseClause> whens, int[] remap)
        {
            var list = new List<ResolvedCaseClause>(whens.Count);
            foreach (var w in whens)
            {
                list.Add(new ResolvedCaseClause(
                    RemapColumnIndices(w.Condition, remap),
                    RemapColumnIndices(w.Result, remap)));
            }

            return list;
        }
    }

    /// <summary>
    /// Substitute each <see cref="ResolvedColumn"/>(i) reference in
    /// <paramref name="expr"/> with the expression
    /// <paramref name="projection"/>[i]. Used to push a predicate past a
    /// <see cref="ProjectPlan"/>: a predicate referring to projection
    /// output columns is rewritten to refer to the projection's input.
    /// </summary>
    public static ResolvedExpression SubstituteViaProjection(
        ResolvedExpression expr,
        IReadOnlyList<ProjectionItem> projection)
    {
        return expr switch
        {
            ResolvedColumn c => projection[c.Index].Expression,
            // `with`, not a fresh node: keeps the dialect flags stamped at resolve time.
            ResolvedBinary b => b with
            {
                Left = SubstituteViaProjection(b.Left, projection),
                Right = SubstituteViaProjection(b.Right, projection),
            },
            ResolvedUnary u => new ResolvedUnary(
                u.Operator, SubstituteViaProjection(u.Operand, projection), u.Type),
            ResolvedIsNull isn => new ResolvedIsNull(
                SubstituteViaProjection(isn.Operand, projection), isn.Negated, isn.Type),
            ResolvedCast cast => cast with { Operand = SubstituteViaProjection(cast.Operand, projection) },
            ResolvedFunctionCall fn => fn with { Arguments = SubstituteArgs(fn.Arguments, projection) },
            ResolvedInList il => new ResolvedInList(
                SubstituteViaProjection(il.Probe, projection),
                SubstituteArgs(il.Values, projection),
                il.IsNegated,
                il.Type),
            ResolvedCaseWhen ce => new ResolvedCaseWhen(
                SubstituteClauses(ce.Whens, projection),
                ce.ElseResult is null ? null : SubstituteViaProjection(ce.ElseResult, projection),
                ce.Type),
            ResolvedCorrelationRef => expr,
            _ => expr,
        };

        static List<ResolvedExpression> SubstituteArgs(
            IReadOnlyList<ResolvedExpression> args,
            IReadOnlyList<ProjectionItem> p)
        {
            var list = new List<ResolvedExpression>(args.Count);
            foreach (var a in args)
            {
                list.Add(SubstituteViaProjection(a, p));
            }

            return list;
        }

        static List<ResolvedCaseClause> SubstituteClauses(
            IReadOnlyList<ResolvedCaseClause> whens,
            IReadOnlyList<ProjectionItem> p)
        {
            var list = new List<ResolvedCaseClause>(whens.Count);
            foreach (var w in whens)
            {
                list.Add(new ResolvedCaseClause(
                    SubstituteViaProjection(w.Condition, p),
                    SubstituteViaProjection(w.Result, p)));
            }

            return list;
        }
    }
}
