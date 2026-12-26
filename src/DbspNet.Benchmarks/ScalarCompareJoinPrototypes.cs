// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Collections;
using System.Reflection;
using DbspNet.Core.Algebra;
using DbspNet.Core.Circuit;
using DbspNet.Core.Circuit.Operators;
using DbspNet.Core.Collections;
using DbspNet.Core.Operators.Stateful;
using DbspNet.Core.Operators.Stateful.Blocks;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Expressions;
using DbspNet.Sql.Parser.Ast;
using DbspNet.Sql.Plan;

namespace DbspNet.Benchmarks;

/// <summary>
/// Prototypes of the ways to compare outer rows with a scalar that moves (#165,
/// docs/design-scalar-comparison-join.md). Each replaces, in a built circuit only, the scalar subquery's LEFT
/// JOIN and the filter and projection above it by one operator. Not engine code: no checkpoints, frontier or
/// spilling.
/// <list type="bullet">
/// <item><c>filter</c> (option 1): the join's own state; a move of the scalar reads every outer row of its key and
/// emits those whose predicate differs between the old and the new scalar.</item>
/// <item><c>order</c> (option 2): the outer rows as sorted runs by (key, compared value); a move reads the rows
/// between the old and the new threshold.</item>
/// <item><c>chunks</c> (option 2 on what the engine has): the window operators' <see cref="OrderedPartitionStore"/>.</item>
/// </list>
/// </summary>
internal static class ScalarCompareJoinPrototypes
{
    internal static readonly string[] Kinds = ["filter", "order", "chunks"];

    private const BindingFlags Private = BindingFlags.Instance | BindingFlags.NonPublic;

    private static T Field<T>(object o, string name) =>
        (T)(o.GetType().GetField(name, Private) ?? throw new InvalidOperationException(o.GetType() + "." + name)).GetValue(o)!;

    /// <summary>What the prototypes need of <c>Project(Filter(scalar subquery join))</c>.</summary>
    internal sealed class Shape
    {
        public Func<IReadOnlyList<object?>, bool> Predicate { get; }

        public Func<IReadOnlyList<object?>, StructuralRow> Project { get; }

        public Func<object?> Empty { get; } = static () => null;

        public int ScalarColumn { get; }

        public int OuterColumns { get; }

        public Schema Outer { get; }

        public Schema Key { get; }

        public BinaryOperator Operator { get; }

        // The comparison's two sides over the joined row; null when the filter is not `outer <op> scalar`.
        public Func<IReadOnlyList<object?>, object?>? Compared { get; }

        public Func<IReadOnlyList<object?>, object?>? Threshold { get; }

        public Shape(LogicalPlan view)
        {
            if (view is not ProjectPlan { Input: FilterPlan filter } project)
            {
                throw new NotSupportedException("the view is not a projection of a filter");
            }

            (Outer, Key) = filter.Input switch
            {
                ScalarSubqueryJoinPlan { Subqueries.Count: 1 } s => (s.Input.Schema, Schema.Empty),
                CorrelatedScalarSubqueryJoinPlan c => (c.Input.Schema, new Schema([.. c.CorrelationKeys.Select((k, i) => new SchemaColumn("k" + i, k.Type))])),
                _ => throw new NotSupportedException("the filter is not over one scalar subquery join"),
            };

            // SingleRowGuard leaves at most one row of weight 1 per key, unless rows may have negative weights.
            var subquery = filter.Input is ScalarSubqueryJoinPlan u ? u.Subqueries[0] : ((CorrelatedScalarSubqueryJoinPlan)filter.Input).Subquery;
            if (SignedInputsMode.Enabled && !Sql.Optimizer.PlanWeightPositivity.IsNonNegative(subquery))
            {
                throw new NotSupportedException("under signed inputs the scalar may be several rows whose weights cancel");
            }

            var emptyMayRaise = false;
            if (filter.Input is CorrelatedScalarSubqueryJoinPlan corr)
            {
                emptyMayRaise = corr.EmptyValue is { } empty && !ScalarPredicatePushdown.CannotRaise(empty);
                ScalarColumn = corr.ScalarColumnIndex;
                Empty = PlanToCircuit.EmptyScalar(corr);
            }

            OuterColumns = Outer.Count;
            Predicate = ExpressionCompiler.CompilePredicate(filter.Predicate);
            var items = project.Projections.Select(p => ExpressionCompiler.CompileScalar(p.Expression)).ToArray();
            Project = row =>
            {
                var cells = new object?[items.Length];
                for (var i = 0; i < cells.Length; i++)
                {
                    cells[i] = items[i](row);
                }

                return new StructuralRow(cells);
            };

            if (filter.Predicate is ResolvedBinary b
                && b.Operator is BinaryOperator.Greater or BinaryOperator.GreaterEqual or BinaryOperator.Less or BinaryOperator.LessEqual or BinaryOperator.Equal
                && Reads(b.Left).All(c => c < OuterColumns) && Reads(b.Right).All(c => c == OuterColumns)
                && !emptyMayRaise && ScalarPredicatePushdown.CannotRaise(b.Right))
            {
                Operator = b.Operator;
                Compared = ExpressionCompiler.CompileScalar(b.Left);
                Threshold = ExpressionCompiler.CompileScalar(b.Right);
            }
        }

        private static HashSet<int> Reads(ResolvedExpression e) => Sql.Optimizer.ExpressionRewriter.CollectColumnIndices(e);
    }

    public static void Swap(RootCircuit circuit, Shape shape, string kind)
    {
        if (kind != "filter" && shape.Compared is null)
        {
            throw new NotSupportedException("the filter is not `outer <op> scalar` with a scalar side that cannot raise");
        }

        var ops = Field<List<IOperator>>(circuit, "_operators");
        var at = ops.FindIndex(o => o is IncrementalLeftJoinOp<StructuralRow, StructuralRow, StructuralRow, StructuralRow, Z64>);
        if (at < 0)
        {
            throw new InvalidOperationException("the circuit has no plain scalar subquery join: compile it with ScalarFilterFoldMode off");
        }

        var join = ops[at];
        var stream = Field<Stream<ZSet<StructuralRow, Z64>>>(join, "_output");
        Stream<ZSet<StructuralRow, Z64>>? padded = null;
        var next = ops.FindIndex(at, o => o is Apply2Op<ZSet<StructuralRow, Z64>, ZSet<StructuralRow, Z64>, ZSet<StructuralRow, Z64>>);
        if (next >= 0 && ReferenceEquals(Field<object>(ops[next], "_left"), stream))
        {
            // A correlated join: the outer rows with a NULL key, already padded, are added to its output.
            padded = Field<Stream<ZSet<StructuralRow, Z64>>>(ops[next], "_right");
            stream = Field<Stream<ZSet<StructuralRow, Z64>>>(ops[next], "_output");
            ops[next] = new NoOp();
        }

        var last = ops.FindIndex(at, o => o is ApplyOp<ZSet<StructuralRow, Z64>, ZSet<StructuralRow, Z64>> && ReferenceEquals(Field<object>(o, "_input"), stream));
        var output = Field<Stream<ZSet<StructuralRow, Z64>>>(ops[last], "_output");
        var left = Field<Stream<IndexedZSet<StructuralRow, StructuralRow, Z64>>>(join, "_leftIn");
        var right = Field<Stream<IndexedZSet<StructuralRow, StructuralRow, Z64>>>(join, "_rightIn");
        var rightTrace = Field<IGroupTrace<StructuralRow, StructuralRow, Z64>>(join, "_rightTrace");
        ops[at] = new NoOp();
        ops[last] = kind == "filter"
            ? new FilterInJoinOp(shape, left, right, padded, output, ((BlockedGroupTrace)Field<object>(join, "_leftTrace")).Trace, rightTrace)
            : new OrderedJoinOp(shape, left, right, padded, output, rightTrace, kind == "order" ? new SortedRuns(shape) : new Chunks(shape));
    }

    private sealed class NoOp : IOperator
    {
        public void Step()
        {
        }
    }

    // The outer row's cells, then the scalar.
    private sealed class JoinedRow(int outer) : IReadOnlyList<object?>
    {
        private readonly object?[] _cells = new object?[outer];
        private readonly bool[] _read = new bool[outer];
        private StructuralRow? _row;
        private ITraceBlock? _block;
        private int _index;

        public object? Scalar { get; set; }

        public void Set(StructuralRow row) => (_row, _block) = (row, null);

        public void Set(ITraceBlock block, int index)
        {
            (_row, _block, _index) = (null, block, index);
            Array.Clear(_read);
        }

        public StructuralRow Outer => _row ?? _block!.Value(_index);

        public int Count => outer + 1;

        public object? this[int i]
        {
            get
            {
                if (i == outer)
                {
                    return Scalar;
                }

                if (_row is { } row)
                {
                    return row[i];
                }

                if (!_read[i])
                {
                    _cells[i] = _block!.ValueCell(_index, i);
                    _read[i] = true;
                }

                return _cells[i];
            }
        }

        public IEnumerator<object?> GetEnumerator() => Enumerable.Range(0, Count).Select(i => this[i]).GetEnumerator();

        IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();
    }

    private static object? ScalarOf(Shape shape, ZSet<StructuralRow, Z64> group)
    {
        foreach (var (row, _) in group)
        {
            return row[shape.ScalarColumn];
        }

        try
        {
            return shape.Empty();
        }
        catch (Exception e) when (DeferredResidualErrors<Z64>.IsDataError(e))
        {
            return new EmptyError(e.GetType(), e.Message);
        }
    }

    // The subquery's value over no rows, when computing it raises: an error for each outer row that reads it,
    // and no error when there is none. Equal by value, so two ticks' errors are one scalar.
    private sealed record EmptyError(Type Type, string Message)
    {
        public Exception ToException() => (Exception)Activator.CreateInstance(Type, Message)!;
    }

    // Adds a passing row's projection. The rows that raise are held until the step's weights are summed: a row
    // deleted as the scalar moves is added and removed again.
    private static void AddProjected(
        Shape shape, ZSetBuilder<StructuralRow, Z64> output, DeferredResidualErrors<Z64> errors, IReadOnlyList<object?> row, StructuralRow? outer, Z64 weight)
    {
        StructuralRow projected;
        try
        {
            projected = shape.Project(row);
        }
        catch (Exception e) when (DeferredResidualErrors<Z64>.IsDataError(e))
        {
            errors.Defer(outer ?? ((JoinedRow)row).Outer, weight, new Z64(1), e);
            return;
        }

        output.Add(projected, weight);
    }

    // Outer rows whose correlation key is NULL match nothing and were padded upstream: the plain filter.
    private static void AddPadded(Shape shape, Stream<ZSet<StructuralRow, Z64>>? padded, ZSetBuilder<StructuralRow, Z64> output)
    {
        if (padded is not null)
        {
            foreach (var (row, w) in padded.Current)
            {
                if (shape.Predicate(row))
                {
                    output.Add(shape.Project(row), w);
                }
            }
        }
    }

    // ---- option 1 ----

    private sealed class FilterInJoinOp(
        Shape shape,
        Stream<IndexedZSet<StructuralRow, StructuralRow, Z64>> leftIn,
        Stream<IndexedZSet<StructuralRow, StructuralRow, Z64>> rightIn,
        Stream<ZSet<StructuralRow, Z64>>? padded,
        Stream<ZSet<StructuralRow, Z64>> output,
        BlockedIndexedTrace left,
        IGroupTrace<StructuralRow, StructuralRow, Z64> right) : IOperator
    {
        private readonly Shape _shape = shape;
        private readonly JoinedRow _row = new(shape.OuterColumns);
        private readonly DeferredResidualErrors<Z64> _errors = new();

        public void Step()
        {
            var dl = leftIn.Current;
            var dr = rightIn.Current;
            var builder = new ZSetBuilder<StructuralRow, Z64>();
            foreach (var (key, dlK, drK) in TouchedKeys.Of(dl, dr))
            {
                var oldR = right.GroupFor(key);
                var was = ScalarOf(_shape, oldR);
                var now = drK.IsEmpty ? was : ScalarOf(_shape, oldR + drK);
                if (!Equals(was, now))
                {
                    var scan = new Scan(this, was, now, builder);
                    left.Probe(key, ref scan);
                }

                _row.Scalar = now;
                foreach (var (row, w) in dlK)
                {
                    _row.Set(row);
                    if (Passes(w))
                    {
                        AddProjected(_shape, builder, _errors, _row, null, w);
                    }
                }
            }

            // A pair (outer row, new scalar) that raised and is in the new state fails the step. A row deleted in
            // this tick, or an insert and its delete in two unmerged runs, sums to zero and does not.
            _errors.ThrowIfAny();
            AddPadded(_shape, padded, builder);
            output.SetCurrent(builder.Build());
            left.Integrate(dl);
            right.Integrate(dr);
        }

        private bool Passes(Z64 weight)
        {
            if (_row.Scalar is EmptyError error)
            {
                _errors.Defer((_row.Outer, _row.Scalar), weight, new Z64(1), error.ToException());
                return false;
            }

            try
            {
                return _shape.Predicate(_row);
            }
            catch (Exception e) when (DeferredResidualErrors<Z64>.IsDataError(e))
            {
                _errors.Defer((_row.Outer, _row.Scalar), weight, new Z64(1), e);
                return false;
            }
        }

        // Entries of the unmerged levels: a cancelled row's terms cancel in the output, or in the errors.
        private readonly struct Scan(FilterInJoinOp op, object? was, object? now, ZSetBuilder<StructuralRow, Z64> output) : ITraceVisitor
        {
            public void Row(StructuralRow value, Z64 weight)
            {
                op._row.Set(value);
                Visit(weight);
            }

            public void Entry(ITraceBlock block, int index, Z64 weight)
            {
                op._row.Set(block, index);
                Visit(weight);
            }

            private void Visit(Z64 weight)
            {
                op._row.Scalar = was;
                var before = op.Passes(weight);
                op._row.Scalar = now;
                var after = op.Passes(weight);
                if (before != after)
                {
                    AddProjected(op._shape, output, op._errors, op._row, null, after ? weight : new Z64(-weight.Value));
                }
            }
        }
    }

    // ---- option 2 ----

    internal interface IOrderedOuter
    {
        void Integrate(List<(StructuralRow Key, StructuralRow Row, long Value, long Weight)> delta);

        void Read(StructuralRow key, long from, long to, Action<StructuralRow, long> visit);
    }

    // For BIGINT comparisons: the rows that pass are those with a value in an interval.
    private sealed class OrderedJoinOp(
        Shape shape,
        Stream<IndexedZSet<StructuralRow, StructuralRow, Z64>> leftIn,
        Stream<IndexedZSet<StructuralRow, StructuralRow, Z64>> rightIn,
        Stream<ZSet<StructuralRow, Z64>>? padded,
        Stream<ZSet<StructuralRow, Z64>> output,
        IGroupTrace<StructuralRow, StructuralRow, Z64> right,
        IOrderedOuter left) : IOperator
    {
        private readonly DeferredResidualErrors<Z64> _errors = new();
        private readonly object?[] _scalarRow = new object?[shape.OuterColumns + 1];

        public void Step()
        {
            var dl = leftIn.Current;
            var dr = rightIn.Current;
            var builder = new ZSetBuilder<StructuralRow, Z64>();
            var delta = new List<(StructuralRow, StructuralRow, long, long)>();
            foreach (var (key, dlK, drK) in TouchedKeys.Of(dl, dr))
            {
                var oldR = right.GroupFor(key);
                var was = Passing(ScalarOf(shape, oldR));
                var now = drK.IsEmpty ? was : Passing(ScalarOf(shape, oldR + drK));
                if (was != now)
                {
                    Emit(key, was, now, -1, builder);
                    Emit(key, now, was, +1, builder);
                }

                foreach (var (row, w) in dlK)
                {
                    // Raises here, once per outer change, as the join and filter do. A NULL never passes.
                    if (shape.Compared!(row) is { } v)
                    {
                        var value = Convert.ToInt64(v, System.Globalization.CultureInfo.InvariantCulture);
                        delta.Add((key, row, value, w.Value));
                        if (now.Lo <= value && value <= now.Hi)
                        {
                            AddProjected(shape, builder, _errors, row, row, w);
                        }
                    }
                }
            }

            _errors.ThrowIfAny();
            AddPadded(shape, padded, builder);
            output.SetCurrent(builder.Build());
            left.Integrate(delta);
            right.Integrate(dr);
        }

        // The rows in `of` but not in `except`, at `sign` times their weight.
        private void Emit(StructuralRow key, (long Lo, long Hi) of, (long Lo, long Hi) except, int sign, ZSetBuilder<StructuralRow, Z64> output)
        {
            void Range(long from, long to)
            {
                if (from <= to)
                {
                    left.Read(key, from, to, (row, w) => AddProjected(shape, output, _errors, row, row, new Z64(sign * w)));
                }
            }

            if (of.Lo > of.Hi)
            {
                return;
            }

            if (except.Lo > except.Hi || except.Hi < of.Lo || except.Lo > of.Hi)
            {
                Range(of.Lo, of.Hi);
                return;
            }

            if (except.Lo > of.Lo)
            {
                Range(of.Lo, except.Lo - 1);
            }

            if (except.Hi < of.Hi)
            {
                Range(except.Hi + 1, of.Hi);
            }
        }

        private (long Lo, long Hi) Passing(object? scalar)
        {
            _scalarRow[^1] = scalar;
            (long, long) none = (1, 0);
            if (shape.Threshold!(_scalarRow) is not { } boxed)
            {
                return none;
            }

            var t = Convert.ToInt64(boxed, System.Globalization.CultureInfo.InvariantCulture);
            return shape.Operator switch
            {
                BinaryOperator.Greater => t == long.MaxValue ? none : (t + 1, long.MaxValue),
                BinaryOperator.GreaterEqual => (t, long.MaxValue),
                BinaryOperator.Less => t == long.MinValue ? none : (long.MinValue, t - 1),
                BinaryOperator.LessEqual => (long.MinValue, t),
                _ => (t, t),
            };
        }
    }

    // The store the window operators keep their partitions in.
    private sealed class Chunks(Shape shape) : IOrderedOuter
    {
        private readonly OrderedPartitionStore _store = new(
            TraceBlockFormats.Create(Schema.Empty, shape.Outer)!,
            row => Convert.ToInt64(shape.Compared!(row), System.Globalization.CultureInfo.InvariantCulture),
            StructuralRowComparer.Instance,
            partial: null,
            coldFormat: shape.Key.Count == 0 ? null : TraceBlockFormats.Create(shape.Key, shape.Outer));

        private bool _any;

        public void Integrate(List<(StructuralRow Key, StructuralRow Row, long Value, long Weight)> delta)
        {
            _any |= delta.Count > 0;
            _store.Integrate(delta.ConvertAll(e => (e.Key, e.Row, e.Weight)));
            _store.EndTick();
        }

        public void Read(StructuralRow key, long from, long to, Action<StructuralRow, long> visit)
        {
            // ReadAround needs a partition; counting the store's entries here would sum every queued partition.
            if (!_any)
            {
                return;
            }

            var rows = _store.ReadAround(key, from, to, 0, out _, out _);
            foreach (var (row, w, v) in rows)
            {
                if (from <= v && v <= to)
                {
                    visit(row, w);
                }
            }

            _store.Recycle(rows);
        }
    }

    // An LSM of immutable sorted runs of the engine's blocks: a tick's change is one run, and runs merge while
    // the newest is at least a quarter of the next, as BlockedIndexedTrace's do. Order: key hash, compared
    // value, row hash. A merge copies entries without decoding them.
    private sealed class SortedRuns(Shape shape) : IOrderedOuter
    {
        private const int BlockRows = 1024;

        private readonly ITraceBlockFormat _format = TraceBlockFormats.Create(shape.Key, shape.Outer)!;

        // Newest last.
        private readonly List<Run> _runs = [];

        private sealed record Run(ITraceBlock[] Blocks, long[][] Values, int Count);

        private readonly record struct Order(uint Key, long Value, int Row) : IComparable<Order>
        {
            public int CompareTo(Order o)
            {
                var c = Key.CompareTo(o.Key);
                c = c != 0 ? c : Value.CompareTo(o.Value);
                return c != 0 ? c : Row.CompareTo(o.Row);
            }
        }

        public void Integrate(List<(StructuralRow Key, StructuralRow Row, long Value, long Weight)> delta)
        {
            if (delta.Count == 0)
            {
                return;
            }

            var order = new Order[delta.Count];
            var index = new int[delta.Count];
            for (var i = 0; i < order.Length; i++)
            {
                var (key, row, value, _) = delta[i];
                order[i] = new Order((uint)key.GetHashCode(), value, row.GetHashCode());
                index[i] = i;
            }

            Array.Sort(order, index);
            var blocks = new List<ITraceBlock>();
            var values = new List<long[]>();
            for (var start = 0; start < index.Length; start += BlockRows)
            {
                var n = Math.Min(BlockRows, index.Length - start);
                var (keys, rows, weights, hashes, vs) = (new StructuralRow[n], new StructuralRow[n], new long[n], new int[n], new long[n]);
                for (var i = 0; i < n; i++)
                {
                    (keys[i], rows[i], vs[i], weights[i]) = delta[index[start + i]];
                    hashes[i] = (int)order[start + i].Key;
                }

                blocks.Add(_format.Encode(keys, rows, weights, hashes, n));
                values.Add(vs);
            }

            _runs.Add(new Run([.. blocks], [.. values], index.Length));
            while (_runs.Count > 1 && _runs[^1].Count >= _runs[^2].Count / 4)
            {
                var merged = Merge(_runs[^2], _runs[^1]);
                _runs.RemoveRange(_runs.Count - 2, 2);
                if (merged.Count > 0)
                {
                    _runs.Add(merged);
                }
            }
        }

        private struct Cursor(Run run)
        {
            private int _block;
            private int _at;

            public readonly bool Done => _block == run.Blocks.Length;

            public readonly ITraceBlock Block => run.Blocks[_block];

            public readonly int Index => _at;

            public readonly Order Order => new(Block.Hashes[_at], run.Values[_block][_at], Block.ValueHash(_at));

            public void Next()
            {
                if (++_at == run.Blocks[_block].Count)
                {
                    _at = 0;
                    _block++;
                }
            }
        }

        private Run Merge(Run a, Run b)
        {
            var blocks = new List<ITraceBlock>();
            var values = new List<long[]>();
            var total = 0;
            var n = 0;
            var (sources, indexes, weights, hashes, vs) = (new ITraceBlock[BlockRows], new int[BlockRows], new long[BlockRows], new int[BlockRows], new long[BlockRows]);
            void Flush()
            {
                if (n > 0)
                {
                    blocks.Add(_format.Copy(sources, indexes, weights, hashes, n) ?? throw new NotSupportedException("the block format cannot copy"));
                    values.Add(vs[..n]);
                    total += n;
                    n = 0;
                }
            }

            void Take(ITraceBlock block, int index, Order o, long weight)
            {
                (sources[n], indexes[n], weights[n], hashes[n], vs[n]) = (block, index, weight, (int)o.Key, o.Value);
                if (++n == BlockRows)
                {
                    Flush();
                }
            }

            // Each run holds a row once. Two rows of one order (a hash collision) are kept in either order: a
            // copy the merge misses still cancels in what a read emits.
            var (x, y) = (new Cursor(a), new Cursor(b));
            while (!x.Done && !y.Done)
            {
                var (ox, oy) = (x.Order, y.Order);
                var c = ox.CompareTo(oy);
                if (c == 0 && x.Block.ValueEquals(x.Index, y.Block.Value(y.Index)))
                {
                    var w = checked(x.Block.Weight(x.Index) + y.Block.Weight(y.Index));
                    if (w != 0)
                    {
                        Take(x.Block, x.Index, ox, w);
                    }

                    x.Next();
                    y.Next();
                }
                else if (c <= 0)
                {
                    Take(x.Block, x.Index, ox, x.Block.Weight(x.Index));
                    x.Next();
                }
                else
                {
                    Take(y.Block, y.Index, oy, y.Block.Weight(y.Index));
                    y.Next();
                }
            }

            for (; !x.Done; x.Next())
            {
                Take(x.Block, x.Index, x.Order, x.Block.Weight(x.Index));
            }

            for (; !y.Done; y.Next())
            {
                Take(y.Block, y.Index, y.Order, y.Block.Weight(y.Index));
            }

            Flush();
            return new Run([.. blocks], [.. values], total);
        }

        public void Read(StructuralRow key, long from, long to, Action<StructuralRow, long> visit)
        {
            var hash = (uint)key.GetHashCode();
            foreach (var run in _runs)
            {
                // The first block whose last entry is not below (hash, from), then the first such entry.
                int lo = 0, hi = run.Blocks.Length;
                while (lo < hi)
                {
                    var mid = (lo + hi) >>> 1;
                    (lo, hi) = Below(run, mid, run.Blocks[mid].Count - 1, hash, from) ? (mid + 1, hi) : (lo, mid);
                }

                if (lo == run.Blocks.Length)
                {
                    continue;
                }

                int i = 0, end = run.Blocks[lo].Count;
                while (i < end)
                {
                    var mid = (i + end) >>> 1;
                    (i, end) = Below(run, lo, mid, hash, from) ? (mid + 1, end) : (i, mid);
                }

                for (var b = lo; b < run.Blocks.Length; b++, i = 0)
                {
                    var block = run.Blocks[b];
                    for (; i < block.Count; i++)
                    {
                        if (block.Hashes[i] != hash || run.Values[b][i] > to)
                        {
                            b = run.Blocks.Length;
                            break;
                        }

                        if (key.Count == 0 || block.KeyEquals(i, key))
                        {
                            visit(block.Value(i), block.Weight(i));
                        }
                    }
                }
            }
        }

        private static bool Below(Run run, int block, int i, uint hash, long value)
        {
            var h = run.Blocks[block].Hashes[i];
            return h < hash || (h == hash && run.Values[block][i] < value);
        }
    }
}
