// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Collections;
using DbspNet.Core.Algebra;
using DbspNet.Core.Collections;
using DbspNet.Core.Operators.Stateful.Blocks;
using DbspNet.Persistence;
using DbspNet.Persistence.Blocks;
using DbspNet.Persistence.IO;
using DbspNet.Sql;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Expressions;
using DbspNet.Sql.Optimizer;
using DbspNet.Sql.Parser;
using DbspNet.Sql.Plan;
using DbspNet.Sql.TypeSystem;

namespace DbspNet.Tests.Sql;

/// <summary>
/// A few rows of a large group change: the aggregates' values are those of a batch evaluation, and what decides whether
/// the group is there is kept (<see cref="CompositeState"/>), not added up from its rows again.
/// </summary>
public class LargeGroupsTests
{
    private const string Table = "CREATE TABLE t (g INT NOT NULL, x BIGINT, d DOUBLE, s VARCHAR)";

    private const string Query =
        "SELECT g, MIN(x) AS lo, MAX(d) AS hi, COUNT(DISTINCT x) AS dx, COUNT(DISTINCT s) AS ds, COUNT(*) AS n, AVG(d) AS ad FROM t GROUP BY g";

    private static LogicalPlan Plan()
    {
        var resolver = new Resolver(new Catalog());
        resolver.Resolve(Parser.ParseStatement(Table));
        return PlanOptimizer.Optimize(((SelectPlan)resolver.Resolve(Parser.ParseStatement(Query))).Query);
    }

    // Quarters: sums of them are exact, in any order.
    private static object?[] Row(Random rnd, int group, int values) =>
        [group, rnd.Next(20) == 0 ? null : rnd.Next(values) * 0x1_0000_0001L, rnd.Next(20) == 0 ? null : rnd.Next(values) / 4.0, "s" + rnd.Next(values / 2)];

    /// <summary>Ticks of a few changes each: rows of the large group 0 and of small groups, which come and go.</summary>
    private static IEnumerable<List<(object?[] Row, long Weight)>> Ticks(int seed, int rows, int ticks)
    {
        var rnd = new Random(seed);
        var live = new List<object?[]>();
        var first = new List<(object?[] Row, long Weight)>();
        for (var i = 0; i < rows; i++)
        {
            live.Add(Row(rnd, 0, rows));
            first.Add((live[^1], 1));
        }

        yield return first;
        for (var tick = 1; tick < ticks; tick++)
        {
            var changes = new List<(object?[] Row, long Weight)>();
            if (rnd.Next(4) == 0)
            {
                // The rows that hold the group's extremes go.
                foreach (var row in live.Where(r => r[0] is 0 && r[1] is not null).OrderBy(r => (long)r[1]!).Take(2).ToList())
                {
                    changes.Add((row, -1));
                    live.Remove(row);
                }
            }

            if (rnd.Next(6) == 0)
            {
                var gone = rnd.Next(1, 4); // a small group as a whole
                changes.AddRange(live.Where(r => r[0] is int g && g == gone).Select(r => (r, -1L)));
                live.RemoveAll(r => r[0] is int g && g == gone);
            }

            for (var n = rnd.Next(0, 6); n > 0; n--)
            {
                if (rnd.Next(2) == 0)
                {
                    var at = rnd.Next(live.Count);
                    changes.Add((live[at], -1));
                    live.RemoveAt(at);
                }
                else
                {
                    var row = rnd.Next(5) == 0 ? live[rnd.Next(live.Count)] : Row(rnd, rnd.Next(2) == 0 ? 0 : rnd.Next(1, 4), rows);
                    changes.Add((row, 1));
                    live.Add(row);
                }
            }

            yield return changes;
        }
    }

    [Theory]
    [InlineData(1, false, 1)]
    [InlineData(2, true, 1)]
    [InlineData(3, false, 50)]
    [InlineData(4, true, 50)]
    [InlineData(5, false, 0)]
    [InlineData(6, true, 0)]
    public void ItsAggregates_AreTheBatchs_EveryTick(int seed, bool emitted, int freeze)
    {
        using var mode = TraceBlocksMode.Use(join: freeze > 0, freezeEntries: Math.Max(freeze, 1), blockEntries: 64);
        var plan = Plan();
        var query = emitted
            ? PlanToCircuit.Compile(plan, CompileOptions.Default, EmittedEqualityCodec.Instance)
            : PlanToCircuit.Compile(plan);
        var (input, view) = (ZSet<StructuralRow, Z64>.Empty, ZSet<StructuralRow, Z64>.Empty);
        foreach (var changes in Ticks(seed, rows: 1_500, ticks: 50))
        {
            var delta = new ZSetBuilder<StructuralRow, Z64>();
            foreach (var (row, weight) in changes)
            {
                delta.Add(new StructuralRow(row), new Z64(weight));
            }

            input += delta.Build();
            query.Table("t").Push(changes);
            query.Step();
            view += query.Current;
            var batch = BatchPlanEvaluator.Evaluate(plan, new BatchEvalContext(
                new Dictionary<string, ZSet<StructuralRow, Z64>>(StringComparer.Ordinal) { ["t"] = input }, []));
            Assert.Equal(Shown(batch), Shown(view));
        }
    }

    private static string Shown(ZSet<StructuralRow, Z64> rows) =>
        string.Join("\n", rows.Select(e => string.Join("|", e.Key.Select(c => FormattableString.Invariant($"{c ?? "NULL"}"))) + "#" + e.Value.Value)
            .Order(StringComparer.Ordinal));

    [Theory]
    [InlineData(1, 1)]
    [InlineData(2, 3)]
    [InlineData(3, 2)]
    public async Task ACheckpoint_GoesOn(int from, int to)
    {
        using var mode = TraceBlocksMode.Use(join: true, blockEntries: 64);
        var fs = new InMemoryTableFileSystem();
        var ticks = Ticks(seed: 7, rows: 1_500, ticks: 30).ToList();
        using var all = Compile(from);
        using var before = Compile(from);
        foreach (var changes in ticks.Take(15))
        {
            Step(all, changes);
            Step(before, changes);
        }

        await ParallelSnapshot.WriteAsync(before.Circuit, fs);
        using var after = Compile(to);
        if (from != to)
        {
            await ParallelReshard.RewriteAsync(fs, after);
        }

        await ParallelSnapshot.ReadAsync(after.Circuit, fs);
        foreach (var changes in ticks.Skip(15))
        {
            Step(all, changes);
            Step(after, changes);
            Assert.Equal(Shown(all.Outputs["v"].CurrentView), Shown(after.Outputs["v"].CurrentView));
        }

        static ParallelCompiledProgram Compile(int workers) =>
            SqlProgram.TryCompileParallel(
                [Table, "CREATE VIEW v AS " + Query], new HashSet<string>(["v"], StringComparer.Ordinal), workers, out var p, ArrowSqlSnapshotCodecs.Instance)
                ? p!
                : throw new InvalidOperationException("not parallel");

        static void Step(ParallelCompiledProgram program, List<(object?[] Row, long Weight)> changes)
        {
            program.Table("t").Push(changes);
            program.Step();
        }
    }

    /// <summary>A multiset that is not to be read.</summary>
    private sealed class Unread : IMultiset<StructuralRow, Z64>
    {
        public bool IsEmpty => throw new InvalidOperationException("read");

        public Z64 WeightOf(StructuralRow key) => throw new InvalidOperationException("read");

        public Z64 SumWeights() => throw new InvalidOperationException("read");

        public IEnumerator<KeyValuePair<StructuralRow, Z64>> GetEnumerator() => throw new InvalidOperationException("read");

        IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();
    }

    private static ZSet<StructuralRow, Z64> Rows(params (long Value, long Weight)[] rows) =>
        ZSet.FromEntries(rows.Select(r => new KeyValuePair<StructuralRow, Z64>(new StructuralRow(r.Value), new Z64(r.Weight))));

    [Fact]
    public void ACount_DoesNotReadTheGroup()
    {
        var composite = new CompositeAggregator(
            [new SqlCountStarAggregator()], StructuralRowCodec.Instance, new Schema([new SchemaColumn("n", new SqlBigintType(false))]));
        object? state = null;
        var group = Rows((1, 1), (2, 3));
        Assert.Equal(4L, composite.Update(ref state, default, group, group).Value[0]);
        Assert.Equal(3L, composite.Update(ref state, default, Rows((2, -1)), new Unread()).Value[0]);
        Assert.False(composite.Update(ref state, default, Rows((1, -1), (2, -2)), new Unread()).HasValue);
        Assert.Equal(1L, composite.Update(ref state, default, Rows((3, 1)), new Unread()).Value[0]);
    }

    [Fact]
    public void ATypedCount_DoesNotReadTheGroup()
    {
        var composite = new TypedCompositeAggregator<StructuralRow, StructuralRow>([new TypedCountStarAggregator<StructuralRow>()], r => new StructuralRow(r));
        object? state = null;
        var group = Rows((1, 1), (2, 3));
        Assert.Equal(4L, composite.Update(ref state, default, group, group).Value[0]);
        Assert.Equal(3L, composite.Update(ref state, default, Rows((2, -1)), new Unread()).Value[0]);
        Assert.False(composite.Update(ref state, default, Rows((1, -1), (2, -2)), new Unread()).HasValue);
        Assert.Equal(1L, composite.Update(ref state, default, Rows((3, 1)), new Unread()).Value[0]);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    [InlineData(4)]
    [InlineData(5)]
    [InlineData(6)]
    [InlineData(7)]
    [InlineData(8)]
    [InlineData(9)]
    public void EachAggregate_HasASlot(int aggregates)
    {
        var state = CompositeState.Create(aggregates);
        for (var i = 0; i < aggregates; i++)
        {
            Assert.Null(state.Slots[i]);
            state.Slots[i] = i;
        }

        Assert.False(state.IsZeroAfter(Rows((1, 1)), Rows((1, 1)))); // the weight has a place of its own
        Assert.Equal(Enumerable.Range(0, aggregates).Cast<object?>(), state.Slots.ToArray());
    }

    [Fact]
    public void AState_IsAsLargeAsAnArrayOfItsSlots()
    {
        var kept = new object[1000];
        for (var aggregates = 1; aggregates <= 8; aggregates++)
        {
            var n = aggregates;
            var more = Allocated(() => CompositeState.Create(n)) - Allocated(() => new object?[n]);
            Assert.InRange(more, -4 * kept.Length, 4 * kept.Length); // one field more would be 8 bytes each
        }

        long Allocated(Func<object> create)
        {
            kept[0] = create(); // what the first call allocates besides
            var before = GC.GetAllocatedBytesForCurrentThread();
            for (var i = 0; i < kept.Length; i++)
            {
                kept[i] = create();
            }

            return GC.GetAllocatedBytesForCurrentThread() - before;
        }
    }

    [Fact]
    public void AWeightNotKnown_IsReadFromTheGroup()
    {
        var state = CompositeState.Create(1);
        Assert.False(state.IsZeroAfter(Rows((3, -3)), Rows((1, 2)))); // the group held (1, 2) and (3, 3)
        Assert.True(state.IsZeroAfter(Rows((1, -2)), new Unread()));
    }

    [Fact]
    public void AWeightThatDoesNotFit_IsAnError_AndIsNotKept()
    {
        var state = CompositeState.Create(1);
        Assert.False(state.IsZeroAfter(Rows((1, long.MaxValue)), Rows((1, long.MaxValue))));

        // Within one delta the order does not matter.
        Assert.False(state.IsZeroAfter(Rows((2, 1), (3, -1)), new Unread()));
        Assert.Throws<OverflowException>(() => state.IsZeroAfter(Rows((2, 1)), new Unread()));
        Assert.True(state.IsZeroAfter(Rows((4, 1)), Rows((5, 1), (6, -1))));
    }

    [Fact]
    public void AValue_IsFoundInEveryRun_AndNotTakenForAnotherOfItsHash()
    {
        // Two values of one hash: among 200,000 there is one pair at least.
        var byHash = new Dictionary<int, long>();
        var (one, other) = (0L, 0L);
        for (var v = 0L; other == 0; v++)
        {
            if (!byHash.TryAdd(new StructuralRow(v).GetHashCode(), v))
            {
                (one, other) = (byHash[new StructuralRow(v).GetHashCode()], v);
            }
        }

        // Keys whose hashes are neighbours, the last there is among them.
        var schema = new Schema([new SchemaColumn("v", new SqlBigintType(false))]);
        var trace = new BlockedIndexedTrace(
            BlockSchema.TryCreate(schema, schema)!, freezeEntries: 1, blockEntries: 32, hash: static k => (int)(long)k[0]!);
        var oracle = new Dictionary<(long Key, long Value), long>();
        long[] keys = [0, 1, 2, -2, -1];
        var rnd = new Random(1);
        for (var run = 0; run < 6; run++)
        {
            var delta = new IndexedZSetBuilder<StructuralRow, StructuralRow, Z64>();
            foreach (var key in keys)
            {
                for (var n = 0; n < 300; n++)
                {
                    Add(key, rnd.Next(500), 1);
                }

                Add(key, one, run + 1);
                Add(key, other, 100);
            }

            trace.Integrate(delta.Build());
            trace.Freeze();

            void Add(long key, long value, long weight)
            {
                delta.Add(new StructuralRow(key), new StructuralRow(value), new Z64(weight));
                oracle[(key, value)] = oracle.GetValueOrDefault((key, value)) + weight;
            }
        }

        foreach (var key in keys)
        {
            var view = trace.GroupView(new StructuralRow(key));
            Assert.Equal(oracle.Where(e => e.Key.Key == key).Sum(e => e.Value), view.SumWeights().Value);
            foreach (var value in Enumerable.Range(0, 501).Select(v => (long)v).Append(one).Append(other))
            {
                Assert.Equal(oracle.GetValueOrDefault((key, value)), view.WeightOf(new StructuralRow(value)).Value);
            }
        }
    }
}
