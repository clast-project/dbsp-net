// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Runtime.CompilerServices;
using DbspNet.Core.Algebra;
using DbspNet.Core.Circuit;
using DbspNet.Core.Collections;
using DbspNet.Core.Operators.Stateful.Blocks;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Parser;
using DbspNet.Sql.Plan;
using Xunit;

namespace DbspNet.Tests.Sql;

/// <summary>
/// Row adoption (docs/design-tpcdi-batch1.md §8f): the compiler's row-building sites hand their
/// freshly built cell array to <see cref="IRowCodec{TRow}.AdoptRow"/>, which keeps it as the row's
/// storage instead of copying it. Only the boundary that takes a caller's array (<c>Insert</c>,
/// <c>Delete</c>, <c>Push</c>) still copies.
/// <para>A recording codec sees every row built. Two things are checked:</para>
/// <list type="bullet">
///   <item>No copies: the only <see cref="IRowCodec{TRow}.BuildRow"/> calls are the caller-owned
///   boundary rows, and every output row's backing array is, by reference, one the codec adopted.</item>
///   <item>No aliasing: no array is adopted twice, and none changes after it is adopted. A site
///   that adopted a scratch array it then reuses would fail this.</item>
/// </list>
/// The counters in <c>AllocCensus</c> can't be the check: its switch is fixed per process. Step
/// spill is off, because a spilled delta decodes its rows again on read.
/// </summary>
public class RowAdoptionTests
{
    private static readonly string[] Ddl =
    [
        "CREATE TABLE t (a INT NOT NULL, b INT NOT NULL)",
        "CREATE TABLE u (a INT NOT NULL, c INT NOT NULL)",
    ];

    public static TheoryData<string> Queries => new()
    {
        // ApplyMap after a filter.
        "SELECT a + b AS s, b FROM t WHERE a > 0",
        // ExtractKey on both sides, the join's own output row.
        "SELECT t.a, t.b, u.c FROM t JOIN u ON t.a = u.a",
        // The projection fused into the join (ApplyMapJoined).
        "SELECT t.b + u.c AS bc FROM t JOIN u ON t.a = u.a",
        // Group key rows, the aggregator's result row, the flattened output row.
        "SELECT a, SUM(b) AS s, COUNT(*) AS n FROM t GROUP BY a",
        // NULL-padding (LEFT JOIN).
        "SELECT t.a, u.c FROM t LEFT JOIN u ON t.a = u.a",
        // FULL OUTER JOIN: both pads.
        "SELECT t.a, u.c FROM t FULL OUTER JOIN u ON t.a = u.a",
        // IN-subquery: the semi-join's key rows (projected, since the semi-join passes t's rows through).
        "SELECT a + b AS s FROM t WHERE a IN (SELECT a FROM u)",
    };

    [Theory]
    [MemberData(nameof(Queries))]
    public void Serial_CompilerSites_AdoptTheirArrays(string sql)
    {
        using var _ = SpillSettings.UseStepSpill(null);
        var codec = new RecordingCodec();
        var q = PlanToCircuit.Compile(Resolve(sql), codec);

        var pushed = 0;
        for (var tick = 0; tick < 3; tick++)
        {
            for (var i = 0; i < 20; i++)
            {
                q.Table("t").Insert(i % 7, (tick * 20) + i);
                pushed++;
                if (q.Inputs.ContainsKey("u"))
                {
                    q.Table("u").Insert(i % 5, i);
                    pushed++;
                }
            }

            q.Table("t").Delete(1, tick * 20);
            pushed++;
            q.Step();
            AssertOutputAdopted(q.Current, codec);
        }

        // Insert / Delete copy the caller's array; nothing else may copy.
        Assert.Equal(pushed, codec.Copies);
        Assert.True(codec.Adoptions > 0);
        codec.AssertNoAliasing();
    }

    [Theory]
    [MemberData(nameof(Queries))]
    public void Parallel_CompilerSitesAndColumnIngest_AdoptTheirArrays(string sql)
    {
        using var _ = SpillSettings.UseStepSpill(null);
        var codec = new RecordingCodec();
        Assert.True(PlanToCircuit.TryCompileParallel(Resolve(sql), ExecutionShape.SingleProcess(2), out var q, null, null, codec));
        using (q)
        {
            for (var tick = 0; tick < 3; tick++)
            {
                const int n = 40;
                q!.Table("t").PushColumns(
                    [Enumerable.Range(0, n).Select(i => (object?)(i % 7)).ToArray(),
                     Enumerable.Range(0, n).Select(i => (object?)((tick * n) + i)).ToArray()],
                    weights: null,
                    rowCount: n);
                if (q.Inputs.ContainsKey("u"))
                {
                    q.Table("u").PushColumnBlocks(
                        n,
                        weights: null,
                        (from, count) =>
                        [Enumerable.Range(from, count).Select(i => (object?)(i % 5)).ToArray(),
                         Enumerable.Range(from, count).Select(i => (object?)i).ToArray()]);
                }

                q.Step();
                AssertOutputAdopted(q.Current, codec);
            }
        }

        // Column ingest builds its own arrays, so it adopts them too: no copies at all.
        Assert.Equal(0, codec.Copies);
        codec.AssertNoAliasing();
    }

    [Fact]
    public void StructuralCodec_AdoptRow_KeepsTheArray()
    {
        var cells = new object?[] { 1, 2 };
        var row = StructuralRowCodec.Instance.AdoptRow(null, cells);
        Assert.Same(cells, row.BackingCells);

        var copied = StructuralRowCodec.Instance.BuildRow(null, cells);
        Assert.NotSame(cells, copied.BackingCells);
        Assert.Equal(row, copied);
    }

    /// <summary>
    /// The caller-owned boundary keeps its copy: a caller that refills one scratch array for every
    /// row it pushes must get as many distinct rows. Adopting there would make every row share the
    /// last row's cells, and the recording codec would see the array change after adoption.
    /// </summary>
    [Fact]
    public void Push_WithAReusedScratchArray_CopiesEachRow()
    {
        using var _ = SpillSettings.UseStepSpill(null);
        var codec = new RecordingCodec();
        var q = PlanToCircuit.Compile(Resolve("SELECT a + b AS s FROM t"), codec);
        var scratch = new object?[2];
        q.Table("t").Push(Enumerable.Range(0, 5).Select(i =>
        {
            scratch[0] = i;
            scratch[1] = 10 * i;
            return (scratch, 1L);
        }));
        for (var i = 0; i < 5; i++)
        {
            scratch[0] = 100 + i;
            scratch[1] = 0;
            q.Table("t").Insert(scratch);
        }

        q.Step();

        codec.AssertNoAliasing();
        var expected = Enumerable.Range(0, 5).Select(i => 11 * i).Concat(Enumerable.Range(100, 5)).Order();
        Assert.Equal(expected, q.Current.Select(e => (int)e.Key[0]!).Order());
    }

    [Fact]
    public void ParallelPush_WithAReusedScratchArray_CopiesEachRow()
    {
        using var _ = SpillSettings.UseStepSpill(null);
        var codec = new RecordingCodec();
        Assert.True(PlanToCircuit.TryCompileParallel(
            Resolve("SELECT a + b AS s FROM t"), ExecutionShape.SingleProcess(2), out var q, null, null, codec));
        using (q)
        {
            var scratch = new object?[2];
            q!.Table("t").Push(Enumerable.Range(0, 5).Select(i =>
            {
                scratch[0] = i;
                scratch[1] = 10 * i;
                return (scratch, 1L);
            }));
            scratch[0] = 7;
            scratch[1] = 0;
            q.Table("t").Insert(scratch);
            scratch[0] = 8;
            q.Step();

            codec.AssertNoAliasing();
            var expected = Enumerable.Range(0, 5).Select(i => 11 * i).Append(7).Order();
            Assert.Equal(expected, q.Current.Select(e => (int)e.Key[0]!).Order());
        }
    }

    private static void AssertOutputAdopted(ZSet<StructuralRow, Z64> output, RecordingCodec codec)
    {
        Assert.NotEmpty(output);
        foreach (var (row, _) in output)
        {
            Assert.True(
                row.BackingCells is { } cells && codec.WasAdopted(cells),
                $"output row {row} does not own an adopted array");
        }
    }

    private static LogicalPlan Resolve(string sql)
    {
        var resolver = new Resolver(new Catalog());
        foreach (var s in Ddl)
        {
            resolver.Resolve(Parser.ParseStatement(s));
        }

        return ((SelectPlan)resolver.Resolve(Parser.ParseStatement(sql))).Query;
    }

    /// <summary>Delegates to <see cref="StructuralRowCodec"/>, counting copies and remembering every
    /// adopted array (by reference) with a snapshot of its cells at adoption.</summary>
    /// <remarks>The codec is captured by the compiled delegates, and the stream-release planner walks
    /// their closures' instance fields on every worker while other workers build rows. So the mutable
    /// record lives in a static side table, out of the planner's reach.</remarks>
    private sealed class RecordingCodec : IRowCodec<StructuralRow>
    {
        private static readonly ConditionalWeakTable<RecordingCodec, Record> Records = new();

        public RecordingCodec() => Records.Add(this, new Record());

        private Record State => Records.TryGetValue(this, out var r) ? r : throw new InvalidOperationException();

        public int Copies => Volatile.Read(ref State.Copies);

        public int Adoptions
        {
            get
            {
                var r = State;
                lock (r)
                {
                    return r.Adopted.Count;
                }
            }
        }

        public StructuralRow BuildRow(Schema? schema, ReadOnlySpan<object?> values)
        {
            Interlocked.Increment(ref State.Copies);
            return StructuralRowCodec.Instance.BuildRow(schema, values);
        }

        public StructuralRow AdoptRow(Schema? schema, object?[] values)
        {
            var r = State;
            lock (r)
            {
                if (r.Snapshots.TryGetValue(values, out _))
                {
                    r.DoubleAdoptions.Add(string.Join(",", values));
                }
                else
                {
                    r.Snapshots.Add(values, (object?[])values.Clone());
                    r.Adopted.Add(values);
                }
            }

            return StructuralRowCodec.Instance.AdoptRow(schema, values);
        }

        public bool WasAdopted(object?[] cells)
        {
            var r = State;
            lock (r)
            {
                return r.Snapshots.ContainsKey(cells);
            }
        }

        public void AssertNoAliasing()
        {
            var r = State;
            lock (r)
            {
                Assert.True(r.DoubleAdoptions.Count == 0, $"arrays adopted twice: {string.Join(" | ", r.DoubleAdoptions)}");
                foreach (var cells in r.Adopted)
                {
                    var snapshot = r.Snapshots[cells];
                    Assert.True(
                        cells.AsSpan().SequenceEqual(snapshot, ReferenceComparer.Instance),
                        $"adopted array changed: [{string.Join(",", snapshot)}] -> [{string.Join(",", cells)}]");
                }
            }
        }

        private sealed class Record
        {
            public readonly Dictionary<object?[], object?[]> Snapshots = new(ReferenceEqualityComparer.Instance);
            public readonly List<object?[]> Adopted = [];
            public readonly List<string> DoubleAdoptions = [];
            public int Copies;
        }
    }

    private sealed class ReferenceComparer : IEqualityComparer<object?>
    {
        public static readonly ReferenceComparer Instance = new();

        public new bool Equals(object? x, object? y) => ReferenceEquals(x, y);

        public int GetHashCode(object? obj) => RuntimeHelpers.GetHashCode(obj);
    }
}
