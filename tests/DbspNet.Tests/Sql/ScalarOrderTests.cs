// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Reflection;
using Clast.DatabaseDecimal.Values;
using DbspNet.Core.Algebra;
using DbspNet.Core.Circuit;
using DbspNet.Core.Collections;
using DbspNet.Core.Operators.Stateful;
using DbspNet.Core.Operators.Stateful.Blocks;
using DbspNet.Persistence;
using DbspNet.Persistence.IO;
using DbspNet.Persistence.Runs;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Parser.Ast;
using DbspNet.Sql.Plan;
using DbspNet.Sql.TypeSystem;

namespace DbspNet.Tests.Sql;

/// <summary>
/// The outer rows of a scalar comparison are kept in the order of the compared value (<see cref="ScalarOrder"/>, issue
/// #165), so a scalar that moves reads only those near the two thresholds. What the views must hold is
/// <see cref="ScalarFilterFoldTests"/>' to say, from the raw rows; here, over the types and values whose buckets are coarse
/// or special, the order must change no answer (<see cref="ScalarOrderMode"/> off reads every row).
/// </summary>
public class ScalarOrderTests
{
    private static readonly HashSet<string> Output = ["v"];

    private static string[] Program(string where, string type = "BIGINT") =>
    [
        $"CREATE TABLE o (id BIGINT NOT NULL, amt {type})",
        $"CREATE TABLE i (id BIGINT NOT NULL, qty {type})",
        "CREATE VIEW v AS SELECT o.id, o.amt FROM o WHERE " + where,
    ];

    private static CompiledProgram Compile(string[] sql, bool ordered = true)
    {
        ScalarOrderMode.Enabled = ordered;
        try
        {
            return SqlProgram.Compile(sql, Output, ArrowSqlSnapshotCodecs.Instance);
        }
        finally
        {
            ScalarOrderMode.Enabled = true;
        }
    }

    private static FilteredScalarJoinOp Join(RootCircuit circuit) => circuit.Operators.OfType<FilteredScalarJoinOp>().Single();

    private static bool IsOrdered(CompiledProgram p) =>
        typeof(FilteredScalarJoinOp).GetField("_order", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(Join(p.Circuit)) is not null;

    private static readonly Dictionary<string, object[]> Values = new(StringComparer.Ordinal)
    {
        ["INTEGER"] = [0, 1, -1, 5, int.MaxValue, int.MaxValue - 1, int.MinValue, 1 << 24, (1 << 24) + 1, (1 << 24) + 2],
        ["BIGINT"] = [0L, 1L, -1L, 7L, long.MaxValue, long.MaxValue - 1, long.MinValue, long.MinValue + 1, 1L << 40, (1L << 40) + 1, -(1L << 40) - 1],
        ["REAL"] = [0f, -0f, 1f, -1f, float.NaN, float.PositiveInfinity, float.NegativeInfinity, float.MaxValue, float.MinValue, float.Epsilon, -float.Epsilon],
        ["DOUBLE"] = [0d, -0d, 1d, 1.0000000001, -1d, double.NaN, double.PositiveInfinity, double.NegativeInfinity, double.MaxValue, 1e300, -1e300, double.Epsilon],
        ["DECIMAL(38, 4)"] = [.. new[] { "0", "1", "-1", "10001", "10002", "-10001", "99999999999999999999999999999999999999", "99999999999999999999999999999999999998", "-99999999999999999999999999999999999999" }
            .Select(m => (object)new Decimal128(Int128.Parse(m, System.Globalization.CultureInfo.InvariantCulture)))],
        ["DATE"] = [new Date32(0), new Date32(1), new Date32(-1), new Date32(20_000), new Date32(20_001)],
        ["TIME"] = [new Time64(0), new Time64(1), new Time64(86_399_999_999), new Time64(86_399_999_998)],
        ["TIMESTAMP"] = [new Timestamp(0), new Timestamp(-1), new Timestamp(1_780_000_000_000_000), new Timestamp(1_780_000_000_000_001), new Timestamp(1_780_000_200_000_000)],
    };

    public static TheoryData<string, string> TypesAndOperators
    {
        get
        {
            var data = new TheoryData<string, string>();
            foreach (var type in Values.Keys)
            {
                foreach (var op in new[] { ">", ">=", "<", "<=", "=" })
                {
                    data.Add(type, op);
                }
            }

            return data;
        }
    }

    private static List<(object?[], long)> Change(Random rng, object[] values, List<object?[]> rows, ref long id, int inserts)
    {
        var change = new List<(object?[], long)>();
        for (var n = rng.Next(inserts + 1); n > 0; n--)
        {
            object?[] row = [id++, rng.Next(8) == 0 ? null : values[rng.Next(values.Length)]];
            rows.Add(row);
            change.Add((row, 1));
        }

        for (var n = rng.Next(3); n > 0 && rows.Count > 0; n--)
        {
            var at = rng.Next(rows.Count);
            change.Add((rows[at], -1));
            rows.RemoveAt(at);
        }

        return change;
    }

    private static void SameWithAndWithout(string[] sql, string type, int seed)
    {
        var (with, without) = (Compile(sql), Compile(sql, ordered: false));
        Assert.True(IsOrdered(with));
        Assert.False(IsOrdered(without));
        var rng = new Random(seed);
        var (outer, inner) = (new List<object?[]>(), new List<object?[]>());
        long id = 0;
        for (var t = 0; t < 40; t++)
        {
            var (o, i) = (Change(rng, Values[type], outer, ref id, t == 0 ? 20 : 3), Change(rng, Values[type], inner, ref id, 2));
            foreach (var p in new[] { with, without })
            {
                p.Table("o").Push(o);
                p.Table("i").Push(i);
                p.Step();
            }

            Assert.True(without.Outputs["v"].CurrentView.Equals(with.Outputs["v"].CurrentView), $"seed {seed}, tick {t}");
        }
    }

    [Theory]
    [MemberData(nameof(TypesAndOperators))]
    public void EveryTypeAndOperator_AnswersAsWithoutTheOrder(string type, string op)
    {
        for (var seed = 0; seed < 8; seed++)
        {
            using (TraceBlocksMode.Use(join: seed % 2 == 0, freezeEntries: 3, blockEntries: 2))
            {
                SameWithAndWithout(Program($"o.amt {op} (SELECT MAX(i.qty) FROM i)", type), type, seed);
                SameWithAndWithout(Program($"(SELECT MIN(i.qty) FROM i) {op} o.amt", type), type, seed);
                SameWithAndWithout(Program($"o.amt {op} (SELECT MAX(i.qty) FROM i WHERE i.id % 2 = o.id % 2)", type), type, seed);
            }
        }
    }

    /// <summary>Sides of different types, two comparisons with one value, and a threshold that is computed.</summary>
    [Theory]
    [InlineData("DECIMAL(38, 4)", "o.id > (SELECT MAX(i.qty) FROM i)")]
    [InlineData("DECIMAL(38, 4)", "o.amt < (SELECT COUNT(*) FROM i)")]
    [InlineData("INTEGER", "o.amt < (SELECT AVG(i.qty) FROM i)")]
    [InlineData("DOUBLE", "o.id >= (SELECT MIN(i.qty) FROM i)")]
    [InlineData("INTEGER", "o.amt > COALESCE((SELECT MAX(i.qty) FROM i), 0)")]
    public void OtherComparisons_AnswerAsWithoutTheOrder(string type, string where)
    {
        for (var seed = 0; seed < 15; seed++)
        {
            using (TraceBlocksMode.Use(join: true, freezeEntries: 3, blockEntries: 2))
            {
                SameWithAndWithout(Program(where, type), type, seed);
            }
        }
    }

    /// <summary>A scalar compared twice: the two ranges a move reads may overlap, and a row must be read once.</summary>
    [Fact]
    public void AScalarComparedTwice_AnswersAsWithoutTheOrder()
    {
        string[] sql =
        [
            .. Program(string.Empty, "INTEGER").Take(2),
            "CREATE VIEW v AS SELECT x.id, x.amt FROM (SELECT o.id, o.amt, (SELECT COUNT(*) FROM i) AS s FROM o) x WHERE x.amt BETWEEN x.s - 3 AND x.s + 2",
        ];
        for (var seed = 0; seed < 15; seed++)
        {
            SameWithAndWithout(sql, "INTEGER", seed);
        }
    }

    /// <summary>What has no order reads every outer row, as before.</summary>
    [Theory]
    [InlineData("o.amt <> (SELECT MAX(i.qty) FROM i)", "BIGINT")]
    [InlineData("o.amt + (SELECT MAX(i.qty) FROM i) > 3", "BIGINT")]
    [InlineData("o.amt > (SELECT MAX(i.qty) FROM i) OR o.id = 1", "BIGINT")]
    [InlineData("o.amt > (SELECT MAX(i.qty) FROM i)", "VARCHAR")]
    [InlineData("12 / o.amt > 2 AND o.amt > (SELECT MAX(i.qty) FROM i)", "BIGINT")]
    [InlineData("o.amt + (SELECT SUM(i.qty) FROM i WHERE i.id = o.id) > 3", "BIGINT")]
    public void WhatHasNoOrder(string where, string type) => Assert.False(IsOrdered(Compile(Program(where, type))));

    [Theory]
    [InlineData(true, 3)]
    [InlineData(true, 1 << 16)]
    [InlineData(false, 3)]
    public void AMove_ReadsOnlyTheRowsBetweenTheThresholds(bool blocks, int freezeEntries)
    {
        using var _ = TraceBlocksMode.Use(join: blocks, freezeEntries: freezeEntries, blockEntries: 16);
        var p = Compile(Program("o.amt > (SELECT SUM(i.qty) FROM i)"));
        void Step(IEnumerable<(object?[], long)> o, object?[] i)
        {
            p.Table("o").Push([.. o]);
            p.Table("i").Push([(i, 1L)]);
            p.Step();
        }

        // Past OrderedRunRows, so the blocked trace takes it as runs; then a level or two of small changes.
        Step(Enumerable.Range(0, 6000).Select(n => (new object?[] { (long)n, (long)n }, 1L)), [0L, 3000L]);
        Assert.Equal(2999, p.Outputs["v"].CurrentView.Count);
        Assert.Equal(0, Join(p.Circuit).ScannedRows);
        Step([([6000L, 3003L], 1L), ([6001L, null], 1L)], [1L, 5L]);
        Assert.Equal(2994, p.Outputs["v"].CurrentView.Count);
        Assert.Equal(6, Join(p.Circuit).ScannedRows); // 3000 to 3005
        Step([], [2L, -5L]);
        Assert.Equal(3000, p.Outputs["v"].CurrentView.Count);
        Assert.Equal(13, Join(p.Circuit).ScannedRows); // the same, and the row with 3003 that came since
    }

    /// <summary>A bulk change that comes in blocks, spilled, is taken in chunks.</summary>
    [Fact]
    public void ABulkChange_ThatIsSpilled()
    {
        using var spill = SpillSettings.UseStepSpill(0);
        var p = Compile(Program("o.amt > (SELECT SUM(i.qty) FROM i)"));
        p.Table("o").Push([.. Enumerable.Range(0, 20_000).Select(n => (new object?[] { (long)n, (long)(n % 100) }, 1L))]);
        p.Table("i").Push([([0L, 50L], 1L)]);
        p.Step();
        Assert.Equal(9_800, p.Outputs["v"].CurrentView.Count);
        p.Table("i").Push([([1L, 1L], 1L)]);
        p.Step();
        Assert.Equal(9_600, p.Outputs["v"].CurrentView.Count);
        if (typeof(FilteredScalarJoinOp).GetField("_leftTrace", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(Join(p.Circuit)) is BlockedGroupTrace left)
        {
            left.Trace.CheckRuns();
            left.Trace.CheckValueOrder();
        }
    }

    /// <summary>Errors are left to the filter: a row whose compared value raises is read at every move, and a threshold that
    /// raises makes a move read every row, those with no value too.</summary>
    [Fact]
    public void WhatRaises_IsRead()
    {
        var bigint = new SqlBigintType(true);
        ResolvedExpression Twelfth(int column) =>
            new ResolvedBinary(BinaryOperator.Divide, new ResolvedLiteral(LiteralKind.Integer, 12L, bigint), new ResolvedColumn(column, bigint), bigint);
        var order = ScalarComparisonOrder.Of([new ResolvedBinary(BinaryOperator.Greater, Twelfth(0), Twelfth(1), new SqlBooleanType(true))], 1)!;
        Assert.Equal(ScalarOrder.Unordered, order.BucketOf([0L]));
        Assert.Equal(ScalarOrder.Null, order.BucketOf([null]));
        Assert.InRange(order.BucketOf([3L]), ScalarOrder.FirstValue, ScalarOrder.LastValue);
        Assert.Null(order.Moved(1L, 0L));
        Assert.Null(order.Moved(0L, 1L));
        Assert.Empty(order.Moved(5L, 6L)!); // both thresholds are 2
    }

    /// <summary>A threshold that comes to raise fails the step for any stored row, even one whose value is NULL; with no row
    /// left there is nothing to fail for.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void AThresholdThatRaises_FailsTheStep(bool blocks)
    {
        foreach (var amt in new object?[] { 5L, null })
        {
            foreach (var rowGoesToo in new[] { false, true })
            {
                using var _ = TraceBlocksMode.Use(join: blocks, freezeEntries: 1, blockEntries: 2);
                var p = Compile(Program("o.amt > 12 / (SELECT COUNT(*) FROM i)"));
                Assert.True(IsOrdered(p));
                p.Table("o").Push([([1L, amt], 1L)]);
                p.Table("i").Push([([0L, 1L], 1L)]);
                p.Step();
                p.Table("i").Push([([0L, 1L], -1L)]);
                if (rowGoesToo)
                {
                    p.Table("o").Push([([1L, amt], -1L)]);
                    p.Step();
                }
                else
                {
                    Assert.ThrowsAny<ArithmeticException>(p.Step);
                }
            }
        }
    }

    /// <summary>The runs of a checkpoint and of a re-shard are in the trace's order, and a restored trace finds its rows.</summary>
    [Theory]
    [InlineData(2, 2, true)]
    [InlineData(2, 3, true)]
    [InlineData(4, 2, true)]
    [InlineData(2, 2, false)]
    [InlineData(2, 3, false)]
    public async Task ACheckpoint_KeepsTheOrder(int from, int to, bool blocks)
    {
        using var mode = TraceBlocksMode.Use(join: blocks, freezeEntries: 50, blockEntries: 16);
        var sql = Program("o.amt > (SELECT SUM(i.qty) FROM i)");
        var fs = new InMemoryTableFileSystem();
        ParallelCompiledProgram Parallel(int workers) =>
            SqlProgram.TryCompileParallel(sql, Output, workers, out var p, ArrowSqlSnapshotCodecs.Instance) ? p! : throw new InvalidOperationException();
        static long Scanned(ParallelCompiledProgram p) => p.Circuit.Replicas.Sum(r => Join(r).ScannedRows);
        using (RunCheckpoint.UseCompaction(false))
        using (var before = Parallel(from))
        {
            before.Table("o").Push([.. Enumerable.Range(0, 1000).Select(n => (new object?[] { (long)n, (long)n - 500 }, 1L))]);
            before.Table("i").Push([([0L, 100L], 1L)]);
            before.Step();
            Assert.Equal(399, before.Outputs["v"].CurrentView.Count);
            await ParallelSnapshot.WriteAsync(before.Circuit, fs);
        }

        using var after = Parallel(to);
        if (from != to)
        {
            await ParallelReshard.RewriteAsync(fs, after);
        }

        await ParallelSnapshot.ReadAsync(after.Circuit, fs);
        if (blocks)
        {
            foreach (var replica in after.Circuit.Replicas)
            {
                var trace = typeof(FilteredScalarJoinOp).GetField("_leftTrace", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(Join(replica));
                Assert.IsType<BlockedGroupTrace>(trace).Trace.CheckRuns();
            }
        }

        after.Table("o").Push([([0L, -500L], -1L), ([104L, -396L], -1L), ([603L, 103L], -1L)]);
        after.Table("i").Push([([1L, 10L], 1L)]);
        after.Step();
        Assert.Equal(389, after.Outputs["v"].CurrentView.Count);
        Assert.Equal(11, Scanned(after)); // 100 to 110
        after.Table("i").Push([([1L, 10L], -1L), ([0L, 100L], -1L)]);
        after.Step(); // no row: the sum is NULL
        Assert.Empty(after.Outputs["v"].CurrentView);
    }

    /// <summary>The order's hash leaves the fixed row a run file records alone, or no file would open.</summary>
    [Fact]
    public void TheHash_KeepsTheFingerprintOfARunFile()
    {
        Assert.Equal(RunFile.FingerprintRow.GetHashCode(), ScalarOrder.Hash(RunFile.FingerprintRow));
        var buckets = new[] { ScalarOrder.Unordered, ScalarOrder.Null, ScalarOrder.FirstValue, -5, 0, 7, ScalarOrder.LastValue };
        var hashes = buckets.Select(b => (uint)ScalarOrder.Hash(ScalarOrder.Key(b))).ToArray();
        Assert.Equal(hashes.Order(), hashes);
    }
}
