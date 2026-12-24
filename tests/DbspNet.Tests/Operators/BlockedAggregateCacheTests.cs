// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Core.Collections;
using DbspNet.Core.Operators.Stateful;
using DbspNet.Core.Operators.Stateful.Blocks;
using DbspNet.Persistence;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Parser;
using DbspNet.Sql.Plan;
using DbspNet.Tests.Persistence;

namespace DbspNet.Tests.Operators;

/// <summary>
/// The per-group caches of an aggregate over a blocked trace (<see cref="IncrementalAggregateOp{TKey,TValue,TOut}"/>):
/// the cached value is what the operator retracts on the group's next change, so it must be the value
/// it emitted. Two places can lose it: frontier GC, which must keep the caches of a group exactly at the
/// frontier (a row there is still on time), and a lazy restore, which must rebuild a large float group's
/// caches from the persisted state, not from a fold of its rows. A group of at most
/// <see cref="IncrementalAggregateOp{TKey,TValue,TOut}.SmallGroup"/> entries keeps no caches on a blocked
/// trace, so the restored group here is larger than that.
/// </summary>
public class BlockedAggregateCacheTests : IDisposable
{
    private readonly string _snapshotDir =
        Path.Combine(Path.GetTempPath(), "dbspnet-blockedaggcache-" + Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        if (Directory.Exists(_snapshotDir))
        {
            TestDirectory.Delete(_snapshotDir);
        }

        GC.SuppressFinalize(this);
    }

    private static CompiledQuery CompileQuery(string ddl, string query, bool blocked)
    {
        using var mode = TraceBlocksMode.Use(join: false, aggregate: blocked);
        var resolver = new Resolver(new Catalog());
        resolver.Resolve(Parser.ParseStatement(ddl));
        var plan = ((SelectPlan)resolver.Resolve(Parser.ParseStatement(query))).Query;
        return PlanToCircuit.Compile(plan);
    }

    private static void Accumulate(Dictionary<string, long> view, ZSet<StructuralRow, DbspNet.Core.Algebra.Z64> delta)
    {
        foreach (var (row, weight) in delta)
        {
            var key = FormattableString.Invariant($"{row[0]}|{row[1]}");
            var w = view.GetValueOrDefault(key) + weight.Value;
            if (w == 0)
            {
                view.Remove(key);
            }
            else
            {
                view[key] = w;
            }
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void LatenessGc_KeepsTheCacheOfAGroupAtTheFrontier(bool blocked)
    {
        var q = CompileQuery(
            "CREATE TABLE events (ts BIGINT NOT NULL LATENESS 10, v BIGINT NOT NULL)",
            "SELECT ts, SUM(v) FROM events GROUP BY ts",
            blocked);
        Assert.Equal(
            blocked,
            q.Circuit.Operators.OfType<IncrementalAggregateOp<StructuralRow, StructuralRow, StructuralRow>>().Single().IsBlocked);
        var view = new Dictionary<string, long>();

        // max 100, so the frontier is 90 after this tick: group 90 sits exactly on it.
        q.Table("events").Insert(100L, 1L);
        q.Table("events").Insert(90L, 1L);
        q.Step();
        Accumulate(view, q.Current);

        // A row at the frontier is on time: group 90's sum goes from 1 to 6, retracting the 1.
        q.Table("events").Insert(90L, 5L);
        q.Step();
        Accumulate(view, q.Current);

        Assert.Equal(new Dictionary<string, long> { ["100|1"] = 1, ["90|6"] = 1 }, view);
    }

    // Group 1 holds 1e16 and nine small even values, ten entries, so it keeps caches. Its sum is then
    // raised by 1.0 in ten separate ticks: each +1.0 rounds (ulp(1e16) = 2) and the running sum ends at
    // 1e16 + 92. A fold of the same rows (1.0 at weight 10, 2..18, 1e16) gives 1e16 + 100. The persisted
    // state carries the first; a restore that refolds the rows would retract an AVG the view never held.
    private static void DriveUpToSnapshot(CompiledProgram p)
    {
        p.Table("t").Insert(1, 1e16);
        for (var i = 1; i <= 9; i++)
        {
            p.Table("t").Insert(1, 2.0 * i);
        }

        p.Step();
        for (var i = 0; i < 10; i++)
        {
            p.Table("t").Insert(1, 1.0);
            p.Step();
        }
    }

    private static CompiledProgram CompileProgram()
    {
        using var mode = TraceBlocksMode.Use(join: false, aggregate: true);
        return SqlProgram.Compile(
            [
                "CREATE TABLE t (k INT NOT NULL, v DOUBLE NOT NULL)",
                "CREATE VIEW agg AS SELECT k, AVG(v) AS a FROM t GROUP BY k",
            ],
            new HashSet<string>(["agg"], StringComparer.Ordinal),
            ArrowSqlSnapshotCodecs.Instance);
    }

    private static string View(CompiledProgram p) =>
        string.Join("; ", p.Outputs["agg"].CurrentView
            .Select(e => FormattableString.Invariant($"{e.Key[0]}|{(double)e.Key[1]!:R}#{e.Value.Value}"))
            .Order(StringComparer.Ordinal));

    [Fact]
    public void Premise_RunningAndFoldedSumsDisagree()
    {
        var running = 1e16 + 90;
        for (var i = 0; i < 10; i++)
        {
            running += 1.0;
        }

        Assert.NotEqual(1e16 + (10.0 + 90.0), running);
    }

    [Fact]
    public async Task LazyRestore_LargeFloatGroup_RebuildsItsCachesFromThePersistedState()
    {
        var uninterrupted = CompileProgram();
        Assert.True(uninterrupted.Circuit.Operators.OfType<IncrementalAggregateOp<StructuralRow, StructuralRow, StructuralRow>>().Single().IsBlocked);
        DriveUpToSnapshot(uninterrupted);
        uninterrupted.Table("t").Insert(1, 4.0);
        uninterrupted.Step();
        var expected = View(uninterrupted);

        var producer = CompileProgram();
        DriveUpToSnapshot(producer);
        await Snapshot.WriteAsync(producer.Circuit, _snapshotDir);

        var recovered = CompileProgram();
        await Snapshot.ReadAsync(recovered.Circuit, _snapshotDir);
        Assert.Equal(View(producer), View(recovered));

        recovered.Table("t").Insert(1, 4.0);
        recovered.Step();
        Assert.Equal(expected, View(recovered));
        Assert.Single(recovered.Outputs["agg"].CurrentView);
    }
}
