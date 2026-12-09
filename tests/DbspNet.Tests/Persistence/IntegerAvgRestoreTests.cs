// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Persistence;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.TypeSystem;

namespace DbspNet.Tests.Persistence;

/// <summary>
/// AVG of an INTEGER under <see cref="NumericDialect.Feldera"/> keeps an exact Int128 sum, so its
/// per-group state is rebuilt by folding the restored group rather than persisted
/// (<c>SqlAvgAggregator.CanPersistState</c> is the DOUBLE form's only). Persisting it through the
/// DOUBLE form's writer would restore a zero sum, and the first tick after the restore would
/// emit a wrong mean and leave the old row unretracted.
/// </summary>
public class IntegerAvgRestoreTests : IDisposable
{
    private readonly string _snapshotDir = Path.Combine(
        Path.GetTempPath(), "dbspnet-intavg-" + Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        if (Directory.Exists(_snapshotDir))
        {
            Directory.Delete(_snapshotDir, recursive: true);
        }

        GC.SuppressFinalize(this);
    }

    private static CompiledProgram Compile(bool typed) =>
        SqlProgram.Compile(
            [
                "CREATE TABLE t (k INTEGER NOT NULL, x INTEGER NOT NULL)",
                "CREATE VIEW v AS SELECT k, AVG(x) AS m FROM t GROUP BY k",
            ],
            new HashSet<string>(["v"], StringComparer.Ordinal),
            ArrowSqlSnapshotCodecs.Instance,
            new CompileOptions { TypeEligibleProgramViews = typed },
            numericDialect: NumericDialect.Feldera);

    // More rows than IncrementalAggregateOp.SmallGroup: a smaller group keeps no cached state
    // and is refolded on every touch, so its checkpoint writes none.
    private static void BeforeSnapshot(CompiledProgram p)
    {
        for (var x = 1; x <= 20; x++)
        {
            p.Table("t").Insert(1, x);
        }

        p.Step();
        p.Table("t").Insert(1, 100);
        p.Step();
    }

    private static List<string> View(CompiledProgram p) =>
        [.. p.Outputs["v"].CurrentView.Where(e => e.Value.Value != 0)
            .Select(e => $"{e.Key[0]},{e.Key[1]}={e.Value.Value}")
            .Order(StringComparer.Ordinal)];

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task RestoredIntegerAvg_FollowsTheNextTick(bool typed)
    {
        var producer = Compile(typed);
        BeforeSnapshot(producer);
        Assert.Equal(["1,14=1"], View(producer)); // 310 / 21
        await Snapshot.WriteAsync(producer.Circuit, _snapshotDir);

        var recovered = Compile(typed);
        await Snapshot.ReadAsync(recovered.Circuit, _snapshotDir);
        Assert.Equal(["1,14=1"], View(recovered));

        // (310 - 50) / 22 = 11.8, truncated to 11.
        recovered.Table("t").Insert(1, -50);
        recovered.Step();
        Assert.Equal(["1,11=1"], View(recovered));
    }
}
