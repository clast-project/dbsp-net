// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Globalization;
using DbspNet.Connectors.Abstractions;
using DbspNet.Core.Operators.Stateful.Blocks;
using DbspNet.Sql.Compiler;
using DbspNet.Tests.EndToEnd.RandomPrograms;

namespace DbspNet.Tests.Persistence.CrashLoops;

/// <summary>
/// The crash loops' program and input stream (docs/design-robustness.md, Phase 2): a join, a left
/// join, a grouped aggregate, a DISTINCT, a TOP-K and three window views over three tables, fed a
/// well-formed stream (a delete removes a live row) that is a pure function of the seed. Every batch
/// has one version of each table, so a batch is exactly <see cref="TicksPerBatch"/> engine ticks and
/// a restored tick names the batch it ended. One large batch and then small ones, so a checkpoint
/// in the run layout extends a managed trace's chain with small delta runs until a background
/// compaction merges it (<c>RunChain.CompactAt</c>; blocked traces write their own in-memory runs
/// and never compact this way). No floating point: a re-sharded restart sums in
/// another order, and the comparison is exact.
/// </summary>
internal static class CrashWorkload
{
    public static readonly string[] Tables = ["a", "b", "t"];

    public static int TicksPerBatch => Tables.Length;

    public static readonly string[] Statements =
    [
        "CREATE TABLE a (k INT NOT NULL, s VARCHAR, x BIGINT)",
        "CREATE TABLE b (k INT NOT NULL, t VARCHAR)",
        "CREATE TABLE t (a INT NOT NULL, b INT NOT NULL)",
        "CREATE VIEW j AS SELECT a.k, a.s, a.x, b.t FROM a JOIN b ON a.k = b.k",
        "CREATE VIEW lj AS SELECT b.k, b.t, a.x FROM b LEFT JOIN a ON a.k = b.k",
        "CREATE VIEW g AS SELECT k, COUNT(*) AS n, SUM(x) AS sx, MAX(s) AS ms FROM a GROUP BY k",
        "CREATE VIEW d AS SELECT DISTINCT t FROM b",
        "CREATE VIEW top AS SELECT k, x FROM a ORDER BY x DESC, k LIMIT 5",
        "CREATE VIEW lg AS SELECT a, b, LAG(b) OVER (PARTITION BY a ORDER BY b) AS p FROM t",
        "CREATE VIEW rk AS SELECT a, b, RANK() OVER (PARTITION BY a ORDER BY b) AS r FROM t",
        "CREATE VIEW ws AS SELECT a, b, SUM(b) OVER (PARTITION BY a ORDER BY b RANGE BETWEEN 5 PRECEDING AND CURRENT ROW) AS s FROM t",
    ];

    public static readonly HashSet<string> Views = new(["j", "lj", "g", "d", "top", "lg", "rk", "ws"], StringComparer.Ordinal);

    /// <summary>Each batch's version of each table, in <see cref="Tables"/> order.</summary>
    public static List<List<List<(object?[] Row, long Weight)>>> Batches(int seed, int batches)
    {
        var r = new Random(unchecked(seed * 31 + 0x6a09e667));
        var live = Tables.Select(_ => new List<object?[]>()).ToList();
        var result = new List<List<List<(object?[] Row, long Weight)>>>();
        for (var b = 0; b < batches; b++)
        {
            var batch = new List<List<(object?[] Row, long Weight)>>();
            for (var ti = 0; ti < Tables.Length; ti++)
            {
                var version = new List<(object?[] Row, long Weight)>();
                var rows = live[ti];

                // Deletes first, from rows live before this batch, so a version never inserts and
                // deletes one row.
                var size = Size(b, r);
                for (var n = Math.Min(rows.Count, size / 3); n > 0; n--)
                {
                    var i = r.Next(rows.Count);
                    version.Add((rows[i], -1));
                    rows.RemoveAt(i);
                }

                for (var n = size - (size / 3); n > 0; n--)
                {
                    var row = Row(ti, r);
                    version.Add((row, 1));
                    rows.Add(row);
                }

                batch.Add(version);
            }

            result.Add(batch);
        }

        return result;
    }

    // One large batch, then small ones: the run layout extends its chains with small delta runs.
    private static int Size(int batch, Random r) => batch == 0 ? r.Next(250, 350) : r.Next(6, 20);

    private static object?[] Row(int table, Random r) => table switch
    {
        0 => [r.Next(40), r.Next(6) == 0 ? null : "s" + r.Next(25), (long)r.Next(-1000, 1000)],
        1 => [r.Next(40), "t" + r.Next(15)],
        _ => [r.Next(8), r.Next(100)],
    };

    /// <summary>A view's contents in canonical form, one line per row: <c>view</c>, row, weight.</summary>
    public static string Dump(Func<string, SortedDictionary<string, long>> view) => Program.Dump(view);

    /// <summary>The oracle: the stream run uninterrupted by a serial runner with no store.</summary>
    public static Task<string> OracleAsync(int seed, int batches) => Program.OracleAsync(seed, batches);

    /// <summary>This workload as a <see cref="CrashProgram"/>.</summary>
    public static CrashProgram Program { get; } = new("crash", Tables, Statements, Views, Batches);
}

/// <summary>
/// A crash-loop child's program and input stream: <see cref="CrashWorkload"/>, or one of
/// <see cref="MemoryWorkload"/>'s shapes. Every batch has one version of each table, so a batch is
/// exactly <see cref="TicksPerBatch"/> engine ticks.
/// </summary>
internal sealed class CrashProgram(
    string name,
    string[] tables,
    string[] statements,
    HashSet<string> views,
    Func<int, int, List<List<List<(object?[] Row, long Weight)>>>> batches)
{
    public string Name => name;

    public string[] Tables => tables;

    public string[] Statements => statements;

    public HashSet<string> Views => views;

    public int TicksPerBatch => tables.Length;

    /// <summary>The program a spec runs: <see cref="CrashSpec.Memory"/>'s shape, or the crash workload.</summary>
    public static CrashProgram For(CrashSpec spec) =>
        spec.Memory is { } shape ? MemoryWorkload.For(shape) : CrashWorkload.Program;

    /// <summary>Each batch's version of each table, in <see cref="Tables"/> order.</summary>
    public List<List<List<(object?[] Row, long Weight)>>> Batches(int seed, int count) => batches(seed, count);

    /// <summary>A view's contents in canonical form, one line per row: <c>view</c>, row, weight.</summary>
    public string Dump(Func<string, SortedDictionary<string, long>> view)
    {
        using var writer = new StringWriter(CultureInfo.InvariantCulture);
        Dump(writer, view);
        return writer.ToString();
    }

    /// <summary><see cref="Dump(Func{string, SortedDictionary{string, long}})"/> row by row to
    /// <paramref name="writer"/>. A child under a heap limit writes its views this way: the whole dump as
    /// one string ran out of memory after the engine had finished.</summary>
    public void Dump(TextWriter writer, Func<string, SortedDictionary<string, long>> view)
    {
        foreach (var v in views.Order(StringComparer.Ordinal))
        {
            foreach (var (row, weight) in view(v))
            {
                writer.Write(v);
                writer.Write('\t');
                writer.Write(row);
                writer.Write('\t');
                writer.Write(weight.ToString(CultureInfo.InvariantCulture)); // whatever culture the writer has
                writer.Write('\n');
            }
        }
    }

    /// <summary>The oracle: the stream run uninterrupted by a serial runner with no store.</summary>
    /// <remarks>It runs in the test process, which, unlike the children (their settings are the harness's), has
    /// the suite's: under the bounded-memory nightlies' forced in-step spilling (chunks of two rows) the memory
    /// workload's 1500 × 1500 join froze about 1.1 million runs and took over 15 minutes. The reference is
    /// computed without in-step spilling.</remarks>
    public async Task<string> OracleAsync(int seed, int count)
    {
        using var plain = SpillSettings.UseStepSpill(null);
        var program = SqlProgram.Compile(statements, views);
        var data = Batches(seed, count);
        var versions = tables.Select(_ => new List<IReadOnlyList<(object?[] Row, long Weight)>>()).ToList();
        var inputs = tables.Select((t, i) => (IInputConnector)new RunnerOracle.ScriptedInput(t, program.Inputs[t].Schema, versions[i])).ToList();
        var runner = await ProgramRunner.CreateAsync(program, inputs, []);
        foreach (var batch in data)
        {
            for (var i = 0; i < tables.Length; i++)
            {
                versions[i].Add(batch[i]);
            }

            await runner.RunBatchAsync();
        }

        return Dump(v => Cells.Canonical(program.Outputs[v].CurrentView));
    }
}
