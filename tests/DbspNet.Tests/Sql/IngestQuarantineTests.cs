// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using Apache.Arrow;
using Apache.Arrow.Ipc;
using DbspNet.Arrow;
using DbspNet.Core.Algebra;
using DbspNet.Core.Collections;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Optimizer;
using DbspNet.Sql.Parser;
using DbspNet.Sql.Plan;
using DbspNet.Sql.TypeSystem;
using Xunit;

namespace DbspNet.Tests.Sql;

/// <summary>
/// Quarantine, the default ingest-error policy (docs/design-data-errors.md, PR 3): a push's good rows
/// are pushed and each bad row is one <c>error_view</c> row at +1, in the same tick, on every ingest
/// path of every compile. A batch error still fails the whole push. The error row's content is
/// Feldera's three columns: the table, the code and text, and the row's JSON.
/// </summary>
public class IngestQuarantineTests
{
    public IngestQuarantineTests() => IngestErrorPolicyMode.Current = IngestErrorPolicy.Quarantine;

    private const string Ddl = "CREATE TABLE t (a INT NOT NULL, b VARCHAR, d DATE)";
    private const string AppendOnlyDdl = "CREATE TABLE u (k INT, x INT) WITH ('append_only' = 'true')";

    private static LogicalPlan Plan(string sql, params string[] ddl)
    {
        var resolver = new Resolver(new Catalog());
        foreach (var d in ddl)
        {
            resolver.Resolve(Parser.ParseStatement(d));
        }

        return PlanOptimizer.Optimize(((SelectPlan)resolver.Resolve(Parser.ParseStatement(sql))).Query);
    }

    /// <summary>One engine over one table: pushes, a step, its view and its error_view rows, both
    /// integrated (a single query's deltas summed).</summary>
    internal sealed class Target : IDisposable
    {
        public required Action<IReadOnlyList<(object?[] Values, long Weight)>> Push { get; init; }

        public required Action<RecordBatch, long[]> PushArrow { get; init; }

        public required Func<object> Input { get; init; }

        public required Action StepCore { get; init; }

        public required Func<ZSet<StructuralRow, Z64>> ViewNow { get; init; }

        public required Func<ZSet<StructuralRow, Z64>> ErrorsNow { get; init; }

        public required bool Integrated { get; init; }

        public required Func<IReadOnlyList<IngestErrorStat>> Stats { get; init; }

        public Action? DisposeCore { get; init; }

        public ZSet<StructuralRow, Z64> View { get; private set; } = ZSet<StructuralRow, Z64>.Empty;

        public ZSet<StructuralRow, Z64> Errors { get; private set; } = ZSet<StructuralRow, Z64>.Empty;

        public void Step()
        {
            StepCore();
            View = Integrated ? ViewNow() : View + ViewNow();
            Errors = Integrated ? ErrorsNow() : Errors + ErrorsNow();
        }

        public void Dispose() => DisposeCore?.Invoke();
    }

    public static TheoryData<string> Targets() => ["program", "parallel-program", "query", "typed", "parallel-query", "parallel-typed"];

    internal static Target Make(string target, string table, string ddl, string select = "SELECT * FROM {0}")
    {
        var sql = string.Format(System.Globalization.CultureInfo.InvariantCulture, select, table);
        var views = new HashSet<string>(["v", ErrorView.Name], StringComparer.Ordinal);
        string[] program = [ddl, "CREATE VIEW v AS " + sql];
        switch (target)
        {
            case "program":
                {
                    var p = SqlProgram.Compile(program, views);
                    return new Target
                    {
                        Push = rows => p.Inputs[table].Push(rows),
                        PushArrow = (b, w) => p.Inputs[table].PushArrow(b, w),
                        Input = () => p.Inputs[table],
                        StepCore = p.Step,
                        ViewNow = () => p.Outputs["v"].CurrentView,
                        ErrorsNow = () => p.Outputs[ErrorView.Name].CurrentView,
                        Integrated = true,
                        Stats = p.IngestErrorStats,
                    };
                }

            case "parallel-program":
                {
                    Assert.True(SqlProgram.TryCompileParallel(program, views, 3, out var p));
                    return new Target
                    {
                        Push = rows => p!.Inputs[table].Push(rows),
                        PushArrow = (b, w) => p!.Inputs[table].PushArrow(b, w),
                        Input = () => p!.Inputs[table],
                        StepCore = p!.Step,
                        ViewNow = () => p.Outputs["v"].CurrentView,
                        ErrorsNow = () => p.Outputs[ErrorView.Name].CurrentView,
                        Integrated = true,
                        Stats = p.IngestErrorStats,
                        DisposeCore = p.Dispose,
                    };
                }

            case "query":
                {
                    var q = PlanToCircuit.Compile(Plan(sql, ddl));
                    return new Target
                    {
                        Push = rows => q.Inputs[table].Push(rows),
                        PushArrow = (b, w) => q.Inputs[table].PushArrow(b, w),
                        Input = () => q.Inputs[table],
                        StepCore = q.Step,
                        ViewNow = () => q.Current,
                        ErrorsNow = () => q.Errors,
                        Integrated = false,
                        Stats = q.IngestErrorStats,
                    };
                }

            case "typed":
                {
                    Assert.True(TypedPlanCompiler.TryCompile(Plan(sql, ddl), out var q));
                    return new Target
                    {
                        Push = rows => q!.Inputs[table].Push(rows),
                        PushArrow = (b, w) => q!.Inputs[table].PushArrow(b, w),
                        Input = () => q!.Inputs[table],
                        StepCore = q!.Step,
                        ViewNow = () => Encode(q.Current),
                        ErrorsNow = () => q.Errors,
                        Integrated = false,
                        Stats = q.IngestErrorStats,
                    };
                }

            case "parallel-query":
                {
                    Assert.True(PlanToCircuit.TryCompileParallel(Plan(sql, ddl), 3, out var q));
                    return new Target
                    {
                        Push = rows => q!.Inputs[table].Push(rows),
                        PushArrow = (b, w) => q!.Inputs[table].PushArrow(b, w),
                        Input = () => q!.Inputs[table],
                        StepCore = q!.Step,
                        ViewNow = () => q.Current,
                        ErrorsNow = () => q.Errors,
                        Integrated = false,
                        Stats = q.IngestErrorStats,
                        DisposeCore = q.Dispose,
                    };
                }

            default:
                {
                    Assert.True(TypedPlanCompiler.TryCompileParallel(Plan(sql, ddl), 3, out var q));
                    return new Target
                    {
                        Push = rows => q!.Inputs[table].Push(rows),
                        PushArrow = (b, w) => q!.Inputs[table].PushArrow(b, w),
                        Input = () => q!.Inputs[table],
                        StepCore = q!.Step,
                        ViewNow = () => Encode(q.Current),
                        ErrorsNow = () => q.Errors,
                        Integrated = false,
                        Stats = q.IngestErrorStats,
                        DisposeCore = q.Dispose,
                    };
                }
        }
    }

    // A typed query's rows as a Z-set of structural rows.
    private static ZSet<StructuralRow, Z64> Encode(IEnumerable<(object?[] Values, long Weight)> rows)
    {
        var b = new ZSetBuilder<StructuralRow, Z64>();
        foreach (var (values, w) in rows)
        {
            b.Add(new StructuralRow(SqlTestHelpers.EncodeStrings(values)), new Z64(w));
        }

        return b.Build();
    }

    /// <summary>An error_view row: its three columns, and its weight.</summary>
    internal static List<(string Table, string Message, string Metadata, long Weight)> Rows(ZSet<StructuralRow, Z64> errors) =>
        errors.Select(kv => (kv.Key[0]!.ToString()!, kv.Key[1]!.ToString()!, kv.Key[2]!.ToString()!, kv.Value.Value))
            .OrderBy(r => r.Item3, StringComparer.Ordinal)
            .ToList();

    // Each error row's position in its push, from its metadata.
    internal static List<int> Positions(IEnumerable<(string Table, string Message, string Metadata, long Weight)> rows) =>
        rows.Select(r =>
        {
            using var json = System.Text.Json.JsonDocument.Parse(r.Metadata);
            return json.RootElement.GetProperty("row").GetInt32();
        }).Order().ToList();

    private static void AssertMessage(string message, IngestErrorCode code, string column)
    {
        Assert.StartsWith(IngestErrors.Name(code) + ": ", message, StringComparison.Ordinal);
        Assert.EndsWith($" (column '{column}')", message, StringComparison.Ordinal);
    }

    /// <summary>
    /// An <c>object?[]</c> push of two good rows and three bad ones (a NULL in NOT NULL a, a char in
    /// VARCHAR b, a DATE out of range): every engine takes the good rows and logs each bad one once,
    /// with the row's columns as it was pushed, its weight and its position in the push.
    /// </summary>
    [Theory]
    [MemberData(nameof(Targets))]
    public void ObjectPush_PushesTheGoodRows_AndLogsEachBadRow(string target)
    {
        using var e = Make(target, "t", Ddl);
        e.Push(
        [
            ([1, "x", new Date32(0)], 1),
            ([null, "y", null], 1),
            ([2, null, null], 1),
            ([3, 'c', null], 1),
            ([4, "z", new Date32(int.MaxValue)], 1),
        ]);
        e.Step();

        Assert.Equal(2, e.View.Count);
        Assert.Equal(1, e.View.WeightOf(new StructuralRow([1, Utf8String.Of("x"), new Date32(0)])).Value);
        Assert.Equal(1, e.View.WeightOf(new StructuralRow([2, null, null])).Value);

        var rows = Rows(e.Errors);
        Assert.Equal(3, rows.Count);
        Assert.All(rows, r => Assert.Equal(("t", 1L), (r.Table, r.Weight)));
        var byRow = rows.ToDictionary(r => r.Metadata[^2], r => r);
        Assert.Equal("""{"columns":{"a":null,"b":"y","d":null},"weight":1,"source":null,"offset":null,"row":1}""", byRow['1'].Metadata);
        AssertMessage(byRow['1'].Message, IngestErrorCode.NullInNotNull, "a");
        Assert.Equal("""{"columns":{"a":3,"b":"c","d":null},"weight":1,"source":null,"offset":null,"row":3}""", byRow['3'].Metadata);
        AssertMessage(byRow['3'].Message, IngestErrorCode.WrongType, "b");
        Assert.Equal("""{"columns":{"a":4,"b":"z","d":2147483647},"weight":1,"source":null,"offset":null,"row":4}""", byRow['4'].Metadata);
        AssertMessage(byRow['4'].Message, IngestErrorCode.DateOutOfRange, "d");

        var stat = Assert.Single(e.Stats());
        Assert.Equal(("t", 3L, 0L), (stat.Table, stat.IngestErrors, stat.LateRows));
        Assert.Equal(byRow['4'].Message, stat.LastError);

        // Never retracted: the next tick adds nothing to error_view and keeps it.
        e.Push([([5, "w", null], 1)]);
        e.Step();
        Assert.Equal(3, Rows(e.Errors).Count);
        Assert.Equal(3, e.View.Count);
    }

    /// <summary>A delete from an append_only table is one error row at +1 whose metadata records the
    /// weight −1; a single-row push (the generator's own violation) pushes nothing else.</summary>
    [Theory]
    [MemberData(nameof(Targets))]
    public void AppendOnlyDelete_IsAPlusOneRow_WithItsWeightInTheMetadata(string target)
    {
        using var e = Make(target, "u", AppendOnlyDdl);
        e.Push([([1, 10], 1), ([1, 10], -1)]);
        e.Step();
        Assert.Equal(1, e.View.WeightOf(new StructuralRow([1, 10])).Value);
        var row = Assert.Single(Rows(e.Errors));
        Assert.Equal(1L, row.Weight);
        Assert.Equal("""{"columns":{"k":1,"x":10},"weight":-1,"source":null,"offset":null,"row":1}""", row.Metadata);
        Assert.StartsWith("append_only_delete: ", row.Message, StringComparison.Ordinal);
    }

    private static RecordBatch Batch(int length, HashSet<int> nullA, HashSet<int> badUtf8)
    {
        var a = new Int32Array.Builder();
        var b = new StringArray.Builder();
        var d = new Date32Array.Builder();
        for (var i = 0; i < length; i++)
        {
            if (nullA.Contains(i))
            {
                a.AppendNull();
            }
            else
            {
                a.Append(i);
            }

            if (badUtf8.Contains(i))
            {
                b.Append([0x61, 0xC3]);
            }
            else
            {
                b.Append("r" + i.ToString(System.Globalization.CultureInfo.InvariantCulture));
            }

            d.Append(new DateTime(2000, 1, 1, 0, 0, 0, DateTimeKind.Utc));
        }

        return new RecordBatch.Builder()
            .Append("a", true, a.Build())
            .Append("b", true, b.Build())
            .Append("d", true, d.Build())
            .Build();
    }

    private static long[] Ones(int n) => Enumerable.Repeat(1L, n).ToArray();

    /// <summary>
    /// An Arrow push with a NULL in NOT NULL column a and an invalid UTF-8 cell, through every compile:
    /// small, and above the size where the sharded path decodes on several threads; each bad row is
    /// logged exactly once, at its position in the batch, with its cells decoded (the bad bytes as U+FFFD).
    /// </summary>
    [Theory]
    [InlineData("program", 5)]
    [InlineData("parallel-program", 5)]
    [InlineData("parallel-program", 20_000)]
    [InlineData("query", 5)]
    [InlineData("typed", 5)]
    [InlineData("parallel-query", 5)]
    [InlineData("parallel-query", 20_000)]
    [InlineData("parallel-typed", 5)]
    [InlineData("parallel-typed", 20_000)]
    public void ArrowPush_PushesTheGoodRows_AndLogsEachBadRowOnce(string target, int length)
    {
        using var e = Make(target, "t", Ddl);
        var nullA = length > 5 ? new HashSet<int> { 0, 9_999, 16_384, 19_999 } : [1];
        var badUtf8 = length > 5 ? new HashSet<int> { 1, 16_383, 16_384 } : [3];
        e.PushArrow(Batch(length, nullA, badUtf8), Ones(length));
        e.Step();

        var bad = nullA.Union(badUtf8).ToHashSet();
        Assert.Equal(length - bad.Count, e.View.Count);
        var rows = Rows(e.Errors);
        Assert.Equal(bad.Count, rows.Count);
        Assert.All(rows, r => Assert.Equal(1L, r.Weight));
        Assert.Equal(bad.Order().ToList(), Positions(rows));

        if (length == 5)
        {
            var nullRow = rows.Single(r => r.Metadata.EndsWith("\"row\":1}", StringComparison.Ordinal));
            Assert.Equal("""{"columns":{"a":null,"b":"r1","d":"2000-01-01"},"weight":1,"source":null,"offset":null,"row":1}""", nullRow.Metadata);
            AssertMessage(nullRow.Message, IngestErrorCode.NullInNotNull, "a");
            var utf8Row = rows.Single(r => r.Metadata.EndsWith("\"row\":3}", StringComparison.Ordinal));
            Assert.Equal("{\"columns\":{\"a\":3,\"b\":\"a�\",\"d\":\"2000-01-01\"},\"weight\":1,\"source\":null,\"offset\":null,\"row\":3}", utf8Row.Metadata);
            AssertMessage(utf8Row.Message, IngestErrorCode.InvalidUtf8, "b");
        }
        else
        {
            // A row with two errors is one error row: its first error, the columns left to right.
            var both = rows.Single(r => r.Metadata.EndsWith("\"row\":16384}", StringComparison.Ordinal));
            AssertMessage(both.Message, IngestErrorCode.NullInNotNull, "a");
        }
    }

    /// <summary>
    /// Many bad UTF-8 cells in one block, alternately C3 and A9 (each invalid alone, valid joined, so a
    /// check of the block's bytes as a whole cannot tell where they are), with a null and good cells
    /// among them: past the first bad cell the scan goes cell by cell, and each bad row is logged once.
    /// </summary>
    [Theory]
    [MemberData(nameof(Targets))]
    public void ArrowPush_ManyBadUtf8Cells_EachLoggedOnce(string target)
    {
        using var e = Make(target, "t", Ddl);
        const int length = 40;
        var a = new Int32Array.Builder();
        var b = new StringArray.Builder();
        var d = new Date32Array.Builder();
        var bad = new List<int>();
        for (var i = 0; i < length; i++)
        {
            a.Append(i);
            d.Append(new DateTime(2000, 1, 1, 0, 0, 0, DateTimeKind.Utc));
            if (i % 10 == 9)
            {
                b.AppendNull();
            }
            else if (i % 10 == 0)
            {
                b.Append("ok" + i.ToString(System.Globalization.CultureInfo.InvariantCulture));
            }
            else
            {
                b.Append(new byte[] { i % 2 == 0 ? (byte)0xC3 : (byte)0xA9 }.AsSpan());
                bad.Add(i);
            }
        }

        var batch = new RecordBatch.Builder()
            .Append("a", true, a.Build())
            .Append("b", true, b.Build())
            .Append("d", true, d.Build())
            .Build();
        e.PushArrow(batch, Ones(length));
        e.Step();

        Assert.Equal(length - bad.Count, e.View.Count);
        var rows = Rows(e.Errors);
        Assert.Equal(bad, Positions(rows));
        Assert.All(rows, r => AssertMessage(r.Message, IngestErrorCode.InvalidUtf8, "b"));
    }

    /// <summary>A batch error (a column of the wrong Arrow type) still fails the whole push under
    /// quarantine, logs nothing, and leaves the table as it was; counted once in the stats only when a
    /// runner rejects a batch (a direct push throws to its caller).</summary>
    [Theory]
    [MemberData(nameof(Targets))]
    public void BatchError_FailsThePush_AndLogsNothing(string target)
    {
        using var e = Make(target, "t", Ddl);
        var batch = new RecordBatch.Builder()
            .Append("a", false, new Int64Array.Builder().Append(1).Build())
            .Append("b", true, new StringArray.Builder().AppendNull().Build())
            .Append("d", true, new Date32Array.Builder().AppendNull().Build())
            .Build();
        var ex = Assert.Throws<InputContractException>(() => e.PushArrow(batch, [1]));
        Assert.Equal(IngestErrorCode.ArrowType, ex.Code);
        e.Push([([1, "x", null], 1)]);
        e.Step();
        Assert.Equal(1, e.View.Count);
        Assert.Empty(Rows(e.Errors));
    }

    /// <summary>The decode half on its own (a runner decoding off its engine thread): the decoded rows
    /// carry their bad rows, which the push logs.</summary>
    [Fact]
    public void DecodeArrowDeltas_CarriesTheBadRows_ToThePush()
    {
        using var e = Make("program", "t", Ddl);
        var input = (TableInput)e.Input();
        var decoded = input.DecodeArrowDeltas(Batch(4, new HashSet<int> { 2 }, new HashSet<int>()), Ones(4));
        Assert.Equal(3, decoded.Count);
        input.PushDecoded(decoded);
        e.Step();
        Assert.Equal(3, e.View.Count);
        Assert.EndsWith("\"row\":2}", Assert.Single(Rows(e.Errors)).Metadata, StringComparison.Ordinal);
    }

    private static MemoryStream Stream(params RecordBatch[] batches)
    {
        var memory = new MemoryStream();
        using (var w = new ArrowStreamWriter(memory, batches[0].Schema, leaveOpen: true))
        {
            foreach (var b in batches)
            {
                w.WriteRecordBatch(b);
            }

            w.WriteEnd();
        }

        memory.Position = 0;
        return memory;
    }

    /// <summary>An Arrow IPC stream of two batches: each bad row is logged at its position in the
    /// stream (the second batch's rows after the first's), and the good rows of both are pushed.</summary>
    [Fact]
    public void ReadArrowStream_LogsBadRows_AtTheirPositionInTheStream()
    {
        using var e = Make("program", "t", Ddl);
        var input = (TableInput)e.Input();
        Assert.Equal(7, input.ReadArrowStream(Stream(Batch(3, [1], []), Batch(4, [], [2]))));
        e.Step();
        Assert.Equal(5, e.View.Sum(kv => kv.Value.Value));
        Assert.Equal([1, 5], Positions(Rows(e.Errors)));
    }

    /// <summary>A batch error (the stream's column a is Int64) rejects the whole stream, every batch
    /// of it: no rows are pushed and none of its row errors is logged.</summary>
    [Fact]
    public void ReadArrowStream_BatchError_RejectsTheWholeStream()
    {
        using var e = Make("program", "t", Ddl);
        var input = (TableInput)e.Input();
        RecordBatch Wrong(int n) => new RecordBatch.Builder()
            .Append("a", true, new Int64Array.Builder().AppendRange(Enumerable.Range(0, n).Select(i => (long)i)).Build())
            .Append("b", true, new StringArray.Builder().AppendRange(Enumerable.Repeat("x", n)).Build())
            .Append("d", true, new Date32Array.Builder().AppendRange(Enumerable.Repeat(DateTime.UnixEpoch, n)).Build())
            .Build();
        var ex = Assert.Throws<InputContractException>(() => input.ReadArrowStream(Stream(Wrong(2), Wrong(3))));
        Assert.Equal(IngestErrorCode.ArrowType, ex.Code);
        e.Step();
        Assert.Empty(e.View);
        Assert.Empty(Rows(e.Errors));
    }

    /// <summary>
    /// A row behind the LATENESS watermark is dropped and counted, and is an error_view row too, as
    /// Feldera's controlled filter makes it: "Late row", the row's columns, at +1.
    /// </summary>
    [Theory]
    [InlineData("program")]
    [InlineData("parallel-program")]
    [InlineData("query")]
    [InlineData("parallel-query")]
    public void LateRow_IsAnErrorViewRow_AndCounted(string target)
    {
        using var e = Make(target, "l", "CREATE TABLE l (ts BIGINT NOT NULL LATENESS 10, x INT NOT NULL)", "SELECT ts, SUM(x) AS s FROM {0} GROUP BY ts");
        e.Push([(new object?[] { 100L, 1 }, 1)]);
        e.Step();
        e.Push([(new object?[] { 50L, 7 }, 1), (new object?[] { 95L, 2 }, 1)]);
        e.Step();

        Assert.Equal(0, e.View.WeightOf(new StructuralRow([50L, 7L])).Value);
        var row = Assert.Single(Rows(e.Errors));
        Assert.Equal(("l", "late_row: Late row (column 'ts')", 1L), (row.Table, row.Message, row.Weight));
        Assert.Equal("""{"columns":{"ts":50,"x":7},"weight":1,"source":null,"offset":null,"row":null}""", row.Metadata);
        var stat = Assert.Single(e.Stats());
        Assert.Equal(("l", 0L, 1L, "late_row: Late row (column 'ts')"), (stat.Table, stat.IngestErrors, stat.LateRows, stat.LastError));

        e.Step();
        Assert.Single(Rows(e.Errors));
    }

    /// <summary>
    /// A late row is its table's last error and is raised for the runner's log after the step that
    /// dropped it, also in a program where nothing reads error_view; counted as a late row only.
    /// </summary>
    [Fact]
    public void LateRow_IsTheLastError_AndLogged_WithNoErrorViewReader()
    {
        var p = SqlProgram.Compile(
            ["CREATE TABLE l (ts BIGINT NOT NULL LATENESS 10, x INT NOT NULL)", "CREATE VIEW v AS SELECT ts, SUM(x) AS s FROM l GROUP BY ts"],
            new HashSet<string>(["v"], StringComparer.Ordinal));
        var logged = new List<(string, string)>();
        p.ErrorSink.Logged += (t, m) => logged.Add((t, m));
        p.Inputs["l"].Push([(new object?[] { 100L, 1 }, 1)]);
        p.Step();
        Assert.Empty(logged);

        p.Inputs["l"].Push([(new object?[] { 50L, 7 }, 1), (new object?[] { 40L, 8 }, 1), (new object?[] { 95L, 2 }, 1)]);
        p.Step();
        Assert.Equal([("l", "late_row: Late row (column 'ts')"), ("l", "late_row: Late row (column 'ts')")], logged);
        var stat = Assert.Single(p.IngestErrorStats());
        Assert.Equal(("l", 0L, 2L, "late_row: Late row (column 'ts')"), (stat.Table, stat.IngestErrors, stat.LateRows, stat.LastError));

        // Each drop is raised once: a step that drops nothing raises nothing.
        p.Step();
        Assert.Equal(2, logged.Count);
    }

    /// <summary>
    /// On several workers the drop counts are summed over them with each tick's "done" (docs/design-distributed.md, D8):
    /// the same counts, log lines and last error as serial, two columns dropping in one tick included, and a tick that
    /// fails adds nothing.
    /// </summary>
    [Theory]
    [InlineData(2)]
    [InlineData(4)]
    public void LateRows_OnSeveralWorkers_AreCountedAndLoggedAsSerial(int workers)
    {
        string[] sql =
        [
            "CREATE TABLE l (ts BIGINT NOT NULL LATENESS 10, u BIGINT NOT NULL LATENESS 10, x INT NOT NULL)",
            "CREATE VIEW v AS SELECT ts, 10 / x AS q FROM l",
        ];
        var views = new HashSet<string>(["v"], StringComparer.Ordinal);
        var serial = SqlProgram.Compile(sql, views);
        Assert.True(SqlProgram.TryCompileParallel(sql, views, workers, out var parallel));
        using var p = parallel!;
        var expected = new List<(string, string)>();
        var logged = new List<(string, string)>();
        serial.ErrorSink.Logged += (t, m) => expected.Add((t, m));
        p.ErrorSink.Logged += (t, m) => logged.Add((t, m));

        void Tick(params (object?[] Row, long Weight)[] rows)
        {
            serial.Inputs["l"].Push(rows);
            serial.Step();
            p.Table("l").Push(rows);
            p.Step();
            Assert.Equal(serial.IngestErrorStats(), p.IngestErrorStats());
            Assert.Equal(expected, logged);
        }

        Tick(([100L, 100L, 1], 1));
        Tick([.. Enumerable.Range(0, 12).Select(i => ((object?[])[i % 3 == 0 ? 50L : 100L, i % 3 == 1 ? 50L : 100L, 1 + i], 1L))]);
        Assert.Equal(8, logged.Count);
        Assert.Equal(8, Assert.Single(p.IngestErrorStats()).LateRows);
        Tick();
        Tick(([40L, 200L, 3], 1), ([200L, 40L, 4], 1));

        // The failed tick drops rows on every worker first, then divides by zero.
        var before = p.IngestErrorStats();
        p.Table("l").Push([.. Enumerable.Range(0, 40).Select(i => ((object?[])[1L, 1L, i + 1], 1L)), ([300L, 300L, 0], 1L)]);
        Assert.ThrowsAny<Exception>(p.Step);
        Assert.NotNull(p.Circuit.Fault);
        Assert.Equal(before, p.IngestErrorStats());
        Assert.Equal(expected, logged);
    }

    /// <summary>
    /// A program's LATENESS operator keeps a copy of the rows it drops only when something reads
    /// error_view (they become its late rows); else it only counts them, serial and parallel.
    /// </summary>
    [Theory]
    [InlineData(false, 1)]
    [InlineData(true, 1)]
    [InlineData(false, 3)]
    [InlineData(true, 3)]
    public void LatenessOperator_CopiesLateRows_OnlyWhenErrorViewIsRead(bool readsErrorView, int workers)
    {
        string[] sql = ["CREATE TABLE l (ts BIGINT NOT NULL LATENESS 10, x INT NOT NULL)", "CREATE VIEW v AS SELECT ts, SUM(x) AS s FROM l GROUP BY ts"];
        var outputs = new HashSet<string>(readsErrorView ? ["v", ErrorView.Name] : ["v"], StringComparer.Ordinal);
        IReadOnlyList<DbspNet.Core.Circuit.IOperator> ops;
        ParallelCompiledProgram? pp = null;
        if (workers == 1)
        {
            ops = SqlProgram.Compile(sql, outputs).Circuit.Operators;
        }
        else
        {
            Assert.True(SqlProgram.TryCompileParallel(sql, outputs, workers, out pp));
            ops = pp!.Circuit.Replicas[0].Operators;
        }

        try
        {
            var lateness = Assert.Single(ops.OfType<DbspNet.Core.Operators.Stateful.LatenessOperator<StructuralRow>>());
            Assert.Equal(readsErrorView, lateness.EmitsLateRows);
        }
        finally
        {
            pp?.Dispose();
        }
    }

    /// <summary>A view over error_view sees its rows, and does not feed it: its own rows are not error rows.</summary>
    [Fact]
    public void AViewOverErrorView_ReadsIt_AndDoesNotFeedIt()
    {
        var p = SqlProgram.Compile(
            [Ddl, "CREATE VIEW per_table AS SELECT table_or_view_name AS t, COUNT(*) AS n FROM error_view GROUP BY table_or_view_name"],
            new HashSet<string>(["per_table"], StringComparer.Ordinal));
        p.Inputs["t"].Push([([null, "y", null], 1), ([null, "z", null], 1), ([1, "x", null], 1)]);
        p.Step();
        Assert.Equal(1, p.Outputs["per_table"].CurrentView.WeightOf(new StructuralRow([Utf8String.Of("t"), 2L])).Value);
        Assert.Equal(1, p.Outputs["per_table"].CurrentView.Count);
    }

    /// <summary>error_view is the built-in's name in any case: no table or view may take it.</summary>
    [Theory]
    [InlineData("CREATE TABLE error_view (a INT)")]
    [InlineData("CREATE VIEW Error_View AS SELECT a FROM t")]
    public void ErrorView_IsAReservedName(string statement)
    {
        var e = Assert.Throws<ArgumentException>(() => SqlProgram.Compile([Ddl, statement], new HashSet<string>(StringComparer.Ordinal)));
        Assert.Contains("error_view", e.Message, StringComparison.OrdinalIgnoreCase);
    }

    /// <summary>Under reject (the setting or the compile option) a row error fails the push, as in PR 2,
    /// and error_view stays empty; the policy is pinned at compile.</summary>
    [Theory]
    [MemberData(nameof(Targets))]
    public void Reject_FailsThePush_AndLogsNothing(string target)
    {
        IngestErrorPolicyMode.Current = IngestErrorPolicy.Reject;
        using var e = Make(target, "t", Ddl);
        IngestErrorPolicyMode.Current = IngestErrorPolicy.Quarantine;
        var ex = Assert.Throws<InputContractException>(() => e.Push([([1, "x", null], 1), ([null, "y", null], 1)]));
        Assert.Equal(IngestErrorCode.NullInNotNull, ex.Code);
        e.Step();
        Assert.Empty(e.View);
        Assert.Empty(Rows(e.Errors));
    }

    [Fact]
    public void CompileOption_Reject_OverridesTheDefault()
    {
        var q = PlanToCircuit.Compile(Plan("SELECT * FROM t", Ddl), options: new CompileOptions { IngestErrors = IngestErrorPolicy.Reject });
        Assert.Throws<InputContractException>(() => q.Inputs["t"].Push([([null, "y", null], 1)]));
    }

    /// <summary>A program that never reads error_view builds nothing for it: no operator, so its
    /// plan fingerprint (and every existing checkpoint) is unchanged; its counters still count.</summary>
    [Fact]
    public void AProgramThatDoesNotReadErrorView_BuildsNothingForIt()
    {
        string[] sql = [Ddl, "CREATE VIEW v AS SELECT a FROM t"];
        var without = SqlProgram.Compile(sql, new HashSet<string>(["v"], StringComparer.Ordinal));
        var with = SqlProgram.Compile(sql, new HashSet<string>(["v", ErrorView.Name], StringComparer.Ordinal));
        Assert.Null(without.ErrorInput);
        Assert.NotNull(with.ErrorInput);
        Assert.True(with.Circuit.Operators.Count > without.Circuit.Operators.Count);
        without.Inputs["t"].Push([([null, "y", null], 1)]);
        without.Step();
        Assert.Equal(1L, Assert.Single(without.IngestErrorStats()).IngestErrors);
    }
}
