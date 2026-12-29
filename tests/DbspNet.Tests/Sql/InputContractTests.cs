// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using Apache.Arrow;
using Apache.Arrow.Types;
using DbspNet.Arrow;
using DbspNet.Core.Collections;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Optimizer;
using DbspNet.Sql.Parser;
using DbspNet.Sql.Plan;
using DbspNet.Sql.TypeSystem;
using Xunit;

namespace DbspNet.Tests.Sql;

/// <summary>
/// Pins the production input contract (docs/input-contract.md): each violation the inventory
/// decided to reject or validate, on every ingest path, and the <c>DBSPNET_SIGNED_INPUTS</c>
/// operators for the one it accepts (row A).
/// </summary>
public class InputContractTests
{
    // The contract under DBSPNET_INGEST_ERRORS=reject, where a row error fails its whole batch
    // (docs/design-data-errors.md); quarantine, the default, is IngestQuarantineTests'.
    public InputContractTests() => DbspNet.Sql.Compiler.IngestErrorPolicyMode.Current = DbspNet.Sql.Compiler.IngestErrorPolicy.Reject;

    private const string Ddl = "CREATE TABLE a (k INT NOT NULL, v BIGINT NOT NULL, n BIGINT)";
    private const string AppendDdl = "CREATE TABLE w (k INT NOT NULL, v BIGINT) WITH ('append_only' = 'true')";

    private static LogicalPlan Plan(string sql, params string[] ddl)
    {
        var resolver = new Resolver(new Catalog());
        foreach (var d in ddl)
        {
            resolver.Resolve(Parser.ParseStatement(d));
        }

        return PlanOptimizer.Optimize(((SelectPlan)resolver.Resolve(Parser.ParseStatement(sql))).Query);
    }

    /// <summary>One way of pushing rows into a table and stepping: every public ingest surface.
    /// <c>Owner</c> is what the test disposes (a parallel query's workers), or null.</summary>
    public sealed record Target(string Name, Func<string, string, (Action<string, (object?[] Values, long Weight)[]> Push, Action<string, object?[]> Delete, Action Step, IDisposable? Owner)> Open)
    {
        public override string ToString() => Name;
    }

    public static IEnumerable<object[]> Targets()
    {
        yield return [new Target("single-query", (ddl, sql) =>
        {
            var q = PlanToCircuit.Compile(Plan(sql, ddl));
            return ((t, rows) => q.Table(t).Push(rows), (t, r) => q.Table(t).Delete(r), q.Step, null);
        })];
        yield return [new Target("structural", (ddl, sql) =>
        {
            var q = PlanToCircuit.Compile(Plan(sql, ddl), options: new CompileOptions { ShareArrangements = true });
            return ((t, rows) => q.Table(t).Push(rows), (t, r) => q.Table(t).Delete(r), q.Step, null);
        })];
        yield return [new Target("typed", (ddl, sql) =>
        {
            Assert.True(TypedPlanCompiler.TryCompile(Plan(sql, ddl), out var q));
            return ((t, rows) => q!.Table(t).Push(rows), (t, r) => q!.Table(t).Delete(r), q!.Step, null);
        })];
        yield return [new Target("parallel-structural", (ddl, sql) =>
        {
            Assert.True(PlanToCircuit.TryCompileParallel(Plan(sql, ddl), 3, out var q));
            return ((t, rows) => q!.Table(t).Push(rows), (t, r) => q!.Table(t).Delete(r), q!.Step, q);
        })];
        yield return [new Target("parallel-columns", (ddl, sql) =>
        {
            Assert.True(PlanToCircuit.TryCompileParallel(Plan(sql, ddl), 3, out var q));
            return ((t, rows) =>
            {
                var input = q!.Table(t);
                var columns = new object?[input.Schema.Count][];
                for (var c = 0; c < columns.Length; c++)
                {
                    columns[c] = rows.Select(r => r.Values[c]).ToArray();
                }

                input.PushColumns(columns, rows.Select(r => r.Weight).ToArray(), rows.Length);
            }, (t, r) => q!.Table(t).Delete(r), q!.Step, q);
        })];
        yield return [new Target("parallel-typed", (ddl, sql) =>
        {
            Assert.True(TypedPlanCompiler.TryCompileParallel(Plan(sql, ddl), 3, out var q));
            return ((t, rows) => q!.Table(t).Push(rows), (t, r) => q!.Table(t).Delete(r), q!.Step, q);
        })];
        yield return [new Target("program", (ddl, sql) =>
        {
            var p = SqlProgram.Compile([ddl, $"CREATE VIEW out AS {sql}"], new HashSet<string> { "out" });
            return ((t, rows) => p.Table(t).Push(rows), (t, r) => p.Table(t).Delete(r), p.Step, null);
        })];
        yield return [new Target("parallel-program", (ddl, sql) =>
        {
            Assert.True(SqlProgram.TryCompileParallel([ddl, $"CREATE VIEW out AS {sql}"], new HashSet<string> { "out" }, 3, out var p));
            return ((t, rows) => p!.Table(t).Push(rows), (t, r) => p!.Table(t).Delete(r), p!.Step, p);
        })];
    }

    // ---- Row C: no NULL in a NOT NULL column ----

    [Theory]
    [MemberData(nameof(Targets))]
    public void NullInNotNullColumn_IsRejected_NamingTableColumnAndRow(Target target)
    {
        var (push, _, step, owner) = target.Open(Ddl, "SELECT k, v FROM a");
        using var session = owner;
        var e = Assert.Throws<InputContractException>(() => push("a", [([1, 5L, null], 1), ([2, null, 7L], 1)]));
        Assert.Equal("a", e.Table);
        Assert.Equal("v", e.Column);
        Assert.Equal(1L, e.Row);

        // A NULL in the nullable column is fine, and the engine carries on.
        push("a", [([1, 5L, null], 1)]);
        step();
    }

    [Fact]
    public void RejectedPush_ChangesNoState()
    {
        // The push is checked whole before any of it reaches the circuit.
        var q = PlanToCircuit.Compile(Plan("SELECT k, SUM(v) AS s FROM a GROUP BY k", Ddl));
        Assert.Throws<InputContractException>(() => q.Table("a").Push([([1, 5L, null], 1), ([1, null, null], 1)]));
        q.Step();
        Assert.Equal(0, q.Current.Count);

        q.Table("a").Push([([1, 5L, null], 1)]);
        q.Step();
        Assert.Equal(1L, q.WeightOf(1, 5L).Value);
    }

    [Fact]
    public void NullInNotNullColumn_IsRejected_OnInsert()
    {
        var q = PlanToCircuit.Compile(Plan("SELECT k FROM a", Ddl));
        Assert.Throws<InputContractException>(() => q.Table("a").Insert(null, 5L, null));
    }

    // ---- Row B: a table declared append_only takes no delete ----

    [Theory]
    [MemberData(nameof(Targets))]
    public void DeleteOnAppendOnlyTable_IsRejected(Target target)
    {
        var (push, delete, step, owner) = target.Open(AppendDdl, "SELECT k, MAX(v) AS m FROM w GROUP BY k");
        using var session = owner;
        push("w", [([1, 5L], 1), ([1, 9L], 2)]);
        step();

        var e = Assert.Throws<InputContractException>(() => push("w", [([1, 6L], 1), ([1, 9L], -1)]));
        Assert.Equal("w", e.Table);
        Assert.Equal(1L, e.Row);
        Assert.Contains("append_only", e.Message);
        Assert.Throws<InputContractException>(() => delete("w", [1, 9L]));
        step();
    }

    [Theory]
    [MemberData(nameof(Targets))]
    public void DeleteOnOrdinaryTable_IsAccepted(Target target)
    {
        var (push, delete, step, owner) = target.Open(Ddl, "SELECT k, MAX(v) AS m FROM a GROUP BY k");
        using var session = owner;
        push("a", [([1, 5L, null], 1)]);
        step();
        delete("a", [1, 5L, null]);
        push("a", [([2, 3L, null], -1)]);
        step();
    }

    // ---- Row E: a scalar subquery returns at most one row ----

    private static CompiledQuery CompileSub(string sql, bool structural)
    {
        var resolver = new Resolver(new Catalog());
        resolver.Resolve(Parser.ParseStatement("CREATE TABLE o (k INT NOT NULL)"));
        resolver.Resolve(Parser.ParseStatement("CREATE TABLE p (k INT NOT NULL, v INT NOT NULL)"));
        var plan = PlanOptimizer.Optimize(((SelectPlan)resolver.Resolve(Parser.ParseStatement(sql))).Query);
        return PlanToCircuit.Compile(plan, options: structural ? new CompileOptions { ShareArrangements = true } : null);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void UncorrelatedScalarSubquery_MoreThanOneRow_FailsTheStep(bool structural)
    {
        var q = CompileSub("SELECT k, (SELECT v FROM p) AS v FROM o", structural);
        q.Table("o").Push([([1], 1)]);
        q.Table("p").Push([([1, 10], 1)]);
        q.Step();
        Assert.Equal(1L, q.WeightOf(1, 10).Value);

        q.Table("p").Push([([2, 20], 1)]);
        var e = Assert.Throws<InputContractException>(q.Step);
        Assert.Contains("more than one row", e.Message);
    }

    /// <summary>At W workers the subquery's rows are spread, so the count has to be over all of them:
    /// two rows on two workers, or one row twice, fail the step as they do serially.</summary>
    [Theory]
    [InlineData("SELECT k, (SELECT v FROM p) AS v FROM o")]
    [InlineData("SELECT k, (SELECT SUM(p.v) FROM p WHERE p.k = o.k GROUP BY p.v) AS v FROM o")]
    public void ScalarSubquery_MoreThanOneRow_FailsTheParallelStep(string query)
    {
        foreach (var workers in new[] { 2, 4 })
        {
            for (var second = 11; second < 19; second++)
            {
                Assert.True(SqlProgram.TryCompileParallel(
                    ["CREATE TABLE o (k INT NOT NULL)", "CREATE TABLE p (k INT NOT NULL, v INT NOT NULL)", "CREATE VIEW out AS " + query],
                    new HashSet<string> { "out" }, workers, out var p));
                using var program = p!;
                program.Table("o").Push([([1], 1)]);
                program.Table("p").Push([([1, 10], 1)]);
                program.Step();
                var row = Assert.Single(program.Outputs["out"].CurrentView);
                Assert.Equal((1, 10L), ((int)row.Key[0]!, Convert.ToInt64(row.Key[1], System.Globalization.CultureInfo.InvariantCulture)));

                program.Table("p").Push([([1, second], 1)]);
                var e = Assert.ThrowsAny<Exception>(program.Step);
                Assert.Contains("more than one row", (e.InnerException ?? e).Message, StringComparison.Ordinal);
            }
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void UncorrelatedScalarSubquery_EmptyIsNull(bool structural)
    {
        var q = CompileSub("SELECT k, (SELECT v FROM p) AS v FROM o", structural);
        q.Table("o").Push([([1], 1)]);
        q.Step();
        Assert.Equal(1L, q.WeightOf(1, null).Value);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void UncorrelatedScalarSubquery_DuplicateRow_FailsTheStep(bool structural)
    {
        // Two equal rows are two rows (Feldera's SINGLE_VALUE: weight > 1).
        var q = CompileSub("SELECT k, (SELECT v FROM p) AS v FROM o", structural);
        q.Table("o").Push([([1], 1)]);
        q.Table("p").Push([([1, 10], 2)]);
        Assert.Throws<InputContractException>(q.Step);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void CorrelatedScalarSubquery_WithoutAnAggregate_FailsTheStepOnASecondRow(bool structural)
    {
        // It is guarded for each value an outer row has; two equal rows are two rows here too.
        foreach (var second in new[] { 12, 10 })
        {
            var q = CompileSub("SELECT o.k, (SELECT p.v FROM p WHERE p.k = o.k) AS v FROM o", structural);
            q.Table("o").Push([([1], 1), ([2], 1)]);
            q.Table("p").Push([([1, 10], 1), ([3, 7], 2)]);
            q.Step();
            Assert.Equal(1L, q.WeightOf(1, 10).Value);
            Assert.Equal(1L, q.WeightOf(2, null).Value);

            q.Table("p").Push([([1, second], 1)]);
            Assert.Throws<InputContractException>(q.Step);
        }
    }

    [Fact]
    public void ScalarSubquery_ProvablySingleRow_IsNotGuarded()
    {
        // A global aggregate, or one grouped by the correlation key, already returns one row
        // per key: the rewrite leaves it alone, so the common shapes pay nothing.
        var resolver = new Resolver(new Catalog());
        resolver.Resolve(Parser.ParseStatement("CREATE TABLE p (k INT NOT NULL, v INT NOT NULL)"));
        var global = ((SelectPlan)resolver.Resolve(Parser.ParseStatement("SELECT MAX(v) + 1 AS m FROM p"))).Query;
        Assert.Same(global, SingleRowGuard.Wrap(global, []));
        var grouped = ((SelectPlan)resolver.Resolve(Parser.ParseStatement("SELECT k, MAX(v) AS m FROM p GROUP BY k"))).Query;
        Assert.Same(grouped, SingleRowGuard.Wrap(grouped, [0]));

        var rows = ((SelectPlan)resolver.Resolve(Parser.ParseStatement("SELECT v FROM p"))).Query;
        Assert.NotSame(rows, SingleRowGuard.Wrap(rows, []));
        Assert.Equal(rows.Schema.Columns, SingleRowGuard.Wrap(rows, []).Schema.Columns);
    }

    [Fact]
    public void CorrelatedScalarSubquery_OverAggregate_StillWorks()
    {
        var q = CompileSub("SELECT o.k, (SELECT MAX(p.v) FROM p WHERE p.k = o.k) AS v FROM o", structural: false);
        q.Table("o").Push([([1], 1)]);
        q.Table("p").Push([([1, 10], 1), ([1, 12], 1)]);
        q.Step();
        Assert.Equal(1L, q.WeightOf(1, 12).Value);
    }

    // ---- Row D: VARCHAR bytes are valid UTF-8 (Arrow ingest) ----

    private static RecordBatch StringBatch(byte[] bad)
    {
        var k = new Int64Array.Builder().Append(1).Append(2).Build();
        var s = new StringArray.Builder().Append("ok").Append(bad.AsSpan()).Build();
        return new RecordBatch.Builder().Append("k", false, k).Append("s", false, s).Build();
    }

    [Fact]
    public void InvalidUtf8_IsRejectedByDefault_NamingTableAndColumn()
    {
        var q = PlanToCircuit.Compile(Plan("SELECT k, s FROM t", "CREATE TABLE t (k BIGINT NOT NULL, s VARCHAR NOT NULL)"));
        foreach (var mode in new[] { StringDecoding.Copy, StringDecoding.Arena, StringDecoding.Alias })
        {
            var e = Assert.Throws<InputContractException>(() => q.Table("t").PushArrow(StringBatch([0xC3]), mode));
            Assert.Equal("t", e.Table);
            Assert.Equal("s", e.Column);
            Assert.Equal(IngestErrorCode.InvalidUtf8, e.Code);
            Assert.Equal(1L, e.Row);
        }

        q.Step();
        Assert.Equal(0, q.Current.Count);
    }

    [Fact]
    public void InvalidUtf8_IsRejected_OnTheShardedArrowPath()
    {
        Assert.True(SqlProgram.TryCompileParallel(
            ["CREATE TABLE t (k BIGINT NOT NULL, s VARCHAR NOT NULL)", "CREATE VIEW out AS SELECT k, s FROM t"],
            new HashSet<string> { "out" }, 3, out var p));
        using var program = p;
        var e = Assert.Throws<InputContractException>(() => p!.Table("t").PushArrow(StringBatch([0x80]), [1L, 1L]));
        Assert.Equal("s", e.Column);
    }

    // ---- Rows B and C on the serial Arrow path: every row of the batch, by its batch position ----

    private static RecordBatch NullableBatch(long?[] v)
    {
        var k = new Int32Array.Builder();
        var vb = new Int64Array.Builder();
        var nb = new Int64Array.Builder();
        for (var i = 0; i < v.Length; i++)
        {
            k.Append(i);
            if (v[i] is { } x)
            {
                vb.Append(x);
            }
            else
            {
                vb.AppendNull();
            }

            nb.AppendNull();
        }

        return new RecordBatch.Builder()
            .Append("k", false, k.Build()).Append("v", true, vb.Build()).Append("n", true, nb.Build()).Build();
    }

    [Fact]
    public void ArrowNull_IsReported_ByItsPositionInTheBatch()
    {
        // The zero-weight row 0 is dropped before the push; the NULL is in row 1 of the batch.
        var q = PlanToCircuit.Compile(Plan("SELECT k, v FROM a", Ddl));
        var e = Assert.Throws<InputContractException>(
            () => q.Table("a").PushArrow(NullableBatch([5, null]), [0L, 1L]));
        Assert.Equal("v", e.Column);
        Assert.Equal(1L, e.Row);
    }

    [Fact]
    public void ArrowNull_InAZeroWeightRow_IsRejected_OnTheSerialAndShardedPaths()
    {
        var q = PlanToCircuit.Compile(Plan("SELECT k, v FROM a", Ddl));
        var e = Assert.Throws<InputContractException>(
            () => q.Table("a").PushArrow(NullableBatch([null, 5]), [0L, 1L]));
        Assert.Equal(0L, e.Row);
        Assert.Throws<InputContractException>(
            () => q.Table("a").DecodeArrowDeltas(NullableBatch([null, 5]), [0L, 1L]));

        Assert.True(SqlProgram.TryCompileParallel(
            [Ddl, "CREATE VIEW out AS SELECT k, v FROM a"], new HashSet<string> { "out" }, 3, out var p));
        using var program = p;
        e = Assert.Throws<InputContractException>(() => p!.Table("a").PushArrow(NullableBatch([null, 5]), [0L, 1L]));
        Assert.Equal(0L, e.Row);
    }

    [Fact]
    public void ArrowDelete_OnAnAppendOnlyTable_IsReported_ByItsPositionInTheBatch()
    {
        var q = PlanToCircuit.Compile(Plan("SELECT k, v FROM w", AppendDdl));
        var batch = new RecordBatch.Builder()
            .Append("k", false, new Int32Array.Builder().Append(1).Append(2).Build())
            .Append("v", true, new Int64Array.Builder().Append(1).Append(2).Build()).Build();
        var e = Assert.Throws<InputContractException>(() => q.Table("w").PushArrow(batch, [0L, -1L]));
        Assert.Equal(1L, e.Row);
    }

    private static RecordBatch LargeStringBatch(byte[] second) =>
        new RecordBatch.Builder()
            .Append("k", false, new Int64Array.Builder().Append(1).Append(2).Build())
            .Append("s", false, new LargeStringArray.Builder().Append("ok").Append(second.AsSpan()).Build())
            .Build();

    [Fact]
    public void LargeStringColumn_IsDecoded_AndValidated()
    {
        const string ddl = "CREATE TABLE t (k BIGINT NOT NULL, s VARCHAR NOT NULL)";
        foreach (var mode in new[] { StringDecoding.Copy, StringDecoding.Arena, StringDecoding.Alias })
        {
            var q = PlanToCircuit.Compile(Plan("SELECT k, s FROM t", ddl));
            q.Table("t").PushArrow(LargeStringBatch("é"u8.ToArray()), mode);
            q.Step();
            Assert.Equal(1L, q.WeightOf(2L, Utf8String.Of("é")).Value);

            var e = Assert.Throws<InputContractException>(() => q.Table("t").PushArrow(LargeStringBatch([0xC3]), mode));
            Assert.Equal("s", e.Column);
        }

        Assert.True(SqlProgram.TryCompileParallel([ddl, "CREATE VIEW out AS SELECT k, s FROM t"], new HashSet<string> { "out" }, 3, out var p));
        using var program = p;
        p!.Table("t").PushArrow(LargeStringBatch("é"u8.ToArray()), [1L, 1L]);
        Assert.Throws<InputContractException>(() => p.Table("t").PushArrow(LargeStringBatch([0x80]), [1L, 1L]));
    }

    [Fact]
    public void ArrowColumnOfTheWrongType_IsAContractViolation()
    {
        var q = PlanToCircuit.Compile(Plan("SELECT k, s FROM t", "CREATE TABLE t (k BIGINT NOT NULL, s VARCHAR NOT NULL)"));
        var batch = new RecordBatch.Builder()
            .Append("k", false, new Int64Array.Builder().Append(1).Build())
            .Append("s", false, new Int64Array.Builder().Append(2).Build())
            .Build();
        var e = Assert.Throws<InputContractException>(() => q.Table("t").PushArrow(batch));
        Assert.Equal("s", e.Column);
        Assert.Equal(IngestErrorCode.ArrowType, e.Code);
        Assert.Equal(IngestErrorKind.Batch, e.Kind);
    }

    // ---- Row F: Arrow TIMESTAMP / TIME units are rescaled to microseconds ----

    [Theory]
    [InlineData(TimeUnit.Second, 1_700_000_000L, 1_700_000_000_000_000L)]
    [InlineData(TimeUnit.Millisecond, 1_700_000_000_123L, 1_700_000_000_123_000L)]
    [InlineData(TimeUnit.Microsecond, 1_700_000_000_123_456L, 1_700_000_000_123_456L)]
    [InlineData(TimeUnit.Nanosecond, 1_700_000_000_123_456_789L, 1_700_000_000_123_456L)]
    [InlineData(TimeUnit.Nanosecond, -1L, -1L)]
    public void TimestampUnits_AreScaledToMicroseconds(TimeUnit unit, long raw, long micros)
    {
        var q = PlanToCircuit.Compile(Plan("SELECT ts FROM t", "CREATE TABLE t (ts TIMESTAMP NOT NULL)"));
        // The builder takes DateTimeOffset; write the raw value through the array's own buffer.
        var array = new TimestampArray(
            new TimestampType(unit, (string?)null),
            new ArrowBuffer.Builder<long>().Append(raw).Build(), ArrowBuffer.Empty, 1, 0, 0);
        q.Table("t").PushArrow(new RecordBatch.Builder().Append("ts", false, array).Build());
        q.Step();
        Assert.Equal(1L, q.WeightOf(new Timestamp(micros)).Value);
    }

    [Fact]
    public void TimeNanoseconds_AreScaledToMicroseconds()
    {
        var q = PlanToCircuit.Compile(Plan("SELECT t0 FROM t", "CREATE TABLE t (t0 TIME NOT NULL)"));
        var array = new Time64Array(
            new Time64Type(TimeUnit.Nanosecond),
            new ArrowBuffer.Builder<long>().Append(3_600_000_000_123L).Build(), ArrowBuffer.Empty, 1, 0, 0);
        q.Table("t").PushArrow(new RecordBatch.Builder().Append("t0", false, array).Build());
        q.Step();
        Assert.Equal(1L, q.WeightOf(new Time64(3_600_000_000L)).Value);
    }

    [Fact]
    public void TimestampSecondsThatOverflowMicroseconds_AreRejected()
    {
        var q = PlanToCircuit.Compile(Plan("SELECT ts FROM t", "CREATE TABLE t (ts TIMESTAMP NOT NULL)"));
        var array = new TimestampArray(
            new TimestampType(TimeUnit.Second, (string?)null),
            new ArrowBuffer.Builder<long>().Append(long.MaxValue / 10).Build(), ArrowBuffer.Empty, 1, 0, 0);
        var e = Assert.Throws<InputContractException>(
            () => q.Table("t").PushArrow(new RecordBatch.Builder().Append("ts", false, array).Build()));
        Assert.Equal("ts", e.Column);
    }

    // ---- Row G: Arrow DECIMAL matches the declared scale and fits its precision ----

    private static Decimal128Array DecimalColumn(int precision, int scale, decimal value) =>
        new Decimal128Array.Builder(new Decimal128Type(precision, scale)).Append(value).Build();

    [Fact]
    public void DecimalOfAnotherScale_IsRejected()
    {
        var q = PlanToCircuit.Compile(Plan("SELECT d FROM t", "CREATE TABLE t (d DECIMAL(10, 2) NOT NULL)"));
        var e = Assert.Throws<InputContractException>(() => q.Table("t").PushArrow(
            new RecordBatch.Builder().Append("d", false, DecimalColumn(10, 3, 1.5m)).Build()));
        Assert.Equal("d", e.Column);
        Assert.Contains("scale 3", e.Message);
    }

    [Fact]
    public void DecimalBeyondTheDeclaredPrecision_IsRejected()
    {
        var q = PlanToCircuit.Compile(Plan("SELECT d FROM t", "CREATE TABLE t (d DECIMAL(4, 2) NOT NULL)"));
        q.Table("t").PushArrow(new RecordBatch.Builder().Append("d", false, DecimalColumn(10, 2, 99.99m)).Build());
        var e = Assert.Throws<InputContractException>(() => q.Table("t").PushArrow(
            new RecordBatch.Builder().Append("d", false, DecimalColumn(10, 2, 100.00m)).Build()));
        Assert.Contains("DECIMAL(4, 2)", e.Message);
    }

    // ---- Row H: change weights from Arrow are well-formed ----

    [Fact]
    public void NullWeightInIpcStream_IsRejected()
    {
        var q = PlanToCircuit.Compile(Plan("SELECT k FROM t", "CREATE TABLE t (k BIGINT NOT NULL)"));
        var k = new Int64Array.Builder().Append(1).Append(2).Build();
        var w = new Int64Array.Builder().Append(1).AppendNull().Build();
        var batch = new RecordBatch.Builder().Append("k", false, k).Append("__weight", true, w).Build();
        using var stream = new MemoryStream();
        using (var writer = new Apache.Arrow.Ipc.ArrowStreamWriter(stream, batch.Schema, leaveOpen: true))
        {
            writer.WriteRecordBatch(batch);
            writer.WriteEnd();
        }

        stream.Position = 0;
        var e = Assert.Throws<InputContractException>(() => q.Table("t").ReadArrowStream(stream));
        Assert.Equal("t", e.Table);
        Assert.Equal(1L, e.Row);
    }

    private static MemoryStream IpcStream(RecordBatch batch)
    {
        var stream = new MemoryStream();
        using (var writer = new Apache.Arrow.Ipc.ArrowStreamWriter(stream, batch.Schema, leaveOpen: true))
        {
            writer.WriteRecordBatch(batch);
            writer.WriteEnd();
        }

        stream.Position = 0;
        return stream;
    }

    [Fact]
    public void IpcWeightColumnOfAnotherType_IsRejected()
    {
        // A trailing __weight beyond the table's columns is a weight column; as an Int32 it was
        // pushed as data (an arity error), and at a matching table it would ingest every row at +1.
        var q = PlanToCircuit.Compile(Plan("SELECT k FROM t", "CREATE TABLE t (k BIGINT NOT NULL)"));
        var batch = new RecordBatch.Builder()
            .Append("k", false, new Int64Array.Builder().Append(1).Build())
            .Append("__weight", false, new Int32Array.Builder().Append(-1).Build()).Build();
        using var stream = IpcStream(batch);
        var e = Assert.Throws<InputContractException>(() => q.Table("t").ReadArrowStream(stream));
        Assert.Equal("t", e.Table);
        Assert.Equal("__weight", e.Column);
    }

    [Fact]
    public void ATableColumnNamedWeight_IsStillData_OfAnyType()
    {
        // INT, and BIGINT, which an Int64 __weight one column too far would be taken for.
        var q = PlanToCircuit.Compile(Plan("SELECT k, __weight FROM t", "CREATE TABLE t (k BIGINT NOT NULL, __weight INT NOT NULL)"));
        var batch = new RecordBatch.Builder()
            .Append("k", false, new Int64Array.Builder().Append(1).Build())
            .Append("__weight", false, new Int32Array.Builder().Append(-1).Build()).Build();
        using (var stream = IpcStream(batch))
        {
            q.Table("t").ReadArrowStream(stream);
        }

        q.Step();
        Assert.Equal(1L, q.WeightOf(1L, -1).Value);

        var big = PlanToCircuit.Compile(Plan("SELECT k, __weight FROM t", "CREATE TABLE t (k BIGINT NOT NULL, __weight BIGINT NOT NULL)"));
        var bigBatch = new RecordBatch.Builder()
            .Append("k", false, new Int64Array.Builder().Append(1).Build())
            .Append("__weight", false, new Int64Array.Builder().Append(-1).Build()).Build();
        using (var stream = IpcStream(bigBatch))
        {
            big.Table("t").ReadArrowStream(stream);
        }

        big.Step();
        Assert.Equal(1L, big.WeightOf(1L, -1L).Value);
    }

    [Theory]
    [InlineData("insert", 1L)]
    [InlineData("update_postimage", 1L)]
    [InlineData("delete", -1L)]
    [InlineData("update_preimage", -1L)]
    public void ChangeType_MapsToWeight(string kind, long weight)
    {
        var batch = ChangeBatch(new StringArray.Builder().Append(kind).Build());
        var projected = DbspNet.Connectors.EngineeredWood.ArrowProjection.Project(batch, CdfSchema, CdfArrow, "src");
        Assert.Equal([weight], projected.Weights.ToArray());
    }

    [Fact]
    public void UnknownOrNullChangeType_IsAMalformedWeightRowError()
    {
        // The projection records it on the batch; the push rejects or quarantines the row.
        var unknown = ChangeBatch(new StringArray.Builder().Append("upsert").Build());
        var e = Assert.Single(DbspNet.Connectors.EngineeredWood.ArrowProjection.Project(unknown, CdfSchema, CdfArrow, "src").WeightErrors!);
        Assert.Equal("src", e.Table);
        Assert.Equal(IngestErrorCode.MalformedWeight, e.Code);
        Assert.Equal(0, e.Row);
        Assert.Contains("upsert", e.Message);

        var missing = ChangeBatch(new StringArray.Builder().AppendNull().Build());
        Assert.Contains("NULL change type", Assert.Single(
            DbspNet.Connectors.EngineeredWood.ArrowProjection.Project(missing, CdfSchema, CdfArrow, "src").WeightErrors!).Message);

        var good = ChangeBatch(new StringArray.Builder().Append("insert").Build());
        Assert.Null(DbspNet.Connectors.EngineeredWood.ArrowProjection.Project(good, CdfSchema, CdfArrow, "src").WeightErrors);
    }

    [Fact]
    public void NonStringChangeTypeColumn_IsRejected()
    {
        // It used to read every row as an insert, deletes included.
        var batch = ChangeBatch(new Int32Array.Builder().Append(1).Build());
        Assert.Throws<InputContractException>(
            () => DbspNet.Connectors.EngineeredWood.ArrowProjection.Project(batch, CdfSchema, CdfArrow, "src"));
    }

    private static readonly DbspNet.Sql.Plan.Schema CdfSchema = new([new SchemaColumn("k", new SqlBigintType(false))]);

    private static readonly Apache.Arrow.Schema CdfArrow = ArrowSchemaBridge.ToArrow(CdfSchema);

    private static RecordBatch ChangeBatch(IArrowArray changeType) =>
        new RecordBatch.Builder()
            .Append("k", false, new Int64Array.Builder().Append(1).Build())
            .Append("_change_type", true, changeType)
            .Build();

    // ---- Row A: DBSPNET_SIGNED_INPUTS compiles the exact operators ----

    private static T WithSignedInputs<T>(Func<T> body)
    {
        SignedInputsMode.Enabled = true;
        try
        {
            return body();
        }
        finally
        {
            SignedInputsMode.Reset();
        }
    }

    private const string SignedDdl = "CREATE TABLE t (k INT NOT NULL, v BIGINT, d INT NOT NULL)";

    private static long? NullableSum(bool signed, bool projected) => signed ? WithSignedInputs(() => Run(projected)) : Run(projected);

    private static long? Run(bool projected)
    {
        // Integrated rows {+1 (v=4), -1 (v=2), +1 (v=NULL)}: the -1 deletes a row never inserted.
        var from = projected ? "(SELECT k, v FROM t) AS p" : "t";
        var q = PlanToCircuit.Compile(Plan($"SELECT k, SUM(v) AS s FROM {from} GROUP BY k", SignedDdl));
        q.Table("t").Push([([1, 4L, 1], 1), ([1, 2L, 2], -1), ([1, null, 3], 1)]);
        q.Step();
        var (row, _) = Assert.Single(q.Current);
        return (long?)row[1];
    }

    /// <summary>#25: under the setting a NULLable SUM is NULL iff its non-NULL rows' weights sum to
    /// zero, as Feldera's linear SUM and the default build's linear SUM. It used to test per row (2
    /// here), and so changed with the columns below it.</summary>
    [Fact]
    public void SignedInputs_NullableSum_IsNullWhenTheNonNullWeightsCancel()
    {
        Assert.Null(NullableSum(signed: false, projected: false));
        Assert.Null(NullableSum(signed: true, projected: false));
        Assert.Null(NullableSum(signed: true, projected: true));
    }

    /// <summary>#25: under the setting COUNT(DISTINCT) counts a value whose summed weight is positive,
    /// whatever other columns its rows hold (it used to count 5 here: some row holding it was at +1).</summary>
    [Fact]
    public void SignedInputs_CountDistinct_IsPerValue()
    {
        long Count(string from)
        {
            var q = PlanToCircuit.Compile(Plan($"SELECT k, COUNT(DISTINCT v) AS c FROM {from} GROUP BY k", SignedDdl));
            q.Table("t").Push([([1, 5L, 1], 1), ([1, 5L, 2], -1), ([1, 7L, 3], 1)]);
            q.Step();
            var (row, _) = Assert.Single(q.Current);
            return (long)row[1]!;
        }

        Assert.Equal(1L, Count("t"));
        Assert.Equal(1L, WithSignedInputs(() => Count("t")));
        Assert.Equal(1L, WithSignedInputs(() => Count("(SELECT k, v FROM t) AS p")));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void SignedInputs_ScalarSubquery_RowsCancelledByANegativeWeight_FailTheStep(bool structural)
    {
        // Two rows and a third at -1: COUNT(*) is 1, but the subquery has two rows.
        void Run()
        {
            var q = CompileSub("SELECT k, (SELECT v FROM p) AS v FROM o", structural);
            q.Table("o").Push([([1], 1)]);
            q.Table("p").Push([([1, 10], 1), ([2, 20], 1), ([3, 30], -1)]);
            q.Step();
        }

        Run(); // the accepted divergence by default (row A), as Feldera
        Assert.Throws<InputContractException>(() => WithSignedInputs(() => { Run(); return 0; }));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void SignedInputs_ScalarSubquery_ARowOfWeightTwo_FailsTheStep_BesideANegativeRow(bool structural)
    {
        // v=10 at +2 and v=30 at -1: COUNT(*) is 1 and there is one distinct row, but the
        // subquery holds two copies of v=10.
        void Run((int, int, long)[] rows)
        {
            var q = CompileSub("SELECT k, (SELECT v FROM p) AS v FROM o", structural);
            q.Table("o").Push([([1], 1)]);
            q.Table("p").Push(rows.Select(r => ((object?[])[r.Item1, r.Item2], r.Item3)).ToArray());
            q.Step();
        }

        Run([(1, 10, 2), (3, 30, -1)]); // the accepted divergence by default (row A), as Feldera
        Assert.Throws<InputContractException>(() => WithSignedInputs(() => { Run([(1, 10, 2), (3, 30, -1)]); return 0; }));

        // One row of weight 1 beside a negative row is a single row.
        WithSignedInputs(() => { Run([(1, 10, 1), (3, 30, -1)]); return 0; });
    }

    [Fact]
    public void SignedInputs_OverridesARangeRankOverride()
    {
        RangeRankMode.Enabled = true;
        try
        {
            Assert.False(WithSignedInputs(() => RangeRankMode.Enabled));
            Assert.True(RangeRankMode.Enabled);
        }
        finally
        {
            RangeRankMode.Enabled = true;
        }
    }

    [Fact]
    public void SignedInputs_OuterJoin_IsNotPruned()
    {
        const string l = "CREATE TABLE l (k INT NOT NULL, a INT NOT NULL, b INT NOT NULL)";
        const string r = "CREATE TABLE r (k INT NOT NULL, c INT NOT NULL, d INT NOT NULL)";
        int Rows()
        {
            var q = PlanToCircuit.Compile(Plan("SELECT l.a, l.b FROM l LEFT JOIN r ON l.k = r.k", l, r));
            q.Table("l").Push([([0, 5, 6], 1)]);
            q.Table("r").Push([([0, 1, 0], 1), ([0, 2, 1], -1)]);
            q.Step();
            return q.Current.Count;
        }

        Assert.Equal(1, Rows());
        Assert.Equal(0, WithSignedInputs(Rows));
    }

    /// <summary>
    /// Under signed inputs, an inner join is pruned only when nothing evaluated on its rows may raise:
    /// rows that differ in a pruned column cancel once narrowed, and an error on them would vanish
    /// (RandomProgramFindingsTests.SignedInputs_JoinPruning_KeepsTheWrittenPlansErrors). Comparisons
    /// and plain columns cannot raise, so those joins stay pruned.
    /// </summary>
    [Theory]
    [InlineData("SELECT l.a, r.c FROM l JOIN r ON l.k = r.k", 2, 2)]
    [InlineData("SELECT l.a, r.c FROM l JOIN r ON l.k = r.k AND l.a < r.c", 2, 2)]
    [InlineData("SELECT l.a, r.c FROM l JOIN r ON l.k = r.k AND l.a + r.c > 3", 2, 3)]
    [InlineData("SELECT l.a + r.c AS s FROM l JOIN r ON l.k = r.k", 2, 3)]
    [InlineData("SELECT l.a, SUM(r.c * 2) FROM l JOIN r ON l.k = r.k GROUP BY l.a", 2, 3)]
    public void SignedInputs_InnerJoin_IsPrunedUnlessAnExpressionMayRaise(string sql, int wellFormedWidth, int signedWidth)
    {
        const string l = "CREATE TABLE l (k INT NOT NULL, a INT NOT NULL, b INT NOT NULL)";
        const string r = "CREATE TABLE r (k INT NOT NULL, c INT NOT NULL, d INT NOT NULL)";
        int LeftWidth() => FindJoin(Plan(sql, l, r)).Left.Schema.Count;

        Assert.Equal(wellFormedWidth, LeftWidth());
        Assert.Equal(signedWidth, WithSignedInputs(LeftWidth));
    }

    private static JoinPlan FindJoin(LogicalPlan plan) => plan switch
    {
        JoinPlan j => j,
        ProjectPlan p => FindJoin(p.Input),
        AggregatePlan a => FindJoin(a.Input),
        FilterPlan f => FindJoin(f.Input),
        _ => throw new InvalidOperationException($"no join under {plan.GetType().Name}"),
    };

    [Fact]
    public void SignedInputs_KeepsGlobalRankOnOneWorker()
    {
        Assert.True(RangeRankMode.Enabled);
        Assert.False(WithSignedInputs(() => RangeRankMode.Enabled));
        Assert.False(WithSignedInputs(() => LinearAggregateMode.Enabled));
    }
}
