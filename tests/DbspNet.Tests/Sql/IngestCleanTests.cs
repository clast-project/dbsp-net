// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using Apache.Arrow;
using Apache.Arrow.Arrays;
using Apache.Arrow.Types;
using Clast.DatabaseDecimal.Values;
using DbspNet.Arrow;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Optimizer;
using DbspNet.Sql.Parser;
using DbspNet.Sql.Plan;
using DbspNet.Sql.TypeSystem;
using Xunit;

namespace DbspNet.Tests.Sql;

/// <summary>
/// Ingest clean (docs/design-data-errors.md, PR 2). Every ingest error is an
/// <see cref="InputContractException"/> with an <see cref="IngestErrorCode"/> and its kind (a batch
/// error: the batch's shape; a row error: one value), raised before anything reaches the circuit, on
/// every ingest path: the serial and sharded Arrow pushes (the sharded one at the size where it decodes
/// in parallel) and the <c>object?[]</c> push of every compile.
/// </summary>
public class IngestCleanTests
{
    // The contract under DBSPNET_INGEST_ERRORS=reject, where a row error fails its whole batch
    // (docs/design-data-errors.md); quarantine, the default, is IngestQuarantineTests'.
    public IngestCleanTests() => DbspNet.Sql.Compiler.IngestErrorPolicyMode.Current = DbspNet.Sql.Compiler.IngestErrorPolicy.Reject;

    private static LogicalPlan Plan(string sql, params string[] ddl)
    {
        var resolver = new Resolver(new Catalog());
        foreach (var d in ddl)
        {
            resolver.Resolve(Parser.ParseStatement(d));
        }

        return PlanOptimizer.Optimize(((SelectPlan)resolver.Resolve(Parser.ParseStatement(sql))).Query);
    }

    private static InputContractException Rejected(IngestErrorCode code, Action push)
    {
        var e = Assert.Throws<InputContractException>(push);
        Assert.Equal(code, e.Code);
        Assert.Equal(IngestErrors.KindOf(code), e.Kind);
        return e;
    }

    // ---- Arrow: every push path (serial, sharded small, sharded parallel decode) ----

    /// <summary>Above <see cref="DbspNet.Core.Circuit.ShardedInputHandle{TKey, TWeight}.ParallelSplitThreshold"/>:
    /// the sharded path decodes the batch on several threads.</summary>
    private const int Large = 20_000;

    /// <summary>
    /// Pushes a one-column batch to table <c>t (c {type})</c> through each Arrow path and asserts the
    /// rejection; then the table is still empty and takes a good push.
    /// </summary>
    private static void EveryArrowPath(string type, Func<int, IArrowArray> column, IngestErrorCode code, bool rowError)
    {
        var ddl = $"CREATE TABLE t (c {type})";
        var sql = "SELECT COUNT(*) AS n FROM t";

        foreach (var rows in new[] { 3, Large })
        {
            var batch = new RecordBatch.Builder().Append("c", true, column(rows)).Build();
            var weights = Enumerable.Repeat(1L, rows).ToArray();

            var q = PlanToCircuit.Compile(Plan(sql, ddl));
            var e = Rejected(code, () => q.Table("t").PushArrow(batch, weights));
            Assert.Equal("t", e.Table);
            Assert.Equal("c", e.Column);
            Assert.Equal(Expected(rowError, rows), e.Row);
            e = Rejected(code, () => q.Table("t").DecodeArrowDeltas(batch, weights));
            Assert.Equal(Expected(rowError, rows), e.Row);
            q.Step();
            Assert.Equal(1L, q.WeightOf(0L).Value);

            Assert.True(SqlProgram.TryCompileParallel([ddl, $"CREATE VIEW v AS {sql}"], new HashSet<string> { "v" }, 3, out var p));
            using (p)
            {
                e = Rejected(code, () => p!.Table("t").PushArrow(batch, weights));
                Assert.Equal("c", e.Column);
                Assert.Equal(Expected(rowError, rows), e.Row);
                p!.Step();
                Assert.Equal(1, p.Outputs["v"].CurrentView.Count);
            }
        }

        // A row error names its row; it is placed last in the batch, so a large batch finds it in its last block.
        static long? Expected(bool rowError, int rows) => rowError ? rows - 1 : null;
    }

    private static Int64Array Int64s(int n) => new Int64Array.Builder().AppendRange(Enumerable.Range(0, n).Select(i => (long)i)).Build();

    [Fact]
    public void ArrowIntegerOfTheWrongWidth_IsABatchError()
    {
        // An Int64 column for an INT: a bare NotSupportedException before, an AggregateException on
        // the sharded path at 16,384 rows or more.
        EveryArrowPath("INT", Int64s, IngestErrorCode.ArrowType, rowError: false);
        EveryArrowPath("BIGINT", n => new Int32Array.Builder().AppendRange(Enumerable.Range(0, n)).Build(), IngestErrorCode.ArrowType, rowError: false);
    }

    [Fact]
    public void ArrowDecimalOfTheWrongType_IsABatchError()
    {
        EveryArrowPath("DECIMAL(10, 2)", n => new Int32Array.Builder().AppendRange(Enumerable.Range(0, n)).Build(), IngestErrorCode.ArrowType, rowError: false);
        EveryArrowPath(
            "DECIMAL(10, 2)",
            n => new Decimal256Array.Builder(new Decimal256Type(10, 2)).AppendRange(Enumerable.Repeat(1.5m, n)).Build(),
            IngestErrorCode.ArrowType, rowError: false);
    }

    [Fact]
    public void ArrowDecimalOfAnotherScale_IsABatchError() =>
        EveryArrowPath(
            "DECIMAL(10, 2)",
            n => new Decimal128Array.Builder(new Decimal128Type(10, 3)).AppendRange(Enumerable.Repeat(1.5m, n)).Build(),
            IngestErrorCode.DecimalScale, rowError: false);

    private static FixedSizeBinaryArray FixedBinary(int width, int n) => FixedBinary(width, new byte[width * n]);

    // FixedSizeBinaryArray has no builder: it is made from its ArrayData.
    private static FixedSizeBinaryArray FixedBinary(int width, byte[] bytes) =>
        new(new ArrayData(new FixedSizeBinaryType(width), bytes.Length / width, 0, 0, [ArrowBuffer.Empty, new ArrowBuffer(bytes)]));

    [Fact]
    public void ArrowFixedSizeBinaryOtherThanInt96_IsABatchError()
    {
        // FixedSizeBinary(16) was decoded as INT96 until its width was checked (NotSupportedException),
        // and a Decimal128 column is a FixedSizeBinaryArray too.
        EveryArrowPath("TIMESTAMP", n => FixedBinary(16, n), IngestErrorCode.ArrowType, rowError: false);
        EveryArrowPath(
            "TIMESTAMP",
            n => new Decimal128Array.Builder(new Decimal128Type(10, 2)).AppendRange(Enumerable.Repeat(1.5m, n)).Build(),
            IngestErrorCode.ArrowType, rowError: false);
    }

    [Fact]
    public void ABatchError_IsReported_BeforeARowErrorInAnEarlierColumn()
    {
        var q = PlanToCircuit.Compile(Plan("SELECT s FROM t", "CREATE TABLE t (s VARCHAR, k INT)"));
        var batch = new RecordBatch.Builder()
            .Append("s", true, new StringArray.Builder().Append([0xC3]).Build())
            .Append("k", true, new Int64Array.Builder().Append(1).Build())
            .Build();
        var e = Rejected(IngestErrorCode.ArrowType, () => q.Table("t").PushArrow(batch));
        Assert.Equal("k", e.Column);
        Assert.Contains("int64", e.Message);
        Assert.Contains("INTEGER", e.Message);
    }

    // The last row of n holds `bad`; the rest are fine.
    private static Date32Array Dates(int n, int bad)
    {
        var b = new ArrowBuffer.Builder<int>();
        for (var i = 0; i < n - 1; i++)
        {
            b.Append(i);
        }

        return new Date32Array(b.Append(bad).Build(), ArrowBuffer.Empty, n, 0, 0);
    }

    private static TimestampArray Stamps(int n, long bad, TimeUnit unit = TimeUnit.Microsecond)
    {
        var b = new ArrowBuffer.Builder<long>();
        for (var i = 0; i < n - 1; i++)
        {
            b.Append(i);
        }

        return new TimestampArray(new TimestampType(unit, (string?)null), b.Append(bad).Build(), ArrowBuffer.Empty, n, 0, 0);
    }

    private static Time64Array Times(int n, long bad, TimeUnit unit = TimeUnit.Microsecond)
    {
        var b = new ArrowBuffer.Builder<long>();
        for (var i = 0; i < n - 1; i++)
        {
            b.Append(i);
        }

        return new Time64Array(new Time64Type(unit), b.Append(bad).Build(), ArrowBuffer.Empty, n, 0, 0);
    }

    [Theory]
    [InlineData(TemporalRange.MinDays - 1)]
    [InlineData(TemporalRange.MaxDays + 1)]
    [InlineData(int.MinValue)]
    public void ArrowDateOutOfRange_IsARowError(int days) =>
        EveryArrowPath("DATE", n => Dates(n, days), IngestErrorCode.DateOutOfRange, rowError: true);

    [Theory]
    [InlineData(TemporalRange.MinMicros - 1, TimeUnit.Microsecond)]
    [InlineData(TemporalRange.MaxMicros + 1, TimeUnit.Microsecond)]
    [InlineData(long.MaxValue, TimeUnit.Microsecond)]
    [InlineData((TemporalRange.MaxMicros / 1000) + 1, TimeUnit.Millisecond)]
    [InlineData(long.MaxValue / 10, TimeUnit.Second)] // overflows µs: was its own InvalidDataException
    [InlineData(long.MinValue / 10, TimeUnit.Second)]
    public void ArrowTimestampOutOfRange_IsARowError(long value, TimeUnit unit) =>
        EveryArrowPath("TIMESTAMP", n => Stamps(n, value, unit), IngestErrorCode.TimestampOutOfRange, rowError: true);

    [Theory]
    [InlineData(-1L, TimeUnit.Microsecond)]
    [InlineData(86_400_000_000L, TimeUnit.Microsecond)]
    [InlineData(86_400_000_000_000L, TimeUnit.Nanosecond)]
    [InlineData(-1L, TimeUnit.Nanosecond)]
    public void ArrowTimeOutsideADay_IsARowError(long value, TimeUnit unit) =>
        EveryArrowPath("TIME", n => Times(n, value, unit), IngestErrorCode.TimeOutOfRange, rowError: true);

    [Fact]
    public void ArrowTemporalBounds_AreAccepted()
    {
        var q = PlanToCircuit.Compile(Plan("SELECT d, ts, t0 FROM t", "CREATE TABLE t (d DATE, ts TIMESTAMP, t0 TIME)"));
        var batch = new RecordBatch.Builder()
            .Append("d", true, new Date32Array(new ArrowBuffer.Builder<int>().Append(TemporalRange.MinDays).Append(TemporalRange.MaxDays).Build(), ArrowBuffer.Empty, 2, 0, 0))
            .Append("ts", true, new TimestampArray(new TimestampType(TimeUnit.Microsecond, (string?)null), new ArrowBuffer.Builder<long>().Append(TemporalRange.MinMicros).Append(TemporalRange.MaxMicros).Build(), ArrowBuffer.Empty, 2, 0, 0))
            .Append("t0", true, new Time64Array(new Time64Type(TimeUnit.Microsecond), new ArrowBuffer.Builder<long>().Append(0).Append(86_399_999_999L).Build(), ArrowBuffer.Empty, 2, 0, 0))
            .Build();
        q.Table("t").PushArrow(batch);
        q.Step();
        Assert.Equal(1L, q.WeightOf(new Date32(TemporalRange.MaxDays), new Timestamp(TemporalRange.MaxMicros), new Time64(86_399_999_999L)).Value);
    }

    [Fact]
    public void ArrowNullSlot_IsNotRangeChecked()
    {
        // Arrow lets a null slot hold any value: it is not the column's data.
        var q = PlanToCircuit.Compile(Plan("SELECT d FROM t", "CREATE TABLE t (d DATE)"));
        var validity = new ArrowBuffer.BitmapBuilder().Append(false).Append(true).Build();
        var dates = new Date32Array(new ArrowBuffer.Builder<int>().Append(int.MaxValue).Append(0).Build(), validity, 2, 1, 0);
        q.Table("t").PushArrow(new RecordBatch.Builder().Append("d", true, dates).Build());
        q.Step();
        Assert.Equal(1L, q.WeightOf([null]).Value);
    }

    [Fact]
    public void Int96_OfAGarbageJulianDay_IsARowError_NotAWrappedInstant()
    {
        // (2,140,413,308 − epoch) days × µs a day overflows a long, and unchecked it wraps to
        // 253,402,270,904,483,840 µs: an instant in 9999, inside the range check (int.MaxValue would
        // wrap outside it, so the range check would hide a missing overflow check).
        EveryArrowPath("TIMESTAMP", n =>
        {
            var bytes = new byte[12 * n];
            for (var i = 0; i < n; i++)
            {
                BitConverter.TryWriteBytes(bytes.AsSpan((12 * i) + 8), i == n - 1 ? 2_140_413_308 : 2440588);
            }

            return FixedBinary(12, bytes);
        }, IngestErrorCode.TimestampOutOfRange, rowError: true);
    }

    [Fact]
    public void ArrowInvalidUtf8_IsARowError_NamingItsRow()
    {
        EveryArrowPath("VARCHAR", n =>
        {
            var b = new StringArray.Builder();
            for (var i = 0; i < n - 1; i++)
            {
                b.Append("ok");
            }

            return b.Append([0x80]).Build();
        }, IngestErrorCode.InvalidUtf8, rowError: true);
    }

    [Fact]
    public void ArrowDecimalPastItsPrecision_IsARowError() =>
        EveryArrowPath(
            "DECIMAL(4, 2)",
            n => new Decimal128Array.Builder(new Decimal128Type(10, 2)).AppendRange(Enumerable.Repeat(1.5m, n - 1)).Append(100m).Build(),
            IngestErrorCode.DecimalPrecision, rowError: true);

    // ---- The column count: a batch error, not an ArgumentException (which poisons a runner) ----

    [Fact]
    public void ArrowBatch_OfTheWrongColumnCount_IsABatchError_OnEveryArrowPath()
    {
        const string ddl = "CREATE TABLE t (k INT)";
        var batch = new RecordBatch.Builder()
            .Append("k", false, new Int32Array.Builder().Append(1).Build())
            .Append("extra", false, new Int32Array.Builder().Append(2).Build())
            .Build();
        var q = PlanToCircuit.Compile(Plan("SELECT k FROM t", ddl));
        Check(Rejected(IngestErrorCode.ColumnCount, () => q.Table("t").PushArrow(batch)));
        Check(Rejected(IngestErrorCode.ColumnCount, () => q.Table("t").DecodeArrowDeltas(batch, [1L])));
        using var stream = new MemoryStream();
        using (var writer = new Apache.Arrow.Ipc.ArrowStreamWriter(stream, batch.Schema, leaveOpen: true))
        {
            writer.WriteRecordBatch(batch);
            writer.WriteEnd();
        }

        stream.Position = 0;
        Check(Rejected(IngestErrorCode.ColumnCount, () => q.Table("t").ReadArrowStream(stream)));

        Assert.True(SqlProgram.TryCompileParallel([ddl, "CREATE VIEW v AS SELECT k FROM t"], new HashSet<string> { "v" }, 3, out var pp));
        using (pp)
        {
            Check(Rejected(IngestErrorCode.ColumnCount, () => pp!.Table("t").PushArrow(batch, [1L])));
        }

        static void Check(InputContractException e)
        {
            Assert.Equal(IngestErrorKind.Batch, e.Kind);
            Assert.Equal("t", e.Table);
        }
    }

    // ---- Batch errors before the weights' row errors ----

    [Fact]
    public void IpcBatch_WithAWrongColumnTypeAndANullWeight_ReportsTheBatchError()
    {
        var q = PlanToCircuit.Compile(Plan("SELECT k FROM t", "CREATE TABLE t (k INT)"));
        var batch = new RecordBatch.Builder()
            .Append("k", false, new Int64Array.Builder().Append(1).Append(2).Build())
            .Append("__weight", true, new Int64Array.Builder().Append(1).AppendNull().Build())
            .Build();
        using var stream = new MemoryStream();
        using (var writer = new Apache.Arrow.Ipc.ArrowStreamWriter(stream, batch.Schema, leaveOpen: true))
        {
            writer.WriteRecordBatch(batch);
            writer.WriteEnd();
        }

        stream.Position = 0;
        var e = Rejected(IngestErrorCode.ArrowType, () => q.Table("t").ReadArrowStream(stream));
        Assert.Equal(IngestErrorKind.Batch, e.Kind);
        Assert.Equal("k", e.Column);
    }

    [Theory]
    [InlineData("missing")]
    [InlineData("wrong type")]
    public void CdfBatch_WithAColumnErrorAndABadChangeType_ReportsTheBatchError(string columnError)
    {
        var schema = new DbspNet.Sql.Plan.Schema([new SchemaColumn("k", new SqlBigintType(false))]);
        var arrow = ArrowSchemaBridge.ToArrow(schema);
        var builder = new RecordBatch.Builder();
        if (columnError == "wrong type")
        {
            builder.Append("k", false, new Int32Array.Builder().Append(1).Build());
        }
        else
        {
            builder.Append("other", false, new Int64Array.Builder().Append(1).Build());
        }

        var batch = builder.Append("_change_type", true, new StringArray.Builder().AppendNull().Build()).Build();
        var e = Rejected(
            columnError == "wrong type" ? IngestErrorCode.ArrowType : IngestErrorCode.MissingColumn,
            () => DbspNet.Connectors.EngineeredWood.ArrowProjection.Project(batch, schema, arrow, "src"));
        Assert.Equal(IngestErrorKind.Batch, e.Kind);
        Assert.Equal("k", e.Column);
    }

    // ---- ReadArrowStream: one push, checked whole ----

    [Fact]
    public void ReadArrowStream_RejectsTheWholeStream_NamingTheRowsStreamPosition()
    {
        var q = PlanToCircuit.Compile(Plan("SELECT k FROM t", "CREATE TABLE t (k INT NOT NULL)"));
        var good = new RecordBatch.Builder().Append("k", false, new Int32Array.Builder().Append(1).Append(2).Build()).Build();
        var bad = new RecordBatch.Builder().Append("k", true, new Int32Array.Builder().Append(3).AppendNull().Build()).Build();
        using var stream = new MemoryStream();
        using (var writer = new Apache.Arrow.Ipc.ArrowStreamWriter(stream, good.Schema, leaveOpen: true))
        {
            writer.WriteRecordBatch(good);
            writer.WriteRecordBatch(bad);
            writer.WriteEnd();
        }

        stream.Position = 0;
        var e = Rejected(IngestErrorCode.NullInNotNull, () => q.Table("t").ReadArrowStream(stream));
        Assert.Equal(3L, e.Row);
        Assert.EndsWith("row 3)", e.Message);
        q.Step();
        Assert.Equal(0, q.Current.Count);

        using var goodOnly = new MemoryStream();
        using (var writer = new Apache.Arrow.Ipc.ArrowStreamWriter(goodOnly, good.Schema, leaveOpen: true))
        {
            writer.WriteRecordBatch(good);
            writer.WriteRecordBatch(good);
            writer.WriteEnd();
        }

        goodOnly.Position = 0;
        Assert.Equal(4, q.Table("t").ReadArrowStream(goodOnly));
        q.Step();
        Assert.Equal(2L, q.WeightOf(1).Value);
    }

    // ---- object?[]: a type test per cell, and the Arrow value checks ----

    public static IEnumerable<object[]> Targets() => InputContractTests.Targets();

    // Every type the typed compile takes (not REAL: ObjectPush_OnInsertAndDelete_IsChecked).
    private const string Wide =
        "CREATE TABLE w (i INT, b BIGINT, f DOUBLE, z BOOLEAN, s VARCHAR, d DECIMAL(4, 2), dt DATE, ts TIMESTAMP, t0 TIME)";

    private const string WideSql = "SELECT i, b, f, z, s, d, dt, ts, t0 FROM w";

    private static readonly string[] WideColumns = ["i", "b", "f", "z", "s", "d", "dt", "ts", "t0"];

    private static object?[] Good() =>
    [
        1, 2L, 4.0, true, Utf8String.Of("é"), new Decimal128(1234), new Date32(1), new Timestamp(2), new Time64(3),
    ];

    /// <summary>Column <paramref name="column"/> of a good row replaced by <paramref name="cell"/>.</summary>
    private static object?[] With(int column, object? cell)
    {
        var row = Good();
        row[column] = cell;
        return row;
    }

    public static IEnumerable<object[]> BadCells()
    {
        // (column, cell, code): the wrong CLR type (crashed in the step before), then each value check.
        (int, object, IngestErrorCode)[] cases =
        [
            (0, 1L, IngestErrorCode.WrongType),                      // long in INT
            (1, 1, IngestErrorCode.WrongType),                       // int in BIGINT
            (2, 1f, IngestErrorCode.WrongType),                      // float in DOUBLE
            (3, 1, IngestErrorCode.WrongType),                       // int in BOOLEAN
            (4, 'x', IngestErrorCode.WrongType),                     // char in VARCHAR
            (5, 12.34m, IngestErrorCode.WrongType),                  // CLR decimal in DECIMAL
            (6, "2020-01-01", IngestErrorCode.WrongType),            // string in DATE
            (7, DateTime.UnixEpoch, IngestErrorCode.WrongType),      // DateTime in TIMESTAMP
            (8, TimeSpan.Zero, IngestErrorCode.WrongType),           // TimeSpan in TIME
            (4, Utf8String.FromBytes(new byte[] { 0xC3 }), IngestErrorCode.InvalidUtf8),
            (4, "a\uD800b", IngestErrorCode.InvalidUtf8),            // a lone surrogate, which UTF-8 encoding replaced
            (5, new Decimal128(10_000), IngestErrorCode.DecimalPrecision),
            (5, new Decimal128(-10_000), IngestErrorCode.DecimalPrecision),
            (5, "100.00", IngestErrorCode.DecimalPrecision),
            (5, "1x", IngestErrorCode.MalformedDecimal),
            (6, new Date32(TemporalRange.MaxDays + 1), IngestErrorCode.DateOutOfRange),
            (6, new Date32(TemporalRange.MinDays - 1), IngestErrorCode.DateOutOfRange),
            (7, new Timestamp(TemporalRange.MaxMicros + 1), IngestErrorCode.TimestampOutOfRange),
            (7, new Timestamp(long.MinValue), IngestErrorCode.TimestampOutOfRange),
            (8, new Time64(-1), IngestErrorCode.TimeOutOfRange),
            (8, new Time64(86_400_000_000L), IngestErrorCode.TimeOutOfRange),
        ];
        foreach (var target in InputContractTests.Targets())
        {
            foreach (var (column, cell, code) in cases)
            {
                yield return [target[0], column, cell, code];
            }
        }
    }

    [Theory]
    [MemberData(nameof(BadCells))]
    public void ObjectPush_BadCell_IsARowError_AndChangesNothing(
        InputContractTests.Target target, int column, object cell, IngestErrorCode code)
    {
        var (push, _, step, owner) = target.Open(Wide, WideSql);
        using var session = owner;
        var e = Rejected(code, () => push("w", [(Good(), 1), (With(column, cell), 1)]));
        Assert.Equal("w", e.Table);
        Assert.Equal(WideColumns[column], e.Column);
        Assert.Equal(1L, e.Row);

        // Nothing reached the circuit, and the engine carries on.
        push("w", [(Good(), 1)]);
        step();
    }

    [Theory]
    [MemberData(nameof(Targets))]
    public void ObjectPush_GoodCells_AndTheirStringForms_AreAccepted(InputContractTests.Target target)
    {
        var (push, _, step, owner) = target.Open(Wide, WideSql);
        using var session = owner;
        push("w", [(Good(), 1), (With(4, "é"), 1), (With(5, "12.34"), 1), (With(5, "1.234"), 1), (new object?[9], 1)]);
        step();
    }

    [Fact]
    public void ObjectPush_InvalidUtf8_IsAccepted_WhenValidationIsOff()
    {
        var q = PlanToCircuit.Compile(Plan("SELECT s FROM t", "CREATE TABLE t (s VARCHAR)"));
        IngestValidation.Utf8 = false;
        try
        {
            q.Table("t").Push([([Utf8String.FromBytes(new byte[] { 0xC3 })], 1)]);
            q.Step();
            Assert.Equal(1, q.Current.Count);
        }
        finally
        {
            IngestValidation.ResetUtf8();
        }
    }

    [Fact]
    public void ObjectPush_OnInsertAndDelete_IsChecked()
    {
        var q = PlanToCircuit.Compile(Plan("SELECT k FROM t", "CREATE TABLE t (k INT)"));
        Rejected(IngestErrorCode.WrongType, () => q.Table("t").Insert(1L));
        Rejected(IngestErrorCode.WrongType, () => q.Table("t").Delete("1"));
        Assert.True(TypedPlanCompiler.TryCompile(Plan("SELECT k FROM t", "CREATE TABLE t (k INT)"), out var typed));
        Rejected(IngestErrorCode.WrongType, () => typed!.Table("t").Insert(1L));
        Rejected(IngestErrorCode.WrongType, () => typed!.Table("t").Delete("1"));

        // REAL, which the typed compile does not take.
        var r = PlanToCircuit.Compile(Plan("SELECT x FROM t", "CREATE TABLE t (x REAL)"));
        Rejected(IngestErrorCode.WrongType, () => r.Table("t").Insert(1.0));
        r.Table("t").Insert(1f);
    }

    [Fact]
    public void EveryCode_HasAKindAndAName()
    {
        foreach (var code in Enum.GetValues<IngestErrorCode>())
        {
            Assert.Matches("^[a-z0-9_]+$", IngestErrors.Name(code));
        }

        Assert.Equal(IngestErrorKind.Batch, IngestErrors.KindOf(IngestErrorCode.ArrowType));
        Assert.Equal(IngestErrorKind.Batch, IngestErrors.KindOf(IngestErrorCode.DecimalScale));
        Assert.Equal(IngestErrorKind.Batch, IngestErrors.KindOf(IngestErrorCode.MissingColumn));
        Assert.Equal(IngestErrorKind.Batch, IngestErrors.KindOf(IngestErrorCode.ColumnCount));
        Assert.Equal(IngestErrorKind.Batch, IngestErrors.KindOf(IngestErrorCode.WeightColumnType));
        Assert.Equal(IngestErrorKind.Row, IngestErrors.KindOf(IngestErrorCode.InvalidUtf8));
        Assert.Equal(IngestErrorKind.Row, IngestErrors.KindOf(IngestErrorCode.WrongType));
    }
}
