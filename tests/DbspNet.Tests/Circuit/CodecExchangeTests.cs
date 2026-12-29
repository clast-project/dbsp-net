// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
// How a circuit with a transport gets its codecs (docs/design-distributed.md, D3). Required:
//   1. an exchange whose rows have no format fails the build, which names each such exchange and why; the reasons are counted
//      here, so a new one is noticed;
//   2. a circuit without a transport has no format on any stream;
//   3. the test backend keeps the exchange contract, and an encode or a decode that throws fails the tick like any operator;
//   4. DBSPNET_EXCHANGE_CODEC_STATS reaches an ordinary compile.
using System.Reflection;
using DbspNet.Core.Algebra;
using DbspNet.Core.Circuit;
using DbspNet.Core.Collections;
using DbspNet.Core.Operators.Linear;
using DbspNet.Persistence.Blocks;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Parser;
using DbspNet.Sql.Plan;
using DbspNet.Sql.TypeSystem;
using Xunit;
using Bucket = System.Collections.Generic.IReadOnlyList<System.Collections.Generic.KeyValuePair<DbspNet.Core.Collections.StructuralRow, DbspNet.Core.Algebra.Z64>>;

namespace DbspNet.Tests.Circuit;

public class CodecExchangeTests
{
    private static readonly string[] Tables =
    [
        "CREATE TABLE t (k INT, v INT, a TIMESTAMP, b TIMESTAMP)",
        "CREATE TABLE u (k INT, w INT)",
    ];

    private static ExecutionShape Shape(int workers = 2, CodecStats? stats = null) =>
        ExecutionShape.SingleProcess(workers).WithExchanges(() => new CodecExchanges(stats ??= new CodecStats()));

    private static ParallelCompiledProgram Compile(ExecutionShape shape, params string[] queries)
    {
        Assert.True(SqlProgram.TryCompileParallel(
            [.. Tables, .. queries.Select((q, i) => $"CREATE VIEW q{i} AS {q}")],
            new HashSet<string>(queries.Select((_, i) => "q" + i)), shape, out var program));
        return program!;
    }

    private static ExchangeFormatException Refused(Action build) => Assert.Throws<ExchangeFormatException>(build);

    // ---- refusals ----

    [Fact]
    public void AnIntervalOrAnUntypedNull_IsRefusedByNameAndColumn()
    {
        var e = Refused(() => Compile(
            Shape(),
            "SELECT DISTINCT k, b - a AS d FROM t",                          // exchange-step
            "SELECT k, COUNT(*) AS n FROM t GROUP BY k",                     // fine
            "SELECT x.k, x.nothing, u.w FROM (SELECT k, NULL AS nothing FROM t) x JOIN u ON x.k = u.k", // exchange-index-step, left
            "SELECT d, COUNT(*) AS n FROM (SELECT b - a AS d FROM t) x GROUP BY d", // exchange-index-step
            "SELECT k, d, RANK() OVER (ORDER BY k) AS r FROM (SELECT k, b - a AS d FROM t) x")); // range rank's samples and route
        Assert.Equal(
            [
                ("exchange-step", "q0", ExchangeRefusal.Rows), ("exchange-index-step", "q2", ExchangeRefusal.Rows),
                ("exchange-index-step", "q3", ExchangeRefusal.Rows),
                ("range-rank-samples", "q4", ExchangeRefusal.Rows), ("range-rank-route", "q4", ExchangeRefusal.Rows),
            ],
            e.Problems.Select(p => (p.Label, p.View!, p.Reason)));
        Assert.All(e.Problems, p => Assert.Contains(p.ToString(), e.Message, StringComparison.Ordinal));
        Assert.Contains("(exchange-step), view q0: column 1 \"d\" is INTERVAL DAY TO SECOND, which has no block encoding", e.Message, StringComparison.Ordinal);
        Assert.Contains("(exchange-index-step), view q2: column 1 \"nothing\" is an untyped NULL, which has no block encoding", e.Message, StringComparison.Ordinal);
        Assert.Contains("(range-rank-route), view q4: column 1 \"d\" is INTERVAL", e.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void ATypedPlan_IsRefused_NotCompiledAnotherWay()
    {
        var catalog = new Catalog();
        var resolver = new Resolver(catalog);
        foreach (var ddl in Tables)
        {
            resolver.Resolve(Parser.ParseStatement(ddl));
        }

        var plan = ((SelectPlan)resolver.Resolve(Parser.ParseStatement("SELECT k, SUM(w) AS s FROM u GROUP BY k"))).Query;
        var e = Refused(() => TypedPlanCompiler.TryCompileParallel(plan, Shape(), out _));
        Assert.NotEmpty(e.Problems);
        Assert.All(e.Problems, p => Assert.Equal((ExchangeRefusal.RowType, null), (p.Reason, p.View)));
        Assert.Contains("not structural rows", e.Message, StringComparison.Ordinal);

        // One worker has no exchange, and so nothing to refuse.
        Assert.True(TypedPlanCompiler.TryCompileParallel(plan, Shape(1), out var one));
        one!.Dispose();
    }

    [Fact]
    public void AHandBuiltCircuit_IsRefused_UnlessItsRowsHaveAFormat()
    {
        static void Build(ExchangeRows? rows) => ParallelCircuit.Build(Shape(), b =>
        {
            var (_, s) = b.ZSetInput<StructuralRow, Z64>("in");
            s.RowFormat = rows;
            b.Output(b.Exchange(s, static r => r.GetHashCode()), "out");
        }).Dispose();

        Assert.Equal(ExchangeRefusal.NoFormat, Assert.Single(Refused(() => Build(null)).Problems).Reason);
        Assert.Contains("why not", Refused(() => Build(new ExchangeRows(null, "why not"))).Message, StringComparison.Ordinal);
        Build(ExchangeRowFormat.Of(new Schema([new SchemaColumn("k", new SqlIntegerType(false))])));

        var ints = Refused(() => ParallelCircuit.Build(Shape(), b =>
            b.Output(b.Exchange(b.ZSetInput<int, Z64>("in").Stream, static r => r), "out")));
        Assert.Equal(ExchangeRefusal.RowType, Assert.Single(ints.Problems).Reason);

        var silent = Refused(() => ParallelCircuit.Build(Shape(), b => b.OpenExchange<long>("mine", payload: null)));
        Assert.Equal(("mine", ExchangeRefusal.NoFormat), (silent.Problems[0].Label, silent.Problems[0].Reason));
    }

    [Fact]
    public void AFailedBuild_DisposesItsExchanges()
    {
        IExchange? opened = null;
        Refused(() => ParallelCircuit.Build(Shape(), b => opened = b.OpenExchange<List<StructuralRow>>("mine", payload: null)!.Exchange));
        var port = ((IExchangeBackend<List<StructuralRow>>)opened!).OpenPort(new WorkerIdentity(0, 0), new CodecSource<List<StructuralRow>>("0", "mine", null, null), default);
        port.Complete();
        Assert.Throws<ObjectDisposedException>(port.Await);
    }

    private static Schema Columns(params (string Name, SqlType Type)[] columns) => new([.. columns.Select(c => new SchemaColumn(c.Name, c.Type))]);

    [Fact]
    public void AStreamGivenTwoSchemas_KeepsTheFirst_UnlessTheCellsDiffer()
    {
        ParallelCircuit.Build(Shape(), b =>
        {
            Stream<ZSet<StructuralRow, Z64>> Attached(params Schema[] schemas)
            {
                var (_, s) = b.ZSetInput<StructuralRow, Z64>();
                foreach (var schema in schemas)
                {
                    Assert.Same(s, ExchangeFormats.Attach(b, s, schema));
                }

                return s;
            }

            var (k, renamed, wide) = (Columns(("k", new SqlIntegerType(false))), Columns(("j", new SqlIntegerType(true))),
                Columns(("k", new SqlIntegerType(false)), ("v", new SqlIntegerType(false))));
            var interval = IntervalSchema();
            Assert.Equal(ExchangeRowFormat.Of(k).Format!.Fingerprint, Attached(k, renamed).RowFormat!.Format!.Fingerprint);
            Assert.Equal("its rows were given two layouts", Attached(k, wide).RowFormat!.Refusal);
            Assert.Equal("its rows were given two layouts", Attached(k, Columns(("k", new SqlBigintType(false))), k).RowFormat!.Refusal);

            // A decimal's cell is its mantissa: under another scale it is another value, under another precision the same.
            Schema Decimal(int precision, int scale) => Columns(("k", new SqlIntegerType(false)), ("d", new SqlDecimalType(precision, scale, false)));
            Assert.Equal("its rows were given two layouts", Attached(Decimal(12, 2), Decimal(12, 3)).RowFormat!.Refusal);
            Assert.Equal(
                ExchangeRowFormat.Of(Decimal(12, 2)).Format!.Fingerprint, Attached(Decimal(12, 2), Decimal(14, 2)).RowFormat!.Format!.Fingerprint);
            Assert.Contains("INTERVAL", Attached(k, interval).RowFormat!.Refusal, StringComparison.Ordinal);
            Assert.Contains("INTERVAL", Attached(interval, k).RowFormat!.Refusal, StringComparison.Ordinal);
        }).Dispose();
    }

    private static Schema IntervalSchema()
    {
        var resolver = new Resolver(new Catalog());
        resolver.Resolve(Parser.ParseStatement(Tables[0]));
        return ((SelectPlan)resolver.Resolve(Parser.ParseStatement("SELECT b - a AS d FROM t"))).Query.Schema;
    }

    /// <summary>A row wider than its schema would lose cells in silence.</summary>
    [Theory]
    [InlineData(1)]
    [InlineData(3)]
    public void ARowOfAnotherWidth_IsNotEncoded(int width)
    {
        var format = ExchangeRowFormat.TryCreate(Columns(("a", new SqlIntegerType(true)), ("b", new SqlIntegerType(true))))!;
        using var writer = new FrameWriter();
        var row = new StructuralRow(new object?[width]);
        Assert.Contains($"{width} columns", Assert.Throws<InvalidOperationException>(() =>
            format.Write([row], [1], [row.GetHashCode()], 1, writer)).Message, StringComparison.Ordinal);
    }

    // ---- without a transport ----

    private static int Formats(ParallelCompiledProgram p)
    {
        var n = 0;
        foreach (var op in p.Circuit.Replicas.SelectMany(r => r.Operators))
        {
            for (var type = op.GetType(); type is not null; type = type.BaseType)
            {
                n += type.GetFields(BindingFlags.Instance | BindingFlags.NonPublic | BindingFlags.DeclaredOnly)
                    .Count(f => f.GetValue(op) is IFormattedStream { RowFormat: not null });
            }
        }

        return n;
    }

    [Fact]
    public void ACircuitWithoutATransport_HasNoRowFormats()
    {
        string[] queries = ["SELECT t.k, SUM(u.w) AS s FROM t JOIN u ON t.k = u.k GROUP BY t.k", "SELECT DISTINCT v FROM t"];
        using var plain = Compile(ExecutionShape.SingleProcess(2), queries);
        Assert.Equal(0, Formats(plain));
        Assert.All(plain.Circuit.Exchanges, e => Assert.StartsWith("LocalExchange", e.GetType().Name, StringComparison.Ordinal));

        using var codec = Compile(Shape(), queries); // the count above is not zero for want of looking
        Assert.True(Formats(codec) > 4);
        Assert.All(codec.Circuit.Exchanges, e => Assert.StartsWith("CodecExchange", e.GetType().Name, StringComparison.Ordinal));
    }

    // ---- the backend ----

    private static CodecSource<Bucket> Source(int id = 0)
    {
        var s = new Stream<ZSet<StructuralRow, Z64>> { RowFormat = ExchangeRowFormat.Of(Columns(("k", new SqlIntegerType(true)))) };
        var source = new CodecSource<Bucket>(id + " (test)", "test", null, ExchangePayload.Bucket(s));
        Assert.Throws<InvalidOperationException>(() => source.Codec);
        Assert.Null(source.Resolve());
        return source;
    }

    private static List<KeyValuePair<StructuralRow, Z64>> Rows(params int[] keys) => keys.Select(k => new KeyValuePair<StructuralRow, Z64>(new StructuralRow([k]), new Z64(k - 5))).ToList();

    [Fact]
    public void TheBackend_KeepsTheExchangeContract()
    {
        const int w = 3;
        using var exchange = new CodecExchange<Bucket>(ExecutionShape.SingleProcess(w), "test", new CodecStats(), null);
        var ports = Enumerable.Range(0, w).Select(i => exchange.OpenPort(new WorkerIdentity(i, i), Source(), default)).ToArray();
        Int128[]?[] metadata = [null, [], [Int128.MaxValue, -1]];
        for (var tick = 0; tick < 3; tick++)
        {
            var threads = ports.Select(p => new Thread(() =>
            {
                var me = p.Worker.GlobalId;
                p.Send((me + 1) % w, Rows(me, tick), 2);
                p.Send((me + 1) % w, Rows(me + 10), 1);
                p.Broadcast(Rows(me + 20, 1, 2), 3);
                p.Complete(metadata[me]);
            })).ToArray();
            Array.ForEach(threads, t => t.Start());
            Array.ForEach(threads, t => t.Join());

            var got = new List<(int Source, string Rows)>[w];
            var rows = new long[w];
            var errors = new System.Collections.Concurrent.ConcurrentQueue<Exception>();
            threads = [.. ports.Select(p => new Thread(() =>
            {
                try
                {
                    got[p.Worker.GlobalId] = [];
                    while (p.Receive(out var source, out var batch))
                    {
                        got[p.Worker.GlobalId].Add((source, string.Join(",", batch.Select(kv => $"{kv.Key[0]}x{kv.Value.Value}"))));
                    }

                    rows[p.Worker.GlobalId] = p.ReceivedRows;
                    for (var s = 0; s < w; s++)
                    {
                        Assert.Equal(metadata[s], p.Metadata(s));
                    }
                }
                catch (Exception e)
                {
                    errors.Enqueue(e);
                }
            }))];
            Array.ForEach(threads, t => t.Start());
            Array.ForEach(threads, t => t.Join());
            Assert.Empty(errors);
            for (var me = 0; me < w; me++)
            {
                var from = (me + w - 1) % w;
                Assert.Equal(3 * w + 3, rows[me]);
                Assert.Equal(w + 2, got[me].Count);
                Assert.Equal(
                    [$"{from}x{from - 5},{tick}x{tick - 5}", $"{from + 10}x{from + 5}", $"{from + 20}x{from + 15},1x-4,2x-3"],
                    got[me].Where(g => g.Source == from).Select(g => g.Rows));
            }
        }
    }

    [Fact]
    public void TheBackend_RefusesMisuse()
    {
        using var exchange = new CodecExchange<Bucket>(ExecutionShape.SingleProcess(1), "test", new CodecStats(), null);
        var port = exchange.OpenPort(new WorkerIdentity(0, 0), Source(), default);
        Assert.Throws<InvalidOperationException>(() => port.Receive(out _, out _));
        port.Send(0, Rows(1), 1);
        port.Complete();
        Assert.Throws<InvalidOperationException>(() => port.Send(0, Rows(1), 1));
        Assert.Throws<InvalidOperationException>(() => port.Complete());
        Assert.Throws<InvalidOperationException>(() => port.ReceivedRows);
        Assert.Throws<InvalidOperationException>(() => port.Metadata(0));
        Assert.True(port.Receive(out _, out _));
        Assert.False(port.Receive(out _, out _));
        Assert.Equal(1, port.ReceivedRows);
        port.Send(0, Rows(2), 1);
    }

    /// <summary>The tick fails with that error, no peer is left waiting, and the circuit is poisoned.</summary>
    [Theory]
    [InlineData(false, 0)]
    [InlineData(false, 2)]
    [InlineData(true, 0)]
    [InlineData(true, 2)]
    public void AnEncodeOrDecodeThatThrows_FailsTheTick(bool decoding, int worker)
    {
        var armed = false;
        var exchanges = new CodecExchanges(new CodecStats())
        {
            Before = (label, w, decode) =>
            {
                if (Volatile.Read(ref armed) && decode == decoding && w.GlobalId == worker)
                {
                    throw new ExchangeFrameException(label, "injected");
                }
            },
        };
        using var p = Compile(ExecutionShape.SingleProcess(3).WithExchanges(() => exchanges), "SELECT DISTINCT v FROM t", "SELECT k, COUNT(*) AS n FROM t GROUP BY k");
        void Push()
        {
            for (var i = 0; i < 200; i++)
            {
                p.Table("t").Insert(i, i, null, null);
            }
        }

        Push();
        p.Step();
        Volatile.Write(ref armed, true);
        Push();
        var e = Record.Exception(p.Step);
        var all = e is AggregateException many ? many.Flatten().InnerExceptions : [e!];
        Assert.Contains(all, x => x is ExchangeFrameException && x.Message.Contains("injected", StringComparison.Ordinal));
        Assert.NotNull(p.Circuit.Fault);
        Assert.Throws<DbspPoisonedException>(p.Step);
    }

    /// <summary>Recovery from a bad row rebuilds the program with the same shape: another circuit, with exchanges of its own.</summary>
    [Fact]
    public void ARebuiltProgram_HasATransportOfItsOwn()
    {
        var stats = new CodecStats();
        using var first = Compile(Shape(stats: stats), "SELECT k, COUNT(*) AS n FROM t GROUP BY k");
        using var again = first.Rebuild!();
        foreach (var p in new[] { first, again })
        {
            p.Table("t").Insert(1, 1, null, null);
            p.Step();
            Assert.Equal(1, p.Outputs["q0"].CurrentView.Count);
        }

        Assert.Equal((2L, 2L), (stats.Circuits, stats.BatchCount));
    }

    // ---- the switch ----

    /// <summary>Under <c>DBSPNET_EXCHANGE_CODEC_STATS</c> an ordinary parallel compile encodes its batches; without it, none does.</summary>
    [Fact]
    public void TheSwitch_ReachesAnOrdinaryCompile()
    {
        var on = DbspNet.Core.Configuration.DbspNetSettings.Current.ExchangeCodecStats is not null;
        Assert.True(SqlProgram.TryCompileParallel(
            [.. Tables, "CREATE VIEW q AS SELECT k, COUNT(*) AS n FROM t GROUP BY k"], new HashSet<string> { "q" }, 2, out var program));
        using var p = program!;
        Assert.All(p.Circuit.Exchanges, e => Assert.Equal(on, e.GetType().Name.StartsWith("CodecExchange", StringComparison.Ordinal)));
        Assert.NotEmpty(p.Circuit.Exchanges);
        var before = (CodecStats.Suite.BatchCount, Interlocked.Read(ref CodecStats.Suite.Frames), CodecStats.Suite.Completions);
        for (var i = 0; i < 50; i++)
        {
            p.Table("t").Insert(i, i, null, null);
        }

        p.Step();
        var after = (CodecStats.Suite.BatchCount, Interlocked.Read(ref CodecStats.Suite.Frames), CodecStats.Suite.Completions);
        if (on)
        {
            Assert.True(after.Item1 > before.Item1 && after.Item2 > before.Item2 && after.Item3 > before.Item3);

            // The nightly requires this file, and a test host's exit handler does not always get to write it.
            CodecStats.Suite.Append(DbspNet.Core.Configuration.DbspNetSettings.Current.ExchangeCodecStats!);
        }
        else
        {
            Assert.Equal((0L, 0L, 0L), after);
        }
    }
}
