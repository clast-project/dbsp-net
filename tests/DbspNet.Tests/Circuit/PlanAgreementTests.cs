// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
// The groups of a cluster compare what they compiled before the first tick (docs/design-distributed.md, D13). Required:
//   1. every kind of difference is refused, alone, before any tick, and the message names it and both groups;
//   2. every compile option and every switch a thread or an async context can override is compared, and a new one that is
//      neither compared nor exempt with a reason fails here; so does a new setting, and a new static that the simulation's groups would share;
//   3. so are the processes themselves: their modules, their runtime, and the settings that can change a row.
using System.Globalization;
using System.Reflection;
using System.Reflection.Emit;
using System.Runtime.Loader;
using DbspNet.Core.Algebra;
using DbspNet.Core.Circuit;
using DbspNet.Core.Collections;
using DbspNet.Core.Configuration;
using DbspNet.Core.Operators.Linear;
using DbspNet.Core.Operators.Stateful;
using DbspNet.Core.Operators.Stateful.Spine;
using DbspNet.Persistence.Blocks;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Plan;
using DbspNet.Sql.TypeSystem;
using Xunit;

namespace DbspNet.Tests.Circuit;

public class PlanAgreementTests
{
    private const string Count = "SELECT k, COUNT(*) AS n FROM t GROUP BY k";

    private static GroupExchanges Exchanges(ClusterPlacement placement, int group, InMemoryNetwork network, long incarnation = 1) =>
        new(placement, group, network.Connect(group, incarnation));

    // Two groups, "0|1" unless said otherwise. What Admit says, in every group; and no group runs a tick after it.
    private static string Refused(Func<ExecutionShape, int, ParallelCircuit> build, params ClusterPlacement[] placements)
    {
        var network = new InMemoryNetwork(4);
        var circuits = new List<ParallelCircuit>();
        var lives = new long[2]; // a group that is rebuilt without the others is in a life of its own
        try
        {
            for (var g = 0; g < 2; g++)
            {
                var (group, p) = (g, placements.Length == 0 ? new ClusterPlacement([0], [1]) : placements[g]);
                circuits.Add(build(p.Shape(g, () => Exchanges(p, group, network, ++lives[group])), g));
            }

            var signatures = circuits.Select(c => c.Signature()).ToArray();
            var messages = circuits.Select(c => Assert.Throws<PlanDisagreementException>(() => c.Admit(signatures)).Message).ToArray();
            Assert.Equal(messages[0], messages[1]);
            Assert.All(circuits, c =>
            {
                var e = Assert.Throws<InvalidOperationException>(() => c.RunTick(new TickGo(1, long.MinValue, default)));
                Assert.Contains("have not agreed", e.Message, StringComparison.Ordinal);
                Assert.Equal(0, c.TickCount);
            });
            Assert.Equal(0, network.Messages);
            return messages[0];
        }
        finally
        {
            circuits.ForEach(c => c.Dispose());
        }
    }

    private static string RefusedSql(Func<ExecutionShape, int, ParallelCompiledProgram> compile) => Refused((shape, g) => compile(shape, g).Circuit);

    private static ParallelCompiledProgram Compile(ExecutionShape shape, CompileOptions? options = null, SqlDialect dialect = SqlDialect.Default,
        NullCollation nulls = NullCollation.High, bool coercion = false)
    {
        Assert.True(SqlProgram.TryCompileParallel(
            [.. ClusterTests.Tables, $"CREATE VIEW q AS {Count}"], new HashSet<string> { "q" }, shape, out var p, options: options,
            numericStringCoercion: coercion, nullCollation: nulls, dialect: dialect));
        return p!;
    }

    // ---- one kind at a time ----

    [Fact]
    public void AnotherIncarnation_IsNamed()
    {
        var message = RefusedSql((shape, g) =>
        {
            var p = ClusterTests.Compile(shape, Count);
            if (g == 0)
            {
                return p;
            }

            using (p)
            {
                return p.Rebuild!();
            }
        });
        Assert.EndsWith("cluster incarnation: 1 in group 0, 2 in group 1", message, StringComparison.Ordinal);
    }

    [Fact]
    public void AnotherWorkerCountOrPlacement_IsNamed()
    {
        ParallelCircuit Build(ExecutionShape shape, int g) => ClusterTests.Compile(shape, Count).Circuit;
        Assert.EndsWith(
            "cluster workers: 2 in group 0, 3 in group 1",
            Refused(Build, new ClusterPlacement([0], [1]), new ClusterPlacement([0], [1, 2])), StringComparison.Ordinal);
        Assert.EndsWith(
            "cluster placement: [0] [1,2] in group 0, [0,1] [2] in group 1",
            Refused(Build, new ClusterPlacement([0], [1, 2]), new ClusterPlacement([0, 1], [2])), StringComparison.Ordinal);
    }

    [Fact]
    public void AGroupThatIsMissingOrInAnotherPlace_IsRefused()
    {
        var network = new InMemoryNetwork(2);
        var placement = new ClusterPlacement([0], [1]);
        var circuits = Enumerable.Range(0, 2).Select(g => ClusterTests.Compile(placement.Shape(g, () => Exchanges(placement, g, network)), Count).Circuit).ToArray();
        var all = circuits.Select(c => c.Signature()).ToArray();
        Assert.Contains("no group came", Assert.Throws<PlanDisagreementException>(() => circuits[0].Admit([])).Message, StringComparison.Ordinal);
        Assert.Contains("1 groups came", Assert.Throws<PlanDisagreementException>(() => circuits[0].Admit(all[..1])).Message, StringComparison.Ordinal);
        Assert.Contains("given as group 0's", Assert.Throws<PlanDisagreementException>(() => circuits[0].Admit([all[1], all[0]])).Message, StringComparison.Ordinal);

        // The groups agree with each other, on what this one did not compile.
        var other = all.Select(s => s with { Facts = [.. s.Facts.Select(f => f.Item == "fingerprint" ? f with { Value = "another plan" } : f)] }).ToArray();
        Assert.Contains("is not what it compiled", Assert.Throws<PlanDisagreementException>(() => circuits[0].Admit(other)).Message, StringComparison.Ordinal);
        circuits[0].Admit(all);
        Assert.Throws<InvalidOperationException>(() => circuits[0].Admit(all)); // once
        Array.ForEach(circuits, c => c.Dispose());
    }

    [Fact]
    public void AnotherPartitionFunctionOrPlan_IsNamed()
    {
        Assert.Contains("plan partition function: ", RefusedSql((shape, g) =>
        {
            var p = ClusterTests.Compile(shape, Count);
            p.Circuit.PartitionFingerprint += g;
            return p;
        }), StringComparison.Ordinal);

        // The same operators and exchanges: only the plan's fingerprint shows it.
        Assert.Contains("plan fingerprint: ", RefusedSql((shape, g) =>
            ClusterTests.Compile(shape, $"SELECT k, COUNT(*) AS n FROM t WHERE v > {g} GROUP BY k")), StringComparison.Ordinal);
    }

    [Fact]
    public void AnotherResolveOption_IsNamed()
    {
        Assert.Contains("resolve option dialect: Default in group 0, Feldera in group 1",
            RefusedSql((shape, g) => Compile(shape, dialect: g == 0 ? SqlDialect.Default : SqlDialect.Feldera)), StringComparison.Ordinal);
        Assert.Contains("resolve option nullCollation: High in group 0, Low in group 1",
            RefusedSql((shape, g) => Compile(shape, nulls: g == 0 ? NullCollation.High : NullCollation.Low)), StringComparison.Ordinal);
        Assert.Contains("resolve option numericStringCoercion: False in group 0, True in group 1",
            RefusedSql((shape, g) => Compile(shape, coercion: g == 1)), StringComparison.Ordinal);
    }

    /// <summary>The operators are the same with either value, and the groups would take different exchanges in one tick.</summary>
    [Fact]
    public void AnotherRangeRankThreshold_IsNamed()
    {
        var saved = RangeRankMode.MinRows;
        try
        {
            var message = RefusedSql((shape, g) =>
            {
                RangeRankMode.MinRows = g == 0 ? 20 : 30;
                return ClusterTests.Compile(shape, "SELECT k, RANK() OVER (ORDER BY v, k) AS r FROM t");
            });
            Assert.EndsWith("compile switch range rank min rows: 20 in group 0, 30 in group 1", message, StringComparison.Ordinal);
        }
        finally
        {
            RangeRankMode.MinRows = saved;
        }
    }

    // Circuits built by hand have no plan, so what differs is the circuit.
    private static Stream<ZSet<StructuralRow, Z64>> Input(CircuitBuilder b, params SqlType[] types)
    {
        var (_, s) = b.ZSetInput<StructuralRow, Z64>();
        s.RowFormat = ExchangeRowFormat.Of(new Schema([.. types.Select((t, i) => new SchemaColumn("c" + i, t))]));
        return s;
    }

    private static string RefusedByHand(Action<CircuitBuilder, int> build) =>
        Refused((shape, g) => ParallelCircuit.Build(shape, b => build(b, g)));

    /// <summary>Nothing else shows that two circuits built by hand compute different things.</summary>
    [Fact]
    public void ACircuitWithoutAPlan_IsRefused() =>
        Assert.Contains("have no plan fingerprint", RefusedByHand((b, g) => b.Output(b.Filter(Input(b, new SqlIntegerType(true)), _ => g == 0), "out")), StringComparison.Ordinal);

    private sealed class NeverCompact : ICompactionStrategy
    {
        public CompactionAction? NextAction(SpineState state) => null;
    }

    [Fact]
    public void ACompactionStrategyOfTheCallersOwn_IsRefusedInACluster()
    {
        var options = new CompileOptions { TraceFamily = TraceFamily.Spine, Compaction = new NeverCompact() };
        var placement = new ClusterPlacement([0], [1]);
        var e = Assert.Throws<NotSupportedException>(() => Compile(placement.Shape(0, () => Exchanges(placement, 0, new InMemoryNetwork(2))), options));
        Assert.Contains("cannot compare a NeverCompact", e.Message, StringComparison.Ordinal);
        Compile(ExecutionShape.SingleProcess(2), options).Dispose();
    }

    [Fact]
    public void AnotherCollective_IsNamed()
    {
        // A sum in one group where the other has a maximum, then one that only one group has.
        Assert.Contains("step-boundary collective 0: Max in group 0, Sum in group 1", RefusedByHand((b, g) =>
        {
            if (g == 0)
            {
                Watermark(b);
            }
            else
            {
                b.JoinGlobalSum(static () => 0);
            }
        }), StringComparison.Ordinal);
        Assert.Contains("step-boundary collective 0 (Sum) in group 0, where group 1 has nothing more", RefusedByHand((b, g) =>
        {
            if (g == 0)
            {
                b.JoinGlobalSum(static () => 0);
            }
        }), StringComparison.Ordinal);

        static void Watermark(CircuitBuilder b) => b.JoinGlobalMax(new Participant());
    }

    private sealed class Participant : IGlobalMaxParticipant
    {
        public bool TryGetLocalMax(out long max)
        {
            max = 0;
            return false;
        }

        public void AdoptGlobalMax(long max)
        {
        }
    }

    [Fact]
    public void AnotherExchange_IsNamed()
    {
        var integer = new SqlIntegerType(false);
        var order = RefusedByHand((b, g) =>
        {
            var s = Input(b, integer);
            _ = g == 0 ? b.Exchange(s, static r => 0) : b.BroadcastExchange(s);
            _ = g == 0 ? b.BroadcastExchange(s) : b.Exchange(s, static r => 0);
        });
        Assert.Contains("exchange 0 (exchange)", order, StringComparison.Ordinal);
        Assert.Contains("exchange 0 (broadcast)", order, StringComparison.Ordinal);

        Assert.Contains("exchange 1 (exchange)", RefusedByHand((b, g) =>
        {
            var s = b.Exchange(Input(b, integer), static r => 0);
            if (g == 1)
            {
                s.RowFormat = ExchangeRowFormat.Of(new Schema([new SchemaColumn("c0", integer)]));
                b.Exchange(s, static r => 0);
            }
        }), StringComparison.Ordinal);

        Assert.Contains("exchange 0 (exchange): view one", RefusedByHand((b, g) =>
        {
            b.BuildLabel = g == 0 ? "one" : "two";
            b.Exchange(Input(b, integer), static r => 0);
        }), StringComparison.Ordinal);
    }

    [Fact]
    public void AnotherPayload_IsNamed()
    {
        static string Types(SqlType a, SqlType b) => RefusedByHand((builder, g) => builder.Exchange(Input(builder, g == 0 ? a : b), static r => 0));
        Assert.Contains("exchange 0 (exchange): ", Types(new SqlIntegerType(false), new SqlBigintType(false)), StringComparison.Ordinal);

        // The frames say nothing of the scale: the rows would be read, and be wrong.
        var scale = Types(new SqlDecimalType(12, 2, false), new SqlDecimalType(12, 3, false));
        Assert.Contains("decimal scales 2 in group 0", scale, StringComparison.Ordinal);
        Assert.Contains("decimal scales 3 in group 1", scale, StringComparison.Ordinal);
    }

    [Fact]
    public void AnotherOperator_IsNamed()
    {
        var message = RefusedByHand((b, g) =>
        {
            var s = Input(b, new SqlIntegerType(false));
            if (g == 0)
            {
                b.Filter(s, static r => true);
            }
            else
            {
                b.Distinct(s);
            }
        });
        Assert.Contains("operator 0: ", message, StringComparison.Ordinal);
        Assert.Contains("DistinctOp", message, StringComparison.Ordinal);
        Assert.Contains("operator 1 (", RefusedByHand((b, g) =>
        {
            var s = Input(b, new SqlIntegerType(false));
            for (var i = 0; i <= g; i++)
            {
                b.Distinct(s);
            }
        }), StringComparison.Ordinal);
    }

    /// <summary>With several groups, the earliest difference of any of them, not the first group's that has one.</summary>
    [Fact]
    public void TheFirstDifference_IsTheEarliestOfAnyGroup()
    {
        static PlanSignature Of(int group, string plan, string op) => new(group, [new("plan", "fingerprint", plan), new("operator", "0", op)]);
        Assert.Null(PlanSignature.Difference([Of(0, "a", "x"), Of(1, "a", "x"), Of(2, "a", "x")]));
        Assert.Equal("plan fingerprint: a in group 0, b in group 2", PlanSignature.Difference([Of(0, "a", "x"), Of(1, "a", "y"), Of(2, "b", "z")]));
        Assert.Equal("operator 0: x in group 0, y in group 1", PlanSignature.Difference([Of(0, "a", "x"), Of(1, "a", "y"), Of(2, "a", "z")]));

        // A long value is cut to where it differs.
        var same = new string('s', 5000);
        var cut = PlanSignature.Difference([Of(0, same + "1", "x"), Of(1, same + "2", "x")])!;
        Assert.True(cut.Length < 300);
        Assert.Contains("s1 in group 0", cut, StringComparison.Ordinal);
        Assert.Contains("s2 in group 1", cut, StringComparison.Ordinal);
    }

    // ---- what the processes are ----

    /// <summary>Of a setting that somebody adds it must be said whether the processes of a cluster need the same.</summary>
    [Fact]
    public void EverySetting_IsSharedOrMayDiffer() =>
        Assert.All(DbspNetSettings.Registry, s => Assert.True(s.Shared is null != string.IsNullOrEmpty(s.MayDiffer), $"{s.Name}: say .Same(…) or .Own(why)"));

    /// <summary>A shared setting with another value than its default is the difference that is named, and another one is none.</summary>
    [Fact]
    public void EverySharedSetting_IsCompared_AndNoOther()
    {
        static IReadOnlyList<PlanFact> Facts(string name, string? value)
        {
            var variables = new Dictionary<string, string>();
            if (name == "DBSPNET_STEP_SPILL_FORCED_CHUNK")
            {
                variables["DBSPNET_STEP_SPILL_ROWS"] = "0"; // it has no effect without
            }

            if (value is not null)
            {
                variables[name] = value;
            }

            return ClusterBuild.Facts(DbspNetSettings.FromVariables(variables));
        }

        static string? Difference(string name, string value) => PlanSignature.Difference([new(0, Facts(name, null)), new(1, Facts(name, value))]);
        foreach (var s in DbspNetSettings.Registry.Where(s => s.Shared is not null))
        {
            string[] values = ["off", "on", "7", "reject", "gather", "spec", "a_view"];
            Assert.Contains(values, v =>
            {
                try
                {
                    return Difference(s.Name, v)?.StartsWith($"setting {s.Name}: ", StringComparison.Ordinal) == true;
                }
                catch (DbspNetSettingsException)
                {
                    return false; // no value of this one
                }
            });
        }

        Assert.Equal("setting DBSPNET_SIGNED_INPUTS: False in group 0, True in group 1", Difference("DBSPNET_SIGNED_INPUTS", "on"));
        Assert.Equal("setting DBSPNET_BROADCAST_VIEWS: [] in group 0, [\"unset\"] in group 1", Difference("DBSPNET_BROADCAST_VIEWS", "unset"));
        Assert.Null(PlanSignature.Difference([new(0, Facts("DBSPNET_BROADCAST_VIEWS", "a,b")), new(1, Facts("DBSPNET_BROADCAST_VIEWS", "b,a"))]));
        Assert.Null(Difference("DBSPNET_EXCHANGE_INBOX_MIB", "1"));
        Assert.Null(Difference("DBSPNET_BLOCK_SPILL_DIR", "/elsewhere"));
    }

    private static byte[] Build(string name, params string[] uses)
    {
        var assembly = new PersistedAssemblyBuilder(new AssemblyName(name), typeof(object).Assembly);
        var type = assembly.DefineDynamicModule(name).DefineType("T");
        foreach (var other in uses)
        {
            // A field of a type that is there makes a reference.
            var there = new PersistedAssemblyBuilder(new AssemblyName(other), typeof(object).Assembly);
            type.DefineField(other, there.DefineDynamicModule(other).DefineType("T").CreateType(), FieldAttributes.Public);
        }

        type.CreateType();
        using var bytes = new MemoryStream();
        assembly.Save(bytes);
        return bytes.ToArray();
    }

    /// <summary>The code is compared module by module, also what the engine only uses, and read from the files. A process is refused if what it has loaded is not that.</summary>
    [Fact]
    public void AnotherBinary_IsNamed()
    {
        var directory = Directory.CreateTempSubdirectory("dbspnet-modules-").FullName;
        var contexts = new List<AssemblyLoadContext>();
        try
        {
            Assembly Load(byte[] bytes)
            {
                contexts.Add(new AssemblyLoadContext("modules", isCollectible: true));
                return contexts[^1].LoadFromStream(new MemoryStream(bytes));
            }

            string Write(string file, byte[] bytes)
            {
                var path = Path.Combine(directory, file);
                File.WriteAllBytes(path, bytes);
                return path;
            }

            static string Id(Assembly a) => $"{a.ManifestModule.ModuleVersionId}";
            string[] platform = [];
            var (engineFile, usedFile) = (Build("Engine", "Used"), Build("Used", "Deep"));
            var (engine, program, used) = (Load(engineFile), Load(Build("Program")), Load(usedFile));
            IReadOnlyList<PlanFact> Facts(params Assembly[] loaded) => ClusterBuild.Modules(directory, platform, engine, program, loaded);
            void Refused(string why, params Assembly[] loaded) =>
                Assert.Contains(why, Assert.Throws<InvalidOperationException>(() => Facts(loaded)).Message, StringComparison.Ordinal);

            // What runs counts, also if it is not there.
            PlanFact[] running = [new("running", "engine", $"Engine {Id(engine)}"), new("running", "program", $"Program {Id(program)}")];
            Assert.Equal(running, Facts(engine));
            Refused("it has loaded Used from no file, where .NET does not look for it", used); // which the engine refers to, and no file does

            // Two engines: the one that runs is named, also if both processes have the same files.
            var other = ClusterBuild.Modules(directory, [], Load(Build("Engine")), program, []);
            Assert.StartsWith("running engine: Engine ", PlanSignature.Difference([new(0, Facts()), new(1, other)]), StringComparison.Ordinal);

            Write("Engine.dll", engineFile);
            Write("Renamed.dll", usedFile);
            Write("native.dll", "no module"u8.ToArray());
            var facts = Facts();
            Assert.Equal([.. running, new("module", "Engine.dll", Id(engine)), new("module", "Renamed.dll", Id(used))], facts);
            Assert.Equal(facts, Facts(engine, used)); // whatever is loaded yet
            Assert.Equal(facts, Facts(used, Load(usedFile))); // and however often
            Assert.Equal(facts, Facts(Load(Build("Unrelated")), typeof(Uri).Assembly));
            Refused($"of Engine, where {Id(engine)} was expected", engine, Load(Build("Engine")));
            Refused($"of Used, where {Id(used)} was expected", Load(Build("Used")));
            Refused("it has loaded Deep from no file, where .NET does not look for it", Load(Build("Deep")));

            // What .NET finds elsewhere counts before anybody has loaded it, if something refers to it, also through another such.
            Directory.CreateDirectory(Path.Combine(directory, "shared"));
            var (deep, deeper) = (Load(Build("Deep", "Deeper")), Build("Deeper"));
            platform = [Path.Combine(directory, "Renamed.dll"), typeof(Uri).Assembly.Location, Write("shared/Unrelated.dll", Build("Unrelated")),
                Write("shared/Deeper.dll", deeper), Write("shared/Deep.dll", Build("Deep", "Deeper"))];
            var found = Facts();
            Assert.Equal(facts, found.SkipLast(2));
            Assert.Equal([("shared module", "Deep"), ("shared module", "Deeper")], found.TakeLast(2).Select(f => (f.Section, f.Item)));
            Assert.Equal(found, Facts(Load(deeper), Load(Build("Unrelated"))));
            Refused("of Deep, where ", deep);
            Write("shared/Deeper.dll", Build("Deeper"));
            Assert.StartsWith("shared module Deeper: ", PlanSignature.Difference([new(0, found), new(1, Facts())]), StringComparison.Ordinal);
            platform = [Write("shared/Used.dll", Build("Used"))]; // before the program's own
            Refused("of Used, where ", used);
            platform = [];

            Write("Renamed.dll", Build("Used"));
            Assert.StartsWith("module Renamed.dll: ", PlanSignature.Difference([new(0, facts), new(1, Facts())]), StringComparison.Ordinal);
            Refused($"it has loaded build {Id(used)} of Used, where ", used);
            Write("Used.dll", usedFile);
            Refused("two builds of Used are in "); // either could be the one to come

            // This process.
            Assert.Contains(ClusterBuild.Facts(), f => f == new PlanFact("running", "engine", $"DbspNet.Core {Id(typeof(ParallelCircuit).Assembly)}"));
            Assert.Contains(ClusterBuild.Facts(), f => f == new PlanFact("module", "DbspNet.Sql.dll", Id(typeof(SqlProgram).Assembly)));
            Assert.Contains(ClusterBuild.Facts(), f => f is { Section: "module", Item: "Apache.Arrow.dll" });
            Assert.DoesNotContain(ClusterBuild.Facts(), f => f.Item is "System.Runtime" or "System.Private.CoreLib");
        }
        finally
        {
            contexts.ForEach(c => c.Unload());
            Directory.Delete(directory, recursive: true);
        }
    }

    /// <summary>The hash that stands for a signature changes with every part of it, and with where one part ends; whose it is does not count.</summary>
    [Fact]
    public void ADigest_IsOfTheFacts()
    {
        static string Of(int group, params PlanFact[] facts) => new PlanSignature(group, facts).Digest();
        var one = Of(0, new PlanFact("a", "b", "c"));
        Assert.Equal(one, Of(1, new PlanFact("a", "b", "c")));
        string[] others = [Of(0), Of(0, new PlanFact("x", "b", "c")), Of(0, new PlanFact("a", "x", "c")), Of(0, new PlanFact("a", "b", "x")), Of(0, new PlanFact("ab", "", "c")),
            Of(0, new PlanFact("a", "b", "c"), new PlanFact("a", "b", "c"))];
        Assert.Equal(others.Length + 1, others.Append(one).Distinct().Count());
    }

    // ---- options and switches ----

    /// <summary>Every option changes what is compared.</summary>
    [Fact]
    public void EveryCompileOption_IsCompared()
    {
        var plain = CompileSettings.InForce(new CompileOptions());
        foreach (var property in typeof(CompileOptions).GetProperties(BindingFlags.Instance | BindingFlags.Public))
        {
            var options = new CompileOptions();
            property.SetValue(options, property.PropertyType == typeof(ICompactionStrategy) ? new TieredCompactionStrategy(7)
                : property.PropertyType == typeof(IReadOnlyDictionary<string, long>) ? new Dictionary<string, long> { ["t"] = 5 }
                : property.Name == nameof(CompileOptions.IngestErrors) ? options.ResolvedIngestErrors == IngestErrorPolicy.Reject ? IngestErrorPolicy.Quarantine : IngestErrorPolicy.Reject
                : Another(property.PropertyType, property.GetValue(options)));
            var difference = PlanSignature.Difference([new(0, plain), new(1, CompileSettings.InForce(options))]);
            Assert.True(difference?.StartsWith($"compile option {property.Name}: ", StringComparison.Ordinal), $"{property.Name}: {difference ?? "is not compared"}");
        }

        Assert.NotNull(PlanSignature.Difference(
            [new(0, CompileSettings.InForce(new() { Compaction = new TieredCompactionStrategy(4) })), new(1, CompileSettings.InForce(new() { Compaction = new TieredCompactionStrategy(7) }))]));
        Assert.Null(PlanSignature.Difference(
            [new(0, CompileSettings.InForce(new() { RelationRowCounts = new Dictionary<string, long> { ["a"] = 1, ["b"] = 2 } })),
                new(1, CompileSettings.InForce(new() { RelationRowCounts = new Dictionary<string, long> { ["b"] = 2, ["a"] = 1 } }))]));
    }

    private static object Another(Type type, object? value)
    {
        type = Nullable.GetUnderlyingType(type) ?? type;
        return type == typeof(bool) ? !(value as bool? ?? false)
            : type == typeof(int) ? (value as int? ?? 0) + 7
            : type == typeof(long) ? (value as long? ?? 0) + 7
            : type.IsEnum ? Enum.GetValues(type).Cast<object>().First(v => !v.Equals(value))
            : throw new NotSupportedException($"say here how to change a {type}");
    }

    // Fields that a group need not share, by why.
    private static readonly Dictionary<string, string[]> Exempt = new()
    {
        ["set by the resolve from arguments, which are compared (CompileSettings.Resolve)"] =
            ["NullCollationMode._collation", "NumericStringCoercionMode._enabled", "SqlDialectMode._dialect"],
        ["set by the compile from an option, which is compared"] = ["SpineStagingConfig.Capacity", "IngestErrorPolicyMode.Override"],
        ["a buffer or an object kept for reuse"] =
        [
            "Utf8TextBuffer.t_free", "TypedSqlMinMaxCompactAggregator`2.s_scratch", "JoinedRowView._cached", "ExchangeCapture.t_buffer",
            "BlockCompression.t_compressor", "BlockCompression.t_compressorLevel", "BlockCompression.t_decompressor",
        ],
        ["a count or a record that only a test or a diagnostic reads"] =
        [
            "HotKeySplitMode.LastHotKey", "TypedPlanCompiler.MonomorphizedWindowOrderKeyCount", "TypedPlanCompiler.MonomorphizedTopKOrderKeyCount",
            "BlockedGroups.ThreadProbes", "TraceBlock.ThreadValueHashComputes", "StepSpillProfile.CurrentOp", "StepSpillProfile._childTicks",
            "StepSpillProfile._childBytes", "AllocCensus._log", "AllocCensus._counters", "AllocCensus._currentOpPlusOne",
            "StepProfiler._operator", "StateAttribution.ForceCapture",
        ],
        ["where this thread is in a step"] =
        [
            "BlockAccess._maintenance", "PressureRelief._current", "StreamRelease._currentOp", "StreamRelease._firstTick", "WorkerProgress._current",
            "StepFaults._circuit", "StepFaults._op", "RunSpiller._sweeping",
        ],
        ["this process's own memory and files: when it freezes, spills or reads back, which changes no row"] =
        [
            "CgroupMemory.DirectoryOverride", "ColdPromotion.Override", "BlockedIndexedTrace.CanonicalFreezeOverride", "MemoryPressure.Override",
            "SpillSettings.WindowWriteBackOverride", "SpillSettings.SpillSuppressedHere", "BlockCompression.t_override",
        ],
        ["checkpoints, which a group refuses, and the reading of older ones"] =
        [
            "EarlierPlans.Added", "EngineStamp.Override", "OperationMarkers.LogOverride", "CheckpointCleanup.Override", "ViewArrow.BatchOverride",
            "ViewArrow.RefuseAt", "ViewArrow.OutOfMemoryAt", "ViewArrow.NativeOverride", "MigrationRead.Scope", "RunCheckpoint.CompactionOverride",
            "ThisRelease.Override", "StateLayout.Override",
        ],
    };

    private static IEnumerable<FieldInfo> PerContextFields() =>
        new[] { typeof(ParallelCircuit).Assembly, typeof(SqlProgram).Assembly, typeof(ExchangeRowFormat).Assembly }
            .SelectMany(a => a.GetTypes())
            .SelectMany(t => t.GetFields(BindingFlags.Static | BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.DeclaredOnly))
            .Where(f => f.IsDefined(typeof(ThreadStaticAttribute))
                || (f.FieldType.IsGenericType && f.FieldType.GetGenericTypeDefinition() is var g && (g == typeof(AsyncLocal<>) || g == typeof(ThreadLocal<>))));

    private static string Name(FieldInfo f) => $"{f.DeclaringType!.Name}.{f.Name}";

    /// <summary>A switch that one thread can set differently is one that one group can. Whoever adds one says here whether
    /// groups must agree on it: in <see cref="CompileSettings.Switches"/>, or in <see cref="Exempt"/> with the reason.</summary>
    [Fact]
    public void EverySwitchOfAThread_IsComparedOrExempt()
    {
        var fields = PerContextFields().Select(Name).ToList();
        var known = CompileSettings.Switches.SelectMany(s => s.Fields).Concat(Exempt.Values.SelectMany(e => e)).ToList();
        Assert.Equal([], known.GroupBy(k => k).Where(g => g.Count() > 1).Select(g => g.Key));
        Assert.Equal([], fields.Except(known));
        Assert.Equal([], known.Except(fields)); // and none that is gone
        Assert.Equal(fields.Count, fields.Distinct().Count());
    }

    // Fields of a whole process that can change, by why groups need not agree on them. In the simulation they share each: a difference between real processes would not show there.
    private static readonly Dictionary<string, string[]> ProcessWide = new()
    {
        ["a switch or a limit that only a test or a benchmark sets: in every process it is what the code says, and the code is compared (ClusterBuild)"] =
        [
            "IncrementalLeftJoinOp`5.CrossProductGuardRows", "FlatAggregateMode.ForceEagerRebuild", "StarLeftJoinOp.DirectoryCap", "SpineAggregateProbeMode.ForcePointProbe",
            "SpineJoinProbeMode.ForcePointProbe", "BlockedGroups.StreamGiantGroups", "BlockedIndexedTrace.GiantGroupEntries", "BlockedIndexedTrace.CopyMerges",
            "BlockedIndexedTrace.ValueHashMerges", "ExecutionShape.DefaultExchanges", "StepFaults.Hook",
            "HangWatch: SliceMs Now StallTimeoutOverride Looks Detected BetweenPasses Dumping Aggregating", "ExchangeBuckets.GroupedSplits", "BuiltinScalarFunctions.FusedConcatWs",
            "BuiltinScalarFunctions.FusedMd5Concat",
        ],
        ["the settings, of which those that matter are compared (ClusterBuild)"] =
        [
            "DbspNetSettings._current", "DbspNetSettings.Configured", "DbspNetSettings.Known", "DbspNetSettings: Gate",
        ],
        ["filled once, the same in every process, or a cache of what can be made again"] =
        [
            "StateFootprint: Pushers Skip TopFields EntriesProperty", "StreamRelease.FieldCache", "StreamRelease.MayHold", "StreamRelease.FreeNamespaces", "StreamRelease.AssemblySees",
            "SideView.None", "PlanFingerprint.Properties", "Lexer: Keywords KeywordKinds", "SqlPatternMatch: Cache PosixCache", "ScalarFunctionRegistry.ByName",
            "ExchangeFormats.Factory", "TraceBlockFormats: Factory OrderedFactory", "TypedRowEmitter: _cache _module _defineLock _defined _definedNames", "CodecInterning: Rows Indexed Formats",
            "ZSetBuilder`2.s_pending", "ExchangeCapture.CellWriter", "ExchangeCensus.CellBytes", "EmittedEqualityCodec: Instance _module",
        ],
        ["a number, or what a test or a diagnostic counts and nothing decides by"] =
        [
            "SpineBatchId._next", "IntegrateOp`1: SpilledDeltas SpilledDeltaRows", "PartitionedWindowAggregateLoadProfile: _deserializeMs _rebuildMs _count",
            "SnapshotRestoreProfile: Enabled ReadMs DecodeMs ExtractMs ExtractStringMs MaterializeMs IndexMs IntegrateMs RebuildMs Files Rows Bytes Columns StringColumns",
            "DeltaSpill: BlockedBuilds BlockedRows BlockedGroupBuilds BlockedGroupEntries Adopted AdoptedRows Unioned", "ChunkBudget: ByteFreezes ByteFreezeEntries",
            "BlockedGroups.StreamedGroups", "BlockedIndexedTrace.StreamedRuns", "BlockedIndexedTrace.GiantMerges", "BlockedIndexedTrace.GiantFallbacks",
            "BlockedIndexedTrace.CopiedHashes", "BlockedIndexedTrace.SummedHashes", "BlockedIndexedTrace.ValueHashMerged",
            "BlockTraceProfile: _freezeTicks _freezeEntries _freezes _mergeTicks _mergeEntries _merges _probeTicks _probes _encodeTicks _blocks Sections SectionBytes",
            "StepSpillProfile: Names Ticks Bytes Calls RowsDecoded Enumerations OpBytes OpCalls OpRowsDecoded",
            "ColdStats: _resolves _resolvedPresent _promotions _promotedGroups _readTicks _promoteTicks _rowResolves _rowResolvedPresent", "TraceAccessProfile: Counting Counters Table",
            "AllocCensus: Gate Logs MarkerList PhaseList CounterSets Batch", "ExchangeCapture.Files", "ExchangeCensus._circuits", "ExchangeCensus._headerWritten",
            "ExchangeCensus.Active", "ExchangeCensus._exitHooked", "GcSurvival: Gate Names _entries _count _totals _sentinel _gcsSeen HistoryList", "ParallelCircuit.s_abandonedAlive",
            "RootCircuit.AfterOperatorStep", "StepProfiler: _stepTicks _splitTicks _waitTicks _gatherTicks _splitRows _gatherRows Enabled Steps", "StreamRelease.ReleasedInFirstTick",
            "StreamRelease.OpaqueOperators", "StreamRelease.Released", "StreamRelease.PlanTime", "RankTopKMode.Rewritten", "RankTopKMode.CtesInlined", "HotKeySplitMode.Built",
            "RangeRankMode.Built", "StarJoinMode.Built", "PlanToCircuit: LastProgramTypedTally s_noValue MemoHits MemoMisses s_unitKey", "StateAttribution: Captures",
            "ExchangeCapture: Gate", "ExchangeCensus: Gate",
        ],
        ["this process's own memory and files: when it freezes, spills, releases or reads back, which changes no row"] =
        [
            "MemoryPressure: _level _epoch _overridden Changes PeakUsedBytes LastUsedBytes Changed Samples SentinelFactory _lastAvailable",
            "PressureRelief: Pushes PushedEntries WaitChecks", "BlockAccess: Epoch Phase Stacks AlignSpans Evicting _spiller", "OrderedPartitionStore: Live WriteBackDrops NoKey",
            "SpillSettings._stepSpillOverridden", "SpillSettings._spillSuppressedEver", "SpillDirectory: _registered Deleting", "MemoryBudget.Raised", "StreamRelease.Enabled",
            "BlockCache: Gate Ring _hand _bytes _budget Evictions Admissions _mergeFaults _mergeFaultBytes _faults _faultBytes _openTicks _readTicks _adoptTicks _hashBlocks _hashEntries _hashTicks _parseTicks _copyTicks Dropped",
            "LazyTraceBlock: _largeLoads _largeLoadBytes", "RunSpiller: Runs Bytes LiveFiles LiveFileBytes PeakFileBytes DeletedOnRelease DeletedBySweep",
            "LocalReadHandles: Gate Open Lru", "LocalFileFaults.Mutating", "RunFile: MaxSpanBlockBytes MaxSpanBlockEntries FingerprintRow",
            "RunStreamWriter: MaxInFlight MaxInFlightBytes", "StreamedRunFile: PeakHeldBytes ChainBytes", "BlockCompression.ZstdLevel", "SpillContext: Digests",
            "CgroupMemory: ProcessDirectory Warning", "IndexedZSet`3: ColdTable", "ZSetBuilder`2: s_refused", "MemoryBudgetReport: Fallback FallbackGate",
            "BlockedTraceCheckpoint: LastBlockSet",
        ],
        ["whether anything was ever restored, which a group refuses, or is held cold: a shortcut past a look-up"] =
        [
            "CheckpointTracking._anyRestored", "IndexedZSet`3._anyCold",
        ],
        ["checkpoints, which a group refuses"] =
        [
            "CheckpointCleanup.Pending", "CheckpointGcMode: Gate _depth _saved LastRestoreCollectMs",
            "Snapshot: Durable ProfileLoad ProfileSave SaveProfile RestoreProfile RestoreAlloc DefaultRestoreParallelism _lastLoadProfile", "SnapshotNames.Local", "RunCheckpoint.Verify",
            "RunColdGroups: _giantWaitTicks _giantWaits", "CheckpointTracking: Traces RestoredChains", "EngineStamp: Built", "SnapshotNames: Others",
            "RunCheckpoint: Jobs CompactionSlots", "RunPins: Pins",
        ],
        ["made once, and never changed after that, though its type would let it"] =
        [
            "BlockedIndexedTrace: NoValue", "DbspNetSettings: Registry RemovedSettings", "IndexedZSet`3: Empty", "SqlComparer`1: Default", "ZSet`2: Empty", "DoorKind: Data Control",
            "ClusterWatch: None", "ControlJson: s_defaultOptions Default", "ExchangePayload: Nothing", "Resolver: NoColumns EmptyCteScope", "Schema: Empty",
            "BuiltinScalarFunctions: NullObject", "DecimalRuntime: DoublePowersOfTen SinglePowersOfTen Pow10", "ExpressionCompiler: NullObject", "StrptimeFunction: Formats",
            "CompileOptions: Default", "CompileSettings: Switches", "ErrorView: Schema", "IngestValidation: Pow10", "SentinelPlan: Instance", "EngineStamp: EngineAssemblies",
            "ParallelSnapshotManifest: JsonOptions", "SnapshotManifest: JsonOptions", "TickJournal: Json", "WalManifest: JsonOptions", "ExchangeRowFormat: EmptyRow",
            "OutputRowIndex: AddressSchema", "JsonExtractStringFunction: JsonOptions", "ErrorRows: Options",
            "ControlTimes: Shipped", "Stream`1: CountOf", "DdSketchSupport: DoubleIdentity", "PlanToCircuit: s_bucketKey",
        ],
    };

    // Classes of .NET that do not change once they are made.
    private static readonly string[] Fixed = ["Frozen", "Immutable", "Regex", "UTF8Encoding", "Encoding", "Comparer`", "EqualityComparer`", "StringComparer", "Version", "JsonEncodedText"];

    /// <summary>A static that is no constant is one that the groups of a simulated cluster share, and real processes do not. Whoever adds one says here why that changes nothing, or has it compared.</summary>
    [Fact]
    public void EveryStaticThatCanChange_IsComparedOrExempt()
    {
        var fields = new[] { typeof(ParallelCircuit).Assembly, typeof(SqlProgram).Assembly, typeof(ExchangeRowFormat).Assembly, typeof(BlockCache).Assembly }.Distinct()
            .SelectMany(a => a.GetTypes())
            .Where(t => !t.Name.Contains('<', StringComparison.Ordinal))
            .SelectMany(t => t.GetFields(BindingFlags.Static | BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.DeclaredOnly))
            .Where(f => !f.IsLiteral && !f.IsDefined(typeof(ThreadStaticAttribute)) && (!f.IsInitOnly || Holds(f.FieldType)))
            .Select(f => f.Name is ['<', .. var property, '>', 'k', '_', '_', 'B', 'a', 'c', 'k', 'i', 'n', 'g', 'F', 'i', 'e', 'l', 'd'] ? $"{f.DeclaringType!.Name}.{property}" : Name(f))
            .Distinct().ToList();
        var exempt = ProcessWide.Values.SelectMany(e => e).SelectMany(Each).ToList();
        var known = CompileSettings.Switches.SelectMany(s => s.Fields).Concat(exempt).Concat(Exempt.Values.SelectMany(e => e)).ToHashSet();
        var open = fields.Where(f => !known.Contains(f)).ToList();
        Assert.True(open.Count == 0, "not said of: " + string.Join("\n", open));
        Assert.Equal([], exempt.Except(fields)); // and none that is gone
        Assert.Equal(exempt.Count, exempt.Distinct().Count());

        // "Type: field field", or "Type.field".
        static IEnumerable<string> Each(string entry) => entry.Split(": ") is [var type, var names] ? names.Split(' ').Select(n => $"{type}.{n}") : [entry];
    }

    // Whether a static that never changes itself can hold what does: unless its type says otherwise, all the way down.
    private static bool Holds(Type type)
    {
        var seen = new HashSet<Type>();
        return Changes(type);

        bool Changes(Type t)
        {
            if (t.IsPrimitive || t.IsEnum || t.IsPointer || t.IsFunctionPointer || t.IsGenericParameter || t == typeof(string) || !seen.Add(t)
                || typeof(MemberInfo).IsAssignableFrom(t))
            {
                return false;
            }

            if (t.IsArray || t.IsInterface || t == typeof(object) || typeof(Delegate).IsAssignableFrom(t)) // a delegate has what it captured
            {
                return true;
            }

            if (t.Namespace?.StartsWith("System", StringComparison.Ordinal) == true)
            {
                if (Fixed.Any(f => t.Name.StartsWith(f, StringComparison.Ordinal)))
                {
                    return t.Namespace.StartsWith("System.Collections", StringComparison.Ordinal) && !t.Name.Contains("Comparer", StringComparison.Ordinal)
                        && t.GetGenericArguments().Any(Changes); // it does not change, but what it holds may
                }

                if (!t.IsValueType)
                {
                    return true;
                }
            }

            // A value in such a static cannot be changed in place; what it refers to can.
            return Chain(t).SelectMany(c => c.GetFields(BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.DeclaredOnly))
                .Any(f => (!t.IsValueType && !f.IsInitOnly) || Changes(f.FieldType));
        }

        static IEnumerable<Type> Chain(Type? t)
        {
            for (; t is not null && t != typeof(object) && t != typeof(ValueType); t = t.BaseType)
            {
                yield return t;
            }
        }
    }

    [Theory]
    [InlineData(typeof(int[]), true)]
    [InlineData(typeof(Random), true)]
    [InlineData(typeof(Func<int>), true)]
    [InlineData(typeof(CultureInfo), true)]
    [InlineData(typeof(IReadOnlyList<int>), true)]
    [InlineData(typeof((List<int> Rows, int Version)), true)]
    [InlineData(typeof(KeyValuePair<string, int[]>), true)]
    [InlineData(typeof(System.Collections.Immutable.ImmutableArray<List<int>>), true)]
    [InlineData(typeof(System.Collections.Frozen.FrozenDictionary<string, int[]>), true)]
    [InlineData(typeof((string Name, int Version)), false)]
    [InlineData(typeof(System.Collections.Immutable.ImmutableArray<string>), false)]
    [InlineData(typeof(System.Collections.Frozen.FrozenSet<string>), false)]
    [InlineData(typeof(TimeSpan), false)]
    [InlineData(typeof(PlanFact), false)]
    public void WhatCanChange_IsSeen(Type type, bool changes) => Assert.Equal(changes, Holds(type));

    /// <summary>Each switch, set to another value than the one in force, is the difference that is named.</summary>
    [Fact]
    public void EverySwitchThatIsCompared_ChangesWhatIsCompared()
    {
        var fields = PerContextFields().ToDictionary(Name);
        foreach (var s in CompileSettings.Switches)
        {
            foreach (var field in s.Fields.Select(f => fields[f]))
            {
                var before = CompileSettings.InForce(CompileOptions.Default);
                IReadOnlyList<PlanFact> after;
                if (field.IsDefined(typeof(ThreadStaticAttribute)))
                {
                    var saved = field.GetValue(null);
                    try
                    {
                        // A null means the default, which is what is in force: change that.
                        var inForce = s.Value();
                        var type = Nullable.GetUnderlyingType(field.FieldType) ?? field.FieldType;
                        field.SetValue(null, Another(type, saved ?? (inForce?.GetType() == type ? inForce : null)));
                        after = CompileSettings.InForce(CompileOptions.Default);
                    }
                    finally
                    {
                        field.SetValue(null, saved);
                    }
                }
                else
                {
                    using var scope = Override(Name(field));
                    after = CompileSettings.InForce(CompileOptions.Default);
                }

                var difference = PlanSignature.Difference([new(0, before), new(1, after)]);

                // Signed inputs turn others off too, so they come first.
                Assert.True(difference?.StartsWith($"compile switch {s.Name}: ", StringComparison.Ordinal), $"{Name(field)}: {difference ?? "is not compared"}");
            }
        }
    }

    // The AsyncLocal ones, through their own scopes.
    private static IDisposable Override(string field) => field switch
    {
        "StructuralKeyColumns.ProbeOverride" => StructuralKeyColumns.UseProbe(!StructuralKeyColumns.ProbeEnabled),
        "TraceBlocksMode.Override" => Core.Operators.Stateful.Blocks.TraceBlocksMode.Use(
            !Core.Operators.Stateful.Blocks.TraceBlocksMode.Join),
        "TraceBlocksMode.PromoteOverride" => Core.Operators.Stateful.Blocks.TraceBlocksMode.UseChunks(
            99, Core.Operators.Stateful.Blocks.TraceBlocksMode.ChunkRows),
        "TraceBlocksMode.ChunkOverride" => Core.Operators.Stateful.Blocks.TraceBlocksMode.UseChunks(
            Core.Operators.Stateful.Blocks.TraceBlocksMode.PromoteRows, 99),
        "SpillSettings.StepSpillOverride" => Core.Operators.Stateful.Blocks.SpillSettings.UseStepSpill(12_345),
        _ => throw new NotSupportedException($"say here how to set {field}"),
    };
}
