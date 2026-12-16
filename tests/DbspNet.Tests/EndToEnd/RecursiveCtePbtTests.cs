// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using CsCheck;
using DbspNet.Core.Algebra;
using DbspNet.Core.Collections;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Optimizer;
using DbspNet.Sql.Parser;
using DbspNet.Sql.Plan;

namespace DbspNet.Tests.EndToEnd;

/// <summary>
/// Property-based "incremental ≡ batch" oracle for recursive CTEs, the test of
/// record for the nested fixpoint circuit. Drives random sequences of edge
/// inserts <b>and deletes</b> through the canonical transitive-closure query and
/// asserts, after every tick, that the accumulated output equals the batch
/// transitive closure of the current edge set. Exercises the retraction path
/// that the hand-written cases only spot-check — and is the safety net for the
/// incremental (semi-naive / DRED) iteration work.
/// </summary>
public class RecursiveCtePbtTests
{
    private const string ReachQuery =
        "WITH RECURSIVE reach AS ( " +
        "    SELECT src, dst FROM edges " +
        "    UNION ALL " +
        "    SELECT r.src, e.dst FROM reach r JOIN edges e ON r.dst = e.src) " +
        "SELECT src, dst FROM reach";

    private static CompiledQuery CompileReach(TraceFamily traceFamily)
    {
        var catalog = new Catalog();
        var resolver = new Resolver(catalog);
        resolver.Resolve(Parser.ParseStatement("CREATE TABLE edges (src INT NOT NULL, dst INT NOT NULL)"));
        var plan = ((SelectPlan)resolver.Resolve(Parser.ParseStatement(ReachQuery))).Query;
        return PlanToCircuit.Compile(plan, snapshotCodecs: null, new CompileOptions { TraceFamily = traceFamily });
    }

    [Fact]
    public void TransitiveClosure_RandomInsertDeleteTicks_EqualsBatchEachTick_Flat() =>
        RunInsertDeleteProperty(TraceFamily.Flat);

    // Same oracle over the spine import-trace family — the LSM batches must
    // integrate and consolidate identically to the flat dictionary.
    [Fact]
    public void TransitiveClosure_RandomInsertDeleteTicks_EqualsBatchEachTick_Spine() =>
        RunInsertDeleteProperty(TraceFamily.Spine);

    private static void RunInsertDeleteProperty(TraceFamily traceFamily)
    {
        // Small node space so closures are dense and cyclic; each op is an
        // edge plus an insert(true)/delete(false) flag, applied with set-guards
        // at run time so the circuit only ever sees clean +1 / -1 transitions.
        // Deletes are biased to fire often (2-in-5 ops) so the retraction /
        // re-derivation path is exercised heavily, not just inserts.
        var genNode = Gen.Int[0, 4];
        var genIsInsert = Gen.Int[0, 4].Select(n => n < 3); // ~3/5 inserts, 2/5 deletes
        var genOp = Gen.Select(genNode, genNode, genIsInsert);
        var genPlan = genOp.Array[0, 5].Array[1, 8];

        genPlan.Sample(plan =>
        {
            var q = CompileReach(traceFamily);
            var edges = new HashSet<(int Src, int Dst)>();
            var accumulated = new Dictionary<(int, int), long>();

            foreach (var tick in plan)
            {
                foreach (var (src, dst, insert) in tick)
                {
                    if (insert)
                    {
                        if (edges.Add((src, dst)))
                        {
                            q.Table("edges").Insert(src, dst);
                        }
                    }
                    else if (edges.Remove((src, dst)))
                    {
                        q.Table("edges").Delete(src, dst);
                    }
                }

                q.Step();
                foreach (var (row, w) in q.Current)
                {
                    var key = ((int)row[0]!, (int)row[1]!);
                    accumulated[key] = accumulated.GetValueOrDefault(key) + w.Value;
                }

                // Set semantics: every accumulated row settles at weight 0 or 1.
                if (!accumulated.Values.All(v => v is 0 or 1))
                {
                    return false;
                }

                var live = accumulated.Where(kv => kv.Value == 1).Select(kv => kv.Key).ToHashSet();
                if (!live.SetEquals(BatchTransitiveClosure(edges)))
                {
                    return false;
                }
            }

            return true;
        }, iter: 2000);
    }

    // Recursions whose body reads an occurrence more than once, each with the
    // tables its ticks change. Every one of them is maintained wrongly by a
    // driver that binds all occurrences of a source to the same value: the
    // frontier joined with itself misses frontier ⋈ R, and a branch evaluated
    // with every input set to its delta misses ΔA ⋈ B.
    public static TheoryData<string, string[], string> Shapes => new()
    {
        // Non-linear transitive closure: tc ⋈ tc.
        {
            "nonlinear",
            ["edges"],
            "WITH RECURSIVE tc AS ( " +
            "    SELECT src, dst FROM edges " +
            "    UNION ALL " +
            "    SELECT a.src, b.dst FROM tc a JOIN tc b ON a.dst = b.src) " +
            "SELECT src, dst FROM tc"
        },
        // Same generation: the step reads two inputs around the self-reference.
        {
            "same-generation",
            ["flat", "up", "down"],
            "WITH RECURSIVE sg AS ( " +
            "    SELECT src, dst FROM flat " +
            "    UNION ALL " +
            "    SELECT u.src, d.dst FROM up u JOIN sg ON u.dst = sg.src JOIN down d ON sg.dst = d.src) " +
            "SELECT src, dst FROM sg"
        },
        // One table twice in the base (paths of length two or more).
        {
            "self-join-base",
            ["edges"],
            "WITH RECURSIVE p AS ( " +
            "    SELECT a.src, b.dst FROM edges a JOIN edges b ON a.dst = b.src " +
            "    UNION ALL " +
            "    SELECT p.src, e.dst FROM p JOIN edges e ON p.dst = e.src) " +
            "SELECT src, dst FROM p"
        },
        // Two self-references and an input in one branch.
        {
            "nonlinear-through-edge",
            ["edges", "links"],
            "WITH RECURSIVE r AS ( " +
            "    SELECT src, dst FROM links " +
            "    UNION ALL " +
            "    SELECT a.src, b.dst FROM r a JOIN edges e ON a.dst = e.src JOIN r b ON e.dst = b.src) " +
            "SELECT src, dst FROM r"
        },
    };

    [Theory]
    [MemberData(nameof(Shapes))]
    public void Shape_RandomInsertDeleteTicks_EqualsBatchEachTick_Flat(string name, string[] tables, string sql) =>
        RunShapeProperty(name, tables, sql, TraceFamily.Flat, optimize: false);

    [Theory]
    [MemberData(nameof(Shapes))]
    public void Shape_RandomInsertDeleteTicks_EqualsBatchEachTick_SpineOptimized(string name, string[] tables, string sql) =>
        RunShapeProperty(name, tables, sql, TraceFamily.Spine, optimize: true);

    // The batch side evaluates the recursive CTE as its least fixpoint by naive
    // iteration (BatchPlanEvaluator), which shares no code with the circuit.
    private static void RunShapeProperty(string name, string[] tables, string sql, TraceFamily traceFamily, bool optimize)
    {
        var genTable = Gen.Int[0, tables.Length - 1];
        var genNode = Gen.Int[0, 4];
        var genIsInsert = Gen.Int[0, 4].Select(n => n < 3); // ~3/5 inserts, 2/5 deletes
        var genOp = Gen.Select(genTable, genNode, genNode, genIsInsert);
        var genPlan = genOp.Array[0, 6].Array[1, 8];

        genPlan.Sample(plan =>
        {
            var catalog = new Catalog();
            var resolver = new Resolver(catalog);
            foreach (var table in tables)
            {
                resolver.Resolve(Parser.ParseStatement($"CREATE TABLE {table} (src INT NOT NULL, dst INT NOT NULL)"));
            }

            var logical = ((SelectPlan)resolver.Resolve(Parser.ParseStatement(sql))).Query;
            var q = PlanToCircuit.Compile(
                optimize ? PlanOptimizer.Optimize(logical) : logical,
                snapshotCodecs: null,
                new CompileOptions { TraceFamily = traceFamily });

            var contents = tables.ToDictionary(t => t, _ => new HashSet<(int Src, int Dst)>(), StringComparer.Ordinal);
            var accumulated = ZSet<StructuralRow, Z64>.Empty;
            foreach (var tick in plan)
            {
                foreach (var (t, src, dst, insert) in tick)
                {
                    var table = tables[t];
                    if (insert)
                    {
                        if (contents[table].Add((src, dst)))
                        {
                            q.Table(table).Insert(src, dst);
                        }
                    }
                    else if (contents[table].Remove((src, dst)))
                    {
                        q.Table(table).Delete(src, dst);
                    }
                }

                q.Step();
                accumulated += q.Current;

                var states = contents.ToDictionary(
                    kv => kv.Key,
                    kv => ZSet.FromEntries(kv.Value.Select(e => (new StructuralRow([e.Src, e.Dst]), Z64.One))),
                    StringComparer.Ordinal);
                var batch = BatchPlanEvaluator.Evaluate(
                    logical, new BatchEvalContext(states, new Dictionary<CteRef, ZSet<StructuralRow, Z64>>()));
                if (!accumulated.Equals(batch))
                {
                    Console.Error.WriteLine($"{name} ({traceFamily}, optimize={optimize})");
                    Console.Error.WriteLine("tables: " + string.Join("; ", contents.Select(kv =>
                        kv.Key + " " + string.Join(" ", kv.Value.Order().Select(e => $"{e.Src}->{e.Dst}")))));
                    Console.Error.WriteLine("accumulated (circuit): " + accumulated);
                    Console.Error.WriteLine("batch       (oracle):  " + batch);
                    return false;
                }
            }

            return true;
        }, iter: 500);
    }

    // Programs whose recursive view reads a view that is no output and is read
    // once. The compiler inlines such a view at its reference; in a recursive
    // body that reference compiles in front of the loop, which imports it as it
    // imports a table. Before, the body found no stream for it and the compile
    // failed with a KeyNotFoundException.
    public static TheoryData<string, string[], string[]> ProgramShapes => new()
    {
        // The step reads a join of two tables through a view.
        {
            "view-read-once-in-the-step",
            ["edges", "links"],
            [
                "CREATE VIEW hop AS SELECT a.src, b.dst FROM edges a JOIN links b ON a.dst = b.src",
                "CREATE VIEW reach AS WITH RECURSIVE r AS ( " +
                "    SELECT src, dst FROM edges " +
                "    UNION ALL " +
                "    SELECT r.src, hop.dst FROM r JOIN hop ON r.dst = hop.src) " +
                "SELECT src, dst FROM r",
            ]
        },
        // The base reads a view of a view, both inlined.
        {
            "views-read-once-in-the-base",
            ["edges", "links"],
            [
                "CREATE VIEW loops AS SELECT src, dst FROM links WHERE src <> dst",
                "CREATE VIEW starts AS SELECT l.src, e.dst FROM loops l JOIN edges e ON l.dst = e.src",
                "CREATE VIEW reach AS WITH RECURSIVE r AS ( " +
                "    SELECT src, dst FROM starts " +
                "    UNION ALL " +
                "    SELECT r.src, e.dst FROM r JOIN edges e ON r.dst = e.src) " +
                "SELECT src, dst FROM r",
            ]
        },
    };

    [Theory]
    [MemberData(nameof(ProgramShapes))]
    public void ProgramShape_RandomInsertDeleteTicks_EqualsBatchEachTick_Flat(string name, string[] tables, string[] views) =>
        RunProgramProperty(name, tables, views, TraceFamily.Flat);

    [Theory]
    [MemberData(nameof(ProgramShapes))]
    public void ProgramShape_RandomInsertDeleteTicks_EqualsBatchEachTick_Spine(string name, string[] tables, string[] views) =>
        RunProgramProperty(name, tables, views, TraceFamily.Spine);

    // The last view is the program's only output. The batch side evaluates every
    // view in order with BatchPlanEvaluator, each reading the ones before it.
    private static void RunProgramProperty(string name, string[] tables, string[] views, TraceFamily traceFamily)
    {
        string[] statements = [.. tables.Select(t => $"CREATE TABLE {t} (src INT NOT NULL, dst INT NOT NULL)"), .. views];
        var output = SqlProgram.Resolve(statements, new HashSet<string>(StringComparer.Ordinal)).Views[^1].ViewName;
        var outputs = new HashSet<string>([output], StringComparer.Ordinal);
        var resolved = SqlProgram.Resolve(statements, outputs);

        var genTable = Gen.Int[0, tables.Length - 1];
        var genNode = Gen.Int[0, 4];
        var genIsInsert = Gen.Int[0, 4].Select(n => n < 3); // ~3/5 inserts, 2/5 deletes
        var genOp = Gen.Select(genTable, genNode, genNode, genIsInsert);
        var genPlan = genOp.Array[0, 6].Array[1, 8];

        genPlan.Sample(plan =>
        {
            var program = SqlProgram.Compile(statements, outputs, options: new CompileOptions { TraceFamily = traceFamily });
            var contents = tables.ToDictionary(t => t, _ => new HashSet<(int Src, int Dst)>(), StringComparer.Ordinal);
            foreach (var tick in plan)
            {
                foreach (var (t, src, dst, insert) in tick)
                {
                    var table = tables[t];
                    if (insert)
                    {
                        if (contents[table].Add((src, dst)))
                        {
                            program.Table(table).Insert(src, dst);
                        }
                    }
                    else if (contents[table].Remove((src, dst)))
                    {
                        program.Table(table).Delete(src, dst);
                    }
                }

                program.Step();

                var states = contents.ToDictionary(
                    kv => kv.Key,
                    kv => ZSet.FromEntries(kv.Value.Select(e => (new StructuralRow([e.Src, e.Dst]), Z64.One))),
                    StringComparer.Ordinal);
                foreach (var view in resolved.Views)
                {
                    states[view.ViewName] = BatchPlanEvaluator.Evaluate(
                        view.Query, new BatchEvalContext(states, new Dictionary<CteRef, ZSet<StructuralRow, Z64>>()));
                }

                var actual = program.Outputs[output].CurrentView;
                if (!actual.Equals(states[output]))
                {
                    Console.Error.WriteLine($"{name} ({traceFamily})");
                    Console.Error.WriteLine("tables: " + string.Join("; ", contents.Select(kv =>
                        kv.Key + " " + string.Join(" ", kv.Value.Order().Select(e => $"{e.Src}->{e.Dst}")))));
                    Console.Error.WriteLine("program (circuit): " + actual);
                    Console.Error.WriteLine("batch   (oracle):  " + states[output]);
                    return false;
                }
            }

            return true;
        }, iter: 300);
    }

    private static HashSet<(int, int)> BatchTransitiveClosure(IEnumerable<(int Src, int Dst)> edges)
    {
        var e = edges.ToHashSet();
        var tc = new HashSet<(int, int)>(e);
        var changed = true;
        while (changed)
        {
            changed = false;
            foreach (var (a, b) in tc.ToList())
            {
                foreach (var (c, d) in e)
                {
                    if (b == c && tc.Add((a, d)))
                    {
                        changed = true;
                    }
                }
            }
        }

        return tc;
    }
}
