// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Arrow;
using DbspNet.Core.Algebra;
using DbspNet.Core.Circuit;
using DbspNet.Core.Collections;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Optimizer;
using DbspNet.Sql.Parser;
using DbspNet.Sql.Plan;
using DbspNet.Sql.TypeSystem;
using DbspNet.Tests.Circuit;
using RecordBatch = Apache.Arrow.RecordBatch;
using Schema = DbspNet.Sql.Plan.Schema;

namespace DbspNet.Tests.EndToEnd.RandomPrograms;

/// <summary>One way of running a generated program: tables in, every view's integrated contents out.</summary>
internal interface IProgramEngine : IDisposable
{
    string Label { get; }

    bool HasTable(string table);

    void Push(string table, IReadOnlyList<(object?[] Row, long Weight)> changes);

    /// <summary>The same push as an Arrow batch (the gate's ingest family).</summary>
    void PushArrow(string table, RecordBatch batch, long[] weights);

    void Step();

    SortedDictionary<string, long> View(string view);

    /// <summary>Every <c>error_view</c> row so far (docs/design-data-errors.md): a program's output on
    /// it, a single-query engine's queries' error deltas summed.</summary>
    SortedDictionary<string, long> Errors();
}

/// <summary>The serial program compile (<see cref="SqlProgram.Compile"/>): what the server runs at W=1.</summary>
internal sealed class SerialProgramEngine(CompiledProgram program) : IProgramEngine
{
    public string Label => "serial program";

    public bool HasTable(string table) => program.Inputs.ContainsKey(table);

    public void Push(string table, IReadOnlyList<(object?[] Row, long Weight)> changes) => program.Table(table).Push(changes);

    public void PushArrow(string table, RecordBatch batch, long[] weights) => program.Table(table).PushArrow(batch, weights);

    public void Step() => program.Step();

    public SortedDictionary<string, long> View(string view) => Cells.Canonical(program.Outputs[view].CurrentView);

    public SortedDictionary<string, long> Errors() => Cells.Canonical(ErrorRows);

    /// <summary>The program's <c>error_view</c> rows (the oracle compiles it with that output).</summary>
    public ZSet<StructuralRow, Z64> ErrorRows => program.Outputs[ErrorView.Name].CurrentView;

    public void Dispose()
    {
    }
}

/// <summary>The data-parallel program compile at W workers.</summary>
internal sealed class ParallelProgramEngine(ParallelCompiledProgram program) : IProgramEngine
{
    public string Label => $"parallel program W={program.Workers}";

    public bool HasTable(string table) => program.Inputs.ContainsKey(table);

    public void Push(string table, IReadOnlyList<(object?[] Row, long Weight)> changes) => program.Table(table).Push(changes);

    public void PushArrow(string table, RecordBatch batch, long[] weights) => program.Table(table).PushArrow(batch, weights);

    public void Step() => program.Step();

    public SortedDictionary<string, long> View(string view) => Cells.Canonical(program.Outputs[view].CurrentView);

    public SortedDictionary<string, long> Errors() => Cells.Canonical(program.Outputs[ErrorView.Name].CurrentView);

    public void Dispose() => program.Dispose();
}

/// <summary>The data-parallel program compile in the groups of a simulated cluster (docs/design-distributed.md, D14). A push
/// goes to every group, which must all take it, or all reject it alike.</summary>
/// <param name="restart">Makes the cluster's next life, on the same network. A tick that a fault of the network fails is then run by that,
/// after all the ticks before it; null: no fault is to fail one.</param>
internal sealed class ClusterProgramEngine(SimulatedCluster cluster, Func<SimulatedCluster>? restart = null) : IProgramEngine
{
    private readonly List<Action<ParallelCompiledProgram>> _pushed = []; // for the tick to come
    private readonly List<List<Action<ParallelCompiledProgram>>> _ticks = [];

    public string Label => $"cluster program {cluster.Placement}";

    public bool HasTable(string table) => cluster.Programs[0].Inputs.ContainsKey(table);

    public void Push(string table, IReadOnlyList<(object?[] Row, long Weight)> changes) => ToAll(p => p.Table(table).Push(changes));

    public void PushArrow(string table, RecordBatch batch, long[] weights) => ToAll(p => p.Table(table).PushArrow(batch, weights));

    private void ToAll(Action<ParallelCompiledProgram> push)
    {
        var said = new List<Exception?>();
        foreach (var p in cluster.Programs)
        {
            try
            {
                push(p);
                said.Add(null);
            }
            catch (InputContractException e)
            {
                said.Add(e);
            }
        }

        if (said.Select(e => e?.Message).Distinct().Count() > 1)
        {
            throw new InvalidOperationException($"the groups took a push differently: {string.Join("; ", said.Select(e => e?.Message ?? "taken"))}");
        }

        if (said[0] is { } rejected)
        {
            throw rejected;
        }

        _pushed.Add(push);
    }

    public void Step()
    {
        _ticks.Add([.. _pushed]);
        _pushed.Clear();
        try
        {
            Tick();
        }
        catch (Exception e) when (restart is not null && cluster.Incarnation == 1 && Injected(e))
        {
            if (!cluster.Programs.All(p => p.Circuit.Fault is not null))
            {
                throw new InvalidOperationException("a group outlived the cluster", e);
            }

            cluster.Dispose();
            cluster = restart!();
            foreach (var tick in _ticks)
            {
                tick.ForEach(cluster.Push);
                Tick();
            }
        }
    }

    // One of the cluster's ticks. A group's error that came over a connection is only words: thrown is the one that the group has, if it reads the same.
    private void Tick()
    {
        try
        {
            cluster.Step();
        }
        catch (GroupFailedException e) when (e.InnerException is RemoteFailureException said && cluster.Failure(e.Group) is { } own
            && SimulatedCluster.Root(own) is var root && root.GetType().Name == said.Type && root.Message == said.Message)
        {
            System.Runtime.ExceptionServices.ExceptionDispatchInfo.Throw(root);
        }
    }

    // The failure that the network's fault must lead to. Any other, or one in the next life, which has none, is a bug.
    private bool Injected(Exception e) => e switch
    {
        GroupFailedException { InnerException.Message: var why } when why.StartsWith("its process ended", StringComparison.Ordinal) => Interlocked.Read(ref cluster.Network.Crashes) > 0,
        GroupCrashedException => Interlocked.Read(ref cluster.Network.Crashes) > 0,
        DbspHangException => Interlocked.Read(ref cluster.Network.Lost) > 0 && e.Message.Contains(" was lost: ", StringComparison.Ordinal),
        _ => false,
    };

    public SortedDictionary<string, long> View(string view) => Cells.Canonical(cluster.CurrentView(view));

    public SortedDictionary<string, long> Errors() => View(ErrorView.Name);

    public void Dispose() => cluster.Dispose();
}

/// <summary>
/// The single-query compiles, one compiled query per view (each view's <see cref="ProgramView.OracleSql"/>,
/// so a second view inlines the first as a CTE): output deltas are summed into the view.
/// </summary>
internal sealed class SingleQueryEngine : IProgramEngine
{
    private readonly List<(string View, IQueryHandle Query, SortedDictionary<string, long> Integrated, SortedDictionary<string, long> Errors)> _views = [];

    private SingleQueryEngine(string label) => Label = label;

    /// <summary>The kinds of single-query compile.</summary>
    internal enum Kind
    {
        Structural,
        Typed,
        ParallelStructural,
        ParallelTyped,
    }

    public string Label { get; }

    /// <summary>Compile every view with <paramref name="kind"/>, or null when the compile refuses one
    /// (a typed or parallel compile that does not cover the plan: the caller falls back, as production does).</summary>
    public static SingleQueryEngine? TryCreate(RandomProgram program, Kind kind, int workers, bool optimize = true)
    {
        var label = kind switch
        {
            Kind.Structural => "single query",
            Kind.Typed => "typed query",
            Kind.ParallelStructural => $"parallel query W={workers}",
            _ => $"parallel typed query W={workers}",
        };
        var engine = new SingleQueryEngine(label);
        try
        {
            foreach (var view in program.Views)
            {
                var resolved = Resolve(program.Family.Ddl, view.OracleSql, program.Family.Dialect);
                var plan = optimize ? PlanOptimizer.Optimize(resolved) : resolved;
                IQueryHandle? handle = kind switch
                {
                    Kind.Structural => new StructuralHandle(PlanToCircuit.Compile(plan)),
                    Kind.Typed => TypedPlanCompiler.TryCompile(plan, out var t) ? new TypedHandle(t!) : null,
                    Kind.ParallelStructural => PlanToCircuit.TryCompileParallel(plan, workers, out var p) ? new ParallelStructuralHandle(p!) : null,
                    _ => TypedPlanCompiler.TryCompileParallel(plan, workers, out var pt) ? new ParallelTypedHandle(pt!) : null,
                };
                if (handle is null)
                {
                    engine.Dispose();
                    return null;
                }

                engine._views.Add((view.Name, handle, new SortedDictionary<string, long>(StringComparer.Ordinal), new SortedDictionary<string, long>(StringComparer.Ordinal)));
            }

            return engine;
        }
        catch
        {
            engine.Dispose();
            throw;
        }
    }

    /// <param name="dialect">The dialect to resolve under; null keeps the ambient one
    /// (<see cref="SqlDialectMode"/>), which a caller may have set around the whole test.</param>
    internal static LogicalPlan Resolve(IEnumerable<string> ddl, string sql, SqlDialect? dialect = null)
    {
        var prior = SqlDialectMode.Dialect;
        SqlDialectMode.Dialect = dialect ?? prior;
        try
        {
            var resolver = new Resolver(new Catalog());
            foreach (var s in ddl)
            {
                resolver.Resolve(Parser.ParseStatement(s));
            }

            return ((SelectPlan)resolver.Resolve(Parser.ParseStatement(sql))).Query;
        }
        finally
        {
            SqlDialectMode.Dialect = prior;
        }
    }

    public bool HasTable(string table) => _views.Any(v => v.Query.HasTable(table));

    public void Push(string table, IReadOnlyList<(object?[] Row, long Weight)> changes)
    {
        // Pushed to every query that reads the table. A rejection is the same in each (the check
        // runs before anything reaches a circuit), so the first one stops the push.
        foreach (var v in _views.Where(v => v.Query.HasTable(table)))
        {
            v.Query.Push(table, changes);
        }
    }

    public void PushArrow(string table, RecordBatch batch, long[] weights)
    {
        foreach (var v in _views.Where(v => v.Query.HasTable(table)))
        {
            v.Query.PushArrow(table, batch, weights);
        }
    }

    public void Step()
    {
        foreach (var v in _views)
        {
            v.Query.Step();
            Cells.AddInto(v.Integrated, v.Query.Delta());
            Cells.AddInto(v.Errors, v.Query.ErrorDelta());
        }
    }

    // Each query logs the bad rows of the tables it reads, so a table two queries read has its rows
    // in both, the same: one copy each (the larger count, which is the same in both).
    public SortedDictionary<string, long> Errors()
    {
        var all = new SortedDictionary<string, long>(StringComparer.Ordinal);
        foreach (var v in _views)
        {
            foreach (var (k, w) in v.Errors)
            {
                all[k] = Math.Max(all.GetValueOrDefault(k), w);
            }
        }

        return all;
    }

    public SortedDictionary<string, long> View(string view) =>
        new(_views.Single(v => v.View == view).Integrated, StringComparer.Ordinal);

    public void Dispose()
    {
        foreach (var v in _views)
        {
            v.Query.Dispose();
        }
    }

    private interface IQueryHandle : IDisposable
    {
        bool HasTable(string table);

        void Push(string table, IReadOnlyList<(object?[] Row, long Weight)> changes);

        void PushArrow(string table, RecordBatch batch, long[] weights);

        void Step();

        SortedDictionary<string, long> Delta();

        SortedDictionary<string, long> ErrorDelta();
    }

    private sealed class StructuralHandle(CompiledQuery q) : IQueryHandle
    {
        public bool HasTable(string table) => q.Inputs.ContainsKey(table);

        public void Push(string table, IReadOnlyList<(object?[] Row, long Weight)> changes) => q.Table(table).Push(changes);

        public void PushArrow(string table, RecordBatch batch, long[] weights) => q.Table(table).PushArrow(batch, weights);

        public void Step() => q.Step();

        public SortedDictionary<string, long> Delta() => Cells.Canonical(q.Current);

        public SortedDictionary<string, long> ErrorDelta() => Cells.Canonical(q.Errors);

        public void Dispose()
        {
        }
    }

    private sealed class TypedHandle(TypedCompiledQuery q) : IQueryHandle
    {
        public bool HasTable(string table) => q.Inputs.ContainsKey(table);

        public void Push(string table, IReadOnlyList<(object?[] Row, long Weight)> changes) => q.Table(table).Push(changes);

        public void PushArrow(string table, RecordBatch batch, long[] weights) => q.Table(table).PushArrow(batch, weights);

        public void Step() => q.Step();

        public SortedDictionary<string, long> Delta() => Cells.Canonical(q.Current);

        public SortedDictionary<string, long> ErrorDelta() => Cells.Canonical(q.Errors);

        public void Dispose()
        {
        }
    }

    private sealed class ParallelStructuralHandle(ParallelStructuralCompiledQuery q) : IQueryHandle
    {
        public bool HasTable(string table) => q.Inputs.ContainsKey(table);

        public void Push(string table, IReadOnlyList<(object?[] Row, long Weight)> changes) => q.Table(table).Push(changes);

        public void PushArrow(string table, RecordBatch batch, long[] weights) => q.Table(table).PushArrow(batch, weights);

        public void Step() => q.Step();

        public SortedDictionary<string, long> Delta() => Cells.Canonical(q.Current);

        public SortedDictionary<string, long> ErrorDelta() => Cells.Canonical(q.Errors);

        public void Dispose() => q.Dispose();
    }

    private sealed class ParallelTypedHandle(ParallelTypedCompiledQuery q) : IQueryHandle
    {
        public bool HasTable(string table) => q.Inputs.ContainsKey(table);

        public void Push(string table, IReadOnlyList<(object?[] Row, long Weight)> changes) => q.Table(table).Push(changes);

        public void PushArrow(string table, RecordBatch batch, long[] weights) => q.Table(table).PushArrow(batch, weights);

        public void Step() => q.Step();

        public SortedDictionary<string, long> Delta() => Cells.Canonical(q.Current);

        public SortedDictionary<string, long> ErrorDelta() => Cells.Canonical(q.Errors);

        public void Dispose() => q.Dispose();
    }
}

/// <summary>
/// The batch oracle: <see cref="BatchPlanEvaluator"/> over the net contents of every table (the
/// accepted pushes only), recomputed from scratch after every tick. It evaluates each view's
/// unoptimized plan, so the optimizer is under test too.
/// </summary>
internal sealed class BatchOracle
{
    private readonly RandomProgram _program;
    private readonly Dictionary<string, LogicalPlan> _plans = new(StringComparer.Ordinal);
    private readonly Dictionary<string, LogicalPlan> _optimized = new(StringComparer.Ordinal);
    private readonly Dictionary<string, ZSet<StructuralRow, Z64>> _state = new(StringComparer.Ordinal);

    public BatchOracle(RandomProgram program)
    {
        _program = program;
        foreach (var v in program.Views)
        {
            _plans[v.Name] = SingleQueryEngine.Resolve(program.Family.Ddl, v.OracleSql, program.Family.Dialect);
        }

        foreach (var t in new[] { "a", "b", "c", "d" })
        {
            _state[t] = ZSet<StructuralRow, Z64>.Empty;
        }
    }

    public void Push(string table, IReadOnlyList<(object?[] Row, long Weight)> changes)
    {
        var b = new ZSetBuilder<StructuralRow, Z64>();
        foreach (var (row, w) in changes)
        {
            b.Add(new StructuralRow(DbspNet.Tests.Sql.SqlTestHelpers.EncodeStrings(row)), new Z64(w));
        }

        _state[table] += b.Build();
    }

    public SortedDictionary<string, long> View(string view) => Cells.Canonical(Evaluate(view));

    /// <summary>The view's rows over the current tables, as the evaluator returns them.</summary>
    public ZSet<StructuralRow, Z64> Evaluate(string view)
    {
        var ctx = new BatchEvalContext(
            new Dictionary<string, ZSet<StructuralRow, Z64>>(_state, StringComparer.Ordinal),
            new Dictionary<CteRef, ZSet<StructuralRow, Z64>>());
        return BatchPlanEvaluator.Evaluate(_plans[view], ctx);
    }

    /// <summary>The view's rows over the current tables, evaluated from its <em>optimized</em> plan:
    /// what the engines run. Where a raising expression is evaluated depends on the optimizer (a
    /// filter pushed below a join meets rows the join would drop), and SQL leaves that order to the
    /// implementation, so an error that only this evaluation raises is the engines' to raise. The CTE
    /// bodies (a view over a view inlines one) are optimized too, as the engines compile them.</summary>
    public ZSet<StructuralRow, Z64> EvaluateOptimized(string view)
    {
        if (!_optimized.TryGetValue(view, out var plan))
        {
            plan = PlanOptimizer.Optimize(_plans[view]);
            _optimized[view] = plan;
        }

        var ctx = new BatchEvalContext(
            new Dictionary<string, ZSet<StructuralRow, Z64>>(_state, StringComparer.Ordinal),
            new Dictionary<CteRef, ZSet<StructuralRow, Z64>>(),
            optimizeCtes: true);
        return BatchPlanEvaluator.Evaluate(plan, ctx);
    }

    /// <summary>The view's output schema (its columns' SQL types).</summary>
    public Schema Schema(string view) => _plans[view].Schema;

    public IEnumerable<string> Views => _program.Views.Select(v => v.Name);
}
