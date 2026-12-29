// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System;
using System.Collections.Generic;
using DbspNet.Core.Circuit;
using DbspNet.Sql.Plan;
using DbspNet.Sql.TypeSystem;
using SqlParser = DbspNet.Sql.Parser.Parser;

namespace DbspNet.Sql.Compiler;

/// <summary>
/// Front-end for compiling a multi-statement SQL <b>program</b> (a DAG of
/// <c>CREATE TABLE</c> sources and <c>CREATE VIEW</c> definitions, in dependency order)
/// into a single <see cref="CompiledProgram"/>. Resolves each statement against a shared
/// catalog, registering every view's output schema so later views can reference it, then
/// hands the resolved tables + views to <see cref="PlanToCircuit.CompileProgram"/>.
/// </summary>
public static class SqlProgram
{
    /// <summary>
    /// Compile <paramref name="statements"/> (each a <c>CREATE TABLE</c> or
    /// <c>CREATE VIEW</c>, in dependency order) into a program. <paramref name="outputViews"/>
    /// names the views to materialise as outputs (the rest are internal, shared streams).
    /// </summary>
    public static CompiledProgram Compile(
        IReadOnlyList<string> statements,
        ISet<string> outputViews,
        ISqlSnapshotCodecs? snapshotCodecs = null,
        CompileOptions? options = null,
        bool numericStringCoercion = false,
        NullCollation nullCollation = NullCollation.High,
        SqlDialect dialect = SqlDialect.Default)
    {
        // The ingest-error policy is read once and pinned: a recovery rebuilds under the same one.
        options = PinIngestErrors(options);
        var resolved = Resolve(statements, outputViews, numericStringCoercion, nullCollation, dialect);
        var program = PlanToCircuit.CompileProgram(
            resolved.Tables, resolved.Views, snapshotCodecs, options, resolved.ErrorViewOutput);

        // The inputs, copied: a recovery compiles again from exactly these (docs/design-robustness.md, Phase 3).
        var sql = statements.ToArray();
        var views = OutputNames(resolved);
        program.Rebuild = () => Compile(sql, views, snapshotCodecs, options, numericStringCoercion, nullCollation, dialect);
        return program;
    }

    // The output views as the program names them, matched as the caller's set matched them (its
    // comparer may ignore case): a rebuild must select exactly the same views.
    private static HashSet<string> OutputNames(ResolvedProgram resolved)
    {
        var names = new HashSet<string>(resolved.Views.Where(v => v.IsOutput).Select(v => v.ViewName), StringComparer.Ordinal);
        if (resolved.ErrorViewOutput)
        {
            names.Add(ErrorView.Name);
        }

        return names;
    }

    private static CompileOptions PinIngestErrors(CompileOptions? options)
    {
        options ??= CompileOptions.Default;
        return options.IngestErrors is null ? options with { IngestErrors = options.ResolvedIngestErrors } : options;
    }

    /// <summary>
    /// Data-parallel compile of a program onto <paramref name="workers"/> replicas
    /// (Increment 2, docs/design-structural-parallel.md). Returns <c>false</c> —
    /// and the caller should fall back to <see cref="Compile"/> — when any
    /// reachable view uses a construct the exchange-insertion pass cannot shard
    /// soundly. Pass <paramref name="snapshotCodecs"/> to make the replicas'
    /// stateful operators snapshot-capable (checkpoint with
    /// <c>ParallelSnapshot.WriteAsync</c>); see
    /// <see cref="PlanToCircuit.TryCompileProgramParallel"/> for what the parallel
    /// checkpoint does and does not cover.
    /// </summary>
    public static bool TryCompileParallel(
        IReadOnlyList<string> statements,
        ISet<string> outputViews,
        int workers,
        out ParallelCompiledProgram? compiled,
        ISqlSnapshotCodecs? snapshotCodecs = null,
        CompileOptions? options = null,
        bool numericStringCoercion = false,
        NullCollation nullCollation = NullCollation.High,
        SqlDialect dialect = SqlDialect.Default) =>
        TryCompileParallel(
            statements, outputViews, ExecutionShape.OfWorkers(workers), out compiled, snapshotCodecs, options,
            numericStringCoercion, nullCollation, dialect);

    internal static bool TryCompileParallel(
        IReadOnlyList<string> statements,
        ISet<string> outputViews,
        ExecutionShape shape,
        out ParallelCompiledProgram? compiled,
        ISqlSnapshotCodecs? snapshotCodecs = null,
        CompileOptions? options = null,
        bool numericStringCoercion = false,
        NullCollation nullCollation = NullCollation.High,
        SqlDialect dialect = SqlDialect.Default)
    {
        options = PinIngestErrors(options);
        var resolved = Resolve(statements, outputViews, numericStringCoercion, nullCollation, dialect);
        if (!PlanToCircuit.TryCompileProgramParallel(
                resolved.Tables, resolved.Views, shape, out compiled, snapshotCodecs, options, resolved.ErrorViewOutput))
        {
            return false;
        }

        if (shape.Cluster is not null)
        {
            compiled!.Circuit.BuildSettings =
                [.. CompileSettings.Resolve(numericStringCoercion, nullCollation, dialect), .. compiled.Circuit.BuildSettings];
        }

        var sql = statements.ToArray();
        var views = OutputNames(resolved);
        compiled!.Rebuild = () =>
            TryCompileParallel(sql, views, shape, out var again, snapshotCodecs, options, numericStringCoercion, nullCollation, dialect)
                ? again!
                : throw new InvalidOperationException("the program no longer compiles in parallel");
        return true;
    }

    /// <summary>
    /// Why <see cref="TryCompileParallel"/> would refuse this program: every view reachable
    /// from <paramref name="outputViews"/> that the parallel compile cannot shard, with each
    /// blocking construct described in SQL terms. Empty when every reachable view shards.
    /// For logging a serial fallback; it does not compile anything.
    /// </summary>
    public static IReadOnlyList<(string View, IReadOnlyList<string> Blockers)> ParallelBlockers(
        IReadOnlyList<string> statements,
        ISet<string> outputViews,
        CompileOptions? options = null,
        bool numericStringCoercion = false,
        NullCollation nullCollation = NullCollation.High,
        SqlDialect dialect = SqlDialect.Default)
    {
        var resolved = Resolve(statements, outputViews, numericStringCoercion, nullCollation, dialect);
        return PlanToCircuit.ProgramParallelBlockers(resolved.Views, options);
    }

    /// <summary>
    /// Resolve (without compiling) — parse each statement against a shared catalog,
    /// registering each view's schema so later views resolve references to it. Exposed so
    /// callers (and tests) can inspect the resolved plans before / instead of compiling.
    /// <paramref name="numericStringCoercion"/> enables implicit numeric↔string comparison
    /// coercion for the whole program (the ivm-bench / Spark / DuckDB / Feldera behaviour;
    /// off = PostgreSQL-faithful). <paramref name="nullCollation"/> selects the default NULL
    /// placement for a bare <c>ORDER BY</c> key (<see cref="NullCollation.High"/> =
    /// PostgreSQL's default; <see cref="NullCollation.Low"/> = Calcite/Feldera;
    /// <see cref="NullCollation.Last"/> = DuckDB's).
    /// <paramref name="dialect"/> selects the implementation-defined behaviours (epoch-cast
    /// unit, DECIMAL division rounding, AVG of an integer); see <see cref="SqlDialect"/>.
    /// </summary>
    public static ResolvedProgram Resolve(
        IReadOnlyList<string> statements,
        ISet<string> outputViews,
        bool numericStringCoercion = false,
        NullCollation nullCollation = NullCollation.High,
        SqlDialect dialect = SqlDialect.Default)
    {
        ArgumentNullException.ThrowIfNull(statements);
        ArgumentNullException.ThrowIfNull(outputViews);

        var previousCoercion = NumericStringCoercionMode.Enabled;
        var previousCollation = NullCollationMode.Collation;
        var previousDialect = SqlDialectMode.Dialect;
        NumericStringCoercionMode.Enabled = numericStringCoercion;
        NullCollationMode.Collation = nullCollation;
        SqlDialectMode.Dialect = dialect;
        try
        {
            return ResolveCore(statements, outputViews);
        }
        finally
        {
            NumericStringCoercionMode.Enabled = previousCoercion;
            NullCollationMode.Collation = previousCollation;
            SqlDialectMode.Dialect = previousDialect;
        }
    }

    private static ResolvedProgram ResolveCore(IReadOnlyList<string> statements, ISet<string> outputViews)
    {
        var catalog = new Catalog();

        // The built-in error_view (docs/design-data-errors.md): every program has it, so a view may
        // read it; no statement may declare it.
        catalog.Register(ErrorView.Name, ErrorView.Schema, appendOnly: true);
        var resolver = new Resolver(catalog);
        var tables = new List<CreateTablePlan>();
        var views = new List<ProgramView>();

        foreach (var sql in statements)
        {
            var plan = resolver.Resolve(SqlParser.ParseStatement(sql));
            var declared = (plan as CreateTablePlan)?.TableName ?? (plan as CreateViewPlan)?.ViewName;
            if (declared is not null && ErrorView.IsReserved(declared))
            {
                throw new ArgumentException(
                    $"'{declared}' is reserved: every program has the built-in {ErrorView.Name} (docs/design-data-errors.md)");
            }

            switch (plan)
            {
                case CreateTablePlan table:
                    // ResolveCreateTable already registered the table in the catalog.
                    tables.Add(table);
                    break;

                case CreateViewPlan viewPlan:
                    // Register the view's output schema so downstream views resolve
                    // `FROM <view>` (the resolver treats it as a table).
                    catalog.Register(viewPlan.ViewName, viewPlan.Query.Schema);
                    views.Add(new ProgramView(
                        viewPlan.ViewName, viewPlan.Query, outputViews.Contains(viewPlan.ViewName)));
                    break;

                default:
                    throw new ArgumentException(
                        $"a program statement must be CREATE TABLE or CREATE VIEW, got {plan.GetType().Name}");
            }
        }

        return new ResolvedProgram(tables, views) { ErrorViewOutput = outputViews.Contains(ErrorView.Name) };
    }
}

/// <summary>A resolved program: source tables and views (in dependency order).</summary>
public sealed record ResolvedProgram(
    IReadOnlyList<CreateTablePlan> Tables, IReadOnlyList<ProgramView> Views)
{
    /// <summary>Whether the built-in <c>error_view</c> is one of the outputs.</summary>
    public bool ErrorViewOutput { get; init; }
}
