// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Collections.Generic;
using System.Linq;
using DbspNet.Core.Algebra;
using DbspNet.Core.Circuit;
using DbspNet.Core.Collections;
using DbspNet.Core.Operators.Linear;
using DbspNet.Core.Operators.Nested;
using DbspNet.Core.Operators.Stateful;
using DbspNet.Core.Operators.Stateful.Aggregators;
using DbspNet.Core.Operators.Stateful.Blocks;
using DbspNet.Core.Operators.Stateful.Spine;
using DbspNet.Sql.Expressions;
using DbspNet.Sql.Plan;
using DbspNet.Sql.TypeSystem;

namespace DbspNet.Sql.Compiler;

/// <summary>
/// Walks a <see cref="LogicalPlan"/> and emits an equivalent
/// <see cref="RootCircuit"/>. Every plan node maps to a small handful of
/// <c>DbspNet.Core</c> operators; scalar expressions compile to LINQ-expression
/// delegates via <see cref="ExpressionCompiler"/>.
/// </summary>
/// <remarks>
/// Runtime representation at every stream: <c>ZSet&lt;StructuralRow, Z64&gt;</c>.
/// Rows are positional; NULL is <c>null</c> in the row slot. Equi-join
/// semantics drop rows whose join-key contains any NULL.
/// </remarks>
public static partial class PlanToCircuit
{
    public static CompiledQuery Compile(
        LogicalPlan plan,
        ISqlSnapshotCodecs? snapshotCodecs = null,
        CompileOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(plan);
        return CompileCore(plan, StructuralRowCodec.Instance, snapshotCodecs, options ?? CompileOptions.Default);
    }

    /// <summary>
    /// Opt-in compile path that uses a non-default <see cref="IRowCodec{TRow}"/>
    /// for every stage's output row construction. Used by benchmarks /
    /// experiments to evaluate alternative row representations against the
    /// baseline.
    /// </summary>
    public static CompiledQuery Compile(LogicalPlan plan, IRowCodec<StructuralRow> codec)
    {
        ArgumentNullException.ThrowIfNull(plan);
        ArgumentNullException.ThrowIfNull(codec);
        return CompileCore(plan, codec, snapshotCodecs: null, CompileOptions.Default);
    }

    /// <summary>
    /// Opt-in compile path with both explicit <see cref="CompileOptions"/> and a
    /// non-default <see cref="IRowCodec{TRow}"/>. A non-default codec already pins
    /// the structural pipeline, so this is the apples-to-apples way to A/B a
    /// compile option (e.g. <see cref="CompileOptions.ShareArrangements"/>) on the
    /// structural path with the codec held fixed across arms. Options precede the
    /// codec to disambiguate from
    /// <see cref="Compile(LogicalPlan, ISqlSnapshotCodecs, CompileOptions)"/>.
    /// </summary>
    public static CompiledQuery Compile(LogicalPlan plan, CompileOptions options, IRowCodec<StructuralRow> codec)
    {
        ArgumentNullException.ThrowIfNull(plan);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(codec);
        return CompileCore(plan, codec, snapshotCodecs: null, options);
    }

    public static CompiledQuery Compile(CreateViewPlan view)
    {
        ArgumentNullException.ThrowIfNull(view);
        return CompileCore(view.Query, StructuralRowCodec.Instance, snapshotCodecs: null, CompileOptions.Default);
    }

    /// <summary>The logical port name the parallel single-query build wires its result to.</summary>
    private const string ParallelResultPort = "$result";

    /// <summary>
    /// Data-parallel compile of a single query onto a <see cref="ParallelCircuit"/>
    /// of <paramref name="workers"/> replicas: the same structural graph runs on
    /// every worker, key-sensitive operators re-shard by their key so equal keys
    /// co-locate, table inputs are sharded by whole-row hash, and the output is
    /// gathered (Z-set sum). The observable result equals the single-circuit
    /// <see cref="Compile(LogicalPlan, ISqlSnapshotCodecs, CompileOptions)"/> for
    /// every W (docs/design-structural-parallel.md). Returns <c>false</c> (and the
    /// caller should fall back to the serial compile) when the plan uses a
    /// construct this pass does not shard soundly — a broadcast / correlated /
    /// scalar-subquery join, a semi-join, a global (un-partitioned) window or
    /// top-K / rank, a set difference, a recursive CTE, a temporal filter, a
    /// LATENESS-GC'd input, or a partition key outside the stable-hash surface.
    /// </summary>
    /// <remarks>
    /// At <paramref name="workers"/> == 1 the emitted graph is byte-identical to
    /// the serial circuit (every <c>Exchange*</c> degrades to the same
    /// <c>GroupProject</c>), which the correctness oracle relies on as a free
    /// structural-identity regression guard.
    /// </remarks>
    public static bool TryCompileParallel(
        LogicalPlan plan,
        int workers,
        out ParallelStructuralCompiledQuery? compiled,
        ISqlSnapshotCodecs? snapshotCodecs = null,
        CompileOptions? options = null) =>
        TryCompileParallel(
            plan, ExecutionShape.OfWorkers(workers), out compiled, snapshotCodecs, options, StructuralRowCodec.Instance);

    /// <summary><see cref="TryCompileParallel(LogicalPlan, int, out ParallelStructuralCompiledQuery?, ISqlSnapshotCodecs?, CompileOptions?)"/>
    /// under another row codec (tests: a recording codec sees every row the circuit and its inputs
    /// build).</summary>
    internal static bool TryCompileParallel(
        LogicalPlan plan,
        ExecutionShape shape,
        out ParallelStructuralCompiledQuery? compiled,
        ISqlSnapshotCodecs? snapshotCodecs,
        CompileOptions? options,
        IRowCodec<StructuralRow> codec)
    {
        ArgumentNullException.ThrowIfNull(plan);
        ArgumentNullException.ThrowIfNull(shape);
        compiled = null;
        options ??= CompileOptions.Default;
        CompileSettings.RequireComparable(shape, options);

        var (tables, temporalFrontierSpecs) = CollectScans(plan);

        // Refuse any plan node the pass cannot shard soundly; the caller falls back
        // to the serial single circuit. LATENESS is supported (each replica enforces
        // it against the global frontier), and so are temporal filters: the logical
        // clock is the same on every replica and the filter is per row
        // (docs/design-parallel-frontier.md).
        if (!CanCompileParallel(plan))
        {
            return false;
        }

        var monotonicity = MonotonicityAnalyzer.Analyze(plan);
        var tableSchemas = tables.ToDictionary(kv => kv.Key, kv => kv.Value.Schema, StringComparer.Ordinal);
        var emptyShareable = (IReadOnlySet<ArrangementKey>)
            System.Collections.Immutable.ImmutableHashSet<ArrangementKey>.Empty;

        var inputSchemas = new Dictionary<string, Schema>(StringComparer.Ordinal);
        var appendOnly = new HashSet<string>(StringComparer.Ordinal);

        // The query's error_view rows, as CompileCore's: a sharded input of their own and each
        // replica's LATENESS drops, read back through named output ports (no operator).
        var errors = new IngestErrorSink(options.ResolvedIngestErrors);
        var late = new List<LateSource>();
        var lateNames = new List<(LateSource Source, string Port)>();

        var prevStagingCapacity = SpineStagingConfig.Capacity;
        SpineStagingConfig.Capacity = options.TraceFamily == TraceFamily.Spine ? options.SpineStagingCapacity : 0;
        ParallelCircuit circuit;
        try
        {
            circuit = ParallelCircuit.Build(shape, builder =>
            {
                var first = builder.IsFirstReplica;
                var replicaLate = new List<LateSource>();
                var streams = new Dictionary<string, Stream<ZSet<StructuralRow, Z64>>>(StringComparer.Ordinal);

                // This replica's own frontiers: the build closure runs once per replica, so each
                // gets its own LatenessOperators and MutableFrontiers, kept equal across replicas by
                // the step-boundary global max.
                var frontiers = new Dictionary<LatenessSource, IFrontier>();
                var ctx = new CompileContext(
                    builder.Workers, streams, tableSchemas, codec, snapshotCodecs, options, monotonicity,
                    frontiers, emptyShareable, options.RelationRowCounts)
                {
                    SharedPlans = SharedPlanNodes(plan),
                };

                foreach (var (name, info) in tables)
                {
                    // Named input port so ShardedInput can find each replica's copy.
                    var (_, stream) = builder.ZSetInput<StructuralRow, Z64>(name);
                    stream = EnforceDeclaredLateness(
                        builder, stream, name, info.Lateness, frontiers, schema: info.Schema, late: replicaLate);
                    streams[name] = stream;
                    inputSchemas[name] = info.Schema;
                    if (info.AppendOnly)
                    {
                        appendOnly.Add(name);
                    }

                    // The input is split by whole-row hash, so equal rows co-locate:
                    // the scan stream is shard-disjoint (not usefully key-partitioned).
                    ctx.SetPartition(stream, new PartitionInfo(ShardDisjoint: true, PartitionKey: null));
                    ctx.WholeRowStreams[stream] = info.Schema;
                }

                RegisterTemporalFrontiers(builder, temporalFrontierSpecs, frontiers);
                var queryStream = CompilePlan(builder, plan, ctx);
                builder.Output(queryStream, ParallelResultPort);

                var (_, errorStream) = builder.ZSetInput<StructuralRow, Z64>(ErrorView.Name);
                builder.Output(errorStream, ErrorView.Name + ":out");
                for (var i = 0; i < replicaLate.Count; i++)
                {
                    var port = $"{ErrorView.Name}:late:{i}";
                    builder.Output(replicaLate[i].Rows!, port);
                    if (first)
                    {
                        lateNames.Add((replicaLate[i], port));
                    }
                }

                // Every replica's drop counts read the same total over the workers: register one's.
                if (first)
                {
                    late.AddRange(replicaLate);
                }
            });
            circuit.PartitionFingerprint = StablePartitionHash.Fingerprint;
            circuit.PlanFingerprint = PlanFingerprint.OfQuery(plan);
            if (shape.Cluster is not null)
            {
                circuit.BuildSettings = CompileSettings.InForce(options);
            }
        }
        finally
        {
            SpineStagingConfig.Capacity = prevStagingCapacity;
        }

        var errorInput = circuit.ShardedInput<StructuralRow, Z64>(
            ErrorView.Name, row => StablePartitionHash.OfWholeRow(row, ErrorView.Schema));
        var errorOutput = circuit.ShardedOutput<StructuralRow, Z64>(ErrorView.Name + ":out");
        var lateOutputs = new List<(LateSource, Func<ZSet<StructuralRow, Z64>>)>();
        foreach (var (source, port) in lateNames)
        {
            var handle = circuit.ShardedOutput<StructuralRow, Z64>(port);
            lateOutputs.Add((source, () => handle.Current));
        }

        WireErrorSink(errors, errorInput.Push, errorInput.Discard, late);

        var inputs = new Dictionary<string, ShardedTableInput>(StringComparer.Ordinal);
        foreach (var (name, schema) in inputSchemas)
        {
            var handle = circuit.ShardedInput<StructuralRow, Z64>(
                name, row => StablePartitionHash.OfWholeRow(row, schema));
            inputs[name] = new ShardedTableInput(handle, schema, codec, name, appendOnly.Contains(name), errors);
        }

        var output = circuit.ShardedOutput<StructuralRow, Z64>(ParallelResultPort);
        compiled = new ParallelStructuralCompiledQuery(circuit, inputs, output, plan.Schema)
        {
            ErrorRows = new QueryErrorRows(() => errorOutput.Current, lateOutputs),
            ErrorSink = errors,
        };
        return true;
    }

    /// <summary>A table's declared LATENESS bounds by column index, or null if it declares none.</summary>
    private static IReadOnlyDictionary<int, long>? DeclaredLateness(Schema schema)
    {
        Dictionary<int, long>? result = null;
        for (var c = 0; c < schema.Count; c++)
        {
            if (schema.Columns[c].Lateness is { } bound)
            {
                (result ??= [])[c] = bound;
            }
        }

        return result;
    }

    /// <summary>
    /// Interpose one EnforceLateness operator per declared LATENESS column of <paramref name="table"/>
    /// on its input stream: each drops late rows and advances a frontier, registered in
    /// <paramref name="frontiers"/>, that downstream stateful operators GC against. Shared by the
    /// serial and parallel compiles; on a parallel build each operator also joins the step-boundary
    /// global max (docs/design-parallel-frontier.md), and <paramref name="reshard"/> records its
    /// <c>frontier.bin</c> as identical on every worker.
    /// </summary>
    private static Stream<ZSet<StructuralRow, Z64>> EnforceDeclaredLateness(
        CircuitBuilder builder,
        Stream<ZSet<StructuralRow, Z64>> stream,
        string table,
        IReadOnlyDictionary<int, long>? lateness,
        Dictionary<LatenessSource, IFrontier> frontiers,
        ReshardRecorder? reshard = null,
        Schema? schema = null,
        List<LateSource>? late = null,
        bool lateRows = true)
    {
        if (lateness is null)
        {
            return stream;
        }

        foreach (var (column, bound) in lateness)
        {
            var index = column;
            var frontier = new MutableFrontier();
            var mark = ReshardRecorder.Mark(builder);
            if (late is not null && schema is not null)
            {
                // The same LatenessOperator, also handing over its drop count (/stats) and, when
                // something reads error_view (lateRows), the rows it drops: else it keeps no copy.
                var (output, rows, dropped) = builder.EnforceLatenessWithLate(
                    stream, row => MonotoneKey.Extract(row[index]), bound, frontier, lateRows);
                stream = output;
                late.Add(new LateSource(table, schema[index].Name, schema, rows, dropped));
            }
            else
            {
                stream = builder.EnforceLateness(stream, row => MonotoneKey.Extract(row[index]), bound, frontier);
            }

            reshard?.Record(builder, mark, new IdenticalBlobReshardFile("frontier.bin"));
            frontiers[new LatenessSource(table, column)] = frontier;
        }

        return stream;
    }

    /// <summary>
    /// Register each temporal filter's clock-driven frontier (clock − offset), keyed by its window
    /// (<see cref="MonotonicityAnalyzer.TemporalSourceOf"/>), so downstream stateful operators GC
    /// the same way they do for a declared LATENESS column. A source already registered is the same
    /// window, so the same value: registering it once is enough. On a parallel build every replica
    /// reads its own copy of the clock, which <c>ParallelCircuit.AdvanceTime</c> sets identically.
    /// </summary>
    private static void RegisterTemporalFrontiers(
        CircuitBuilder builder,
        IEnumerable<TemporalFrontierSpec> specs,
        Dictionary<LatenessSource, IFrontier> frontiers)
    {
        foreach (var spec in specs)
        {
            if (!frontiers.ContainsKey(spec.Source))
            {
                frontiers[spec.Source] = new TransformedFrontier(
                    builder.LogicalClock,
                    ClockOffsetTransform(spec.Clock, spec.Offset, spec.CastTimestampToDate));
            }
        }
    }

    private static CompiledQuery CompileCore(
        LogicalPlan plan,
        IRowCodec<StructuralRow> codec,
        ISqlSnapshotCodecs? snapshotCodecs,
        CompileOptions options)
    {
        // Walk the plan to find every scanned table; each becomes a circuit input.
        var (tables, temporalFrontierSpecs) = CollectScans(plan);
        var hasLateness = tables.Values.Any(t => t.Lateness is { Count: > 0 });
        // An appear-only filter's frontier is read only with a LATENESS column under it, which
        // keeps the query off the typed path already; alone it must not change the path taken.
        var hasTemporalFilter = temporalFrontierSpecs.Any(s => !s.AppearOnly);
        var monotonicity = MonotonicityAnalyzer.Analyze(plan);

        RootCircuit? circuit = null;
        Dictionary<string, TableInput>? inputs = null;
        OutputHandle<ZSet<StructuralRow, Z64>>? output = null;
        IntegratedViewHandle<StructuralRow>? view = null;

        // The query's error_view rows (docs/design-data-errors.md): its ingest errors through an input
        // of their own, read back through an output port, and its LATENESS columns' dropped rows. Ports
        // only, no operator: a snapshot's operator fingerprint is what it was.
        var errors = new IngestErrorSink(options.ResolvedIngestErrors);
        var late = new List<LateSource>();
        InputHandle<ZSet<StructuralRow, Z64>>? errorInput = null;
        OutputHandle<ZSet<StructuralRow, Z64>>? errorOutput = null;
        var lateOutputs = new List<(LateSource, Func<ZSet<StructuralRow, Z64>>)>();

        // The spine memtable capacity (CompileOptions.SpineStagingCapacity) is
        // realised through the SpineStagingConfig ambient seam, which each trace
        // reads once at construction. Set it for the duration of the build (the
        // graph — and so every trace — is constructed synchronously inside
        // RootCircuit.Build) and restore it after. Flat builds force 0 (no spine
        // traces read it). See docs §11.
        var prevStagingCapacity = SpineStagingConfig.Capacity;
        SpineStagingConfig.Capacity = options.TraceFamily == TraceFamily.Spine ? options.SpineStagingCapacity : 0;
        try
        {

        circuit = RootCircuit.Build(builder =>
        {
            var streams = new Dictionary<string, Stream<ZSet<StructuralRow, Z64>>>(StringComparer.Ordinal);
            inputs = new Dictionary<string, TableInput>(StringComparer.Ordinal);
            var frontiers = new Dictionary<LatenessSource, IFrontier>();
            foreach (var (name, info) in tables)
            {
                var (handle, stream) = builder.ZSetInput<StructuralRow, Z64>();
                inputs[name] = new TableInput(handle, info.Schema, codec, name, info.AppendOnly, errors);

                // For each declared-LATENESS column, interpose an EnforceLateness
                // operator that drops late rows and advances a frontier the
                // downstream stateful operators GC against.
                streams[name] = EnforceDeclaredLateness(
                    builder, stream, name, info.Lateness, frontiers, schema: info.Schema, late: late);
            }

            (errorInput, var errorStream) = builder.ZSetInput<StructuralRow, Z64>();
            errorOutput = builder.Output(errorStream);
            foreach (var source in late)
            {
                var port = builder.Output(source.Rows!);
                lateOutputs.Add((source, () => port.Current));
            }

            RegisterTemporalFrontiers(builder, temporalFrontierSpecs, frontiers);

            // Fast path: try the typed-row pipeline first. When the
            // plan and every subexpression are within scope, the
            // internal operator stages run typed; only the input /
            // output boundaries pay a structural↔typed conversion.
            // Snapshot codecs flow through: typed stateful operators
            // wrap the SQL codec in a typed adapter that round-trips
            // typed↔structural at save/load time, so the on-disk
            // format stays compatible with the structural pipeline.
            //
            // Trace family flows through: in spine mode the typed
            // compiler dispatches to the SpineDistinct / SpineIncrementalInnerJoin
            // / SpineIncrementalLeftJoin / SpineIncrementalAggregate builders
            // instead of their flat siblings (see TypedPlanCompiler.Emit*),
            // backed by Comparer<TRow>.Default on the emitted IComparable
            // structs (see TypedRowEmitter.EmitTypedCompareTo).
            //
            // Disabled when a non-default IRowCodec<StructuralRow> is
            // supplied — the structural compile is the only path that
            // honours an alternative codec on every stage's output row.
            // Also disabled when LATENESS is present (GC is wired only on
            // the structural path — long-running bounded pipelines use
            // LATENESS structurally; the typed fast path is for short
            // queries).
            // Arrangement CSE (options.ShareArrangements) is implemented only on
            // the structural path below, so the flag also forces it: skip the
            // typed fast path when sharing is requested.
            Stream<ZSet<StructuralRow, Z64>>? queryStream = null;
            if (ReferenceEquals(codec, StructuralRowCodec.Instance)
                && !hasLateness
                && !hasTemporalFilter
                && !options.ShareArrangements)
            {
                queryStream = TypedPlanCompiler.TryCompileWithStructuralBoundary(
                    builder, plan, streams, codec, snapshotCodecs, options);
            }

            if (queryStream is null)
            {
                var tableSchemas = tables.ToDictionary(kv => kv.Key, kv => kv.Value.Schema, StringComparer.Ordinal);
                var shareable = options.ShareArrangements
                    ? CollectShareableArrangements(plan)
                    : (IReadOnlySet<ArrangementKey>)System.Collections.Immutable.ImmutableHashSet<ArrangementKey>.Empty;
                var ctx = new CompileContext(
                    builder.Workers, streams, tableSchemas, codec, snapshotCodecs, options, monotonicity, frontiers, shareable)
                {
                    SingleUseCtes = SingleUseCtes(plan),
                    SharedPlans = SharedPlanNodes(plan),
                };
                queryStream = CompilePlan(builder, plan, ctx);
            }

            // Opt-in stored output: integrate the final delta at the boundary so the
            // full materialized view is retained (and snapshot-persisted) for a
            // truncate-mode sink. The delta still flows through the returned stream,
            // so the plain OutputHandle is unchanged. See docs/design-stored-output.md.
            if (options.StoredOutput)
            {
                var viewCodec = snapshotCodecs?.CreateZSetTraceCodec(plan.Schema);
                var integrated = EmitIntegrate(builder, queryStream, plan.Schema, viewCodec, options);
                queryStream = integrated.Output;
                view = integrated.View;
            }

            output = builder.Output(queryStream);
        });
        circuit.PlanFingerprint = PlanFingerprint.OfQuery(plan);
        }
        finally
        {
            SpineStagingConfig.Capacity = prevStagingCapacity;
        }

        var queryErrorInput = errorInput!;
        WireErrorSink(errors, queryErrorInput.Push, queryErrorInput.Discard, late);
        return new CompiledQuery(circuit!, inputs!, output!, plan.Schema, view)
        {
            ErrorRows = new QueryErrorRows(() => errorOutput!.Current, lateOutputs),
            ErrorSink = errors,
        };
    }

    /// <summary>Point <paramref name="errors"/> at the circuit's error_view input and register its
    /// LATENESS drop counts.</summary>
    private static void WireErrorSink(
        IngestErrorSink errors, Action<ZSet<StructuralRow, Z64>>? push, Action? discard, IEnumerable<LateSource> late)
    {
        errors.Push = push;
        errors.Discard = discard;
        foreach (var source in late)
        {
            errors.RegisterLate(source.Table, source.Column, source.Dropped);
        }
    }

    /// <summary>
    /// Compile a whole program — <paramref name="tables"/> (<c>CREATE TABLE</c> sources)
    /// and <paramref name="views"/> (<c>CREATE VIEW</c>, in dependency order) — into a
    /// single circuit. Each table gets an input handle + stream; each view is compiled
    /// against the shared streams of the tables/views it references (so a view is computed
    /// once and shared by all its consumers), and each output view is integrated to a
    /// materialised <see cref="ProgramOutput"/>. Structural compile path (the typed fast
    /// path is single-query only); see <see cref="CompiledProgram"/>.
    /// </summary>
    public static CompiledProgram CompileProgram(
        IReadOnlyList<CreateTablePlan> tables,
        IReadOnlyList<ProgramView> views,
        ISqlSnapshotCodecs? snapshotCodecs = null,
        CompileOptions? options = null) =>
        CompileProgram(tables, views, snapshotCodecs, options, errorViewOutput: false);

    /// <param name="errorViewOutput">Materialise the built-in <c>error_view</c> as an output
    /// (<see cref="CompiledProgram.Outputs"/>), as an output view is.</param>
    internal static CompiledProgram CompileProgram(
        IReadOnlyList<CreateTablePlan> tables,
        IReadOnlyList<ProgramView> views,
        ISqlSnapshotCodecs? snapshotCodecs,
        CompileOptions? options,
        bool errorViewOutput)
    {
        ArgumentNullException.ThrowIfNull(tables);
        ArgumentNullException.ThrowIfNull(views);
        options ??= CompileOptions.Default;
        var codec = StructuralRowCodec.Instance;
        var typedViews = new List<string>();
        var fellBackViews = new List<string>();

        // Dead-view elimination: only compile views reachable from an output. A view with no
        // output connector that no output transitively references is never observed, so
        // building its stream is pure waste — and a large such view (e.g. a +stored-but-
        // unwritten fact that fans a fact table out by a dimension version count) can dominate
        // memory. `views` is in dependency order (a view after everything it references), so a
        // single backward pass marks each output and then every name it transitively scans.
        // CollectScans is the same traversal compilation resolves scans through, so the
        // reachable set is exactly what a kept view will look up in `streams`.
        var reachable = new HashSet<string>(StringComparer.Ordinal);
        for (var i = views.Count - 1; i >= 0; i--)
        {
            var v = views[i];
            if (v.IsOutput)
            {
                reachable.Add(v.ViewName);
            }

            if (reachable.Contains(v.ViewName))
            {
                foreach (var referenced in CollectScans(v.Query).Scans.Keys)
                {
                    reachable.Add(referenced);
                }
            }
        }

        // Single-use view inlining (§9.9 lever 3): a reachable, non-output view referenced
        // exactly once across the reachable views compiles in place at that reference, so its
        // trailing Filter/Project chain fuses with the consumer's instead of materialising a
        // separate stream. Off with the typed program path, whose consumers wire straight to
        // view streams.
        var inlinable = new HashSet<string>(StringComparer.Ordinal);
        if (InlineSingleUseMode.Enabled && !options.TypeEligibleProgramViews)
        {
            var refCounts = new Dictionary<string, int>(StringComparer.Ordinal);
            foreach (var v in views)
            {
                if (reachable.Contains(v.ViewName))
                {
                    foreach (var (name, count) in CountReferences(v.Query).Scans)
                    {
                        refCounts[name] = refCounts.GetValueOrDefault(name) + count;
                    }
                }
            }

            foreach (var v in views)
            {
                if (reachable.Contains(v.ViewName) && !v.IsOutput
                    && refCounts.GetValueOrDefault(v.ViewName) == 1)
                {
                    inlinable.Add(v.ViewName);
                }
            }
        }

        // Program-level dead-column liveness (opt-in): per-view live output columns,
        // used below to prune each view's plan to the columns some output / live view
        // reads (docs/design-column-liveness.md).
        var liveColumns = options.EliminateDeadColumns
            ? DbspNet.Sql.Optimizer.PlanColumnLiveness.ComputeProgramLiveColumns(views)
            : null;

        RootCircuit? circuit = null;
        Dictionary<string, TableInput>? inputs = null;
        Dictionary<string, ProgramOutput>? outputs = null;

        // error_view (docs/design-data-errors.md) is built only when something reads it: an output on
        // it, or a reachable view over it. Otherwise its rows are only counted, and the circuit (and a
        // snapshot's plan fingerprint) is what it was before error_view existed.
        var errors = new IngestErrorSink(options.ResolvedIngestErrors);
        var buildErrorView = errorViewOutput || reachable.Contains(ErrorView.Name);
        var late = new List<LateSource>();
        TableInput? errorInput = null;

        // One frontier per declared LATENESS column, shared program-wide: every view that
        // (transitively) reads the column GCs against the same frontier (issue #3).
        var frontiers = new Dictionary<LatenessSource, IFrontier>();
        var emptyShareable = (IReadOnlySet<ArrangementKey>)
            System.Collections.Immutable.ImmutableHashSet<ArrangementKey>.Empty;

        // What the snapshot's plan fingerprint covers: each compiled view's optimized plan, an inlined
        // one's too, as the parallel compile's `prepared`.
        var prepared = new List<(ProgramView View, LogicalPlan Optimized)>();
        var captured = StateAttribution.Capturing ? new List<StateAttribution.CapturedView>() : null;
        var prevStagingCapacity = SpineStagingConfig.Capacity;
        SpineStagingConfig.Capacity = options.TraceFamily == TraceFamily.Spine ? options.SpineStagingCapacity : 0;
        try
        {
            circuit = RootCircuit.Build(builder =>
            {
                // Environment: name → circuit stream (tables first, then each view as it
                // is compiled). Scans of a name resolve here, so a view reference is wired
                // to that view's already-built stream — not a fresh input.
                var streams = new Dictionary<string, Stream<ZSet<StructuralRow, Z64>>>(StringComparer.Ordinal);
                var schemas = new Dictionary<string, Schema>(StringComparer.Ordinal);
                var inlineViews = new Dictionary<string, LogicalPlan>(StringComparer.Ordinal);
                inputs = new Dictionary<string, TableInput>(StringComparer.Ordinal);
                outputs = new Dictionary<string, ProgramOutput>(StringComparer.Ordinal);

                foreach (var t in tables)
                {
                    var (handle, stream) = builder.ZSetInput<StructuralRow, Z64>();
                    inputs[t.TableName] = new TableInput(handle, t.Schema, codec, t.TableName, t.AppendOnly, errors);

                    // For each declared-LATENESS column, interpose an EnforceLateness operator
                    // that drops late rows and advances the frontier downstream stateful
                    // operators GC against — as CompileCore does. The shared table stream is
                    // the enforced one, so every view sees the same late-row drop.
                    stream = EnforceDeclaredLateness(
                        builder, stream, t.TableName, DeclaredLateness(t.Schema), frontiers, schema: t.Schema, late: late,
                        lateRows: buildErrorView);
                    streams[t.TableName] = stream;
                    schemas[t.TableName] = t.Schema;
                }

                if (buildErrorView)
                {
                    var (handle, stream) = builder.ZSetInput<StructuralRow, Z64>();
                    errorInput = new TableInput(handle, ErrorView.Schema, codec, ErrorView.Name);
                    stream = WithLateErrors(builder, stream, late);
                    streams[ErrorView.Name] = stream;
                    schemas[ErrorView.Name] = ErrorView.Schema;
                    if (errorViewOutput)
                    {
                        builder.BuildLabel = ErrorView.Name;
                        var viewCodec = snapshotCodecs?.CreateZSetTraceCodec(ErrorView.Schema);
                        var integrated = EmitIntegrate(builder, stream, ErrorView.Schema, viewCodec, options);
                        outputs[ErrorView.Name] = new ProgramOutput(ErrorView.Schema, integrated.View);
                    }
                }

                // Each compiled view's output-column monotonicity, so a view that scans it
                // inherits the verdicts (and the base-table LATENESS sources behind them).
                var viewMonotonicity = new Dictionary<string, MonotoneColumn?[]>(StringComparer.Ordinal);

                foreach (var v in views)
                {
                    // Skip dead views (no output depends on them) — never built, never stepped.
                    if (!reachable.Contains(v.ViewName))
                    {
                        continue;
                    }

                    // Optimize each view's plan (filter pushdown, projection/column
                    // pruning, semi-join narrowing, …) — the single-query path does
                    // this via its callers; the program path did not, so every view
                    // compiled un-optimized. Optimize is result- and output-schema-
                    // preserving, and each view is a standalone tree whose scans of
                    // other views are untouched leaves, so per-view optimization is
                    // safe across the shared-stream DAG.
                    // Prune columns no live consumer reads BEFORE per-view optimize,
                    // so a narrowed output lets the join/aggregate rules push further.
                    // Arity-preserving, so a fell-back or downstream view's column
                    // indices into this view's stream are unchanged.
                    var viewQuery = v.Query;
                    if (liveColumns is not null
                        && liveColumns.TryGetValue(v.ViewName, out var liveOut))
                    {
                        viewQuery = DbspNet.Sql.Optimizer.PlanColumnLiveness.PruneDeadColumns(viewQuery, liveOut);
                    }

                    var optimizedQuery = DbspNet.Sql.Optimizer.PlanOptimizer.Optimize(viewQuery);
                    prepared.Add((v, optimizedQuery));

                    // This view's temporal filters' clock frontiers, into the program-wide set
                    // (docs/design-program-temporal.md §2 Q2) — an inlined view's too, since its
                    // body compiles under its consumer.
                    var temporal = CollectScans(optimizedQuery).Temporal;
                    RegisterTemporalFrontiers(builder, temporal, frontiers);

                    captured?.Add(new StateAttribution.CapturedView(v.ViewName, optimizedQuery, inlinable.Contains(v.ViewName)));

                    // An inlined view builds no stream of its own: its consumer compiles
                    // this plan in place of the reference (its operators carry the
                    // consumer's profile label).
                    if (inlinable.Contains(v.ViewName))
                    {
                        inlineViews[v.ViewName] = optimizedQuery;
                        schemas[v.ViewName] = v.Query.Schema;
                        continue;
                    }

                    var monotonicity = MonotonicityAnalyzer.Analyze(optimizedQuery, viewMonotonicity, inlineViews);
                    viewMonotonicity[v.ViewName] = monotonicity.RootColumns;
                    // Intra-view arrangement sharing (opt-in, docs/design-row-representation.md §9):
                    // per view, as in the single-query path — the program path passed none before.
                    var shareable = options.ShareArrangements
                        ? CollectShareableArrangements(optimizedQuery)
                        : emptyShareable;
                    var ctx = new CompileContext(
                        builder.Workers, streams, schemas, codec, snapshotCodecs, options, monotonicity, frontiers, shareable)
                    {
                        InlineViews = inlineViews,
                        SingleUseCtes = SingleUseCtes(optimizedQuery, inlineViews),
                        SharedPlans = SharedPlanNodes(optimizedQuery, inlineViews),
                    };
                    // Tag every operator this view creates with its name, so a runtime
                    // profile can attribute per-operator cost to the view (observability).
                    builder.BuildLabel = v.ViewName;

                    // Measurement gate (docs/design-row-representation.md): try the typed
                    // fast path per view, structural elsewhere. A typed view lifts its
                    // scans from the shared StructuralRow streams, runs its inner ops
                    // typed, and adapts its output back to StructuralRow — so the shared
                    // inter-view streams are byte-identical to the structural path and a
                    // fell-back view downstream is unaffected. Forced off with CSE
                    // (structural-only) and when a non-default codec is in play. Also off
                    // for a view a LATENESS or NOW() frontier could GC: the typed operators
                    // take no GC hooks, so typing it would keep all its history (issue #3).
                    Stream<ZSet<StructuralRow, Z64>>? stream = null;
                    if (options.TypeEligibleProgramViews
                        && !monotonicity.AnyMonotone
                        && temporal.Count == 0
                        && !options.ShareArrangements
                        && ReferenceEquals(codec, StructuralRowCodec.Instance))
                    {
                        stream = TypedPlanCompiler.TryCompileWithStructuralBoundary(
                            builder, optimizedQuery, streams, codec, snapshotCodecs, options);
                    }

                    if (options.TypeEligibleProgramViews)
                    {
                        (stream is not null ? typedViews : fellBackViews).Add(v.ViewName);
                    }

                    stream ??= CompilePlan(builder, optimizedQuery, ctx);
                    streams[v.ViewName] = stream;
                    schemas[v.ViewName] = v.Query.Schema;

                    if (v.IsOutput)
                    {
                        var viewCodec = snapshotCodecs?.CreateZSetTraceCodec(v.Query.Schema);
                        var integrated = EmitIntegrate(builder, stream, v.Query.Schema, viewCodec, options);
                        outputs[v.ViewName] = new ProgramOutput(v.Query.Schema, integrated.View);
                    }
                }
            });
            circuit.PlanFingerprint = PlanFingerprint.OfProgram(tables, prepared, errorViewOutput);
        }
        finally
        {
            SpineStagingConfig.Capacity = prevStagingCapacity;
        }

        if (options.TypeEligibleProgramViews)
        {
            LastProgramTypedTally = (typedViews, fellBackViews);
        }

        if (captured is not null)
        {
            StateAttribution.Attach(circuit!, captured);
        }

        WireErrorSink(errors, errorInput is null ? null : errorInput.PushEncoded, errorInput is null ? null : errorInput.DiscardQueued, late);
        return new CompiledProgram(circuit!, inputs!, outputs!)
        {
            ErrorInput = errorInput,
            ErrorSink = errors,
            Plans = prepared,
        };
    }

    /// <summary>error_view's stream: its ingest errors (<paramref name="stream"/>) plus, for each
    /// LATENESS column, the error rows of the rows it drops.</summary>
    private static Stream<ZSet<StructuralRow, Z64>> WithLateErrors(
        CircuitBuilder builder, Stream<ZSet<StructuralRow, Z64>> stream, IReadOnlyList<LateSource> late)
    {
        foreach (var source in late)
        {
            var errors = new Stream<ZSet<StructuralRow, Z64>>(ZSet<StructuralRow, Z64>.Empty);
            builder.AddRawOperator(new LateErrorOperator(source, errors));
            stream = builder.Union(stream, errors);
        }

        return stream;
    }

    /// <summary>
    /// Data-parallel compile of a whole multi-view program onto a
    /// <see cref="ParallelCircuit"/> of <paramref name="workers"/> replicas — the
    /// program analogue of <see cref="TryCompileParallel"/> and the Increment 2
    /// entry point (docs/design-structural-parallel.md §5). Every reachable view
    /// runs the exchange-inserting structural compile; source tables are sharded
    /// by whole-row hash and each output view's delta is gathered (Z-set sum) and
    /// integrated on the driver. Returns <c>false</c> (caller falls back to the
    /// serial <see cref="CompileProgram"/>) when <em>any</em> reachable view uses a
    /// construct the pass cannot shard soundly — the whole program shares one
    /// circuit and one worker count, so a single un-shardable view forces serial.
    /// <para>
    /// Pass <paramref name="snapshotCodecs"/> to make every replica's stateful
    /// operators snapshot-capable, so the whole program can be checkpointed with
    /// <c>ParallelSnapshot.WriteAsync</c> (per-worker shards). The codecs are
    /// <b>save-time only</b> — a registered codec is untouched by <c>Step</c>, so
    /// enabling persistence does not change per-tick cost or output. Note that a
    /// dimension the broadcast size gate replicates is held (and therefore
    /// persisted) once per worker; the gate only broadcasts relations under
    /// <see cref="CompileOptions.BroadcastMaxRows"/>, so the W× duplication is
    /// bounded and small.
    /// </para>
    /// <para>
    /// <b>Coverage limit.</b> A parallel program's output views are integrated on
    /// the <em>driver</em> (<see cref="ParallelProgramOutput"/>), not by an
    /// in-circuit operator, so they are outside the per-worker snapshot. The
    /// checkpoint therefore restores operator state but not the materialised
    /// output views — enough to measure checkpoint cost, not yet enough for a
    /// parallel recovery. (The serial <see cref="CompileProgram"/> has no such gap:
    /// its outputs are in-circuit <c>Integrate</c> operators and are snapshotted.)
    /// </para>
    /// </summary>
    public static bool TryCompileProgramParallel(
        IReadOnlyList<CreateTablePlan> tables,
        IReadOnlyList<ProgramView> views,
        int workers,
        out ParallelCompiledProgram? compiled,
        ISqlSnapshotCodecs? snapshotCodecs = null,
        CompileOptions? options = null) =>
        TryCompileProgramParallel(
            tables, views, ExecutionShape.OfWorkers(workers), out compiled, snapshotCodecs, options, errorViewOutput: false);

    /// <param name="errorViewOutput">Materialise the built-in <c>error_view</c> as an output, as
    /// <see cref="CompileProgram(IReadOnlyList{CreateTablePlan}, IReadOnlyList{ProgramView}, ISqlSnapshotCodecs?, CompileOptions?, bool)"/>.</param>
    internal static bool TryCompileProgramParallel(
        IReadOnlyList<CreateTablePlan> tables,
        IReadOnlyList<ProgramView> views,
        ExecutionShape shape,
        out ParallelCompiledProgram? compiled,
        ISqlSnapshotCodecs? snapshotCodecs,
        CompileOptions? options,
        bool errorViewOutput)
    {
        ArgumentNullException.ThrowIfNull(tables);
        ArgumentNullException.ThrowIfNull(views);
        ArgumentNullException.ThrowIfNull(shape);
        compiled = null;
        options ??= CompileOptions.Default;
        CompileSettings.RequireComparable(shape, options);
        var codec = StructuralRowCodec.Instance;

        // Dead-view elimination (identical to CompileProgram): only compile views
        // reachable from an output.
        var reachable = new HashSet<string>(StringComparer.Ordinal);
        for (var i = views.Count - 1; i >= 0; i--)
        {
            var v = views[i];
            if (v.IsOutput)
            {
                reachable.Add(v.ViewName);
            }

            if (reachable.Contains(v.ViewName))
            {
                foreach (var referenced in CollectScans(v.Query).Scans.Keys)
                {
                    reachable.Add(referenced);
                }
            }
        }

        var liveColumns = options.EliminateDeadColumns
            ? DbspNet.Sql.Optimizer.PlanColumnLiveness.ComputeProgramLiveColumns(views)
            : null;

        // Pre-pass: optimize each reachable view ONCE (the build closure runs W
        // times, so optimizing inside it would repeat the work), refuse the whole
        // parallel program if any reachable view is not shardable, and — for the
        // broadcast-join size gate — estimate each view's row count from the
        // deployment-supplied base-table counts, in dependency order so a view's
        // estimate can consult its already-estimated inputs.
        var rowCounts = new Dictionary<string, long>(StringComparer.Ordinal);
        if (options.RelationRowCounts is { } supplied)
        {
            foreach (var (name, count) in supplied)
            {
                rowCounts[name] = count;
            }
        }

        long? CountLookup(string name) => rowCounts.TryGetValue(name, out var n) ? n : (long?)null;

        var prepared = new List<(ProgramView View, LogicalPlan Optimized)>();
        foreach (var v in views)
        {
            if (!reachable.Contains(v.ViewName))
            {
                continue;
            }

            var viewQuery = v.Query;
            if (liveColumns is not null && liveColumns.TryGetValue(v.ViewName, out var liveOut))
            {
                viewQuery = DbspNet.Sql.Optimizer.PlanColumnLiveness.PruneDeadColumns(viewQuery, liveOut);
            }

            var optimized = DbspNet.Sql.Optimizer.PlanOptimizer.Optimize(viewQuery);
            if (!CanCompileParallel(optimized))
            {
                return false;
            }

            // A count the deployment supplied for a view is a hint (DBSPNET_BROADCAST_VIEWS) and
            // stands; otherwise estimate it from its inputs.
            if (options.BroadcastMaxRows > 0 && options.RelationRowCounts?.ContainsKey(v.ViewName) != true)
            {
                rowCounts[v.ViewName] = CardinalityEstimator.Estimate(optimized, CountLookup);
            }

            prepared.Add((v, optimized));
        }

        var emptyShareable = (IReadOnlySet<ArrangementKey>)
            System.Collections.Immutable.ImmutableHashSet<ArrangementKey>.Empty;
        var programViews = new HashSet<string>(prepared.Select(p => p.View.ViewName), StringComparer.Ordinal);

        var inputSchemas = new Dictionary<string, Schema>(StringComparer.Ordinal);
        var appendOnly = new HashSet<string>(StringComparer.Ordinal);
        var outputSchemas = new Dictionary<string, Schema>(StringComparer.Ordinal);

        // Per-output-view, one IntegratedViewHandle per replica, filled in shard order
        // by the build closure below (§10.4).
        var viewShards = new Dictionary<string, List<IntegratedViewHandle<StructuralRow>>>(
            StringComparer.Ordinal);

        // error_view, as in CompileProgram: built only when an output or a reachable view reads it.
        // Each replica's LATENESS operators add their own late rows; the ingest errors are sharded.
        var errors = new IngestErrorSink(options.ResolvedIngestErrors);
        var buildErrorView = errorViewOutput || reachable.Contains(ErrorView.Name);
        var late = new List<LateSource>();
        if (errorViewOutput)
        {
            outputSchemas[ErrorView.Name] = ErrorView.Schema;
        }

        var prevStagingCapacity = SpineStagingConfig.Capacity;
        SpineStagingConfig.Capacity = options.TraceFamily == TraceFamily.Spine ? options.SpineStagingCapacity : 0;
        ParallelCircuit circuit;
        var reshard = new ReshardRecorder();
        try
        {
            circuit = ParallelCircuit.Build(shape, builder =>
            {
                // The closure runs once per replica, in worker order; record placements while
                // building replica 0 only.
                reshard.Active = builder.IsFirstReplica;
                var streams = new Dictionary<string, Stream<ZSet<StructuralRow, Z64>>>(StringComparer.Ordinal);
                var schemas = new Dictionary<string, Schema>(StringComparer.Ordinal);

                // This replica's program-wide frontiers, one per declared LATENESS column (as in
                // CompileProgram); the step-boundary global max keeps them equal across replicas.
                var frontiers = new Dictionary<LatenessSource, IFrontier>();
                var viewMonotonicity = new Dictionary<string, MonotoneColumn?[]>(StringComparer.Ordinal);

                // Partition info does not cross a view boundary; where a view's rows arrive does, for a re-shard.
                var viewArrivals = new List<(Stream<ZSet<StructuralRow, Z64>> Stream, Func<StructuralRow, int>? Hash)>();

                var replicaLate = new List<LateSource>();
                foreach (var t in tables)
                {
                    var (_, stream) = builder.ZSetInput<StructuralRow, Z64>(t.TableName);
                    stream = EnforceDeclaredLateness(
                        builder, stream, t.TableName, DeclaredLateness(t.Schema), frontiers, reshard, t.Schema, replicaLate,
                        lateRows: buildErrorView);
                    streams[t.TableName] = stream;
                    schemas[t.TableName] = t.Schema;
                    inputSchemas[t.TableName] = t.Schema;
                    if (t.AppendOnly)
                    {
                        appendOnly.Add(t.TableName);
                    }

                }

                // Every replica's drop counts read the same total over the workers: register one's.
                if (builder.IsFirstReplica)
                {
                    late.AddRange(replicaLate);
                }

                if (buildErrorView)
                {
                    var (_, stream) = builder.ZSetInput<StructuralRow, Z64>(ErrorView.Name);
                    stream = WithLateErrors(builder, stream, replicaLate);
                    streams[ErrorView.Name] = stream;
                    schemas[ErrorView.Name] = ErrorView.Schema;
                    if (errorViewOutput)
                    {
                        builder.BuildLabel = ErrorView.Name;
                        var viewCodec = snapshotCodecs?.CreateZSetTraceCodec(ErrorView.Schema);
                        var mark = ReshardRecorder.Mark(builder);
                        var integrated = EmitIntegrate(builder, stream, ErrorView.Schema, viewCodec, options);
                        reshard.Record(builder, mark, Z("view.arrows", ReshardPlacement.Anywhere, viewCodec));
                        builder.Output(integrated.Output, "view:" + ErrorView.Name);
                        if (!viewShards.TryGetValue(ErrorView.Name, out var shardList))
                        {
                            shardList = new List<IntegratedViewHandle<StructuralRow>>(shape.LocalWorkers);
                            viewShards[ErrorView.Name] = shardList;
                        }

                        shardList.Add(integrated.View);
                    }
                }

                foreach (var (v, optimized) in prepared)
                {
                    // Seeded with the upstream views' output-column verdicts, as CompileProgram does,
                    // so a view scanning a LATENESS-derived view still GCs. (The parallel program
                    // does not inline single-use views, so there are no inline bodies to walk.)
                    var monotonicity = MonotonicityAnalyzer.Analyze(optimized, viewMonotonicity, null);
                    viewMonotonicity[v.ViewName] = monotonicity.RootColumns;
                    // The build closure runs once per replica, so each worker's
                    // operators get their own codec instances — exactly what the
                    // per-worker snapshot subtree expects.
                    var ctx = new CompileContext(
                        builder.Workers, streams, schemas, codec, snapshotCodecs, options, monotonicity,
                        frontiers, emptyShareable, rowCounts)
                    {
                        Reshard = reshard,
                        SharedPlans = SharedPlanNodes(optimized),
                        ProgramViews = programViews,
                    };
                    // The scan streams (this program's tables) are whole-row-hashed
                    // inputs → shard-disjoint. A view-scan resolves to that view's
                    // already-built stream, whose partition state was recorded when
                    // it was compiled.
                    foreach (var t in tables)
                    {
                        ctx.SetPartition(streams[t.TableName], new PartitionInfo(ShardDisjoint: true, PartitionKey: null));
                        ctx.WholeRowStreams[streams[t.TableName]] = t.Schema;
                    }

                    foreach (var (viewStream, hash) in viewArrivals)
                    {
                        ctx.SetArrival(viewStream, hash);
                    }

                    // This view's clock frontiers, into this replica's program-wide set, as
                    // CompileProgram does (docs/design-program-temporal.md §2 Q2).
                    RegisterTemporalFrontiers(builder, CollectScans(optimized).Temporal, frontiers);

                    builder.BuildLabel = v.ViewName;
                    var stream = CompilePlan(builder, optimized, ctx);
                    streams[v.ViewName] = stream;
                    schemas[v.ViewName] = v.Query.Schema;
                    viewArrivals.Add((stream, ArrivalOf(ctx.GetPartition(stream), ctx.Arrival(stream))));

                    if (v.IsOutput)
                    {
                        // §10.4: integrate IN-CIRCUIT, per replica. Each worker keeps the
                        // integral of its own shard of the view — O(|delta|) per tick and
                        // sharded — where the previous driver-side `_view += delta` copied
                        // the whole view every tick, serially (quadratic in tick count).
                        // It also makes the view ordinary ISnapshotable operator state, so
                        // it lands inside the per-worker subtrees ParallelSnapshot already
                        // writes, closing the §10.1 restore gap with no driver-side region.
                        // The delta still flows through unchanged for the sharded output.
                        var viewCodec = snapshotCodecs?.CreateZSetTraceCodec(v.Query.Schema);
                        var mark = ReshardRecorder.Mark(builder);
                        var integrated = EmitIntegrate(builder, stream, v.Query.Schema, viewCodec, options);
                        // Linear: a view row may be split across workers, and every consumer
                        // reads the sum over workers.
                        reshard.Record(builder, mark, Z("view.arrows", ReshardPlacement.Anywhere, viewCodec));
                        builder.Output(integrated.Output, "view:" + v.ViewName);

                        // The build closure runs once per replica, sequentially in worker
                        // order (ParallelCircuit.Build), so appending here collects the W
                        // handles in shard order.
                        if (!viewShards.TryGetValue(v.ViewName, out var shardList))
                        {
                            shardList = new List<IntegratedViewHandle<StructuralRow>>(shape.LocalWorkers);
                            viewShards[v.ViewName] = shardList;
                        }

                        shardList.Add(integrated.View);
                        outputSchemas[v.ViewName] = v.Query.Schema;
                    }
                }
            });
            circuit.PartitionFingerprint = StablePartitionHash.Fingerprint;
            circuit.PlanFingerprint = PlanFingerprint.OfProgram(tables, prepared, errorViewOutput);
            if (shape.Cluster is not null)
            {
                circuit.BuildSettings = CompileSettings.InForce(options);
            }
        }
        finally
        {
            SpineStagingConfig.Capacity = prevStagingCapacity;
        }

        var inputs = new Dictionary<string, ShardedTableInput>(StringComparer.Ordinal);
        foreach (var (name, schema) in inputSchemas)
        {
            var handle = circuit.ShardedInput<StructuralRow, Z64>(
                name, row => StablePartitionHash.OfWholeRow(row, schema));
            inputs[name] = new ShardedTableInput(handle, schema, codec, name, appendOnly.Contains(name), errors);
        }

        ShardedTableInput? errorInput = null;
        if (buildErrorView)
        {
            var handle = circuit.ShardedInput<StructuralRow, Z64>(
                ErrorView.Name, row => StablePartitionHash.OfWholeRow(row, ErrorView.Schema));
            errorInput = new ShardedTableInput(handle, ErrorView.Schema, codec, ErrorView.Name);
        }

        WireErrorSink(errors, errorInput is null ? null : errorInput.PushEncoded, errorInput is null ? null : errorInput.DiscardQueued, late);

        var outputs = new Dictionary<string, ParallelProgramOutput>(StringComparer.Ordinal);
        foreach (var (name, schema) in outputSchemas)
        {
            var handle = circuit.ShardedOutput<StructuralRow, Z64>("view:" + name);
            outputs[name] = new ParallelProgramOutput(schema, handle, viewShards[name], circuit);
        }

        compiled = new ParallelCompiledProgram(circuit, inputs, outputs, reshard.Specs)
        {
            ErrorInput = errorInput,
            ErrorSink = errors,
        };
        return true;
    }

    /// <summary>Build one stateful operator and record, for re-sharding (§1d), the files it persists
    /// and where their entries live. A no-op outside the parallel program compile.</summary>
    private static T Recorded<T>(CircuitBuilder builder, CompileContext ctx, Func<T> build, params ReshardFile?[] files)
    {
        var mark = ReshardRecorder.Mark(builder);
        var built = build();
        ctx.Reshard?.Record(builder, mark, files);
        return built;
    }

    // Reshard file entries; null without a codec (nothing is persisted then) or a placement.
    private static ZSetReshardFile? Z(string name, ReshardPlacement? placement, IZSetTraceCodec<StructuralRow, Z64>? codec) =>
        codec is null || placement is null ? null : new ZSetReshardFile(name, placement, codec);

    private static IndexedReshardFile? IZ(
        string name, ReshardPlacement? placement, IIndexedZSetTraceCodec<StructuralRow, StructuralRow, Z64>? codec) =>
        codec is null || placement is null ? null : new IndexedReshardFile(name, placement, codec);

    /// <summary>
    /// Diagnostic (measurement only): the typed vs fell-back program-view split
    /// from the most recent <see cref="CompileProgram"/> call made with
    /// <see cref="CompileOptions.TypeEligibleProgramViews"/> set. Lets the local
    /// harness confirm the gate typed exactly the views the coverage census
    /// predicted. Not thread-safe; not part of the runtime contract.
    /// </summary>
    public static (IReadOnlyList<string> Typed, IReadOnlyList<string> FellBack) LastProgramTypedTally
    {
        get;
        private set;
    } = (Array.Empty<string>(), Array.Empty<string>());

    /// <summary>
    /// Data-parallel partition state a compiled stream carries (only meaningful
    /// when <see cref="CompileContext.Workers"/> &gt; 1).
    /// </summary>
    /// <param name="ShardDisjoint">
    /// True when the per-worker shards are provably key-disjoint — the stream is
    /// partitioned by columns it still carries by identity, so equal rows always
    /// land on one worker. Conservatively false when unknown.
    /// </param>
    /// <param name="PartitionKey">
    /// The column indices (into the stream's own schema) the stream is
    /// hash-partitioned by: any two rows agreeing on these columns are co-located.
    /// <c>null</c> means "not usefully partitioned". Used to elide a redundant
    /// aggregate exchange via <see cref="IsKeySubset"/>.
    /// </param>
    /// <param name="KeySchema">The schema the exchange hashed <paramref name="PartitionKey"/>'s
    /// columns with (<c>StablePartitionHash.OfRow(row, PartitionKey, KeySchema)</c>), so a
    /// re-shard can reproduce the placement exactly; null when not recorded.</param>
    /// <param name="Gathered">Every row is on worker 0 (an empty <paramref name="PartitionKey"/>
    /// from a gather), as opposed to an empty key hashed to its constant worker.</param>
    private readonly record struct PartitionInfo(
        bool ShardDisjoint, int[]? PartitionKey, Schema? KeySchema = null, bool Gathered = false);

    /// <summary>
    /// True when every column in <paramref name="sub"/> also appears in
    /// <paramref name="super"/> — i.e. the data's partition key is a subset of the
    /// operator's key, so each operator-key group already sits on one worker and
    /// the operator's re-shuffle can be elided. Ported verbatim from
    /// <c>TypedPlanCompiler.IsKeySubset</c>.
    /// </summary>
    /// <summary>
    /// Where an aggregate's groups live when it elided its exchange because the input was
    /// already partitioned on a subset of its (bare-column) group key: the upstream exchange's
    /// own hash, recomputed from the stored group-key row (docs/design-durable-state.md §1d).
    /// Null — the re-shard then refuses — when the upstream did not record its key schema.
    /// </summary>
    private static ReshardPlacement? ElidedAggregatePlacement(PartitionInfo upstream, int[] groupIndices)
    {
        var pk = upstream.PartitionKey!;
        if (upstream.Gathered)
        {
            return ReshardPlacement.OnWorker0;
        }

        if (upstream.KeySchema is not { } keySchema)
        {
            return null;
        }

        // The group-key row holds the input columns in GROUP BY order; find each partition
        // column in it, keeping the partition key's own order (the hash is order-sensitive).
        var positions = new int[pk.Length];
        for (var i = 0; i < pk.Length; i++)
        {
            positions[i] = Array.IndexOf(groupIndices, pk[i]);
        }

        return new ReshardPlacement.Hash(key => StablePartitionHash.OfRow(key, positions, keySchema));
    }

    /// <summary>The partition an elided aggregate's output carries: its input's columns, at their group-key
    /// positions (the output's first columns), hashed as the input's exchange hashed them.</summary>
    private static PartitionInfo ElidedAggregatePartition(PartitionInfo upstream, int[] groupIndices)
    {
        var pk = upstream.PartitionKey!;
        var positions = new int[pk.Length];
        for (var i = 0; i < pk.Length; i++)
        {
            positions[i] = Array.IndexOf(groupIndices, pk[i]);
        }

        return new PartitionInfo(ShardDisjoint: false, positions, upstream.KeySchema, upstream.Gathered);
    }

    private static bool IsKeySubset(int[] sub, int[] super)
    {
        foreach (var c in sub)
        {
            if (Array.IndexOf(super, c) < 0)
            {
                return false;
            }
        }

        return true;
    }

    /// <summary>
    /// Whether every node in <paramref name="plan"/> is one the exchange-insertion
    /// pass can shard soundly. A key-sensitive node is admissible only when its
    /// shard key is hashable (<see cref="IsHashableType"/>); a node with no key at
    /// all (a global window / top-K / rank, a cross join) gathers onto one worker.
    /// Everything not explicitly handled, a recursive CTE for one, is refused so the
    /// caller falls back to the serial single circuit.
    /// </summary>
    private static bool CanCompileParallel(LogicalPlan plan) =>
        CollectParallelBlockers(plan, blockers: null, new Dictionary<object, bool>(ReferenceEqualityComparer.Instance));

    /// <summary>
    /// Every construct in <paramref name="plan"/> (an optimized view plan) that keeps the
    /// parallel compile from sharding it, described in SQL terms. Empty means it shards. The
    /// same rules as <see cref="CanCompileParallel"/>, but it keeps walking past the first
    /// blocker, so a view's whole to-do list shows (the ivm-bench parallel census).
    /// </summary>
    internal static IReadOnlyList<string> ParallelBlockers(LogicalPlan plan)
    {
        var blockers = new List<string>();
        CollectParallelBlockers(plan, blockers, new Dictionary<object, bool>(ReferenceEqualityComparer.Instance));
        return blockers;
    }

    // With blockers == null this short-circuits on the first blocker (CanCompileParallel);
    // with a list it records each blocker and keeps walking. `seen` holds the verdict of each CTE
    // and plan node already walked: one read twice is walked once, and the self-reference inside a recursive
    // CTE's step, whose plan is the recursive CTE itself, stops there (the walk used to go round
    // the recursion until the stack overflowed).
    private static bool CollectParallelBlockers(LogicalPlan plan, List<string>? blockers, Dictionary<object, bool> seen)
    {
        bool Block(string why)
        {
            blockers?.Add(why);
            return false;
        }

        // The verdict of a shared node walked before: its blockers are already listed.
        bool Walk(LogicalPlan child)
        {
            if (!seen.TryGetValue(child, out var verdict))
            {
                verdict = CollectParallelBlockers(child, blockers, seen);
                seen[child] = verdict;
            }

            return verdict;
        }

        // The verdict of a CTE walked before; one in progress (a cycle back into it) adds nothing.
        bool Once(CteRef cte)
        {
            if (seen.TryGetValue(cte, out var verdict))
            {
                return verdict;
            }

            seen[cte] = true;
            return seen[cte] = Walk(cte.Plan);
        }

        // A node-level verdict, then (when it passed, or when collecting) its children.
        bool Then(bool ok, params LogicalPlan[] children)
        {
            if (!ok && blockers is null)
            {
                return false;
            }

            foreach (var child in children)
            {
                if (!Walk(child))
                {
                    ok = false;
                    if (blockers is null)
                    {
                        return false;
                    }
                }
            }

            return ok;
        }

        // An unpartitioned (global) window / rank / TOP-K gathers onto worker 0
        // (GatherToWorkerZero), so only a PARTITION BY key has to be hashable.
        bool Partitioned(string what, IReadOnlyList<ResolvedExpression> keys) =>
            keys.Count == 0
            || AllHashable(keys) || Block(what + " with a non-hashable PARTITION BY key");

        switch (plan)
        {
            case ScanPlan:
                return true;

            // A per-row filter over a clock every replica shares; its state sits where its input's
            // partition puts each row (docs/design-program-temporal.md §2 Q3).
            case TemporalFilterPlan tf:
                return Walk(tf.Input);

            case CteScanPlan c:
                return Once(c.Cte);

            case FilterPlan f:
                return Walk(f.Input);

            case ProjectPlan p:
                return Walk(p.Input);

            case JoinPlan j:
            {
                // Every join type shards on its equi-key. An outer join with a residual
                // additionally shuffles each preserved side by its WHOLE row (the
                // anti-join in UnmatchedPreservedRows), so every preserved column must hash.
                var ok = j.JoinType switch
                {
                    DbspNet.Sql.Parser.Ast.JoinType.Inner => true,
                    DbspNet.Sql.Parser.Ast.JoinType.LeftOuter
                        or DbspNet.Sql.Parser.Ast.JoinType.RightOuter
                        or DbspNet.Sql.Parser.Ast.JoinType.FullOuter =>
                        j.Residual is null
                        || PreservedSidesHashable(j)
                        || Block("outer join with a residual over a non-hashable column type"),
                    var other => Block(other + " join"),
                };
                if (ok || blockers is not null)
                {
                    // A cross join (no equi-key) is admissible: CompileInnerJoin broadcasts
                    // a provably one-row right side, else gathers both sides to one worker.
                    var (leftIndices, rightIndices) = ExtractEquiKeyIndices(j);
                    for (var k = 0; k < leftIndices.Length; k++)
                    {
                        if (!IsHashableType(j.Left.Schema[leftIndices[k]].Type)
                            || !IsHashableType(j.Right.Schema[rightIndices[k]].Type))
                        {
                            ok = Block("join on a non-hashable key type " + j.Left.Schema[leftIndices[k]].Type) && ok;
                            break;
                        }
                    }
                }

                return Then(ok, j.Left, j.Right);
            }

            // EXISTS / IN / NOT EXISTS / NOT IN: both sides shard on the semi-join key
            // tuple, whose columns are the EquiKeys' common types.
            case SemiJoinPlan sj:
            {
                var ok = true;
                foreach (var eq in sj.EquiKeys)
                {
                    if (!IsHashableType(eq.Type))
                    {
                        ok = Block((sj.IsAnti ? "anti-join" : "semi-join") + " on a non-hashable key type " + eq.Type);
                        break;
                    }
                }

                return Then(ok, sj.Input, sj.Subquery);
            }

            // An uncorrelated scalar subquery: its row goes to every worker and the outer rows stay
            // where they are, so there is no key to hash.
            case ScalarSubqueryJoinPlan ss:
                return Then(true, [ss.Input, .. ss.Subqueries]);

            // A correlated one is a LEFT JOIN: both sides shard on the correlation key tuple.
            case CorrelatedScalarSubqueryJoinPlan cs:
            {
                var ok = true;
                foreach (var key in cs.CorrelationKeys)
                {
                    if (!IsHashableType(key.Type))
                    {
                        ok = Block("correlated scalar subquery on a non-hashable key type " + key.Type);
                        break;
                    }
                }

                return Then(ok, cs.Input, cs.Subquery);
            }

            // The difference is linear: summed over the workers it is the same wherever each side's
            // rows are, so nothing is exchanged. Its output claims no partition.
            case DifferencePlan df:
                return Then(true, df.Left, df.Right);

            case AggregatePlan a:
            {
                var ok = true;
                foreach (var gk in a.GroupKeys)
                {
                    if (!IsHashableType(gk.Type))
                    {
                        ok = Block("GROUP BY on a non-hashable key type " + gk.Type);
                        break;
                    }
                }

                return Then(ok, a.Input);
            }

            case UnionAllPlan u:
                return Then(true, u.Branches.ToArray());

            case DistinctPlan d:
            {
                var ok = true;
                foreach (var col in d.Schema.Columns)
                {
                    if (!IsHashableType(col.Type))
                    {
                        ok = Block("DISTINCT over a non-hashable column type " + col.Type);
                        break;
                    }
                }

                return Then(ok, d.Input);
            }

            case PartitionedTopKPlan pt:
                return Then(Partitioned("TOP-K (ROW_NUMBER/RANK filter)", pt.PartitionKeys), pt.Input);

            case PartitionedRankPlan pr:
                return Then(Partitioned("rank in output (RANK/ROW_NUMBER OVER)", pr.PartitionKeys), pr.Input);

            case WindowAggregatePlan wa:
                return Then(Partitioned("window aggregate (agg OVER)", wa.PartitionKeys), wa.Input);

            case WindowOffsetPlan wo:
                return Then(Partitioned("LAG/LEAD", wo.PartitionKeys), wo.Input);

            case TopKPlan t:
                // A global ORDER BY … LIMIT gathers onto worker 0 (CompileTopK).
                return Walk(t.Input);

            default:
            {
                var why = plan switch
                {
                    RecursiveCtePlan => "recursive CTE",
                    _ => plan.GetType().Name,
                };
                Block(why);
                if (blockers is not null)
                {
                    ForEachChild(plan, child => Walk(child));
                }

                return false;
            }
        }
    }

    /// <summary>
    /// True when <paramref name="plan"/> is a plain relation scan — a base table
    /// or a referenced view (through any number of Filter/Project wrappers), i.e. a
    /// dimension-shaped leaf rather than a join / aggregate subtree. The
    /// broadcast-join heuristic replicates such a right side (the star-schema build
    /// side, conventionally the smaller relation) instead of hash-sharding it.
    /// </summary>
    private static bool IsLeafRelation(LogicalPlan plan, out string? relation)
    {
        relation = null;
        while (true)
        {
            switch (plan)
            {
                case FilterPlan f:
                    plan = f.Input;
                    break;
                case ProjectPlan p:
                    plan = p.Input;
                    break;
                case ScanPlan s:
                    relation = s.TableName;
                    return true;
                case CteScanPlan c:
                    relation = c.Cte.Name;
                    return true;
                default:
                    return false;
            }
        }
    }

    /// <summary>
    /// Whether an INNER or LEFT join with right side <paramref name="right"/> should be
    /// compiled as a broadcast join (replicate the right dimension) rather than a
    /// hash join. True only at W&gt;1 when the right is a leaf relation and either
    /// the unconditional experimental override
    /// (<see cref="CompileOptions.BroadcastSmallDimensionJoins"/>) is set, or the
    /// production size gate (<see cref="CompileOptions.BroadcastMaxRows"/>) is set
    /// and the right's estimated row count is known and within it. An unknown size
    /// is treated as large ⇒ hash join, so a broadcast is never made blindly.
    /// </summary>
    private static bool ShouldBroadcastRight(LogicalPlan right, CompileContext ctx)
    {
        if (ctx.Workers <= 1 || !IsLeafRelation(right, out var relation))
        {
            return false;
        }

        if (ctx.Options.BroadcastSmallDimensionJoins)
        {
            return true;
        }

        if (ctx.Options.BroadcastMaxRows <= 0 || relation is null || ctx.RowCounts is null)
        {
            return false;
        }

        var estimate = CardinalityEstimator.Estimate(
            right, name => ctx.RowCounts.TryGetValue(name, out var n) ? n : (long?)null);
        return estimate <= ctx.Options.BroadcastMaxRows;
    }

    /// <summary>
    /// Whether every column of each side an outer join preserves has a stable partition
    /// hash — the residual lowering (<see cref="CompileOuterJoinWithResidual"/>) shuffles
    /// those sides by their whole row.
    /// </summary>
    private static bool PreservedSidesHashable(JoinPlan j)
    {
        static bool AllColumnsHashable(Schema schema)
        {
            foreach (var col in schema.Columns)
            {
                if (!IsHashableType(col.Type))
                {
                    return false;
                }
            }

            return true;
        }

        return j.JoinType switch
        {
            DbspNet.Sql.Parser.Ast.JoinType.LeftOuter => AllColumnsHashable(j.Left.Schema),
            DbspNet.Sql.Parser.Ast.JoinType.RightOuter => AllColumnsHashable(j.Right.Schema),
            _ => AllColumnsHashable(j.Left.Schema) && AllColumnsHashable(j.Right.Schema),
        };
    }

    private static bool AllHashable(IReadOnlyList<ResolvedExpression> keys)
    {
        foreach (var k in keys)
        {
            if (!IsHashableType(k.Type))
            {
                return false;
            }
        }

        return true;
    }

    /// <summary>
    /// Whether a column of this SQL type has a stable partition hash
    /// (<see cref="StablePartitionHash.OfBoxed"/>). REAL, INTERVAL and the untyped
    /// NULL literal have none — a stream keyed on one cannot be sharded
    /// deterministically, mirroring the typed compiler's refuse-parallel guard.
    /// </summary>
    private static bool IsHashableType(SqlType type) => type switch
    {
        SqlIntegerType or SqlBigintType or SqlBooleanType or SqlRealType or SqlDoubleType
            or SqlDecimalType or SqlVarcharType or SqlDateType or SqlTimeType
            or SqlTimestampType or SqlIntervalType => true,
        _ => false,
    };

    private sealed class CompileContext
    {
        public CompileContext(
            int workers,
            IReadOnlyDictionary<string, Stream<ZSet<StructuralRow, Z64>>> scans,
            IReadOnlyDictionary<string, Schema> tableSchemas,
            IRowCodec<StructuralRow> codec,
            ISqlSnapshotCodecs? snapshotCodecs,
            CompileOptions options,
            MonotonicityInfo monotonicity,
            IReadOnlyDictionary<LatenessSource, IFrontier> frontiers,
            IReadOnlySet<ArrangementKey> shareableArrangements,
            IReadOnlyDictionary<string, long>? rowCounts = null)
        {
            Scans = scans;
            TableSchemas = tableSchemas;
            Codec = codec;
            SnapshotCodecs = snapshotCodecs;
            Options = options;
            Monotonicity = monotonicity;
            Frontiers = frontiers;
            ShareableArrangements = shareableArrangements;
            Workers = workers;
            RowCounts = rowCounts;
        }

        /// <summary>
        /// Estimated row counts (base relations supplied by the deployment, plus
        /// per-view estimates the program compile derives) for the broadcast-join
        /// size gate. Null when no counts were supplied.
        /// </summary>
        public IReadOnlyDictionary<string, long>? RowCounts { get; }

        /// <summary>
        /// Set by the parallel program compile: every stateful build site records where its
        /// operator's persisted entries live, so a snapshot can be re-sharded to another W
        /// (docs/design-durable-state.md §1d). Null elsewhere.
        /// </summary>
        public ReshardRecorder? Reshard { get; set; }

        /// <summary>
        /// Parallel (W&gt;1) only: streams whose rows sit on <c>OfWholeRow(row, schema) % W</c> — a
        /// table's sharded input, and filters-only chains or temporal filters over one (they keep
        /// rows identical). Lets a temporal filter state a reproducible re-shard placement
        /// (docs/design-program-temporal.md §2 Q3). Kept apart from <see cref="PartitionInfo"/>, whose
        /// <c>with</c> copies would carry it onto rows that are not the table's.
        /// </summary>
        public Dictionary<Stream<ZSet<StructuralRow, Z64>>, Schema> WholeRowStreams { get; } =
            new(ReferenceEqualityComparer.Instance);

        /// <summary>
        /// Parallel (W&gt;1) only: the hash, of its leading columns, that each row of a stream arrived by, for the
        /// streams that claim no partition: outputs of broadcast joins, filters over them, and scans of other views.
        /// </summary>
        private readonly Dictionary<Stream<ZSet<StructuralRow, Z64>>, Func<StructuralRow, int>> _arrival =
            new(ReferenceEqualityComparer.Instance);

        /// <summary>The hash that placed a row of the stream, and will place its later delete; null when that is
        /// not known.</summary>
        public Func<StructuralRow, int>? Arrival(Stream<ZSet<StructuralRow, Z64>> stream) =>
            WholeRowStreams.TryGetValue(stream, out var whole) ? ArrivalOfTable(whole) : _arrival.GetValueOrDefault(stream);

        /// <summary>Rows of <paramref name="stream"/> arrived by <paramref name="hash"/>.</summary>
        public void SetArrival(Stream<ZSet<StructuralRow, Z64>> stream, Func<StructuralRow, int>? hash)
        {
            if (hash is not null)
            {
                _arrival[stream] = hash;
            }
        }

        /// <summary>
        /// Global worker count W when this compile targets a <see cref="ParallelCircuit"/>, read from its
        /// builder (<see cref="CircuitBuilder.Workers"/>) so that it cannot differ from the count the exchanges
        /// are built with; 1 for a plain single circuit. When &gt; 1 the key-sensitive operators
        /// (join / aggregate / distinct / partitioned window / partitioned top-K)
        /// re-shard by their key so equal keys co-locate on one worker; at W&lt;=1
        /// every <c>Exchange*</c> the compiler emits degrades to the identical
        /// <c>GroupProject</c> it emitted before parallelism (a free structural
        /// regression guard — see docs/design-structural-parallel.md §1).
        /// </summary>
        public int Workers { get; }

        /// <summary>
        /// Per-stream partition metadata, keyed by stream identity. An
        /// <c>Exchange*</c> records the shuffle key here; a downstream aggregate
        /// consults it to elide a redundant re-shuffle when the data already
        /// co-locates each of its groups (<see cref="IsKeySubset"/>). Only
        /// consulted when <see cref="Workers"/> &gt; 1; empty / <c>default</c>
        /// (unpartitioned) is always the safe answer.
        /// </summary>
        private readonly Dictionary<Stream<ZSet<StructuralRow, Z64>>, PartitionInfo> _partition =
            new(ReferenceEqualityComparer.Instance);

        /// <summary>Record the partition state a compiled stream carries.</summary>
        public void SetPartition(Stream<ZSet<StructuralRow, Z64>> stream, PartitionInfo info) =>
            _partition[stream] = info;

        /// <summary>
        /// The partition state of a compiled stream, or the unpartitioned default
        /// (<c>ShardDisjoint=false, PartitionKey=null</c>) if none was recorded.
        /// </summary>
        public PartitionInfo GetPartition(Stream<ZSet<StructuralRow, Z64>> stream) =>
            _partition.TryGetValue(stream, out var info) ? info : default;

        /// <summary>Stream per declared table — the circuit's inputs.</summary>
        public IReadOnlyDictionary<string, Stream<ZSet<StructuralRow, Z64>>> Scans { get; }

        /// <summary>
        /// Schema per name a scan can read: every table and, in a program, every view
        /// compiled before this one, inlined or not. Used when constructing snapshot
        /// codecs at compile time (e.g. for what a recursive CTE imports, in
        /// <see cref="CompileRecursiveCteFixpoint"/>).
        /// </summary>
        public IReadOnlyDictionary<string, Schema> TableSchemas { get; }

        /// <summary>
        /// Per-CTE compiled stream cache. The first <see cref="CteScanPlan"/>
        /// encountered for a given <see cref="CteRef"/> compiles its
        /// underlying subplan; every subsequent scan returns the cached stream.
        /// </summary>
        public Dictionary<CteRef, Stream<ZSet<StructuralRow, Z64>>> CteCache { get; } = new();

        /// <summary>
        /// Program views compiled inline at their single reference instead of as their own
        /// stream (<see cref="InlineSingleUseMode"/>): view name → that view's optimized plan.
        /// Shared by every view's context, so an inlined view inside an inlined view resolves.
        /// </summary>
        public IReadOnlyDictionary<string, LogicalPlan>? InlineViews { get; init; }

        /// <summary>
        /// Set by the parallel program compile only: the names of the program's views, whose scans
        /// arrive at a consuming view unpartitioned (partition info does not cross a view boundary).
        /// A temporal filter over one puts a whole-row exchange in front of itself so its state has a
        /// reproducible re-shard placement (docs/design-program-temporal.md §6). Null elsewhere.
        /// </summary>
        public IReadOnlySet<string>? ProgramViews { get; init; }

        /// <summary>CTEs referenced exactly once in this compile (and not recursive), which
        /// compile inline at that reference (<see cref="InlineSingleUseMode"/>).</summary>
        public IReadOnlySet<CteRef>? SingleUseCtes { get; init; }

        /// <summary>Plan nodes this compile reaches by more than one parent (by reference, as
        /// <see cref="Optimizer.PlanCse"/> shares them), from <see cref="SharedPlanNodes"/>.
        /// Null where not computed: a join then never folds its consumer's projection.</summary>
        public IReadOnlySet<LogicalPlan>? SharedPlans { get; init; }

        /// <summary>Optimized bodies of inlined CTEs, so each is optimized once.</summary>
        public Dictionary<CteRef, LogicalPlan> InlinedCteBodies { get; } = new();

        /// <summary>
        /// Per-reference compiled-subplan cache. A subplan instance that appears more
        /// than once in the plan DAG — the shape <see cref="Optimizer.PlanCse"/>
        /// produces by interning structurally-identical subtrees — compiles once and
        /// every subsequent reference returns the same stream. Keyed by reference
        /// identity (records compare by value, which would wrongly collapse distinct
        /// look-alike subplans that CSE chose <em>not</em> to share).
        /// </summary>
        public Dictionary<LogicalPlan, Stream<ZSet<StructuralRow, Z64>>> PlanCache { get; } =
            new(ReferenceEqualityComparer.Instance);

        /// <summary>
        /// Arrangement keys (relation + right key columns) that ≥2 INNER joins
        /// share, found by <see cref="CollectShareableArrangements"/>. Empty
        /// unless <see cref="CompileOptions.ShareArrangements"/> is set.
        /// </summary>
        public IReadOnlySet<ArrangementKey> ShareableArrangements { get; }

        /// <summary>
        /// Per-shared-arrangement cache: the first INNER join that references a
        /// shareable (relation, key) builds the indexed delta stream and the
        /// shared <c>Arrange</c>/<c>SpineArrange</c>; subsequent joins reuse them.
        /// </summary>
        public Dictionary<ArrangementKey, SharedArrangement> ArrangementCache { get; } = new();

        /// <summary>
        /// Row codec used everywhere internally to build the output row of a
        /// pipeline stage.
        /// </summary>
        public IRowCodec<StructuralRow> Codec { get; }

        /// <summary>
        /// Optional snapshot codec factory. When non-null, stateful operators
        /// register a codec at construction so the circuit can be snapshotted
        /// via <c>DbspNet.Persistence.Snapshot</c>.
        /// </summary>
        public ISqlSnapshotCodecs? SnapshotCodecs { get; }

        /// <summary>Compile-time knobs — currently the flat/spine trace toggle.</summary>
        public CompileOptions Options { get; }

        /// <summary>Per-node, per-column monotonicity verdicts for LATENESS GC.</summary>
        public MonotonicityInfo Monotonicity { get; }

        /// <summary>
        /// One frontier per GC source: a declared LATENESS column (advanced by its
        /// input operator) or a temporal filter's time-key (clock-driven).
        /// </summary>
        public IReadOnlyDictionary<LatenessSource, IFrontier> Frontiers { get; }
    }

    /// <summary>The clock-driven GC frontier transform a temporal filter
    /// advertises on its source column: the µs logical clock mapped into that
    /// column's value space, shifted down by the disappear offset.
    /// <list type="bullet">
    /// <item>TIMESTAMP key over a TIMESTAMP column: raw clock minus the µs
    /// offset.</item>
    /// <item>DATE key over a DATE column: clock floored to its day-number minus
    /// the whole-day offset — matching <see cref="MonotoneKey.Extract"/>, which
    /// reads a DATE column as its day-number.</item>
    /// <item><c>CAST(ts AS DATE)</c> key (<paramref name="castTimestampToDate"/>):
    /// the source column is the µs <em>timestamp</em>, so the day-space frontier
    /// is scaled back to the <em>midnight µs</em> of that day. This is a sound
    /// lower bound on any timestamp the filter can still emit (conservative by at
    /// most one day), so downstream GC never drops a live row.</item>
    /// </list>
    /// <see cref="TransformedFrontier"/> passes the unset sentinel
    /// (<see cref="long.MinValue"/>) through before this runs.</summary>
    private static Func<long, long> ClockOffsetTransform(
        TemporalClock clock, long offset, bool castTimestampToDate = false)
    {
        if (castTimestampToDate)
        {
            // Day-space frontier (day-number) → midnight µs of that day.
            return v => SaturatingMulDay(SaturatingSub(Date32.DayNumberFloor(v), offset));
        }

        return clock == TemporalClock.Date
            ? v => SaturatingSub(Date32.DayNumberFloor(v), offset)
            : v => SaturatingSub(v, offset);
    }

    private static long SaturatingSub(long v, long offset)
    {
        var r = unchecked(v - offset);
        if (((v ^ offset) & (v ^ r)) < 0)
        {
            return offset > 0 ? long.MinValue : long.MaxValue;
        }

        return r;
    }

    /// <summary>Saturating <c>dayNumber × µs_per_day</c> (midnight µs of a day),
    /// for mapping a day-space frontier back into a µs timestamp column's space.</summary>
    private static long SaturatingMulDay(long dayNumber)
    {
        const long Day = Interval.MicrosPerDay;
        if (dayNumber > long.MaxValue / Day)
        {
            return long.MaxValue;
        }

        if (dayNumber < long.MinValue / Day)
        {
            return long.MinValue;
        }

        return dayNumber * Day;
    }

    // ---- Stateful operator emission: flat vs spine trace family ----
    //
    // Every SQL stateful operator keys / values on StructuralRow with a Z64
    // weight. The spine trace requires a total order over keys and values,
    // supplied by StructuralRowComparer; the flat trace ignores ordering.
    // These helpers are the single place the trace family is selected.

    // A stored output view: held as blocks under DBSPNET_TRACE_BLOCKS=view or all (§3.7, §3.10) when its columns
    // have a block encoding, otherwise the managed integral.
    private static (Stream<ZSet<StructuralRow, Z64>> Output, IntegratedViewHandle<StructuralRow> View) EmitIntegrate(
        CircuitBuilder builder,
        Stream<ZSet<StructuralRow, Z64>> input,
        Schema schema,
        IZSetTraceCodec<StructuralRow, Z64>? viewCodec,
        CompileOptions options) =>
        TraceBlocksMode.View && options.TraceFamily != TraceFamily.Spine
            && TraceBlockFormats.Create(schema, Schema.Empty) is { } format
            ? builder.BlockedIntegrate(input, format, viewCodec)
            : builder.Integrate(input, viewCodec);

    private static Stream<ZSet<StructuralRow, Z64>> EmitDistinct(
        CircuitBuilder builder,
        CompileContext ctx,
        Stream<ZSet<StructuralRow, Z64>> input,
        Schema schema,
        IZSetTraceCodec<StructuralRow, Z64>? snapshotCodec,
        IFrontier? frontier = null,
        Func<StructuralRow, long>? monotoneKey = null,
        ReshardPlacement? reshard = null)
    {
        return Recorded(
            builder, ctx,
            () => ctx.Options.TraceFamily == TraceFamily.Spine
                ? builder.SpineDistinct(
                    input, ctx.Options.Compaction, snapshotCodec, StructuralRowComparer.Instance,
                    frontier: frontier, monotoneKey: monotoneKey)
                : TraceBlocksMode.Distinct && TraceBlockFormats.Create(schema, Schema.Empty) is { } format
                    ? builder.BlockedDistinct(input, format, snapshotCodec, frontier, monotoneKey)
                    : builder.Distinct(input, snapshotCodec, frontier, monotoneKey),
            Z("trace.arrows", reshard, snapshotCodec));
    }

    // A structural inner join whose traces are held as blocks: both formats and the output row's builder.
    private sealed record BlockedJoinSpec(
        ITraceBlockFormat LeftFormat,
        ITraceBlockFormat RightFormat,
        Func<object?[], StructuralRow> Row,
        Func<IReadOnlyList<object?>, bool>? Residual,
        BlockedJoinOutput Output = BlockedJoinOutput.Concat);

    // The block formats of a join's two traces, when blocks are on for joins and both encode.
    private static BlockedJoinSpec? BlockedJoin(
        CompileContext ctx,
        (Schema Key, Schema Value) left,
        (Schema Key, Schema Value) right,
        Schema outputSchema,
        Func<IReadOnlyList<object?>, bool>? residual = null,
        BlockedJoinOutput output = BlockedJoinOutput.Concat)
    {
        if (!TraceBlocksMode.Join || ctx.Options.TraceFamily == TraceFamily.Spine
            || TraceBlockFormats.Create(left.Key, left.Value) is not { } leftFormat
            || TraceBlockFormats.Create(right.Key, right.Value) is not { } rightFormat)
        {
            return null;
        }

        var codec = ctx.Codec;
        Func<object?[], StructuralRow> row = ReferenceEquals(codec, StructuralRowCodec.Instance)
            ? static cells => new StructuralRow(cells)
            : cells => codec.AdoptRow(outputSchema, cells);
        return new BlockedJoinSpec(leftFormat, rightFormat, row, residual, output);
    }

    // A semi-join's trace value: empty, when the row it would hold is the key itself.
    private static readonly StructuralRow s_noValue = new(Array.Empty<object?>());

    private static Stream<ZSet<StructuralRow, Z64>> EmitInnerJoin(
        CircuitBuilder builder,
        CompileContext ctx,
        Stream<IndexedZSet<StructuralRow, StructuralRow, Z64>> left,
        Stream<IndexedZSet<StructuralRow, StructuralRow, Z64>> right,
        Func<StructuralRow, StructuralRow, StructuralRow, StructuralRow> combine,
        IIndexedZSetTraceCodec<StructuralRow, StructuralRow, Z64>? leftCodec,
        IIndexedZSetTraceCodec<StructuralRow, StructuralRow, Z64>? rightCodec,
        IFrontier? frontier = null,
        Func<StructuralRow, long>? monotoneKey = null,
        Func<StructuralRow, bool>? residual = null,
        ReshardPlacement? leftReshard = null,
        ReshardPlacement? rightReshard = null,
        BlockedJoinSpec? blocked = null)
    {
        if (blocked is { } spec)
        {
            AttachIndexedDeltaFormat(left, spec.LeftFormat);
            AttachIndexedDeltaFormat(right, spec.RightFormat);
        }

        return Recorded(
            builder, ctx,
            () => blocked is { } b
                ? builder.BlockedInnerJoin(left, right, b.LeftFormat, b.RightFormat, b.Row, leftCodec, rightCodec, frontier, monotoneKey, b.Residual, b.Output)
                : EmitInnerJoinCore(builder, ctx, left, right, combine, leftCodec, rightCodec, frontier, monotoneKey, residual),
            IZ("left.arrows", leftReshard, leftCodec),
            IZ("right.arrows", rightReshard, rightCodec));
    }

    private static Stream<ZSet<StructuralRow, Z64>> EmitInnerJoinCore(
        CircuitBuilder builder,
        CompileContext ctx,
        Stream<IndexedZSet<StructuralRow, StructuralRow, Z64>> left,
        Stream<IndexedZSet<StructuralRow, StructuralRow, Z64>> right,
        Func<StructuralRow, StructuralRow, StructuralRow, StructuralRow> combine,
        IIndexedZSetTraceCodec<StructuralRow, StructuralRow, Z64>? leftCodec,
        IIndexedZSetTraceCodec<StructuralRow, StructuralRow, Z64>? rightCodec,
        IFrontier? frontier,
        Func<StructuralRow, long>? monotoneKey,
        Func<StructuralRow, bool>? residual)
    {
        // The residual (a non-equi ON conjunct spanning both sides, e.g. a
        // temporal-SCD `ts BETWEEN lo AND hi`) is pushed INTO the flat join's
        // cross-product enumeration so rows failing it never enter the output
        // Z-set — the intermediate full product is never materialised. The spine
        // join has no residual hook, so there it stays a post-join filter.
        if (ctx.Options.TraceFamily == TraceFamily.Spine)
        {
            var spineJoined = builder.SpineIncrementalInnerJoin(
                left, right, combine, leftCodec, rightCodec,
                ctx.Options.Compaction,
                keyComparer: StructuralRowComparer.Instance,
                leftValueComparer: StructuralRowComparer.Instance,
                rightValueComparer: StructuralRowComparer.Instance,
                frontier: frontier,
                monotoneKey: monotoneKey);
            return residual is null ? spineJoined : builder.Filter(spineJoined, row => residual(row));
        }

        return builder.IncrementalInnerJoin(
            left, right, combine, leftCodec, rightCodec, frontier, monotoneKey, residual);
    }

    // DBSPNET_TRACE_BLOCKS=join: an outer join's two traces as blocks, when both sides' shapes are
    // known and block-encodable on the flat family (docs/design-flat-trace-state.md §3.3).
    private static (ITraceBlockFormat Left, ITraceBlockFormat Right)? OuterBlockFormats(
        CompileContext ctx, (Schema Key, Schema Value)? left, (Schema Key, Schema Value)? right) =>
        TraceBlocksMode.Join && ctx.Options.TraceFamily != TraceFamily.Spine
            && left is ({ } lk, { } lv) && right is ({ } rk, { } rv)
            && TraceBlockFormats.Create(lk, lv) is { } lf && TraceBlockFormats.Create(rk, rv) is { } rf
            ? (lf, rf)
            : null;

    private static Stream<ZSet<StructuralRow, Z64>> EmitLeftJoin(
        CircuitBuilder builder,
        CompileContext ctx,
        Stream<IndexedZSet<StructuralRow, StructuralRow, Z64>> left,
        Stream<IndexedZSet<StructuralRow, StructuralRow, Z64>> right,
        Func<StructuralRow, StructuralRow, StructuralRow, StructuralRow> joinCombine,
        Func<StructuralRow, StructuralRow, StructuralRow> nullPadCombine,
        IIndexedZSetTraceCodec<StructuralRow, StructuralRow, Z64>? leftCodec,
        IIndexedZSetTraceCodec<StructuralRow, StructuralRow, Z64>? rightCodec,
        IFrontier? frontier = null,
        Func<StructuralRow, long>? monotoneKey = null,
        ReshardPlacement? leftReshard = null,
        ReshardPlacement? rightReshard = null,
        (Schema Key, Schema Value)? leftShape = null,
        (Schema Key, Schema Value)? rightShape = null,
        Func<StructuralRow, StructuralRow, StructuralRow, bool>? residual = null)
    {
        var blocks = OuterBlockFormats(ctx, leftShape, rightShape);
        if (blocks is ({ } leftFormat, { } rightFormat))
        {
            AttachIndexedDeltaFormat(left, leftFormat);
            AttachIndexedDeltaFormat(right, rightFormat);
        }

        return Recorded(
            builder, ctx,
            () => blocks is ({ } lf, { } rf)
                ? builder.BlockedLeftJoin(left, right, joinCombine, nullPadCombine, lf, rf, leftCodec, rightCodec, frontier, monotoneKey, residual)
                : residual is not null
                ? builder.ResidualLeftJoin(left, right, joinCombine, nullPadCombine, leftCodec, rightCodec, frontier, monotoneKey, residual)
                : ctx.Options.TraceFamily == TraceFamily.Spine
                ? builder.SpineIncrementalLeftJoin(
                    left, right, joinCombine, nullPadCombine, leftCodec, rightCodec,
                    ctx.Options.Compaction,
                    keyComparer: StructuralRowComparer.Instance,
                    leftValueComparer: StructuralRowComparer.Instance,
                    rightValueComparer: StructuralRowComparer.Instance,
                    frontier: frontier,
                    monotoneKey: monotoneKey)
                : builder.IncrementalLeftJoin(
                    left, right, joinCombine, nullPadCombine, leftCodec, rightCodec, frontier, monotoneKey),
            IZ("left.arrows", leftReshard, leftCodec),
            IZ("right.arrows", rightReshard, rightCodec));
    }

    /// <summary>A scalar subquery's LEFT join with <paramref name="fold"/> inside: the traces, files and placement
    /// of the join <see cref="EmitLeftJoin"/> would emit. Outer rows kept in an order (<see cref="ScalarFold.Order"/>) are
    /// stored under <paramref name="orderedKey"/>, or under their own key if the order is within it.</summary>
    private static Stream<ZSet<StructuralRow, Z64>> EmitFilteredScalarJoin(
        CircuitBuilder builder,
        CompileContext ctx,
        Stream<IndexedZSet<StructuralRow, StructuralRow, Z64>> left,
        Stream<IndexedZSet<StructuralRow, StructuralRow, Z64>> right,
        Stream<ZSet<StructuralRow, Z64>>? unkeyed,
        ScalarFold fold,
        Func<StructuralRow, object?> scalar,
        bool scalarMayRaise,
        Func<object?> empty,
        IIndexedZSetTraceCodec<StructuralRow, StructuralRow, Z64>? leftCodec,
        IIndexedZSetTraceCodec<StructuralRow, StructuralRow, Z64>? rightCodec,
        ReshardPlacement? leftReshard,
        ReshardPlacement? rightReshard,
        (Schema Key, Schema Value) leftShape,
        (Schema Key, Schema Value) rightShape,
        Schema? orderedKey = null)
    {
        var blocks = OuterBlockFormats(ctx, leftShape, rightShape);
        if (blocks is ({ } leftFormat, { } rightFormat))
        {
            AttachIndexedDeltaFormat(left, leftFormat);
            AttachIndexedDeltaFormat(right, rightFormat);
        }

        static IGroupTrace<StructuralRow, StructuralRow, Z64> Trace(ITraceBlockFormat? format, Func<StructuralRow, int>? hash = null) =>
            format is null ? new ManagedGroupTrace<StructuralRow, StructuralRow, Z64>() : new BlockedGroupTrace(format, hash);
        var leftTraceFormat = blocks is null || fold.Order is null ? blocks?.Left
            : fold.Order.WithinKey ? TraceBlockFormats.CreateOrdered(leftShape.Key, leftShape.Value, fold.Order.ValueHash)
            : TraceBlockFormats.Create(orderedKey!, leftShape.Value);
        return Recorded(
            builder, ctx,
            () =>
            {
                var output = new Stream<ZSet<StructuralRow, Z64>>(ZSet<StructuralRow, Z64>.Empty);
                AttachDeltaFormat(output, fold.OutSchema);
                builder.AddRawOperator(new FilteredScalarJoinOp(
                    left, right, unkeyed, output, fold.Filter, fold.Project, fold.ReadsScalar, leftShape.Value.Count, scalar, scalarMayRaise,
                    empty, Trace(leftTraceFormat, fold.Order is { WithinKey: false } ? ScalarOrder.Hash : null), Trace(blocks?.Right), leftCodec, rightCodec,
                    fold.Order));
                return output;
            },
            IZ("left.arrows", leftReshard, leftCodec),
            IZ("right.arrows", rightReshard, rightCodec));
    }

    private static Stream<ZSet<StructuralRow, Z64>> EmitFullJoin(
        CircuitBuilder builder,
        CompileContext ctx,
        Stream<IndexedZSet<StructuralRow, StructuralRow, Z64>> left,
        Stream<IndexedZSet<StructuralRow, StructuralRow, Z64>> right,
        Func<StructuralRow, StructuralRow, StructuralRow, StructuralRow> joinCombine,
        Func<StructuralRow, StructuralRow, StructuralRow> nullPadRightCombine,
        Func<StructuralRow, StructuralRow, StructuralRow> nullPadLeftCombine,
        IIndexedZSetTraceCodec<StructuralRow, StructuralRow, Z64>? leftCodec,
        IIndexedZSetTraceCodec<StructuralRow, StructuralRow, Z64>? rightCodec,
        IFrontier? frontier = null,
        Func<StructuralRow, long>? monotoneKey = null,
        ReshardPlacement? leftReshard = null,
        ReshardPlacement? rightReshard = null,
        (Schema Key, Schema Value)? leftShape = null,
        (Schema Key, Schema Value)? rightShape = null,
        Func<StructuralRow, StructuralRow, StructuralRow, bool>? residual = null)
    {
        var blocks = OuterBlockFormats(ctx, leftShape, rightShape);
        if (blocks is ({ } leftFormat, { } rightFormat))
        {
            AttachIndexedDeltaFormat(left, leftFormat);
            AttachIndexedDeltaFormat(right, rightFormat);
        }

        return Recorded(
            builder, ctx,
            () => blocks is ({ } lf, { } rf)
                ? builder.BlockedFullJoin(
                    left, right, joinCombine, nullPadRightCombine, nullPadLeftCombine, lf, rf, leftCodec, rightCodec, frontier, monotoneKey, residual)
                : residual is not null
                ? builder.ResidualFullJoin(
                    left, right, joinCombine, nullPadRightCombine, nullPadLeftCombine, leftCodec, rightCodec, frontier, monotoneKey, residual)
                : ctx.Options.TraceFamily == TraceFamily.Spine
                ? builder.SpineIncrementalFullJoin(
                    left, right, joinCombine, nullPadRightCombine, nullPadLeftCombine, leftCodec, rightCodec,
                    ctx.Options.Compaction,
                    keyComparer: StructuralRowComparer.Instance,
                    leftValueComparer: StructuralRowComparer.Instance,
                    rightValueComparer: StructuralRowComparer.Instance,
                    frontier: frontier,
                    monotoneKey: monotoneKey)
                : builder.IncrementalFullJoin(
                    left, right, joinCombine, nullPadRightCombine, nullPadLeftCombine,
                    leftCodec, rightCodec, frontier, monotoneKey),
            IZ("left.arrows", leftReshard, leftCodec),
            IZ("right.arrows", rightReshard, rightCodec));
    }

    private static Stream<ZSet<(StructuralRow Key, StructuralRow Value), Z64>> EmitAggregate(
        CircuitBuilder builder,
        CompileContext ctx,
        Stream<IndexedZSet<StructuralRow, StructuralRow, Z64>> input,
        IAggregator<StructuralRow, StructuralRow> aggregator,
        IIndexedZSetTraceCodec<StructuralRow, StructuralRow, Z64>? snapshotCodec,
        IFrontier? frontier = null,
        Func<StructuralRow, long>? monotoneKey = null,
        ReshardPlacement? reshard = null,
        (Schema Key, Schema Value)? shape = null)
    {
        // DBSPNET_TRACE_BLOCKS=agg: the input trace as blocks (docs/design-flat-trace-state.md §3.4).
        var format = TraceBlocksMode.Aggregate && ctx.Options.TraceFamily != TraceFamily.Spine && shape is ({ } key, { } value)
            ? TraceBlockFormats.Create(key, value)
            : null;

        if (format is not null)
        {
            AttachIndexedDeltaFormat(input, format);
        }

        // The keyed state blobs (aggstate.arrows) are keyed by the group key, like the trace.
        var blobs = snapshotCodec is { SupportsKeyedBlobs: true } && reshard is not null
            ? new KeyedBlobsReshardFile("aggstate.arrows", reshard, snapshotCodec)
            : null;
        return Recorded(
            builder, ctx,
            () => ctx.Options.TraceFamily == TraceFamily.Spine
                ? builder.SpineIncrementalAggregate(
                    input, aggregator, snapshotCodec,
                    ctx.Options.Compaction,
                    keyComparer: StructuralRowComparer.Instance,
                    valueComparer: StructuralRowComparer.Instance,
                    frontier: frontier,
                    monotoneKey: monotoneKey)
                : format is not null
                    ? builder.BlockedAggregate(input, aggregator, format, snapshotCodec, frontier, monotoneKey)
                    : builder.IncrementalAggregate(input, aggregator, snapshotCodec, frontier, monotoneKey),
            IZ("trace.arrows", reshard, snapshotCodec),
            blobs);
    }

    /// <summary>
    /// The fused aggregate (docs/design-bounded-memory.md §5.25): only with in-step spilling on and the
    /// aggregate's trace as blocks; otherwise null, and the caller emits the aggregate and its flatten
    /// as two operators.
    /// </summary>
    private static Stream<ZSet<StructuralRow, Z64>>? EmitAggregateRows(
        CircuitBuilder builder,
        CompileContext ctx,
        Stream<IndexedZSet<StructuralRow, StructuralRow, Z64>> input,
        IAggregator<StructuralRow, StructuralRow> aggregator,
        IIndexedZSetTraceCodec<StructuralRow, StructuralRow, Z64>? snapshotCodec,
        IFrontier? frontier,
        Func<StructuralRow, long>? monotoneKey,
        ReshardPlacement? reshard,
        (Schema Key, Schema Value) shape,
        Func<StructuralRow, StructuralRow, StructuralRow> flatten,
        Schema rowSchema)
    {
        if (SpillSettings.StepSpillRows is null || !TraceBlocksMode.Aggregate || ctx.Options.TraceFamily == TraceFamily.Spine)
        {
            return null;
        }

        if (TraceBlockFormats.Create(shape.Key, shape.Value) is not { } format
            || TraceBlockFormats.Create(rowSchema, Schema.Empty) is not { } rowFormat)
        {
            return null;
        }

        AttachIndexedDeltaFormat(input, format);
        var blobs = snapshotCodec is { SupportsKeyedBlobs: true } && reshard is not null
            ? new KeyedBlobsReshardFile("aggstate.arrows", reshard, snapshotCodec)
            : null;
        return Recorded(
            builder, ctx,
            () => builder.BlockedAggregateRows(
                input, aggregator, format, flatten, rowFormat,
                snapshotCodec, frontier, monotoneKey),
            IZ("trace.arrows", reshard, snapshotCodec),
            blobs);
    }

    /// <summary>
    /// If an aggregate's group key has a monotone column (per the monotonicity
    /// analyzer), returns the frontier to GC against and an extractor for the
    /// monotone value from the group-key row. The frontier is the min across all
    /// LATENESS sources bounding that column; GC only fires when every source
    /// has a frontier (a partial set would be unsound).
    /// </summary>
    private static (IFrontier? Frontier, Func<StructuralRow, long>? MonotoneKey) ResolveGroupKeyFrontier(
        AggregatePlan plan, CompileContext ctx)
    {
        for (var g = 0; g < plan.GroupKeys.Count; g++)
        {
            var sources = ctx.Monotonicity.Sources(plan, g);
            if (sources is not { Count: > 0 })
            {
                continue;
            }

            var frontiers = new List<IFrontier>(sources.Count);
            foreach (var source in sources)
            {
                if (ctx.Frontiers.TryGetValue(source, out var f))
                {
                    frontiers.Add(f);
                }
            }

            if (frontiers.Count != sources.Count)
            {
                continue;
            }

            var keyIndex = g;
            IFrontier frontier = frontiers.Count == 1 ? frontiers[0] : new MinFrontier(frontiers);

            // A monotone-function group key (e.g. date_trunc(ts)) lives in a
            // different value space than its source frontier; pass the bound
            // through the same transform before it thresholds the keys.
            if (ctx.Monotonicity.FrontierTransform(plan, g) is { } transform)
            {
                frontier = new TransformedFrontier(frontier, transform);
            }

            return (frontier, keyRow => MonotoneKey.Extract(keyRow[keyIndex]));
        }

        return (null, null);
    }

    /// <summary>
    /// If the DISTINCT's row carries a monotone column (per the analyzer, which
    /// passes monotonicity through DISTINCT), returns the frontier to GC against
    /// and an extractor for the monotone value from the row. As with the other
    /// GC sites, fires only when every source bounding that column has a frontier
    /// (a partial set would be unsound). GC is safe because the input late-drop
    /// removes sub-frontier rows, so no future delta can resurrect a collected
    /// row (which would otherwise re-emit a spurious +1).
    /// </summary>
    private static (IFrontier? Frontier, Func<StructuralRow, long>? MonotoneKey) ResolveDistinctFrontier(
        DistinctPlan plan, CompileContext ctx)
    {
        for (var c = 0; c < plan.Schema.Count; c++)
        {
            var sources = ctx.Monotonicity.Sources(plan, c);
            if (sources is not { Count: > 0 })
            {
                continue;
            }

            // This site GCs against the raw frontier, so it can only use a column
            // whose value IS the frontier value (identity transform). A
            // transformed monotone column (e.g. date_trunc) is skipped here.
            if (ctx.Monotonicity.FrontierTransform(plan, c) is not null)
            {
                continue;
            }

            var frontiers = new List<IFrontier>(sources.Count);
            foreach (var source in sources)
            {
                if (ctx.Frontiers.TryGetValue(source, out var f))
                {
                    frontiers.Add(f);
                }
            }

            if (frontiers.Count != sources.Count)
            {
                continue;
            }

            var colIndex = c;
            IFrontier frontier = frontiers.Count == 1 ? frontiers[0] : new MinFrontier(frontiers);
            return (frontier, row => MonotoneKey.Extract(row[colIndex]));
        }

        return (null, null);
    }

    /// <summary>
    /// If an equi-key is monotone on <em>both</em> input sides — the condition
    /// for a join to safely GC (no future delta arrives below the frontier on
    /// either input) — returns the min frontier over its sources and an
    /// extractor for the monotone value from the join-key row (which stores the
    /// equi-key columns in EquiKeys order). The analyzer's output marking asks
    /// the same of a key, and for outer joins flags only the preserved side's.
    /// <para>With a <paramref name="replicated"/> right side the frontier is the one all workers agreed on
    /// (<see cref="MutableFrontier.Agreed"/>), a step behind: collected by each worker's own, the copies would differ.</para>
    /// </summary>
    private static (IFrontier? Frontier, Func<StructuralRow, long>? MonotoneKey) ResolveJoinKeyFrontier(
        JoinPlan plan, CompileContext ctx, bool replicated = false)
    {
        for (var i = 0; i < plan.EquiKeys.Count; i++)
        {
            var eq = plan.EquiKeys[i];
            var leftSources = ctx.Monotonicity.Sources(plan.Left, eq.LeftIndex);
            var rightSources = ctx.Monotonicity.Sources(plan.Right, eq.RightIndex);
            if (leftSources is not { Count: > 0 } || rightSources is not { Count: > 0 })
            {
                continue;
            }

            // Join GC uses the raw frontier; only identity-transform keys qualify
            // (a transformed monotone key would need its bound transformed, which
            // this site doesn't do).
            if (ctx.Monotonicity.FrontierTransform(plan.Left, eq.LeftIndex) is not null
                || ctx.Monotonicity.FrontierTransform(plan.Right, eq.RightIndex) is not null)
            {
                continue;
            }

            var allSources = leftSources.Concat(rightSources).Distinct().ToList();
            var frontiers = new List<IFrontier>(allSources.Count);
            foreach (var source in allSources)
            {
                if (ctx.Frontiers.TryGetValue(source, out var f))
                {
                    frontiers.Add(replicated && f is MutableFrontier own ? own.Agreed : f);
                }
            }

            if (frontiers.Count != allSources.Count)
            {
                continue;
            }

            var keyIndex = i;
            IFrontier frontier = frontiers.Count == 1 ? frontiers[0] : new MinFrontier(frontiers);
            return (frontier, keyRow => MonotoneKey.Extract(keyRow[keyIndex]));
        }

        return (null, null);
    }

    // ---- Scan collection ----

    /// <summary>A scanned base table's declared schema and per-column LATENESS bounds.</summary>
    private sealed record ScanInfo(Schema Schema, IReadOnlyDictionary<int, long>? Lateness, bool AppendOnly = false);

    /// <summary>
    /// A clock-driven frontier a temporal filter advertises on the input column its time key
    /// reduces to: its window <see cref="LatenessSource"/>
    /// (<see cref="MonotonicityAnalyzer.TemporalSourceOf"/>, or for a filter with only an appear bound
    /// <see cref="MonotonicityAnalyzer.AppearSourceOf"/>, then <see cref="AppearOnly"/>), the disappear
    /// offset (the appear offset for an appear-only filter), the clock value
    /// space (<see cref="Clock"/>), and whether the key was <c>CAST(ts AS DATE)</c> (so the column is
    /// the µs timestamp while the filter ran in day units). The GC frontier is
    /// <c>transform(clock) − Offset</c> mapped into the column's space (see
    /// <see cref="ClockOffsetTransform"/>).
    /// </summary>
    private readonly record struct TemporalFrontierSpec(
        LatenessSource Source, long Offset, TemporalClock Clock, bool CastTimestampToDate, bool AppearOnly = false);

    /// <summary>
    /// The body to compile in place of a single-use CTE reference or an inlined program
    /// view reference, or <see langword="null"/> when <paramref name="plan"/> is not one.
    /// A CTE body is optimized here, as the cached path optimizes it, once per CTE.
    /// </summary>
    private static LogicalPlan? Unwrap(LogicalPlan plan, CompileContext ctx)
    {
        switch (plan)
        {
            case ScanPlan s when ctx.InlineViews is { } views && views.TryGetValue(s.TableName, out var view):
                return view;
            // A CTE with a stream already registered (e.g. a recursive feedback stream)
            // always resolves to that stream.
            case CteScanPlan c when ctx.SingleUseCtes is { } ctes && ctes.Contains(c.Cte)
                                    && !ctx.CteCache.ContainsKey(c.Cte):
                if (!ctx.InlinedCteBodies.TryGetValue(c.Cte, out var body))
                {
                    body = DbspNet.Sql.Optimizer.PlanOptimizer.OptimizeCteBody(c.Cte.Plan);
                    ctx.InlinedCteBodies[c.Cte] = body;
                }

                return body;
            default:
                return null;
        }
    }

    /// <summary>
    /// Counts references under <paramref name="root"/>: each scanned name, and each CTE
    /// (a CTE's body is walked once, at its first reference). Scans of a view in
    /// <paramref name="inlineViews"/> also count that view's body, which compiles in place.
    /// Self-references of recursive CTEs are reported separately: never inlinable. A count under a
    /// shared node is only told apart as 1 or more (<see cref="SharedNodeVisits"/>).
    /// </summary>
    internal static (Dictionary<string, int> Scans, Dictionary<CteRef, int> Ctes, HashSet<CteRef> Recursive)
        CountReferences(LogicalPlan root, IReadOnlyDictionary<string, LogicalPlan>? inlineViews = null)
    {
        var scans = new Dictionary<string, int>(StringComparer.Ordinal);
        var ctes = new Dictionary<CteRef, int>();
        var recursive = new HashSet<CteRef>();
        var visits = new SharedNodeVisits();
        Walk(root);
        return (scans, ctes, recursive);

        void Walk(LogicalPlan p)
        {
            if (!visits.Enter(p))
            {
                return;
            }

            switch (p)
            {
                case ScanPlan s:
                    scans[s.TableName] = scans.GetValueOrDefault(s.TableName) + 1;
                    if (inlineViews is not null && inlineViews.TryGetValue(s.TableName, out var view))
                    {
                        Walk(view);
                    }

                    break;
                case CteScanPlan c:
                    var n = ctes.GetValueOrDefault(c.Cte) + 1;
                    ctes[c.Cte] = n;
                    if (n == 1 && !recursive.Contains(c.Cte))
                    {
                        Walk(c.Cte.Plan);
                    }

                    break;
                case RecursiveCtePlan r:
                    recursive.Add(r.SelfRef);
                    ForEachChild(r, Walk);
                    break;
                default:
                    ForEachChild(p, Walk);
                    break;
            }
        }
    }

    /// <summary>
    /// The plan nodes reached through more than one parent under <paramref name="root"/>, by
    /// reference, walking into inlined view bodies and each CTE body once (as
    /// <see cref="CountReferences"/> does). A node reached twice is not walked twice.
    /// </summary>
    internal static IReadOnlySet<LogicalPlan> SharedPlanNodes(
        LogicalPlan root, IReadOnlyDictionary<string, LogicalPlan>? inlineViews = null)
    {
        var seen = new HashSet<LogicalPlan>(ReferenceEqualityComparer.Instance);
        var shared = new HashSet<LogicalPlan>(ReferenceEqualityComparer.Instance);
        var ctes = new HashSet<CteRef>();
        Walk(root);
        return shared;

        void Walk(LogicalPlan p)
        {
            if (!seen.Add(p))
            {
                shared.Add(p);
                return;
            }

            switch (p)
            {
                case ScanPlan s when inlineViews is not null && inlineViews.TryGetValue(s.TableName, out var view):
                    Walk(view);
                    break;
                case CteScanPlan c:
                    if (ctes.Add(c.Cte))
                    {
                        Walk(c.Cte.Plan);
                    }

                    break;
                case RecursiveCtePlan r:
                    ctes.Add(r.SelfRef);
                    ForEachChild(r, Walk);
                    break;
                default:
                    ForEachChild(p, Walk);
                    break;
            }
        }
    }

    /// <summary>
    /// Visits every child plan of <paramref name="p"/> (not CTE bodies: a
    /// <see cref="CteScanPlan"/> is a leaf). Exhaustive, like <see cref="CollectScans"/>:
    /// an unknown node type throws rather than being silently skipped.
    /// </summary>
    internal static void ForEachChild(LogicalPlan p, Action<LogicalPlan> visit)
    {
        switch (p)
        {
            case ScanPlan or CteScanPlan:
                break;
            case FilterPlan f:
                visit(f.Input);
                break;
            case TemporalFilterPlan tf:
                visit(tf.Input);
                break;
            case ProjectPlan pr:
                visit(pr.Input);
                break;
            case JoinPlan j:
                visit(j.Left);
                visit(j.Right);
                break;
            case AggregatePlan a:
                visit(a.Input);
                break;
            case ScalarSubqueryJoinPlan s:
                visit(s.Input);
                foreach (var sub in s.Subqueries)
                {
                    visit(sub);
                }

                break;
            case SemiJoinPlan sj:
                visit(sj.Input);
                visit(sj.Subquery);
                break;
            case CorrelatedScalarSubqueryJoinPlan csp:
                visit(csp.Input);
                visit(csp.Subquery);
                break;
            case UnionAllPlan u:
                foreach (var branch in u.Branches)
                {
                    visit(branch);
                }

                break;
            case DistinctPlan d:
                visit(d.Input);
                break;
            case TopKPlan t:
                visit(t.Input);
                break;
            case PartitionedTopKPlan pt:
                visit(pt.Input);
                break;
            case PartitionedRankPlan prk:
                visit(prk.Input);
                break;
            case WindowAggregatePlan wa:
                visit(wa.Input);
                break;
            case WindowOffsetPlan wo:
                visit(wo.Input);
                break;
            case DifferencePlan diff:
                visit(diff.Left);
                visit(diff.Right);
                break;
            case RecursiveCtePlan r:
                visit(r.BasePlan);
                visit(r.RecursivePlan);
                break;
            default:
                throw new InvalidOperationException($"unsupported plan node {p.GetType().Name}");
        }
    }

    /// <summary>The CTEs under <paramref name="root"/> that compile inline: referenced
    /// exactly once and not recursive. Empty when <see cref="InlineSingleUseMode"/> is off.</summary>
    private static IReadOnlySet<CteRef> SingleUseCtes(
        LogicalPlan root, IReadOnlyDictionary<string, LogicalPlan>? inlineViews = null)
    {
        if (!InlineSingleUseMode.Enabled)
        {
            return new HashSet<CteRef>();
        }

        var (_, ctes, recursive) = CountReferences(root, inlineViews);
        return ctes.Where(kv => kv.Value == 1 && !recursive.Contains(kv.Key)).Select(kv => kv.Key).ToHashSet();
    }

    private static (Dictionary<string, ScanInfo> Scans, List<TemporalFrontierSpec> Temporal) CollectScans(
        LogicalPlan plan)
    {
        var result = new Dictionary<string, ScanInfo>(StringComparer.Ordinal);
        var temporal = new List<TemporalFrontierSpec>();
        var visitedCtes = new HashSet<CteRef>();
        var seen = new HashSet<LogicalPlan>(ReferenceEqualityComparer.Instance);
        Walk(plan);
        return (result, temporal);

        void Walk(LogicalPlan p)
        {
            // A shared node registers the same scans and frontiers each time.
            if (!seen.Add(p))
            {
                return;
            }

            switch (p)
            {
                case ScanPlan s:
                    if (!result.ContainsKey(s.TableName))
                    {
                        // Register the table's *declared* schema (sans alias qualifier)
                        // plus any LATENESS bounds. We rebuild rows without the
                        // qualifier in TableInput.
                        result[s.TableName] = new ScanInfo(s.Schema, s.ColumnLateness, s.AppendOnly);
                    }

                    break;
                case CteScanPlan c:
                    // Recurse into the CTE's underlying plan so any base
                    // tables it scans are registered as circuit inputs. Dedup
                    // via identity so a CTE referenced twice walks once.
                    if (visitedCtes.Add(c.Cte))
                    {
                        Walk(c.Cte.Plan);
                    }

                    break;
                case FilterPlan f:
                    Walk(f.Input);
                    break;
                case TemporalFilterPlan tf:
                    // A disappear-bounded temporal filter whose time key reduces to an
                    // input column (bare, or CAST(ts AS DATE)) advertises a clock-driven
                    // GC frontier, identified by its window. Matches the source
                    // MonotonicityAnalyzer marks for the same node.
                    if (MonotonicityAnalyzer.TemporalSourceOf(tf) is { } source
                        && MonotonicityAnalyzer.TemporalKeySource(tf.TimeKey) is { } src)
                    {
                        temporal.Add(new TemporalFrontierSpec(
                            source, tf.DisappearOffset!.Value, tf.Clock, src.CastTimestampToDate));
                    }
                    else if (MonotonicityAnalyzer.AppearSourceOf(tf) is { } appear
                             && MonotonicityAnalyzer.TemporalKeySource(tf.TimeKey) is { } appearKey)
                    {
                        // An appear-only filter's clock frontier (#140). It bounds the key only
                        // together with the input's LATENESS frontiers, so where the analyzer finds
                        // none it is registered but unread.
                        temporal.Add(new TemporalFrontierSpec(
                            appear, tf.AppearOffset!.Value, tf.Clock, appearKey.CastTimestampToDate, AppearOnly: true));
                    }

                    Walk(tf.Input);
                    break;
                case ProjectPlan pr:
                    Walk(pr.Input);
                    break;
                case JoinPlan j:
                    Walk(j.Left);
                    Walk(j.Right);
                    break;
                case AggregatePlan a:
                    Walk(a.Input);
                    break;
                case ScalarSubqueryJoinPlan s:
                    Walk(s.Input);
                    foreach (var sub in s.Subqueries)
                    {
                        Walk(sub);
                    }

                    break;
                case SemiJoinPlan sj:
                    Walk(sj.Input);
                    Walk(sj.Subquery);
                    break;
                case CorrelatedScalarSubqueryJoinPlan csp:
                    Walk(csp.Input);
                    Walk(csp.Subquery);
                    break;
                case UnionAllPlan u:
                    foreach (var branch in u.Branches)
                    {
                        Walk(branch);
                    }

                    break;
                case DistinctPlan d:
                    Walk(d.Input);
                    break;
                case TopKPlan t:
                    Walk(t.Input);
                    break;
                case PartitionedTopKPlan pt:
                    Walk(pt.Input);
                    break;
                case PartitionedRankPlan pr:
                    Walk(pr.Input);
                    break;
                case WindowAggregatePlan wa:
                    Walk(wa.Input);
                    break;
                case WindowOffsetPlan wo:
                    Walk(wo.Input);
                    break;
                case DifferencePlan diff:
                    Walk(diff.Left);
                    Walk(diff.Right);
                    break;
                case RecursiveCtePlan r:
                    // Walk both the base and recursive subplans to register
                    // every base-table scan they depend on as a circuit input.
                    // Mark the self-ref as visited so we don't re-enter the
                    // recursive plan through the self-ref CteScanPlan's back-edge.
                    visitedCtes.Add(r.SelfRef);
                    Walk(r.BasePlan);
                    Walk(r.RecursivePlan);
                    break;
                default:
                    throw new InvalidOperationException($"unsupported plan node {p.GetType().Name}");
            }
        }
    }

    /// <summary>
    /// Identifies a shareable right-side arrangement: the source relation — a
    /// <see cref="CteRef"/> instance (reference identity) or a base-table name
    /// (value identity) — plus the right equi-key column indices. Two INNER
    /// joins with the same source and key compile to one shared arrangement.
    /// Default record equality does the right thing: <see cref="CteRef"/> has no
    /// value equality so it compares by reference; a table-name string compares
    /// by value; <see cref="KeySig"/> is a string.
    /// </summary>
    private readonly record struct ArrangementKey(object Source, string KeySig);

    /// <summary>
    /// A built shared right arrangement: the indexed delta stream (shared as the
    /// <c>dr</c> side) and the flat <see cref="IArrangement{TKey,TValue,TWeight}"/>
    /// or spine <see cref="ISpineArrangement{TKey,TValue,TWeight}"/> handle (the
    /// <c>R_t</c> side) the shared-right joins read.
    /// </summary>
    private sealed record SharedArrangement(
        Stream<IndexedZSet<StructuralRow, StructuralRow, Z64>> RightIndexed,
        object Arrangement);

    /// <summary>
    /// Finds (relation, right-key) pairs used as the right input of ≥2 INNER
    /// joins, so the compiler builds one shared arrangement for them instead of
    /// a private right trace per join (docs/design-row-representation.md §9.6).
    /// Only bare <see cref="ScanPlan"/> / <see cref="CteScanPlan"/> right inputs
    /// qualify: those compile to a single shared stream
    /// (<see cref="CompileContext.Scans"/> / <see cref="CompileContext.CteCache"/>),
    /// so the arrangement built over the first reference is exactly what the
    /// others need. NULL-accepting (set-op-synthesised) joins are excluded; the
    /// per-join GC-frontier and snapshot guards are applied later at the compile
    /// site. Mirrors the <see cref="CollectScans"/> traversal.
    /// </summary>
    private static IReadOnlySet<ArrangementKey> CollectShareableArrangements(LogicalPlan plan)
    {
        var counts = new Dictionary<ArrangementKey, int>();
        var visitedCtes = new HashSet<CteRef>();
        var visits = new SharedNodeVisits();
        Walk(plan);

        var shareable = new HashSet<ArrangementKey>();
        foreach (var (key, n) in counts)
        {
            if (n >= 2)
            {
                shareable.Add(key);
            }
        }

        return shareable;

        void Tally(JoinPlan j)
        {
            if (j.JoinType != DbspNet.Sql.Parser.Ast.JoinType.Inner || j.AllowNullKeys || j.Spread)
            {
                return;
            }

            if (RightShareSource(j.Right) is not { } source)
            {
                return;
            }

            var (_, rightIndices) = ExtractEquiKeyIndices(j);
            var key = new ArrangementKey(source, string.Join(",", rightIndices));
            counts[key] = counts.TryGetValue(key, out var c) ? c + 1 : 1;
        }

        void Walk(LogicalPlan p)
        {
            if (!visits.Enter(p))
            {
                return;
            }

            switch (p)
            {
                case ScanPlan:
                    break;
                case CteScanPlan c:
                    if (visitedCtes.Add(c.Cte))
                    {
                        Walk(c.Cte.Plan);
                    }

                    break;
                case FilterPlan f:
                    Walk(f.Input);
                    break;
                case TemporalFilterPlan tf:
                    Walk(tf.Input);
                    break;
                case ProjectPlan pr:
                    Walk(pr.Input);
                    break;
                case JoinPlan j:
                    Tally(j);
                    Walk(j.Left);
                    Walk(j.Right);
                    break;
                case AggregatePlan a:
                    Walk(a.Input);
                    break;
                case ScalarSubqueryJoinPlan s:
                    Walk(s.Input);
                    foreach (var sub in s.Subqueries)
                    {
                        Walk(sub);
                    }

                    break;
                case SemiJoinPlan sj:
                    Walk(sj.Input);
                    Walk(sj.Subquery);
                    break;
                case CorrelatedScalarSubqueryJoinPlan csp:
                    Walk(csp.Input);
                    Walk(csp.Subquery);
                    break;
                case UnionAllPlan u:
                    foreach (var branch in u.Branches)
                    {
                        Walk(branch);
                    }

                    break;
                case DistinctPlan d:
                    Walk(d.Input);
                    break;
                case TopKPlan t:
                    Walk(t.Input);
                    break;
                case PartitionedTopKPlan pt:
                    Walk(pt.Input);
                    break;
                case PartitionedRankPlan pr:
                    Walk(pr.Input);
                    break;
                case WindowAggregatePlan wa:
                    Walk(wa.Input);
                    break;
                case WindowOffsetPlan wo:
                    Walk(wo.Input);
                    break;
                case DifferencePlan diff:
                    Walk(diff.Left);
                    Walk(diff.Right);
                    break;
                case RecursiveCtePlan r:
                    visitedCtes.Add(r.SelfRef);
                    Walk(r.BasePlan);
                    Walk(r.RecursivePlan);
                    break;
                default:
                    // Unknown node: don't recurse. Missing a nested join only
                    // forgoes an optimization; it is never a correctness issue.
                    break;
            }
        }
    }

    private static object? RightShareSource(LogicalPlan right) => right switch
    {
        CteScanPlan c => c.Cte,
        ScanPlan s => s.TableName,
        _ => null,
    };

    // ---- Plan → stream ----

    // Diagnostic counters for the per-reference subplan memo (CSE). Not part of the
    // runtime contract; used by benchmark/plan-dump tooling to confirm shared
    // subplans compile once. Not thread-safe.
    internal static int MemoHits { get; set; }

    internal static int MemoMisses { get; set; }

    private static Stream<ZSet<StructuralRow, Z64>> CompilePlan(
        CircuitBuilder builder,
        LogicalPlan plan,
        CompileContext ctx)
    {
        // A subplan interned by PlanCse appears at multiple parents by reference;
        // compile it once and share the stream (each consumer adds its own downstream
        // ops / exchanges). Scans and CTE scans have their own dedicated caches below,
        // so skip them here to avoid a redundant second lookup.
        if (plan is not (ScanPlan or CteScanPlan) && ctx.PlanCache.TryGetValue(plan, out var memo))
        {
            MemoHits++;
            return memo;
        }

        MemoMisses++;
        Stream<ZSet<StructuralRow, Z64>> stream;
        if (StateAttribution.Tagging)
        {
            // Measurement-only (Phase 0 state census): every operator registered while this node
            // compiles, and not inside a child's own compile, is tagged with this node.
            var outer = builder.BuildTag;
            builder.BuildTag = plan;
            try
            {
                stream = CompilePlanUncached(builder, plan, ctx);
            }
            finally
            {
                builder.BuildTag = outer;
            }
        }
        else
        {
            stream = CompilePlanUncached(builder, plan, ctx);
        }

        AttachDeltaFormat(stream, plan.Schema);
        if (plan is not (ScanPlan or CteScanPlan))
        {
            ctx.PlanCache[plan] = stream;
        }

        return stream;
    }

    /// <summary>
    /// In-step delta spilling (docs/design-bounded-memory.md §5.14, D3): give a structural stream its
    /// rows' Z-set block format, so the operator writing it builds a delta past
    /// <c>DBSPNET_STEP_SPILL_ROWS</c> as blocks. Only while the knob is on (otherwise no format, and
    /// every builder is the plain one); the first schema a stream is given wins (a pass-through plan
    /// returns its input's stream).
    /// </summary>
    internal static void AttachDeltaFormat(Stream<ZSet<StructuralRow, Z64>> stream, Schema schema)
    {
        if (SpillSettings.StepSpillRows is null || stream.DeltaFormat is not null)
        {
            return;
        }

        stream.DeltaFormat = TraceBlockFormats.Create(schema, Schema.Empty);
    }

    /// <summary>
    /// D4 (docs/design-bounded-memory.md §5.22): give an indexed stream its consumer's trace block format
    /// (key and value schemas), so the index operator writing it builds a delta past
    /// <c>DBSPNET_STEP_SPILL_ROWS</c> as block runs the consumer's trace can adopt. Only while the knob is
    /// on; the first format a stream is given wins (a delta whose layout a trace cannot read is
    /// integrated as a managed level, as before).
    /// </summary>
    internal static void AttachIndexedDeltaFormat(Stream<IndexedZSet<StructuralRow, StructuralRow, Z64>> stream, ITraceBlockFormat format)
    {
        if (SpillSettings.StepSpillRows is null || stream.DeltaFormat is not null)
        {
            return;
        }

        stream.DeltaFormat = format;
    }

    private static Stream<ZSet<StructuralRow, Z64>> CompilePlanUncached(
        CircuitBuilder builder,
        LogicalPlan plan,
        CompileContext ctx)
    {
        switch (plan)
        {
            case ScanPlan or CteScanPlan when Unwrap(plan, ctx) is { } inlined:
                // A single-use CTE / non-output view compiles inline at its reference.
                return CompilePlan(builder, inlined, ctx);

            case ScanPlan s:
                return ctx.Scans[s.TableName];

            case CteScanPlan c:
                // First reference compiles the CTE's underlying plan and
                // caches the stream by identity; subsequent references share
                // that stream. Downstream schema (column qualifiers) may
                // differ per scan but row content is the same.
                if (!ctx.CteCache.TryGetValue(c.Cte, out var cached))
                {
                    // Optimize the CTE body (the top-level view/query plan is
                    // optimized by its caller, but its CTE bodies are CteScan
                    // leaves the optimizer doesn't descend into — so much of a
                    // WITH-heavy query's logic, e.g. an EXISTS/NOT-EXISTS body,
                    // would compile un-optimized). Optimize is a pass-through on
                    // recursive plans, so a recursive CTE body is left intact.
                    cached = CompilePlan(
                        builder, DbspNet.Sql.Optimizer.PlanOptimizer.OptimizeCteBody(c.Cte.Plan), ctx);
                    ctx.CteCache[c.Cte] = cached;
                }

                return cached;

            case FilterPlan:
            case ProjectPlan:
                // Both lower to pointwise linear passes; fuse a maximal chain of
                // consecutive Filter/Project nodes into one Apply.
                return CompileLinearChain(builder, plan, ctx);

            case TemporalFilterPlan tf:
                return CompileTemporalFilter(builder, tf, ctx);

            case JoinPlan j:
                return CompileJoin(builder, j, ctx);

            case AggregatePlan a:
                return WithEmptySetRow(builder, a, CompileAggregate(builder, a, ctx), ctx);

            case ScalarSubqueryJoinPlan s:
                return CompileScalarSubqueryJoin(builder, s, ctx);

            case SemiJoinPlan sj:
                return CompileSemiJoin(builder, sj, ctx);

            case CorrelatedScalarSubqueryJoinPlan csp:
                return CompileCorrelatedScalarSubqueryJoin(builder, csp, ctx);

            case UnionAllPlan u:
                {
                    // UNION ALL is Z-set addition: successive builder.Union
                    // of pairwise-aligned branches.
                    var result = CompilePlan(builder, u.Branches[0], ctx);
                    for (var i = 1; i < u.Branches.Count; i++)
                    {
                        var next = CompilePlan(builder, u.Branches[i], ctx);
                        result = builder.Union(result, next);
                    }

                    return result;
                }

            case DistinctPlan d:
                {
                    var distinctCodec = ctx.SnapshotCodecs?.CreateZSetTraceCodec(d.Schema);
                    var (gcFrontier, gcMonotoneKey) = ResolveDistinctFrontier(d, ctx);
                    // Parallel: re-shard by the whole row (DISTINCT's key) so
                    // identical rows co-locate and dedup on one worker; the gather
                    // then unions the disjoint survivors. `Exchange` is an
                    // identity passthrough at W<=1, so W=1 is byte-identical.
                    // The input's Filter/Project chain runs in the sender (§5.56).
                    var distinctInput = ctx.Workers > 1
                        ? CompileExchangedInput(builder, d.Input, ctx, WholeRowPartition(d.Schema))
                        : CompilePlan(builder, d.Input, ctx);

                    return EmitDistinct(
                        builder, ctx, distinctInput, d.Schema, distinctCodec,
                        gcFrontier, gcMonotoneKey,
                        reshard: ctx.Workers > 1 ? ReshardPlacement.WholeRow(d.Schema) : null);
                }

            case DifferencePlan diff:
                {
                    var l = CompilePlan(builder, diff.Left, ctx);
                    var r = CompilePlan(builder, diff.Right, ctx);
                    return builder.Difference(l, r);
                }

            case RecursiveCtePlan rcp:
                return CompileRecursiveCte(builder, rcp, ctx);

            case TopKPlan t:
                return CompileTopK(builder, t, ctx);

            case PartitionedTopKPlan pt:
                return CompilePartitionedTopK(builder, pt, ctx);

            case PartitionedRankPlan pr:
                return RankedCut(pr, ctx) is { } cut
                    ? CompilePartitionedTopK(builder, cut, ctx, emitRank: true)
                    : CompilePartitionedRank(builder, pr, ctx);

            case WindowAggregatePlan wa:
                return CompileWindowAggregate(builder, wa, ctx);

            case WindowOffsetPlan wo:
                return CompileWindowOffset(builder, wo, ctx);

            default:
                throw new InvalidOperationException($"unsupported plan node {plan.GetType().Name}");
        }
    }

    // ---- Temporal filter (NOW() / advancing-clock predicate) ----

    private static Stream<ZSet<StructuralRow, Z64>> CompileTemporalFilter(
        CircuitBuilder builder,
        TemporalFilterPlan plan,
        CompileContext ctx)
    {
        // Parallel program, filter over another view's scan (through filters and projections): the
        // view-scan arrives unpartitioned, so the filter's integrated rows would have no reproducible
        // re-shard placement. Re-shard the input by its whole row first, the way a table's input is
        // split, so they do (docs/design-program-temporal.md §6). Its chain runs in the sender.
        Stream<ZSet<StructuralRow, Z64>> input;
        if (ctx.Workers > 1 && ctx.ProgramViews is { } views && ScansAViewLinearly(plan.Input, views))
        {
            input = CompileExchangedInput(builder, plan.Input, ctx, WholeRowPartition(plan.Input.Schema));
            ctx.SetPartition(input, new PartitionInfo(ShardDisjoint: true, PartitionKey: null));
            ctx.WholeRowStreams[input] = plan.Input.Schema;
        }
        else
        {
            input = CompilePlan(builder, plan.Input, ctx);
        }

        // Time-key extraction and the clock both live in the unit fixed by
        // plan.Clock; the operator is unit-agnostic (it only compares longs), so
        // the whole DATE case is just a different key carrier + a day-floored
        // clock — no operator change. A NULL key maps to null (never valid).
        var timeKeyScalar = ExpressionCompiler.CompileScalar(plan.TimeKey);
        Func<StructuralRow, long?> timeKey;
        IFrontier clock;
        if (plan.Clock == TemporalClock.Date)
        {
            // DATE key: day-number; clock floored to its day (CURRENT_DATE).
            timeKey = row => timeKeyScalar(row) is Date32 d ? d.Days : null;
            clock = new TransformedFrontier(builder.LogicalClock, Date32.DayNumberFloor);
        }
        else
        {
            // TIMESTAMP key: microseconds since epoch; raw µs clock.
            timeKey = row => timeKeyScalar(row) is Timestamp ts ? ts.Microseconds : null;
            clock = builder.LogicalClock;
        }

        var codec = ctx.SnapshotCodecs?.CreateZSetTraceCodec(plan.Schema);
        var mark = ReshardRecorder.Mark(builder);
        var output = builder.TemporalFilter(
            input,
            timeKey,
            plan.AppearOffset,
            plan.AppearInclusive,
            plan.DisappearOffset,
            plan.DisappearInclusive,
            clock,
            codec);

        if (ctx.Workers > 1)
        {
            // The operator keeps, on each worker, the rows that arrived there and emits a subset of
            // them, so its output is partitioned exactly as its input: pass the partition through, so
            // a downstream aggregate on the same key can elide its exchange.
            var inputPartition = ctx.GetPartition(input);
            ctx.SetPartition(output, inputPartition);
            var wholeRow = ctx.WholeRowStreams.TryGetValue(input, out var wholeRowSchema) ? wholeRowSchema : null;
            if (wholeRow is not null)
            {
                ctx.WholeRowStreams[output] = wholeRow;
            }

            // Its integrated rows must re-shard to where the input will deliver each row's future
            // deltas: ComputeValid skips non-positive weights, so a row's +1 and its later −1 must
            // meet on one worker, and an elided downstream exchange trusts the placement.
            if (ctx.Reshard is { } reshard)
            {
                if (TemporalFilterPlacement(inputPartition, wholeRow) is { } placement)
                {
                    reshard.Record(builder, mark, Z("trace.arrows", placement, codec));
                }
                else
                {
                    reshard.RecordUnsupported(
                        builder,
                        mark,
                        "a temporal filter whose input is not placed by a reproducible hash (after a projection, "
                        + "a union or a broadcast join) cannot be re-sharded (docs/design-program-temporal.md §2 Q3)");
                }
            }
        }

        return output;
    }

    /// <summary>Whether <paramref name="plan"/> is a scan of one of <paramref name="views"/> under only
    /// filters and projections: a temporal filter's input whose placement the view boundary hid.</summary>
    private static bool ScansAViewLinearly(LogicalPlan plan, IReadOnlySet<string> views)
    {
        while (true)
        {
            switch (plan)
            {
                case FilterPlan f:
                    plan = f.Input;
                    break;
                case ProjectPlan pr:
                    plan = pr.Input;
                    break;
                case ScanPlan s:
                    return views.Contains(s.TableName);
                default:
                    return false;
            }
        }
    }

    /// <summary>Where a broadcast join's left trace lives: where its input put each row, because the
    /// output claims the input's partition and a consumer may elide its exchange on it. With no
    /// partition to claim, every consumer reads the sum over workers, but a row's later delete must still meet it
    /// (<see cref="ReshardPlacement.Arrival"/>): by <paramref name="arrival"/> where that is known, else anywhere.</summary>
    private static ReshardPlacement BroadcastLeftPlacement(PartitionInfo input, Func<StructuralRow, int>? arrival)
    {
        if (input.Gathered)
        {
            return ReshardPlacement.OnWorker0;
        }

        return input.PartitionKey is { } key && input.KeySchema is { } keySchema
            ? new ReshardPlacement.HashOfValue(row => StablePartitionHash.OfRow(row, key, keySchema))
            : arrival is not null
            ? new ReshardPlacement.Arrival(arrival)
            : ReshardPlacement.Anywhere;
    }

    // Static, so that no recorded placement holds a compile's context.
    private static Func<StructuralRow, int> ArrivalOfTable(Schema schema) => row => StablePartitionHash.OfWholeRow(row, schema);

    /// <summary>Where a stream's rows arrive, claimed or not: for a reader that cannot rely on the claim, but whose stored
    /// rows must still meet their later deletes.</summary>
    private static Func<StructuralRow, int>? ArrivalOf(PartitionInfo input, Func<StructuralRow, int>? arrival) =>
        input.Gathered ? static _ => 0
        : input.PartitionKey is { } key && input.KeySchema is { } keySchema ? row => StablePartitionHash.OfRow(row, key, keySchema)
        : arrival;

    /// <summary>
    /// Where a temporal filter's integrated rows live at W&gt;1: where its input stream puts each row
    /// (docs/design-program-temporal.md §2 Q3), or null when that is not a reproducible hash.
    /// </summary>
    private static ReshardPlacement? TemporalFilterPlacement(PartitionInfo input, Schema? wholeRow)
    {
        if (input.Gathered)
        {
            return ReshardPlacement.OnWorker0;
        }

        if (input.PartitionKey is { } key && input.KeySchema is { } keySchema)
        {
            // The hash the upstream exchange used, from the key columns the row still carries.
            return new ReshardPlacement.Hash(row => StablePartitionHash.OfRow(row, key, keySchema));
        }

        return wholeRow is not null ? ReshardPlacement.WholeRow(wholeRow) : null;
    }

    // ---- TOP-K (ORDER BY ... LIMIT/OFFSET) ----

    private static Stream<ZSet<StructuralRow, Z64>> CompileTopK(
        CircuitBuilder builder,
        TopKPlan plan,
        CompileContext ctx)
    {
        var input = CompilePlan(builder, plan.Input, ctx);

        // Parallel: a global ORDER BY … LIMIT ranks the whole relation, so gather it
        // onto worker 0 and run the serial operator there (identity at W<=1).
        if (ctx.Workers > 1)
        {
            input = GatherToWorkerZero(builder, input, plan.Input.Schema);
        }

        var comparer = BuildStructuralSortComparer(plan.SortKeys);
        var codec = ctx.SnapshotCodecs?.CreateZSetTraceCodec(plan.Schema);
        return MarkGathered(ctx, Array.Empty<ResolvedExpression>(),
            Recorded(
                builder, ctx, () => builder.TopK(input, comparer, plan.Offset ?? 0, plan.Limit, codec),
                Z("trace.arrows", ctx.Workers > 1 ? ReshardPlacement.OnWorker0 : null, codec)));
    }

    /// <summary>
    /// Parallel (W&gt;1) only: route every row of <paramref name="input"/> to worker 0,
    /// for an operator with no key to shard on (a global rank / window / TOP-K). The
    /// serial operator downstream then sees the whole relation on worker 0 and an
    /// empty input — so it emits nothing — on every other worker.
    /// </summary>
    private static Stream<ZSet<StructuralRow, Z64>> GatherToWorkerZero(
        CircuitBuilder builder,
        Stream<ZSet<StructuralRow, Z64>> input,
        Schema rows) =>
        builder.Exchange(ExchangeFormats.Attach(builder, input, rows), static _ => 0);

    // Whether a window operator holds its partitions as blocks. One that holds rows gets the block formats
    // all the same: a snapshot of one that held blocks is in them. Asked outside the lambda that builds the
    // operator: a context captured there is held by the operator's own lambdas, and through it every stream.
    private static bool HoldsWindowBlocks(CompileContext ctx) =>
        TraceBlocksMode.Window && ctx.Options.TraceFamily != TraceFamily.Spine;

    /// <summary>
    /// Records that the output of a gathered (unpartitioned) operator lives entirely on
    /// worker 0: equal rows are trivially co-located (shard-disjoint), and it is
    /// partitioned by the empty key — every row shares one worker, so any downstream
    /// key is a superset and a downstream aggregate may elide its shuffle. A
    /// partitioned operator's output keeps the unpartitioned default.
    /// </summary>
    private static Stream<ZSet<StructuralRow, Z64>> MarkGathered(
        CompileContext ctx,
        IReadOnlyList<ResolvedExpression> partitionKeys,
        Stream<ZSet<StructuralRow, Z64>> output)
    {
        if (ctx.Workers > 1 && partitionKeys.Count == 0)
        {
            ctx.SetPartition(output, new PartitionInfo(ShardDisjoint: true, PartitionKey: Array.Empty<int>(), Gathered: true));
        }

        return output;
    }

    private static IComparer<StructuralRow> BuildStructuralSortComparer(IReadOnlyList<SortKey> sortKeys)
    {
        var keys = new Func<StructuralRow, object?>[sortKeys.Count];
        var descending = new bool[sortKeys.Count];
        var nullsFirst = new bool[sortKeys.Count];
        for (var i = 0; i < sortKeys.Count; i++)
        {
            // StructuralRow is IReadOnlyList<object?>, which CompileScalar consumes directly.
            var scalar = ExpressionCompiler.CompileScalar(sortKeys[i].Expression);
            keys[i] = row => scalar(row);
            descending[i] = sortKeys[i].Descending;
            nullsFirst[i] = sortKeys[i].NullsFirst;
        }

        // Full-row tiebreak gives a total order so the window boundary is stable.
        return new SortKeyComparer<StructuralRow>(keys, descending, nullsFirst, StructuralRowComparer.Instance);
    }

    // ---- Partitioned TOP-K (windowed ROW_NUMBER / RANK / DENSE_RANK <= k) ----

    private static Stream<ZSet<StructuralRow, Z64>> CompilePartitionedTopK(
        CircuitBuilder builder,
        PartitionedTopKPlan plan,
        CompileContext ctx,
        bool emitRank = false)
    {
        // Exchanged below (W>1, a PARTITION BY): its Filter/Project chain then runs in the sender (§5.56).
        var exchanges = ctx.Workers > 1 && plan.PartitionKeys.Count > 0;
        var input = exchanges ? null! : CompilePlan(builder, plan.Input, ctx);

        var keys = new Func<StructuralRow, object?>[plan.SortKeys.Count];
        var descending = new bool[plan.SortKeys.Count];
        var nullsFirst = new bool[plan.SortKeys.Count];
        for (var i = 0; i < plan.SortKeys.Count; i++)
        {
            var scalar = ExpressionCompiler.CompileScalar(plan.SortKeys[i].Expression);
            keys[i] = row => scalar(row);
            descending[i] = plan.SortKeys[i].Descending;
            nullsFirst[i] = plan.SortKeys[i].NullsFirst;
        }

        // `order` is the total order keeping the per-partition trace sorted;
        // `sortKeyOnly` (zero tiebreak) detects equal-ORDER-BY-key tie groups for
        // RANK / DENSE_RANK.
        var order = new SortKeyComparer<StructuralRow>(
            keys, descending, nullsFirst, StructuralRowComparer.Instance);
        var sortKeyOnly = new SortKeyComparer<StructuralRow>(
            keys, descending, nullsFirst, ConstantZeroComparer<StructuralRow>.Instance);

        // Partition key: project the PARTITION BY expressions into a StructuralRow
        // (an empty list ⇒ a constant key ⇒ a single global partition).
        var partitionExtractors = new Func<IReadOnlyList<object?>, object?>[plan.PartitionKeys.Count];
        for (var i = 0; i < plan.PartitionKeys.Count; i++)
        {
            partitionExtractors[i] = ExpressionCompiler.CompileScalar(plan.PartitionKeys[i]);
        }

        StructuralRow PartitionOf(StructuralRow row)
        {
            var values = new object?[partitionExtractors.Length];
            for (var i = 0; i < partitionExtractors.Length; i++)
            {
                values[i] = partitionExtractors[i](row);
            }

            return new StructuralRow(values);
        }

        // Parallel: co-locate each PARTITION BY group on one worker before the
        // per-partition operator (identity passthrough at W<=1). A global (no
        // PARTITION BY) window has no key to shard on: gather it whole onto
        // worker 0 (GatherToWorkerZero), where the serial operator runs.
        // Where each persisted row lives, for re-sharding (§1d): the exchange's own function.
        ReshardPlacement? reshardPlace = null;
        if (ctx.Workers > 1 && plan.PartitionKeys.Count > 0)
        {
            var partitionSchema = SyntheticKeySchema(plan.PartitionKeys);
            input = CompileExchangedInput(
                builder, plan.Input, ctx, row => StablePartitionHash.OfWholeRow(PartitionOf(row), partitionSchema));
            reshardPlace = new ReshardPlacement.Hash(row => StablePartitionHash.OfWholeRow(PartitionOf(row), partitionSchema));
        }
        else if (ctx.Workers > 1)
        {
            input = GatherToWorkerZero(builder, input, plan.Input.Schema);
            reshardPlace = ReshardPlacement.OnWorker0;
        }

        // §22 narrow-key path: pass the single ORDER BY extractor so the operator can
        // key its trace by {order value, wide row} when the narrowing seam is on. Only
        // the single-column shape (q18/q19) is plumbed; multi-column ORDER BY falls back
        // to the whole-row operator. Harmless when the seam is off.
        Func<StructuralRow, object?>? orderKey = null;
        var orderDescending = false;
        var orderNullsFirst = false;
        if (plan.SortKeys.Count == 1)
        {
            orderKey = keys[0];
            orderDescending = descending[0];
            orderNullsFirst = nullsFirst[0];
        }

        var codec = ctx.SnapshotCodecs?.CreateZSetTraceCodec(plan.Schema);

        // The compact operator's state as blocks (docs/design-bounded-memory.md §5.12), on the same
        // terms as the rank operator's: a window kind, the flat family, and a PARTITION BY (a global
        // TOP-K's one partition is touched every tick on worker 0).
        var chunkFormat = plan.PartitionKeys.Count > 0
            ? TraceBlockFormats.Create(Schema.Empty, plan.Input.Schema)
            : null;
        var blockFormat = chunkFormat is null ? null : TraceBlockFormats.Create(SyntheticKeySchema(plan.PartitionKeys), plan.Input.Schema);
        var holdBlocks = HoldsWindowBlocks(ctx);
        return MarkGathered(ctx, plan.PartitionKeys, Recorded(builder, ctx, () => builder.PartitionedTopK<StructuralRow, StructuralRow>(
            input, PartitionOf, order, sortKeyOnly, plan.Function, plan.Limit, null, codec,
            orderKey, orderDescending, orderNullsFirst, chunkFormat, blockFormat, holdBlocks,
            emitRank ? StatefulOperators.WidenRank : null), Z("trace.arrows", reshardPlace, codec)));
    }

    // ---- Rank-in-output (ROW_NUMBER / RANK / DENSE_RANK as an output column) ----

    /// <summary>
    /// The TOP-K under <paramref name="rank"/> when that operator can emit the rank itself (issue #159):
    /// both rank by the same function over the same keys, so a kept row's rank is the position the cut
    /// counted. Null when the TOP-K has another consumer, which reads its rows without the rank and would
    /// need a second copy of its state, or when its state is not the compact one.
    /// </summary>
    private static PartitionedTopKPlan? RankedCut(PartitionedRankPlan rank, CompileContext ctx) =>
        RankInTopKMode.Enabled
        && PartitionedTopKStateMode.Current != PartitionedTopKState.Legacy
        && rank.Input is PartitionedTopKPlan cut
        && Optimizer.PlanCse.SameRanking(cut, rank)
        && ctx.SharedPlans is { } shared
        && !shared.Contains(cut) && !ctx.PlanCache.ContainsKey(cut)
            ? cut
            : null;

    private static Stream<ZSet<StructuralRow, Z64>> CompilePartitionedRank(
        CircuitBuilder builder,
        PartitionedRankPlan plan,
        CompileContext ctx)
    {
        var input = CompilePlan(builder, plan.Input, ctx);

        var keys = new Func<StructuralRow, object?>[plan.SortKeys.Count];
        var descending = new bool[plan.SortKeys.Count];
        var nullsFirst = new bool[plan.SortKeys.Count];
        for (var i = 0; i < plan.SortKeys.Count; i++)
        {
            var scalar = ExpressionCompiler.CompileScalar(plan.SortKeys[i].Expression);
            keys[i] = row => scalar(row);
            descending[i] = plan.SortKeys[i].Descending;
            nullsFirst[i] = plan.SortKeys[i].NullsFirst;
        }

        // `order` is the total order keeping the per-partition trace sorted;
        // `sortKeyOnly` (zero tiebreak) detects equal-ORDER-BY-key tie groups for
        // RANK / DENSE_RANK.
        var order = new SortKeyComparer<StructuralRow>(
            keys, descending, nullsFirst, StructuralRowComparer.Instance);
        var sortKeyOnly = new SortKeyComparer<StructuralRow>(
            keys, descending, nullsFirst, ConstantZeroComparer<StructuralRow>.Instance);

        // Partition key: project the PARTITION BY expressions into a StructuralRow
        // (an empty list ⇒ a constant key ⇒ a single global partition, which is the
        // unpartitioned analytics rank).
        var partitionExtractors = new Func<IReadOnlyList<object?>, object?>[plan.PartitionKeys.Count];
        for (var i = 0; i < plan.PartitionKeys.Count; i++)
        {
            partitionExtractors[i] = ExpressionCompiler.CompileScalar(plan.PartitionKeys[i]);
        }

        StructuralRow PartitionOf(StructuralRow row)
        {
            var values = new object?[partitionExtractors.Length];
            for (var i = 0; i < partitionExtractors.Length; i++)
            {
                values[i] = partitionExtractors[i](row);
            }

            return new StructuralRow(values);
        }

        // Parallel: co-locate each PARTITION BY group on one worker before the
        // per-partition operator (identity passthrough at W<=1). A global (no
        // PARTITION BY) window has no key to shard on: gather it whole onto
        // worker 0 (GatherToWorkerZero), where the serial operator runs.
        // The snapshot codec is over the base (input) rows; the operator recovers
        // the widened output from them on load.
        var codec = ctx.SnapshotCodecs?.CreateZSetTraceCodec(plan.Input.Schema);

        // A global ROW_NUMBER / RANK at W>1 ranks in ranges of its ORDER BY keys, one per worker
        // (docs/design-bounded-memory.md §5.50). Its output claims no partition. A re-shard gathers its
        // rows to worker 0 and drops the splitters; the operator re-splits.
        if (ctx.Workers > 1 && plan.PartitionKeys.Count == 0 && plan.Function != RankFunction.DenseRank && RangeRankMode.Enabled)
        {
            var minRows = RangeRankMode.MinRows;
            var ranged = Recorded(
                builder,
                ctx,
                () => builder.RangeRank(ExchangeFormats.Attach(builder, input, plan.Input.Schema), PartitionOf, order, sortKeyOnly, plan.Function, codec, minRows)
                    ?? throw new InvalidOperationException("a range rank needs a parallel build"),
                Z("trace.arrows", ReshardPlacement.ToWorker0, codec),
                codec is null ? null : new DroppedReshardFile(RangeRankOp.MetaFile),
                codec is null ? null : new DroppedReshardFile(RangeRankOp.SplittersFile));
            Interlocked.Increment(ref RangeRankMode.Built);
            return ranged;
        }

        // Where each persisted row lives, for re-sharding (§1d): the exchange's own function.
        ReshardPlacement? reshardPlace = null;
        if (ctx.Workers > 1 && plan.PartitionKeys.Count > 0)
        {
            var partitionSchema = SyntheticKeySchema(plan.PartitionKeys);
            input = builder.Exchange(
                ExchangeFormats.Attach(builder, input, plan.Input.Schema), row => StablePartitionHash.OfWholeRow(PartitionOf(row), partitionSchema));
            reshardPlace = new ReshardPlacement.Hash(row => StablePartitionHash.OfWholeRow(PartitionOf(row), partitionSchema));
        }
        else if (ctx.Workers > 1)
        {
            input = GatherToWorkerZero(builder, input, plan.Input.Schema);
            reshardPlace = ReshardPlacement.OnWorker0;
        }

        // The partitions as blocks (docs/design-flat-trace-state.md §3.29).
        // Not a global rank: its one partition is touched every tick on worker 0, where reading it
        // out of the store costs more than the few references it would save.
        var chunkFormat = plan.PartitionKeys.Count > 0
            ? TraceBlockFormats.Create(Schema.Empty, plan.Input.Schema)
            : null;
        var blockFormat = chunkFormat is null ? null : TraceBlockFormats.Create(SyntheticKeySchema(plan.PartitionKeys), plan.Input.Schema);
        var holdBlocks = HoldsWindowBlocks(ctx);
        return MarkGathered(ctx, plan.PartitionKeys, Recorded(builder, ctx, () => builder.PartitionedRank<StructuralRow>(
            input, PartitionOf, order, sortKeyOnly, plan.Function, null, codec, chunkFormat, blockFormat, holdBlocks), Z("trace.arrows", reshardPlace, codec)));
    }

    // ---- Window aggregates (agg(x) OVER (PARTITION BY p [ORDER BY o RANGE …])) ----

    private static Stream<ZSet<StructuralRow, Z64>> CompileWindowAggregate(
        CircuitBuilder builder,
        WindowAggregatePlan plan,
        CompileContext ctx)
    {
        var input = CompilePlan(builder, plan.Input, ctx);

        // Partition key: project the PARTITION BY expressions into a StructuralRow
        // (an empty list ⇒ a single global partition).
        var partitionExtractors = new Func<IReadOnlyList<object?>, object?>[plan.PartitionKeys.Count];
        for (var i = 0; i < plan.PartitionKeys.Count; i++)
        {
            partitionExtractors[i] = ExpressionCompiler.CompileScalar(plan.PartitionKeys[i]);
        }

        StructuralRow PartitionOf(StructuralRow row)
        {
            var values = new object?[partitionExtractors.Length];
            for (var i = 0; i < partitionExtractors.Length; i++)
            {
                values[i] = partitionExtractors[i](row);
            }

            return new StructuralRow(values);
        }

        // Parallel: co-locate each PARTITION BY group on one worker before the
        // per-partition operator (identity passthrough at W<=1). A global (no
        // PARTITION BY) window has no key to shard on: gather it whole onto
        // worker 0 (GatherToWorkerZero), where the serial operator runs.
        // Where each persisted row lives, for re-sharding (§1d): the exchange's own function.
        ReshardPlacement? reshardPlace = null;
        if (ctx.Workers > 1 && plan.PartitionKeys.Count > 0)
        {
            var partitionSchema = SyntheticKeySchema(plan.PartitionKeys);
            input = builder.Exchange(
                ExchangeFormats.Attach(builder, input, plan.Input.Schema), row => StablePartitionHash.OfWholeRow(PartitionOf(row), partitionSchema));
            reshardPlace = new ReshardPlacement.Hash(row => StablePartitionHash.OfWholeRow(PartitionOf(row), partitionSchema));
        }
        else if (ctx.Workers > 1)
        {
            input = GatherToWorkerZero(builder, input, plan.Input.Schema);
            reshardPlace = ReshardPlacement.OnWorker0;
        }

        IComparer<StructuralRow> order;
        Func<StructuralRow, long>? orderValueOf = null;
        Func<StructuralRow, bool>? orderIsNull = null;
        var descending = false;
        if (plan.OrderKey is { } sk)
        {
            var scalar = ExpressionCompiler.CompileScalar(sk.Expression);
            var keys = new Func<StructuralRow, object?>[] { row => scalar(row) };
            var desc = new[] { sk.Descending };
            var nullsFirst = new[] { sk.NullsFirst };
            descending = sk.Descending;
            order = new SortKeyComparer<StructuralRow>(keys, desc, nullsFirst, StructuralRowComparer.Instance);

            // Ordered frames (running and bounded) use the numeric order value for
            // the RANGE arithmetic; the resolver constrains the key to an integer
            // or temporal type. A NULL key sits at the end of the value space it
            // sorts to (NullOrderValue).
            var nullValue = NullOrderValue(sk);
            orderValueOf = row => scalar(row) is { } v ? MonotoneKey.Extract(v) : nullValue;

            // A real BIGINT or TIMESTAMP can hold that end value too: the operator tells them apart.
            if (sk.Expression.Type.Nullable)
            {
                orderIsNull = row => scalar(row) is null;
            }
        }
        else
        {
            // Whole-partition frame: ordering is irrelevant, but the per-partition
            // store still needs a deterministic total order over distinct rows.
            order = StructuralRowComparer.Instance;
        }

        // Build the composite aggregator over the result columns (the frame
        // multiset is handed to it per row).
        var aggs = new SqlAggregator[plan.Aggregates.Count];
        var aggColumns = new SchemaColumn[plan.Aggregates.Count];
        for (var i = 0; i < plan.Aggregates.Count; i++)
        {
            aggs[i] = BuildSqlAggregator(plan.Aggregates[i]);
            aggColumns[i] = new SchemaColumn("$wagg" + i, plan.Aggregates[i].ResultType);
        }

        var composite = new CompositeAggregator(aggs, ctx.Codec, new Schema(aggColumns), windowed: true);

        // Snapshot codec for the per-partition integrated input (base rows).
        var codec = ctx.SnapshotCodecs?.CreateZSetTraceCodec(plan.Input.Schema);

        var frontier = ResolveWindowFrontier(plan, ctx);

        // Frontier GC drops rows inside partitions, which the chunked store does not do.
        var gc = frontier is not null && orderValueOf is not null && plan.Frame?.Preceding is not null && !descending;
        // A large partition's ordered chunks (§3.15, §3.18): no key, the row; small partitions stay managed.
        var chunkFormat = gc ? null : TraceBlockFormats.Create(Schema.Empty, plan.Input.Schema);
        var holdBlocks = HoldsWindowBlocks(ctx);

        return MarkGathered(ctx, plan.PartitionKeys, Recorded(builder, ctx, () => builder.PartitionedWindowAggregate<StructuralRow>(
            input,
            PartitionOf,
            order,
            orderValueOf,
            plan.Frame?.Preceding,
            descending,
            composite,
            plan.Aggregates.Count,
            partitionComparer: null,
            snapshotCodec: codec,
            frontier: frontier,
            blockFormat: chunkFormat is null ? null : TraceBlockFormats.Create(SyntheticKeySchema(plan.PartitionKeys), plan.Input.Schema),
            chunkFormat: chunkFormat,
            orderIsNull: orderIsNull,
            holdBlocks: holdBlocks), Z("trace.arrows", reshardPlace, codec)));
    }

    /// <summary>
    /// The GC frontier for a bounded ascending RANGE frame whose ORDER BY key is a
    /// monotone base column (a LATENESS column or a temporal-filter watermark).
    /// Rows whose order value falls below <c>frontier − preceding</c> can never
    /// enter a future row's backward frame, so the operator drops them. Returns
    /// <c>null</c> (no GC) for running / whole-partition frames, descending order,
    /// a non-column order key, or an order key with no (full) frontier — all sound,
    /// just unbounded.
    /// </summary>
    private static IFrontier? ResolveWindowFrontier(WindowAggregatePlan plan, CompileContext ctx)
    {
        if (plan.Frame?.Preceding is null || plan.OrderKey is not { } sk || sk.Descending)
        {
            return null;
        }

        if (sk.Expression is not ResolvedColumn col)
        {
            return null; // GC only for a bare monotone column in v1.
        }

        var sources = ctx.Monotonicity.Sources(plan.Input, col.Index);
        if (sources is not { Count: > 0 })
        {
            return null;
        }

        var frontiers = new List<IFrontier>(sources.Count);
        foreach (var source in sources)
        {
            if (ctx.Frontiers.TryGetValue(source, out var f))
            {
                frontiers.Add(f);
            }
        }

        if (frontiers.Count != sources.Count)
        {
            return null; // a partial frontier set would be unsound.
        }

        IFrontier frontier = frontiers.Count == 1 ? frontiers[0] : new MinFrontier(frontiers);
        if (ctx.Monotonicity.FrontierTransform(plan.Input, col.Index) is { } transform)
        {
            frontier = new TransformedFrontier(frontier, transform);
        }

        return frontier;
    }

    // ---- Window offset functions (LAG / LEAD) ----

    private static Stream<ZSet<StructuralRow, Z64>> CompileWindowOffset(
        CircuitBuilder builder,
        WindowOffsetPlan plan,
        CompileContext ctx)
    {
        var input = CompilePlan(builder, plan.Input, ctx);

        var partitionExtractors = new Func<IReadOnlyList<object?>, object?>[plan.PartitionKeys.Count];
        for (var i = 0; i < plan.PartitionKeys.Count; i++)
        {
            partitionExtractors[i] = ExpressionCompiler.CompileScalar(plan.PartitionKeys[i]);
        }

        StructuralRow PartitionOf(StructuralRow row)
        {
            var values = new object?[partitionExtractors.Length];
            for (var i = 0; i < partitionExtractors.Length; i++)
            {
                values[i] = partitionExtractors[i](row);
            }

            return new StructuralRow(values);
        }

        // Parallel: co-locate each PARTITION BY group on one worker before the
        // per-partition operator (identity passthrough at W<=1). A global (no
        // PARTITION BY) window has no key to shard on: gather it whole onto
        // worker 0 (GatherToWorkerZero), where the serial operator runs.
        // Where each persisted row lives, for re-sharding (§1d): the exchange's own function.
        ReshardPlacement? reshardPlace = null;
        if (ctx.Workers > 1 && plan.PartitionKeys.Count > 0)
        {
            var partitionSchema = SyntheticKeySchema(plan.PartitionKeys);
            input = builder.Exchange(
                ExchangeFormats.Attach(builder, input, plan.Input.Schema), row => StablePartitionHash.OfWholeRow(PartitionOf(row), partitionSchema));
            reshardPlace = new ReshardPlacement.Hash(row => StablePartitionHash.OfWholeRow(PartitionOf(row), partitionSchema));
        }
        else if (ctx.Workers > 1)
        {
            input = GatherToWorkerZero(builder, input, plan.Input.Schema);
            reshardPlace = ReshardPlacement.OnWorker0;
        }

        // Total order: the ORDER BY keys left to right (any comparable type —
        // LAG/LEAD is positional) then a full-row tiebreak so positions are
        // deterministic.
        var keys = new Func<StructuralRow, object?>[plan.OrderKeys.Count];
        var descending = new bool[plan.OrderKeys.Count];
        var nullsFirst = new bool[plan.OrderKeys.Count];
        for (var i = 0; i < plan.OrderKeys.Count; i++)
        {
            var sortScalar = ExpressionCompiler.CompileScalar(plan.OrderKeys[i].Expression);
            keys[i] = row => sortScalar(row);
            descending[i] = plan.OrderKeys[i].Descending;
            nullsFirst[i] = plan.OrderKeys[i].NullsFirst;
        }

        var order = new SortKeyComparer<StructuralRow>(
            keys, descending, nullsFirst, StructuralRowComparer.Instance);

        var specs = new OffsetSpec<StructuralRow>[plan.Functions.Count];
        for (var i = 0; i < plan.Functions.Count; i++)
        {
            var fn = plan.Functions[i];
            var valueScalar = ExpressionCompiler.CompileScalar(fn.Value);
            specs[i] = new OffsetSpec<StructuralRow>(row => valueScalar(row), fn.Kind, fn.Offset, fn.Default);
        }

        var codec = ctx.SnapshotCodecs?.CreateZSetTraceCodec(plan.Input.Schema);

        // The ordered store (§3.19) routes by a numeric prefix of the first ORDER BY key that agrees
        // with the total order: the key's monotone value (bit-flipped for DESC), NULLs at the end
        // NULLS FIRST/LAST puts them. Only for integer and temporal first keys.
        Func<StructuralRow, long>? prefix = null;
        if (plan.OrderKeys.Count > 0
            && plan.OrderKeys[0].Expression.Type is SqlIntegerType or SqlBigintType or SqlDateType or SqlTimeType or SqlTimestampType)
        {
            var first = ExpressionCompiler.CompileScalar(plan.OrderKeys[0].Expression);
            var firstDesc = plan.OrderKeys[0].Descending;
            var firstNullsFirst = plan.OrderKeys[0].NullsFirst;
            prefix = row => first(row) is { } v
                ? (firstDesc ? ~MonotoneKey.Extract(v) : MonotoneKey.Extract(v))
                : (firstNullsFirst ? long.MinValue : long.MaxValue);
        }

        var chunkFormat = prefix is null ? null : TraceBlockFormats.Create(Schema.Empty, plan.Input.Schema);
        var holdBlocks = HoldsWindowBlocks(ctx);
        return MarkGathered(ctx, plan.PartitionKeys,
            Recorded(
                builder,
                ctx,
                () => builder.PartitionedOffset<StructuralRow>(
                    input,
                    PartitionOf,
                    order,
                    specs,
                    null,
                    codec,
                    chunkFormat,
                    chunkFormat is null ? null : prefix,
                    chunkFormat is null ? null : TraceBlockFormats.Create(SyntheticKeySchema(plan.PartitionKeys), plan.Input.Schema),
                    holdBlocks),
                Z("trace.arrows", reshardPlace, codec)));
    }

    // ---- Projection ----

    // ---- Linear chain (fused Filter / Project) ----

    private enum LinearStageKind
    {
        Filter,
        Map,
    }

    /// <summary>One stage of a fused linear chain — either a row-dropping
    /// predicate (<see cref="LinearStageKind.Filter"/>) or a row-rewriting
    /// projection (<see cref="LinearStageKind.Map"/>).</summary>
    private readonly record struct LinearStage(
        LinearStageKind Kind,
        Func<IReadOnlyList<object?>, bool>? Predicate,
        Func<IReadOnlyList<object?>, object?>[]? Delegates,
        Schema? OutSchema)
    {
        /// <summary>What <see cref="Predicate"/> was compiled from.</summary>
        public ResolvedExpression? Condition { get; init; }

        /// <summary>The input columns a <see cref="LinearStageKind.Map"/> reads.</summary>
        public HashSet<int>? Reads { get; init; }

        /// <summary>The input column that each output column of a <see cref="LinearStageKind.Map"/> is, or -1.</summary>
        public int[]? Columns { get; init; }
    }

    /// <summary>
    /// Compiles a maximal run of consecutive <see cref="FilterPlan"/> /
    /// <see cref="ProjectPlan"/> nodes into a single fused pass. Both are
    /// pointwise and stateless, so chaining them as separate operators
    /// materializes an intermediate Z-set (one allocation + one full iteration)
    /// between every stage. Folding the whole run into one
    /// <see cref="LinearOperators.MapFilterRows{TIn,TOut,TWeight}"/> evaluates
    /// every stage per row in a single iteration with one output allocation.
    /// </summary>
    /// <remarks>
    /// The fold is exactly equivalent to staging the operators: filters are pure
    /// row predicates, projections are pure row functions, and accumulating into
    /// one <c>ZSetBuilder</c> matches the staged <c>MapKeys</c>/<c>Filter</c>
    /// because Z-set addition is associative and commutative. A single-stage
    /// chain lowers to the original dedicated operator (<c>Filter</c> /
    /// <c>MapRows</c>) so common single-op queries keep their exact prior
    /// operator layout; only genuine multi-stage chains fuse.
    /// </remarks>
    private static Stream<ZSet<StructuralRow, Z64>> CompileLinearChain(
        CircuitBuilder builder,
        LogicalPlan plan,
        CompileContext ctx)
    {
        var (inputPlan, stages) = CollectLinearStages(plan, ctx);
        var hasMap = stages.Exists(st => st.Kind == LinearStageKind.Map);
        Stream<ZSet<StructuralRow, Z64>> input;
        if (TryFoldIntoJoin(builder, plan, inputPlan, stages, ctx) is { } folded)
        {
            // The join built the first projection's rows; the rest of the chain runs as before.
            input = folded;
            if (stages.Count == 0)
            {
                return input;
            }
        }
        else
        {
            input = CompilePlan(builder, inputPlan, ctx);
        }

        // No runtime stages (e.g. a chain of identity projections) → pass through.
        if (stages.Count == 0)
        {
            return input;
        }

        var codec = ctx.Codec;

        Stream<ZSet<StructuralRow, Z64>> result;

        // Single stage: lower to the original dedicated operator so the common
        // single-filter / single-project case keeps its exact prior shape.
        if (stages.Count == 1)
        {
            var only = stages[0];
            if (only.Kind == LinearStageKind.Filter)
            {
                var predicate = only.Predicate!;
                result = builder.Filter(input, row => predicate(row));
            }
            else
            {
                result = builder.MapRows(input, row => ApplyMap(only, row, codec));
            }
        }
        else
        {
            var chain = stages.ToArray();
            result = builder.MapFilterRows<StructuralRow, StructuralRow, Z64>(input, row =>
                RunStages(chain, row, codec) is { } kept ? (true, kept) : (false, null!));
        }

        // Partition state survives a filters-only chain unchanged (filters touch
        // no columns); any projection may drop or reorder columns and invalidate
        // the partition-key indices, so it drops the tracking (docs §2). Only
        // meaningful at W>1. Identity projections emit no Map stage (stripped
        // above), so a pure rename still propagates.
        if (ctx.Workers > 1)
        {
            if (!hasMap)
            {
                ctx.SetPartition(result, ctx.GetPartition(input));
                if (ctx.WholeRowStreams.TryGetValue(input, out var wholeRowSchema))
                {
                    ctx.WholeRowStreams[result] = wholeRowSchema;
                }
                else
                {
                    ctx.SetArrival(result, ctx.Arrival(input));
                }
            }
            else
            {
                ctx.SetPartition(result, PartitionPast(inputPlan, stages, ctx.GetPartition(input)));
            }
        }

        return result;
    }

    /// <summary>
    /// The partition of a subquery's pairs (<see cref="JoinPlan.Spread"/>) past a chain that projects: that of the pairs,
    /// where the chain leaves its columns in their places, as it does the values of the outer rows. None for any other
    /// input: there the exchange this would save is in the snapshots there are.
    /// </summary>
    private static PartitionInfo PartitionPast(LogicalPlan inputPlan, IEnumerable<LinearStage> stages, PartitionInfo input)
    {
        if (inputPlan is not JoinPlan { Spread: true } || input.PartitionKey is not { } key)
        {
            return default;
        }

        var kept = stages.All(stage => stage.Columns is not { } columns || key.All(k => k < columns.Length && columns[k] == k));
        return kept ? input : default;
    }

    /// <summary>
    /// Walks a maximal run of <see cref="FilterPlan"/> / <see cref="ProjectPlan"/> nodes
    /// top→down. Returns the first non-linear node (the chain's input) and the runtime
    /// stages in data-flow order (innermost first). Identity projections are pure renames
    /// and contribute no stage.
    /// </summary>
    private static (LogicalPlan Input, List<LinearStage> Stages) CollectLinearStages(
        LogicalPlan plan, CompileContext ctx)
    {
        var stages = new List<LinearStage>();
        var node = plan;
        while (true)
        {
            if (Unwrap(node, ctx) is { } inlined)
            {
                // A single-use CTE / view reference: keep walking into its body, so the
                // body's trailing Filter/Project chain fuses with this one.
                node = inlined;
            }
            else if (node is FilterPlan f)
            {
                stages.Add(new LinearStage(
                    LinearStageKind.Filter,
                    ExpressionCompiler.CompilePredicate(f.Predicate),
                    null,
                    null)
                {
                    Condition = f.Predicate,
                });
                node = f.Input;
            }
            else if (node is ProjectPlan p)
            {
                // Compose with projections directly beneath (through inlined references),
                // so the chain builds one row instead of one per projection.
                while ((Unwrap(p.Input, ctx) ?? p.Input) is ProjectPlan inner
                       && TryComposeProjections(p, inner) is { } composed)
                {
                    p = composed;
                }

                if (IsIdentityProjection(p))
                {
                    node = p.Input;
                    continue;
                }

                var delegates = new Func<IReadOnlyList<object?>, object?>[p.Projections.Count];
                for (var i = 0; i < delegates.Length; i++)
                {
                    delegates[i] = ExpressionCompiler.CompileScalar(p.Projections[i].Expression);
                }

                stages.Add(new LinearStage(LinearStageKind.Map, null, delegates, p.Schema)
                {
                    Reads = [.. p.Projections.SelectMany(i => DbspNet.Sql.Optimizer.ExpressionRewriter.CollectColumnIndices(i.Expression))],
                    Columns = [.. p.Projections.Select(i => i.Expression is ResolvedColumn c ? c.Index : -1)],
                });
                node = p.Input;
            }
            else
            {
                break;
            }
        }

        // Collected outermost-first; data flows from the input upward.
        stages.Reverse();
        return (node, stages);
    }

    /// <summary>
    /// <c>outer(inner(x))</c> as one projection over <c>x</c>: each outer expression with
    /// every column reference replaced by the inner expression it reads (the optimizer's
    /// <c>SimplifyProject</c> rule, applied across an inlined CTE / view boundary).
    /// Declines (null) when that would compute a non-trivial inner expression more than
    /// once per row, which composition would turn into repeated work.
    /// </summary>
    private static ProjectPlan? TryComposeProjections(ProjectPlan outer, ProjectPlan inner)
    {
        var uses = new Dictionary<int, int>();
        foreach (var item in outer.Projections)
        {
            DbspNet.Sql.Optimizer.ExpressionRewriter.CountColumnReferences(item.Expression, uses);
        }

        foreach (var (index, count) in uses)
        {
            if (count > 1 && inner.Projections[index].Expression is not (ResolvedColumn or ResolvedLiteral))
            {
                return null;
            }
        }

        var composed = new List<ProjectionItem>(outer.Projections.Count);
        foreach (var item in outer.Projections)
        {
            composed.Add(new ProjectionItem(
                DbspNet.Sql.Optimizer.ExpressionRewriter.SubstituteViaProjection(item.Expression, inner.Projections),
                item.Name,
                item.Qualifier));
        }

        return new ProjectPlan(inner.Input, composed, outer.Schema);
    }

    /// <summary>Runs <paramref name="chain"/> over one row: the rewritten row, or
    /// <see langword="null"/> when a filter drops it.</summary>
    private static StructuralRow? RunStages(
        LinearStage[] chain, StructuralRow row, IRowCodec<StructuralRow> codec)
    {
        IReadOnlyList<object?> current = row;
        foreach (var stage in chain)
        {
            if (stage.Kind == LinearStageKind.Filter)
            {
                if (!stage.Predicate!(current))
                {
                    return null;
                }
            }
            else
            {
                current = ApplyMap(stage, current, codec);
            }
        }

        return (StructuralRow)current;
    }

    /// <summary>Whether an input exchanged and indexed at W&gt;1 runs its own Filter/Project chain (and
    /// NULL-key check) inside the exchange's sender pass (docs/design-bounded-memory.md §5.55).</summary>
    private static bool FusesExchange(CompileContext ctx) =>
        ctx.Workers > 1 && ExchangeFusionMode.Enabled && IndexFusionMode.Enabled;

    /// <summary>A whole-row partition function over <paramref name="schema"/> (DISTINCT's key). Its own
    /// method so the delegate captures only the schema (never a compiler context).</summary>
    private static Func<StructuralRow, int> WholeRowPartition(Schema schema) =>
        row => StablePartitionHash.OfWholeRow(row, schema);

    /// <summary>
    /// Compile <paramref name="plan"/> and re-shard it by <paramref name="partition"/> with a plain exchange
    /// (W&gt;1). With plain-exchange fusion (docs/design-bounded-memory.md §5.56) the plan's own
    /// Filter/Project chain runs in the exchange's sender: each row is mapped or dropped, then partitioned
    /// by its mapped form, so the chain never builds a delta of its own. Exact for the reason
    /// <see cref="ExchangeIndexFused"/> is. The caller must not elide the exchange from the input's
    /// partition (a fused projection would hide the claim it read): DISTINCT and partitioned TOP-K always
    /// exchange, and the output's placement is the exchange's own.
    /// </summary>
    private static Stream<ZSet<StructuralRow, Z64>> CompileExchangedInput(
        CircuitBuilder builder, LogicalPlan plan, CompileContext ctx, Func<StructuralRow, int> partition)
    {
        if (!(FusesExchange(ctx) && PlainExchangeFusionMode.Enabled))
        {
            return builder.Exchange(ExchangeFormats.Attach(builder, CompilePlan(builder, plan, ctx), plan.Schema), partition);
        }

        var (input, pre, _, _) = CompileIndexInputCore(builder, plan, ctx, nullKeyIndices: null);
        if (pre is null)
        {
            return builder.Exchange(ExchangeFormats.Attach(builder, input, plan.Schema), partition);
        }

        var output = builder.ExchangeStep<StructuralRow, StructuralRow, Z64>(
            input, row => pre(row) is { } mapped ? (true, mapped) : (false, null!), partition);
        AttachDeltaFormat(output, plan.Schema);
        return ExchangeFormats.Attach(builder, output, plan.Schema);
    }

    /// <summary>
    /// Exchange and index <paramref name="input"/>; with a fused <paramref name="pre"/> (§5.55) the sender
    /// maps or drops each row before partitioning and keying it, so the chain never builds a delta of its
    /// own. Exact for the reason <see cref="CompileIndexInput"/> is: the step is a pure row function, and
    /// two rows it maps to one land in the same bucket and merge.
    /// </summary>
    private static Stream<IndexedZSet<StructuralRow, StructuralRow, Z64>> ExchangeIndexFused(
        CircuitBuilder builder,
        Stream<ZSet<StructuralRow, Z64>> input,
        Func<StructuralRow, StructuralRow?>? pre,
        Func<StructuralRow, int> partition,
        Func<StructuralRow, StructuralRow> keyOf,
        Schema rows) =>
        pre is null
            ? builder.ExchangeIndex(ExchangeFormats.Attach(builder, input, rows), partition, keyOf)
            : ExchangeFormats.Attach(builder, builder.ExchangeIndexStep<StructuralRow, StructuralRow, StructuralRow, Z64>(
                input, row => pre(row) is { } mapped ? (true, mapped) : (false, null!), partition, keyOf), rows);

    /// <summary>
    /// Compiles a join or aggregate input that is about to be indexed, letting the
    /// indexing pass absorb the input's pointwise work (docs/design-state-representation.md
    /// §9.9). Returns the stream to index plus an optional per-row pre-step: the input's own
    /// Filter/Project chain, then (when <paramref name="nullKeyIndices"/> is given) dropping
    /// rows with a NULL key column. Indexing with the pre-step fused in is exact: map and
    /// filter are pure row functions and Z-set addition is associative, so consolidating
    /// before or after the map gives the same indexed Z-set.
    /// <para>Call only at W≤1: at W&gt;1 the exchange must see the mapped rows and the
    /// partition tracking reads the operator layout, so callers keep the separate operators
    /// there. A chain already compiled for another consumer (in <c>PlanCache</c>) is reused,
    /// not re-run inline.</para>
    /// </summary>
    private static (Stream<ZSet<StructuralRow, Z64>> Input, Func<StructuralRow, StructuralRow?>? Pre)
        CompileIndexInput(CircuitBuilder builder, LogicalPlan plan, CompileContext ctx, int[]? nullKeyIndices)
    {
        System.Diagnostics.Debug.Assert(ctx.Workers <= 1, "index-input fusion is W<=1 only");
        var (input, pre, _, _) = CompileIndexInputCore(builder, plan, ctx, nullKeyIndices);
        return (input, pre);
    }

    /// <summary>
    /// <see cref="CompileIndexInput"/>, plus whether the fused chain projects (any Map stage). A
    /// caller at W&gt;1 that indexes without an exchange (a broadcast join's preserved side) uses it
    /// for the partition the unfused chain would have recorded: a filters-only chain keeps its
    /// input's, a projection drops it (as <c>CompileLinearChain</c> does) unless
    /// <see cref="PartitionPast"/> keeps it, which is what <c>PastProjection</c> is.
    /// </summary>
    private static (Stream<ZSet<StructuralRow, Z64>> Input, Func<StructuralRow, StructuralRow?>? Pre, bool Projects, PartitionInfo PastProjection)
        CompileIndexInputCore(CircuitBuilder builder, LogicalPlan plan, CompileContext ctx, int[]? nullKeyIndices)
    {
        // A NULL check on NOT NULL key columns can never drop a row.
        if (nullKeyIndices is not null && nullKeyIndices.All(i => !plan.Schema[i].Type.Nullable))
        {
            nullKeyIndices = null;
        }

        while (Unwrap(plan, ctx) is { } inlined)
        {
            plan = inlined;
        }

        Stream<ZSet<StructuralRow, Z64>> input;
        LinearStage[] chain = [];
        var projects = false;
        PartitionInfo pastProjection = default;
        if (plan is FilterPlan or ProjectPlan && !ctx.PlanCache.ContainsKey(plan))
        {
            var (inputPlan, stages) = CollectLinearStages(plan, ctx);
            projects = stages.Exists(st => st.Kind == LinearStageKind.Map);
            if (TryFoldIntoJoin(builder, plan, inputPlan, stages, ctx) is { } folded)
            {
                input = folded;
            }
            else
            {
                input = CompilePlan(builder, inputPlan, ctx);
                pastProjection = PartitionPast(inputPlan, stages, ctx.GetPartition(input));
            }

            chain = stages.ToArray();
        }
        else
        {
            input = CompilePlan(builder, plan, ctx);
        }

        var codec = ctx.Codec;
        Func<StructuralRow, StructuralRow?>? pre = (chain.Length, nullKeyIndices) switch
        {
            (0, null) => null,
            (0, { } idx) => row => HasNoNullKey(row, idx) ? row : null,
            (_, null) => row => RunStages(chain, row, codec),
            (_, { } idx) => row => RunStages(chain, row, codec) is { } m && HasNoNullKey(m, idx) ? m : null,
        };
        return (input, pre, projects, pastProjection);
    }

    /// <summary>Compile the join <paramref name="inputPlan"/> with the first of the <paramref name="stages"/>
    /// above it inside, and remove those; null, with the stages unchanged, when it takes none.</summary>
    private static Stream<ZSet<StructuralRow, Z64>>? TryFoldIntoJoin(
        CircuitBuilder builder, LogicalPlan top, LogicalPlan inputPlan, List<LinearStage> stages, CompileContext ctx)
    {
        if (TryFoldJoinProjection(builder, top, inputPlan, stages, ctx) is { } joined)
        {
            stages.RemoveAt(0);
            return joined;
        }

        return TryFoldScalarFilter(builder, top, inputPlan, stages, ctx);
    }

    /// <summary>The filter, if any, and projection a scalar subquery's join runs itself.</summary>
    private sealed record ScalarFold(
        Func<IReadOnlyList<object?>, bool>? Filter, Func<IReadOnlyList<object?>, StructuralRow> Project, Schema OutSchema,
        bool ReadsScalar = false)
    {
        /// <summary>The order to keep the outer rows in, if the filter has one.</summary>
        public ScalarOrder? Order { get; init; }
    }

    /// <summary>
    /// A filter on a scalar subquery's join, then a projection that drops the scalar, run inside the join
    /// (<see cref="FilteredScalarJoinOp"/>, issue #165): a scalar that moves emits only the outer rows whose answer
    /// changes, not all of them. With no filter, as when the optimizer moved all of it below the join, a scalar that
    /// moves emits nothing. With several scalars on the outer rows only the last join takes the filter, and
    /// a move of an earlier one still re-emits them. Not folded: a projection that reads the last scalar (every row
    /// really changes); the spine traces, which keep their own join; and, under signed inputs, a subquery whose rows
    /// may have negative weights, since the operator reads the scalar as one row of weight 1.
    /// </summary>
    private static Stream<ZSet<StructuralRow, Z64>>? TryFoldScalarFilter(
        CircuitBuilder builder, LogicalPlan top, LogicalPlan inputPlan, List<LinearStage> stages, CompileContext ctx)
    {
        var subquery = inputPlan switch
        {
            ScalarSubqueryJoinPlan { Subqueries: { Count: > 0 } all } => all[^1],
            CorrelatedScalarSubqueryJoinPlan c => c.Subquery,
            _ => null,
        };
        var filters = stages.TakeWhile(st => st.Kind == LinearStageKind.Filter).Select(st => st.Predicate!).ToArray();
        if (!ScalarFilterFoldMode.Enabled
            || subquery is null
            || filters.Length == stages.Count
            || stages[filters.Length] is not { Reads: { } reads } map
            || reads.Contains(inputPlan.Schema.Count - 1)
            || ctx.Options.TraceFamily == TraceFamily.Spine
            || (SignedInputsMode.Enabled && !DbspNet.Sql.Optimizer.PlanWeightPositivity.IsNonNegative(subquery))
            || !IsOnlyConsumer(top, inputPlan, ctx))
        {
            return null;
        }

        var codec = ctx.Codec;
        var fold = new ScalarFold(
            filters.Length switch
            {
                0 => null, // every row passes: a move need not scan them
                1 => filters[0],
                _ => row => Array.TrueForAll(filters, f => f(row)),
            },
            row => ApplyMap(map, row, codec),
            map.OutSchema!)
        {
            Order = ScalarOrderMode.Enabled
                ? ScalarComparisonOrder.Of(
                    stages.Take(filters.Length).Select(st => st.Condition!), inputPlan.Schema.Count - 1,
                    withinKey: inputPlan is CorrelatedScalarSubqueryJoinPlan)
                : null,
        };
        stages.RemoveRange(0, filters.Length + 1);
        return inputPlan is ScalarSubqueryJoinPlan s
            ? CompileScalarSubqueryJoin(builder, s, ctx, fold)
            : CompileCorrelatedScalarSubqueryJoin(builder, (CorrelatedScalarSubqueryJoinPlan)inputPlan, ctx, fold);
    }

    /// <summary>
    /// A LEFT join whose rows a projection consumes, and nothing else, builds the projected
    /// row straight from its two input rows (docs/design-bounded-memory.md §5.47): the joined
    /// row, as wide as both sides, is never built only to be read once and dropped. Issue #2's
    /// extended TPC-DS chains 15 LEFT joins over 36M fact rows, each projecting (join column
    /// pruning) before the next. Folds only when <paramref name="stages"/> starts with that
    /// projection (no filter between) and no node from <paramref name="top"/> down to the join
    /// has another parent, so the join compiles exactly once. Null when it does not fold.
    /// </summary>
    private static Stream<ZSet<StructuralRow, Z64>>? TryFoldJoinProjection(
        CircuitBuilder builder, LogicalPlan top, LogicalPlan inputPlan, List<LinearStage> stages, CompileContext ctx)
    {
        if (!JoinProjectionFoldMode.Enabled
            || stages.Count == 0
            || stages[0].Kind != LinearStageKind.Map
            || inputPlan is not JoinPlan { JoinType: DbspNet.Sql.Parser.Ast.JoinType.LeftOuter } join
            || !IsOnlyConsumer(top, join, ctx))
        {
            return null;
        }

        return CompileLeftOuterJoin(builder, join, ctx, stages[0]);
    }

    /// <summary>Whether the linear chain from <paramref name="top"/> down to <paramref name="join"/>, as
    /// <see cref="CollectLinearStages"/> walks it, is all that reads the join.</summary>
    private static bool IsOnlyConsumer(LogicalPlan top, LogicalPlan join, CompileContext ctx)
    {
        if (ctx.SharedPlans is not { } shared || ctx.PlanCache.ContainsKey(join) || shared.Contains(join))
        {
            return false;
        }

        // Every node on the walk must have only this parent.
        var node = top;
        while (!ReferenceEquals(node, join))
        {
            if (shared.Contains(node))
            {
                return false;
            }

            node = Unwrap(node, ctx) ?? node switch
            {
                FilterPlan f => f.Input,
                ProjectPlan p => p.Input,
                _ => throw new InvalidOperationException($"unexpected {node.GetType().Name} on a linear chain"),
            };
        }

        return true;
    }

    /// <summary>A joined row read in place: the left row's columns, then the right row's
    /// (all NULL for a padded row). Only an expression's column reads see it.</summary>
    private sealed class JoinedRowView : IReadOnlyList<object?>
    {
        [ThreadStatic]
        private static JoinedRowView? _cached;

        private StructuralRow _left = null!;
        private StructuralRow? _right;
        private int _leftCount;
        private int _count;

        public int Count => _count;

        public object? this[int index] =>
            index < _leftCount ? _left[index]
            : (uint)index < (uint)_count ? _right?[index - _leftCount]
            : throw new ArgumentOutOfRangeException(nameof(index));

        /// <summary>The thread's view, aimed at one joined row. Not reentrant: the projection
        /// that reads it builds its output before the next row is aimed.</summary>
        public static JoinedRowView Of(StructuralRow left, StructuralRow? right, int leftCount, int rightCount)
        {
            var v = _cached ??= new JoinedRowView();
            v._left = left;
            v._right = right;
            v._leftCount = leftCount;
            v._count = leftCount + rightCount;
            return v;
        }

        public IEnumerator<object?> GetEnumerator()
        {
            for (var i = 0; i < _count; i++)
            {
                yield return this[i];
            }
        }

        System.Collections.IEnumerator System.Collections.IEnumerable.GetEnumerator() => GetEnumerator();
    }

    /// <summary><paramref name="stage"/>'s row for the join of <paramref name="left"/> and
    /// <paramref name="right"/> (null: the NULL-padded row), without building the joined row.</summary>
    private static StructuralRow ApplyMapJoined(
        LinearStage stage, StructuralRow left, StructuralRow? right, int leftCount, int rightCount, IRowCodec<StructuralRow> codec)
    {
        var delegates = stage.Delegates!;
        var values = new object?[delegates.Length];
        var view = JoinedRowView.Of(left, right, leftCount, rightCount);
        for (var i = 0; i < delegates.Length; i++)
        {
            values[i] = delegates[i](view);
        }

        return codec.AdoptRow(stage.OutSchema!, values);
    }

    private static StructuralRow ApplyMap(
        LinearStage stage, IReadOnlyList<object?> row, IRowCodec<StructuralRow> codec)
    {
        var delegates = stage.Delegates!;
        var values = new object?[delegates.Length];
        for (var i = 0; i < delegates.Length; i++)
        {
            values[i] = delegates[i](row);
        }

        return codec.AdoptRow(stage.OutSchema, values);
    }

    /// <summary>
    /// True when <paramref name="plan"/>'s projection is a pure identity — same
    /// arity as its input with every column a sequential <see cref="ResolvedColumn"/>
    /// (a rename only, no value change), so it needs no runtime stage.
    /// </summary>
    private static bool IsIdentityProjection(ProjectPlan plan)
    {
        if (plan.Projections.Count != plan.Input.Schema.Count)
        {
            return false;
        }

        for (var i = 0; i < plan.Projections.Count; i++)
        {
            if (plan.Projections[i].Expression is not ResolvedColumn rc || rc.Index != i)
            {
                return false;
            }
        }

        return true;
    }

    // ---- Join ----

    private static Stream<ZSet<StructuralRow, Z64>> CompileJoin(
        CircuitBuilder builder,
        JoinPlan plan,
        CompileContext ctx)
    {
        return plan.JoinType switch
        {
            DbspNet.Sql.Parser.Ast.JoinType.Inner => CompileInnerJoin(builder, plan, ctx),
            DbspNet.Sql.Parser.Ast.JoinType.LeftOuter => CompileLeftOuterJoin(builder, plan, ctx),
            DbspNet.Sql.Parser.Ast.JoinType.RightOuter => CompileRightOuterJoin(builder, plan, ctx),
            DbspNet.Sql.Parser.Ast.JoinType.FullOuter => CompileFullOuterJoin(builder, plan, ctx),
            _ => throw new InvalidOperationException($"unsupported JoinType {plan.JoinType}"),
        };
    }

    private static Stream<ZSet<StructuralRow, Z64>> CompileInnerJoin(
        CircuitBuilder builder,
        JoinPlan plan,
        CompileContext ctx)
    {
        var (leftIndices, rightIndices) = ExtractEquiKeyIndices(plan);
        var pairs = PairPlacementOf(plan, ctx);

        // At W<=1 each input's pointwise work (its own Filter/Project chain and the
        // NULL-key check) runs inside the indexing pass instead of as separate operators
        // that each build a throwaway Z-set (docs/design-state-representation.md §9.9).
        // At W>1 the same work runs in each side's exchange sender (§5.55), unless the sides are
        // indexed in place (a broadcast) or exchanged together (coalesced barriers).
        var fuseIndexing = ctx.Workers <= 1 && IndexFusionMode.Enabled;
        var fuseExchange = FusesExchange(ctx)
            && !ctx.Options.CoalesceJoinExchange
            && pairs is null
            && !(ShouldBroadcastRight(plan.Right, ctx) || (leftIndices.Length == 0 && IsAtMostOneRow(plan.Right)));
        Stream<ZSet<StructuralRow, Z64>> left;
        Func<StructuralRow, StructuralRow?>? leftPre = null;
        if (fuseIndexing)
        {
            (left, leftPre) = CompileIndexInput(builder, plan.Left, ctx, plan.AllowNullKeys ? null : leftIndices);
        }
        else if (fuseExchange)
        {
            (left, leftPre, _, _) = CompileIndexInputCore(builder, plan.Left, ctx, plan.AllowNullKeys ? null : leftIndices);
        }
        else
        {
            left = CompilePlan(builder, plan.Left, ctx);
        }

        // INNER: drop NULL-keyed rows on both sides — the equi-predicate is
        // never true when either key column is NULL. For set-op-synthesised
        // joins (INTERSECT/EXCEPT) this is overridden: NULLs are equal to
        // each other for deduplication-style matching. (Fused into the
        // indexing pre-step at W<=1.)
        var leftFiltered = plan.AllowNullKeys || fuseIndexing || fuseExchange || pairs is not null
            ? left
            : builder.Filter(left, row => HasNoNullKey(row, leftIndices));

        var leftKeySchema = plan.Left.Schema.SubsetByIndex(leftIndices);
        var rightKeySchema = plan.Right.Schema.SubsetByIndex(rightIndices);
        var joinedSchema = plan.Schema;
        var codec = ctx.Codec;
        var leftCount = plan.Left.Schema.Count;
        var rightCount = plan.Right.Schema.Count;
        // Re-shard each side by the equi-key so matching rows co-locate on one
        // worker, then index by that key. At W<=1 `ExchangeIndex`/`ExchangeIndexJoin`
        // degrade to exactly `GroupProject(side, keyOf, row => row)` — byte-identical
        // to the pre-parallel emit (docs/design-structural-parallel.md §1).
        int LeftPart(StructuralRow row) => StablePartitionHash.OfRow(row, leftIndices, leftKeySchema);
        var leftKeyOf = KeyOf(codec, leftKeySchema, leftIndices);
        StructuralRow Combine(StructuralRow _, StructuralRow lrow, StructuralRow rrow) =>
            MergeRows(codec, joinedSchema, lrow, rrow, leftCount, rightCount);

        // Exchange-and-index one side; with a fused pre-step, index straight from the unmapped
        // input in one pass (W<=1), or map in the exchange's sender (W>1, §5.55). A local, not
        // ctx: a closure capturing ctx holds every stream compiled so far (§5.47's landmine).
        var exchanges = ctx.Workers > 1;
        Stream<IndexedZSet<StructuralRow, StructuralRow, Z64>> IndexSide(
            Stream<ZSet<StructuralRow, Z64>> side,
            Func<StructuralRow, StructuralRow?>? pre,
            Func<StructuralRow, int> part,
            Func<StructuralRow, StructuralRow> keyOf,
            Schema rows) =>
            pre is null || exchanges
                ? ExchangeIndexFused(builder, side, pre, part, keyOf, rows)
                : builder.MapFilterGroupProject<StructuralRow, StructuralRow, StructuralRow, StructuralRow, Z64>(
                    side, pre, keyOf, static row => row);

        var (gcFrontier, gcMonotoneKey) = ResolveJoinKeyFrontier(plan, ctx, replicated: ShouldBroadcastRight(plan.Right, ctx));

        // Push a residual (non-equi ON conjunct spanning both sides — e.g. a
        // temporal-SCD `ts BETWEEN lo AND hi`) INTO the join combine rather than
        // materialising the full equi cross product and filtering it above: rows
        // failing the residual never enter the output Z-set. The result set is
        // identical (matched = σ_residual(join) either way); only the
        // intermediate shrinks. GC is unaffected — key retention does not depend
        // on which output rows survive the residual.
        Func<StructuralRow, bool>? residualFn = null;
        Func<IReadOnlyList<object?>, bool>? residualView = null;
        if (plan.Residual is { } residual)
        {
            var residualPredicate = ExpressionCompiler.CompilePredicate(residual);
            residualView = residualPredicate;
            residualFn = row => residualPredicate(row);
        }

        Stream<ZSet<StructuralRow, Z64>> joined;

        // Arrangement CSE: when this relation+key is the right input of ≥2 INNER
        // joins and this join needs neither join-key GC nor snapshot, route the
        // right side through ONE shared arrangement instead of a private right
        // trace (docs/design-row-representation.md §9.6). The shared arrangement
        // is the R_t ("after") side, so the join math is unchanged.
        if (ctx.Options.ShareArrangements
            && !plan.AllowNullKeys
            && gcFrontier is null
            && ctx.SnapshotCodecs is null
            && RightShareSource(plan.Right) is { } shareSource
            && ctx.ShareableArrangements.Contains(
                new ArrangementKey(shareSource, string.Join(",", rightIndices))))
        {
            var shared = GetOrBuildSharedArrangement(
                builder, ctx, plan, rightIndices, rightKeySchema,
                new ArrangementKey(shareSource, string.Join(",", rightIndices)));
            var leftIndexed = IndexSide(leftFiltered, leftPre, LeftPart, leftKeyOf, plan.Left.Schema);
            joined = EmitSharedRightInnerJoin(
                builder, ctx, leftIndexed, shared.RightIndexed, shared.Arrangement, Combine, residualFn);
        }
        else
        {
            Stream<ZSet<StructuralRow, Z64>> right;
            Func<StructuralRow, StructuralRow?>? rightPre = null;
            if (fuseIndexing)
            {
                (right, rightPre) = CompileIndexInput(builder, plan.Right, ctx, plan.AllowNullKeys ? null : rightIndices);
            }
            else if (fuseExchange)
            {
                (right, rightPre, _, _) = CompileIndexInputCore(builder, plan.Right, ctx, plan.AllowNullKeys ? null : rightIndices);
            }
            else
            {
                right = CompilePlan(builder, plan.Right, ctx);
            }

            var rightFiltered = plan.AllowNullKeys || fuseIndexing || fuseExchange || pairs is not null
                ? right
                : builder.Filter(right, row => HasNoNullKey(row, rightIndices));
            int RightPart(StructuralRow row) => StablePartitionHash.OfRow(row, rightIndices, rightKeySchema);
            var rightKeyOf = KeyOf(codec, rightKeySchema, rightIndices);

            // A cross join (no equi-key) has nothing to shard on. When the right side is
            // provably at most one row (a GROUP-BY-less aggregate — the `CROSS JOIN
            // global_stats` shape), broadcast it and leave the left on its balanced
            // partition. Otherwise both sides index under the empty key, whose constant
            // partition hash sends every row of both to one worker: gather-both.
            // Where a correlated subquery has no equality to be sharded on, its pairs are spread over the workers
            // (PairPlacement).
            var broadcastRight = pairs is null
                && (ShouldBroadcastRight(plan.Right, ctx)
                    || (ctx.Workers > 1 && leftIndices.Length == 0 && IsAtMostOneRow(plan.Right)));
            var leftLine = pairs is { } ofLeft ? LineOf(ofLeft, plan.Left.Schema, isLeft: true) : null;
            var rightLine = pairs is { } ofRight ? LineOf(ofRight, plan.Right.Schema, isLeft: false) : null;

            Stream<IndexedZSet<StructuralRow, StructuralRow, Z64>> leftIndexed;
            Stream<IndexedZSet<StructuralRow, StructuralRow, Z64>> rightIndexed;
            if (leftLine is not null && rightLine is not null)
            {
                leftIndexed = builder.GroupProject(
                    builder.GridExchange(ExchangeFormats.Attach(builder, leftFiltered, plan.Left.Schema), leftLine.Of, leftLine.Lines(ctx.Workers), $"{pairs}"),
                    leftKeyOf,
                    static row => row);
                rightIndexed = builder.GroupProject(
                    builder.GridExchange(ExchangeFormats.Attach(builder, rightFiltered, plan.Right.Schema), rightLine.Of, rightLine.Lines(ctx.Workers), $"{pairs}"),
                    rightKeyOf,
                    static row => row);
            }
            else if (broadcastRight)
            {
                // Broadcast join: the low-cardinality right dimension would skew a
                // hash shuffle (its whole group lands on one worker), so instead
                // keep the fact (left) on its current balanced partition — index it
                // LOCALLY, no shuffle — and replicate the dimension to every worker.
                // Each worker then joins its local fact shard against the complete
                // dimension; summing the shards reconstructs the full join. At W<=1
                // BroadcastExchange is identity and both GroupProjects are the serial
                // emit, so W=1 stays byte-identical.
                leftIndexed = builder.GroupProject(leftFiltered, leftKeyOf, static row => row);
                var rightFull = builder.BroadcastExchange(ExchangeFormats.Attach(builder, rightFiltered, plan.Right.Schema));
                rightIndexed = builder.GroupProject(rightFull, rightKeyOf, static row => row);
            }
            else if (ctx.Workers > 1 && ctx.Options.CoalesceJoinExchange)
            {
                // Fuse both key exchanges into ONE barrier (a single all-to-all
                // rendezvous instead of two): the shuffle is the same, but a 4-way
                // join costs 4 barriers per step instead of 8, cutting the
                // coordination/straggler wait the profiler attributes the W-scaling
                // wall to (docs/design-structural-parallel.md §15). At W<=1 each
                // side still degrades to the identical GroupProject.
                (leftIndexed, rightIndexed) = builder.ExchangeIndexJoin(
                    ExchangeFormats.Attach(builder, leftFiltered, plan.Left.Schema), LeftPart, leftKeyOf,
                    ExchangeFormats.Attach(builder, rightFiltered, plan.Right.Schema), RightPart, rightKeyOf);
            }
            else
            {
                leftIndexed = IndexSide(leftFiltered, leftPre, LeftPart, leftKeyOf, plan.Left.Schema);
                rightIndexed = IndexSide(rightFiltered, rightPre, RightPart, rightKeyOf, plan.Right.Schema);
            }

            var leftCodec = ctx.SnapshotCodecs?.CreateIndexedZSetTraceCodec(leftKeySchema, plan.Left.Schema);
            var rightCodec = ctx.SnapshotCodecs?.CreateIndexedZSetTraceCodec(rightKeySchema, plan.Right.Schema);
            // Re-sharding (§1d): a hash join keeps both traces on OfWholeRow(key) — the same
            // hash the exchanges compute from the row's key columns. A broadcast join holds a
            // full right copy on every worker, and its left is linear given that copy.
            // DBSPNET_TRACE_BLOCKS=join: both traces as reference-free blocks, output rows built
            // straight from block cells (docs/design-flat-trace-state.md §3). A residual is evaluated
            // on a view of each candidate pair that boxes only the cells it reads (§3.2).
            BlockedJoinSpec? blocked = null;
            if (TraceBlocksMode.Join && ctx.Options.TraceFamily != TraceFamily.Spine
                && TraceBlockFormats.Create(leftKeySchema, plan.Left.Schema) is { } leftFormat
                && TraceBlockFormats.Create(rightKeySchema, plan.Right.Schema) is { } rightFormat)
            {
                Func<object?[], StructuralRow> row = ReferenceEquals(codec, StructuralRowCodec.Instance)
                    ? static cells => new StructuralRow(cells)
                    : cells => codec.AdoptRow(joinedSchema, cells);
                blocked = new BlockedJoinSpec(leftFormat, rightFormat, row, residualView);
            }

            joined = EmitInnerJoin(
                builder, ctx, leftIndexed, rightIndexed, Combine,
                leftCodec, rightCodec, gcFrontier, gcMonotoneKey, residualFn,
                leftReshard: ctx.Workers <= 1 ? null
                    : leftLine is not null ? leftLine
                    : broadcastRight ? BroadcastLeftPlacement(ctx.GetPartition(left), ctx.Arrival(left)) : ReshardPlacement.WholeRow(leftKeySchema),
                rightReshard: ctx.Workers <= 1 ? null
                    : rightLine is not null ? rightLine
                    : broadcastRight ? ReshardPlacement.OnEveryWorker : ReshardPlacement.WholeRow(rightKeySchema),
                blocked: blocked);

            // A broadcast join leaves the fact side on its incoming partition (not
            // the join key), so the output is partitioned as the left was — inherit
            // that; a hash join re-shards both sides by the key, so the output is
            // partitioned by the left equi-key indices (left columns lead the row).
            if (pairs is { } placed)
            {
                ctx.SetPartition(joined, PartitionOfPairs(placed, plan));
            }
            else if (ctx.Workers > 1)
            {
                ctx.SetPartition(joined, broadcastRight
                    ? ctx.GetPartition(left) with { ShardDisjoint = false }
                    : new PartitionInfo(ShardDisjoint: false, PartitionKey: leftIndices, KeySchema: leftKeySchema));
                if (broadcastRight)
                {
                    ctx.SetArrival(joined, ctx.Arrival(left));
                }
            }

            return joined;
        }

        // Shared-arrangement (CSE) join output: hash-partitioned by the join key.
        if (ctx.Workers > 1)
        {
            ctx.SetPartition(joined, new PartitionInfo(ShardDisjoint: false, PartitionKey: leftIndices, KeySchema: leftKeySchema));
        }

        return joined;
    }

    /// <summary>
    /// How the pairs of a join without a key are spread over W workers (<see cref="JoinPlan.Spread"/>). Each is a
    /// <see cref="WorkerGrid"/>: a left row goes to one of its rows, a right row to one of its columns. The choice does not
    /// depend on W, so a program has the same operators for every W and its snapshot can be re-sharded. The names are in the
    /// fingerprints of snapshots (<see cref="CircuitBuilder.GridExchange"/>).
    /// </summary>
    private enum PairPlacement
    {
        /// <summary>The grid nearest a square: each worker has about 1/√W of either side.</summary>
        Grid,

        /// <summary>1 × W: a small left side is on every worker.</summary>
        LeftOnEveryWorker,

        /// <summary>W × 1: a small right side is on every worker, and the left side, and so the output, partitioned.</summary>
        RightOnEveryWorker,

        /// <summary>1 × 1: both sides gathered.</summary>
        OneWorker,
    }

    /// <summary>Null where the join has keys, or is not one to spread, or there is one worker.</summary>
    private static PairPlacement? PairPlacementOf(JoinPlan plan, CompileContext ctx)
    {
        if (!plan.Spread || plan.EquiKeys.Count > 0 || ctx.Workers <= 1)
        {
            return null;
        }

        if (ctx.Options.GatherSubqueryPairs || !IsHashableRow(plan.Left.Schema) || !IsHashableRow(plan.Right.Schema))
        {
            return PairPlacement.OneWorker;
        }

        // Of two small sides the right one: then what groups by the left side's columns needs no exchange.
        // The values of the outer rows are at most as many as these.
        return ShouldBroadcastRight(plan.Right, ctx) || IsAtMostOneRow(plan.Right) ? PairPlacement.RightOnEveryWorker
            : ShouldBroadcastRight(plan.Left is DistinctPlan values ? values.Input : plan.Left, ctx) ? PairPlacement.LeftOnEveryWorker
            : PairPlacement.Grid;
    }

    private static bool IsHashableRow(Schema schema) => schema.Columns.All(static c => IsHashableType(c.Type));

    // Static, so that no recorded placement holds a compile's context.
    private static ReshardPlacement.OnLine LineOf(PairPlacement placement, Schema side, bool isLeft) => new(
        placement == PairPlacement.OneWorker ? static _ => 0 : row => StablePartitionHash.OfWholeRow(row, side),
        workers =>
        {
            var grid = placement switch
            {
                PairPlacement.OneWorker => WorkerGrid.OneWorker,
                PairPlacement.LeftOnEveryWorker => new WorkerGrid(1, workers),
                PairPlacement.RightOnEveryWorker => new WorkerGrid(workers, 1),
                _ => WorkerGrid.Of(workers),
            };
            return isLeft ? grid.ByRow : grid.ByColumn;
        });

    // The side that is not on every worker is partitioned by its whole row. In a grid neither is.
    private static PartitionInfo PartitionOfPairs(PairPlacement placement, JoinPlan plan)
    {
        var left = plan.Left.Schema;
        var right = plan.Right.Schema;
        return placement switch
        {
            PairPlacement.OneWorker => new PartitionInfo(ShardDisjoint: false, PartitionKey: [], Gathered: true),
            PairPlacement.RightOnEveryWorker => new PartitionInfo(false, [.. Enumerable.Range(0, left.Count)], left),
            PairPlacement.LeftOnEveryWorker => new PartitionInfo(false, [.. Enumerable.Range(left.Count, right.Count)], right),
            _ => default,
        };
    }

    /// <summary>
    /// True when <paramref name="plan"/> provably holds at most one row: a GROUP-BY-less
    /// aggregate (which emits one row, or none for an empty input), seen through
    /// Filter / Project / CTE-scan wrappers that cannot add rows. Gates the cross-join
    /// broadcast above; anything unrecognised is conservatively false.
    /// </summary>
    private static bool IsAtMostOneRow(LogicalPlan plan) => plan switch
    {
        AggregatePlan a => a.GroupKeys.Count == 0,
        FilterPlan f => IsAtMostOneRow(f.Input),
        ProjectPlan p => IsAtMostOneRow(p.Input),
        CteScanPlan c => IsAtMostOneRow(c.Cte.Plan),
        _ => false,
    };

    /// <summary>
    /// Returns the shared right arrangement for <paramref name="key"/>, building
    /// it on first reference: compile the (shared) right stream once, drop
    /// NULL-keyed rows, index by the right key, and wrap in a flat
    /// <c>Arrange</c> or spine <c>SpineArrange</c> (per trace family). Subsequent
    /// joins with the same key reuse the cached stream + arrangement.
    /// </summary>
    private static SharedArrangement GetOrBuildSharedArrangement(
        CircuitBuilder builder,
        CompileContext ctx,
        JoinPlan plan,
        int[] rightIndices,
        Schema rightKeySchema,
        ArrangementKey key)
    {
        if (ctx.ArrangementCache.TryGetValue(key, out var entry))
        {
            return entry;
        }

        var codec = ctx.Codec;
        var right = CompilePlan(builder, plan.Right, ctx);
        // The pre-pass only marks non-NULL-accepting joins shareable, so the
        // right side always drops NULL keys here.
        var rightFiltered = builder.Filter(right, row => HasNoNullKey(row, rightIndices));
        var rightIndexed = builder.GroupProject(
            rightFiltered,
            KeyOf(codec, rightKeySchema, rightIndices),
            row => row);

        object arrangement = ctx.Options.TraceFamily == TraceFamily.Spine
            ? builder.SpineArrange(
                rightIndexed, ctx.Options.Compaction,
                keyComparer: StructuralRowComparer.Instance,
                valueComparer: StructuralRowComparer.Instance)
            : builder.Arrange(rightIndexed);

        entry = new SharedArrangement(rightIndexed, arrangement);
        ctx.ArrangementCache[key] = entry;
        return entry;
    }

    /// <summary>
    /// Emits an INNER join whose right side is a shared arrangement (flat or
    /// spine, per trace family). <paramref name="rightDelta"/> is the shared
    /// indexed delta stream; <paramref name="arrangement"/> is the matching
    /// <see cref="IArrangement{TKey,TValue,TWeight}"/> /
    /// <see cref="ISpineArrangement{TKey,TValue,TWeight}"/> handle.
    /// </summary>
    private static Stream<ZSet<StructuralRow, Z64>> EmitSharedRightInnerJoin(
        CircuitBuilder builder,
        CompileContext ctx,
        Stream<IndexedZSet<StructuralRow, StructuralRow, Z64>> leftIndexed,
        Stream<IndexedZSet<StructuralRow, StructuralRow, Z64>> rightDelta,
        object arrangement,
        Func<StructuralRow, StructuralRow, StructuralRow, StructuralRow> combine,
        Func<StructuralRow, bool>? residual = null)
    {
        // Residual pushdown mirrors EmitInnerJoin: the flat shared-right join
        // folds it into the cross product; the spine variant has no hook and
        // post-filters.
        if (ctx.Options.TraceFamily == TraceFamily.Spine)
        {
            var spineJoined = builder.SpineIncrementalInnerJoinSharedRight(
                leftIndexed, rightDelta,
                (ISpineArrangement<StructuralRow, StructuralRow, Z64>)arrangement,
                combine, ctx.Options.Compaction,
                keyComparer: StructuralRowComparer.Instance,
                leftValueComparer: StructuralRowComparer.Instance);
            return residual is null ? spineJoined : builder.Filter(spineJoined, row => residual(row));
        }

        return builder.IncrementalInnerJoinSharedRight(
            leftIndexed, rightDelta,
            (IArrangement<StructuralRow, StructuralRow, Z64>)arrangement,
            combine, residual);
    }

    /// <param name="post">A projection of the joined row to build in its place
    /// (<see cref="TryFoldJoinProjection"/>); the output is then that projection's rows.</param>
    private static Stream<ZSet<StructuralRow, Z64>> CompileLeftOuterJoin(
        CircuitBuilder builder,
        JoinPlan plan,
        CompileContext ctx,
        LinearStage? post = null)
    {
        // A run of LEFT joins against small dimensions compiles as one star operator (§5.48).
        if (TryCompileStarJoin(builder, plan, ctx, post) is { } star)
        {
            return star;
        }

        // A residual makes match-presence per (key, left row); the operator handles it (§3.30)
        // except where ResidualInOperator says the anti-join rewrite must.
        if (!ResidualInOperator(plan, ctx))
        {
            var rewritten = CompileOuterJoinWithResidual(builder, plan, ctx);
            if (post is not { } residualMap)
            {
                return rewritten;
            }

            // Never capture ctx in an operator's delegate: the release planner walks closures for the
            // streams an operator reads, and ctx reaches every stream compiled so far (it would hold
            // them all to this operator's step).
            AttachDeltaFormat(rewritten, plan.Schema);
            var residualCodec = ctx.Codec;
            var projected = builder.MapRows(rewritten, row => ApplyMap(residualMap, row, residualCodec));
            AttachDeltaFormat(projected, residualMap.OutSchema!);
            return projected;
        }

        var pairResidual = PairResidual(plan);

        var (leftIndices, rightIndices) = ExtractEquiKeyIndices(plan);
        var leftCount = plan.Left.Schema.Count;
        var rightCount = plan.Right.Schema.Count;
        var leftKeySchema = plan.Left.Schema.SubsetByIndex(leftIndices);
        var rightKeySchema = plan.Right.Schema.SubsetByIndex(rightIndices);
        var joinedSchema = plan.Schema;
        var codec = ctx.Codec;

        // Broadcast (ShouldBroadcastRight): a small right dimension on a low-cardinality key would
        // put the whole preserved side on a handful of workers. Instead the left stays on its
        // incoming partition and the right is replicated; each worker holds every right row, so
        // its left rows' matches and NULL pads are exactly the serial ones.
        var broadcastRight = ShouldBroadcastRight(plan.Right, ctx);

        // GC license requires the equi-key be monotone on BOTH sides (not just
        // the preserved left side): a future row on the non-monotone right side
        // could still flip a left key from unmatched to matched below the frontier.
        var (gcFrontier, gcMonotoneKey) = ResolveJoinKeyFrontier(plan, ctx, replicated: broadcastRight);

        // Where the preserved side is not exchanged (W<=1, or a broadcast right), its own
        // Filter/Project chain runs inside the pass that indexes it, and NULL-keyed rows are
        // indexed too (§5.46): the right side drops its NULL keys, so a NULL left key never
        // matches and the operator pads it, as the bypass below would. On issue #2's extended
        // TPC-DS this removes, per join in a 15-join chain over 36M rows, a projection, two
        // filters and a union, each a full decode and re-encode of a spilled delta. Not with
        // join-key GC, whose monotone key need not accept a NULL.
        //
        // A hashed join (W>1, not broadcast, not hot-split) does the same in its exchanges (§5.55): the
        // preserved side is exchanged and indexed by one operator whose sender runs the chain, NULL keys
        // indexed too (a NULL key hashes to its fixed sentinel, as the plain exchange sent it), and the
        // other side's chain and NULL-key drop run in its exchange's sender.
        var hot = ctx.Workers > 1 && !broadcastRight && gcFrontier is null && HotKeySplitMode.Enabled
            ? HotLeftKey(plan, leftIndices, leftKeySchema, ctx)
            : null;
        var fuseExchange = FusesExchange(ctx) && !broadcastRight && gcFrontier is null && hot is null;
        var fuseLeft = ((ctx.Workers <= 1 || broadcastRight) && IndexFusionMode.Enabled && gcFrontier is null) || fuseExchange;

        Stream<ZSet<StructuralRow, Z64>> left;
        Func<StructuralRow, StructuralRow?>? leftPre = null;
        var leftProjects = false;
        if (fuseLeft)
        {
            (left, leftPre, leftProjects, _) = CompileIndexInputCore(builder, plan.Left, ctx, nullKeyIndices: null);
        }
        else
        {
            left = CompilePlan(builder, plan.Left, ctx);
        }

        Stream<ZSet<StructuralRow, Z64>> right;
        Func<StructuralRow, StructuralRow?>? rightPre = null;
        if (fuseExchange)
        {
            (right, rightPre, _, _) = CompileIndexInputCore(builder, plan.Right, ctx, rightIndices);
        }
        else
        {
            right = CompilePlan(builder, plan.Right, ctx);
        }

        // A hashed join whose left key has a hot default value splits on it, so the rows sharing it are
        // not all sent to one worker (§5.49).
        if (hot is not null)
        {
            return CompileHotSplitLeftJoin(builder, ctx, plan, left, right, hot, post, pairResidual);
        }

        // Parallel: shuffle the WHOLE preserved side by its equi-key hash, before the
        // NULL-key split, so the NULL-keyed bypass rows land by key too (a NULL key
        // hashes to a fixed sentinel). Every output row then sits on the worker its
        // left key hashes to, which is what lets the output record an honest
        // left-key partition below. The non-preserved side is shuffled by the same
        // key inside ExchangeIndex. At W<=1 `Exchange` is the input itself and
        // `ExchangeIndex` is the GroupProject emitted before, so W=1 is byte-identical.
        // The partition a broadcast output inherits: the preserved side's, after its chain.
        var leftPartition = ctx.Workers > 1 && !leftProjects ? ctx.GetPartition(left) : default;
        var leftArrival = ctx.Workers > 1 && !leftProjects && broadcastRight ? ctx.Arrival(left) : null;
        if (!broadcastRight && !fuseExchange)
        {
            left = builder.Exchange(ExchangeFormats.Attach(builder, left, plan.Left.Schema), row => StablePartitionHash.OfRow(row, leftIndices, leftKeySchema));
        }

        // NULL-keyed left rows can never find a match (NULL = anything is
        // NULL, not TRUE), so unfused they bypass the join and go straight to the
        // NULL-padded branch. NULL-keyed right rows are simply dropped.
        Stream<ZSet<StructuralRow, Z64>>? nullKeyLeft = null;
        Stream<IndexedZSet<StructuralRow, StructuralRow, Z64>> leftIndexed;
        if (fuseExchange)
        {
            leftIndexed = ExchangeIndexFused(
                builder,
                left,
                leftPre,
                row => StablePartitionHash.OfRow(row, leftIndices, leftKeySchema),
                KeyOf(codec, leftKeySchema, leftIndices),
                plan.Left.Schema);
        }
        else if (fuseLeft)
        {
            var leftKeyOf = KeyOf(codec, leftKeySchema, leftIndices);
            leftIndexed = leftPre is null
                ? builder.GroupProject(left, leftKeyOf, static row => row)
                : builder.MapFilterGroupProject<StructuralRow, StructuralRow, StructuralRow, StructuralRow, Z64>(
                    left, leftPre, leftKeyOf, static row => row);
        }
        else
        {
            nullKeyLeft = builder.Filter(left, row => !HasNoNullKey(row, leftIndices));
            var validKeyLeft = builder.Filter(left, row => HasNoNullKey(row, leftIndices));
            leftIndexed = builder.GroupProject(
                validKeyLeft,
                KeyOf(codec, leftKeySchema, leftIndices),
                row => row);
        }

        var validKeyRight = fuseExchange ? right : builder.Filter(right, row => HasNoNullKey(row, rightIndices));
        var rightIndexed = broadcastRight
            ? builder.GroupProject(
                builder.BroadcastExchange(ExchangeFormats.Attach(builder, validKeyRight, plan.Right.Schema)),
                KeyOf(codec, rightKeySchema, rightIndices),
                static row => row)
            : ExchangeIndexFused(
                builder,
                validKeyRight,
                rightPre,
                row => StablePartitionHash.OfRow(row, rightIndices, rightKeySchema),
                KeyOf(codec, rightKeySchema, rightIndices),
                plan.Right.Schema);

        var leftCodec = ctx.SnapshotCodecs?.CreateIndexedZSetTraceCodec(leftKeySchema, plan.Left.Schema);
        var rightCodec = ctx.SnapshotCodecs?.CreateIndexedZSetTraceCodec(rightKeySchema, plan.Right.Schema);
        var joined = EmitLeftJoin(
            builder, ctx,
            leftIndexed,
            rightIndexed,
            joinCombine: post is { } map
                ? (_, lrow, rrow) => ApplyMapJoined(map, lrow, rrow, leftCount, rightCount, codec)
                : (_, lrow, rrow) => MergeRows(codec, joinedSchema, lrow, rrow, leftCount, rightCount),
            nullPadCombine: post is { } padMap
                ? (_, lrow) => ApplyMapJoined(padMap, lrow, null, leftCount, rightCount, codec)
                : (_, lrow) => NullPadRight(codec, joinedSchema, lrow, leftCount, rightCount),
            leftCodec, rightCodec, gcFrontier, gcMonotoneKey,
            leftReshard: ctx.Workers <= 1 ? null
                : broadcastRight ? BroadcastLeftPlacement(leftPartition, leftArrival) : ReshardPlacement.WholeRow(leftKeySchema),
            rightReshard: ctx.Workers <= 1 ? null
                : broadcastRight ? ReshardPlacement.OnEveryWorker : ReshardPlacement.WholeRow(rightKeySchema),
            leftShape: (leftKeySchema, plan.Left.Schema), rightShape: (rightKeySchema, plan.Right.Schema),
            residual: pairResidual is null ? null : (_, l, r) => pairResidual(l, r));

        // NULL-keyed left rows contribute directly to the output, each as
        // a NULL-padded row (never matched).
        var outSchema = post?.OutSchema ?? joinedSchema;
        AttachDeltaFormat(joined, outSchema);
        var result = nullKeyLeft is null
            ? joined
            : builder.Union(joined, builder.MapRows<StructuralRow, StructuralRow, Z64>(
                nullKeyLeft,
                post is { } nullMap
                    ? row => ApplyMapJoined(nullMap, row, null, leftCount, rightCount, codec)
                    : row => NullPadRight(codec, joinedSchema, row, leftCount, rightCount)));
        AttachDeltaFormat(result, outSchema);

        // A folded projection may move or drop the key columns: no partition claim (as
        // CompileLinearChain records none past a projection).
        if (post is not null)
        {
            return result;
        }

        // Every output row (matched, padded by the operator, or NULL-key bypass)
        // carries its left row's key columns at the same indices and sits on the
        // worker that key hashed to: partitioned by the left equi-key. A broadcast
        // join leaves each output row where its left row arrived.
        if (ctx.Workers > 1)
        {
            ctx.SetPartition(result, broadcastRight
                ? leftPartition with { ShardDisjoint = false }
                : new PartitionInfo(ShardDisjoint: false, PartitionKey: leftIndices, KeySchema: leftKeySchema));
            ctx.SetArrival(result, leftArrival);
        }

        return result;
    }

    /// <summary>
    /// Lower an outer join carrying a residual (non-equi) ON conjunct:
    /// <code>
    ///   matched   = σ_residual( L ⋈_key R )
    ///   unmatched = S − antisemi( S, π_S(matched) )      for each preserved side S
    ///   result    = matched ∪ NULLPAD(unmatched…)
    /// </code>
    /// Composed from primitives rather than taught to the operator.
    /// <see cref="IncrementalLeftJoinOp"/> decides padding with a per-key
    /// emptiness test (<c>!oldR.IsEmpty</c>); a residual makes match-presence a
    /// property of the (key, preserved row) pair instead, which that test cannot
    /// express. The rewrite sidesteps the operator entirely — which also means it
    /// does not need an equi-key at all, so a keyless outer join with a residual
    /// lowers here too (as a unit-key cross product: correct, quadratic).
    ///
    /// <para><b>NULL-safety.</b> The anti-join keys on the WHOLE preserved row and
    /// deliberately does NOT filter NULL keys — unlike <c>CompileSemiJoin</c>,
    /// whose keys are SQL probe values where <c>NULL = x</c> is never TRUE. Here
    /// the key is row identity, so <c>NULL</c> must equal <c>NULL</c>: dropping
    /// NULL-bearing rows from the anti-join would let a row that DID match survive
    /// the subtraction and emit a spurious NULL-pad alongside its real join
    /// output.</para>
    ///
    /// <para><b>Sharing.</b> <c>matched</c> is consumed once per preserved side
    /// plus once for the output. There is no CSE at plan level, but this is the
    /// circuit — the stream is a value, so reusing the variable shares the
    /// operator.</para>
    ///
    /// <para>NULL <em>equi-key</em> semantics are inherited from the inner join:
    /// NULL-keyed rows never match, so they fall through to the anti-join and get
    /// padded (preserved side) or dropped (non-preserved side) — exactly the
    /// non-residual operator's behaviour.</para>
    /// </summary>
    private static Stream<ZSet<StructuralRow, Z64>> CompileOuterJoinWithResidual(
        CircuitBuilder builder,
        JoinPlan plan,
        CompileContext ctx)
    {
        var left = CompilePlan(builder, plan.Left, ctx);
        var right = CompilePlan(builder, plan.Right, ctx);

        var leftCount = plan.Left.Schema.Count;
        var rightCount = plan.Right.Schema.Count;
        var codec = ctx.Codec;
        var joinedSchema = plan.Schema;

        var (leftIndices, rightIndices) = ExtractEquiKeyIndices(plan);

        // matched = the inner join, with the residual applied. Rows are built in
        // the OUTER join's schema so the padded and matched branches agree.
        var validKeyLeft = builder.Filter(left, row => HasNoNullKey(row, leftIndices));
        var validKeyRight = builder.Filter(right, row => HasNoNullKey(row, rightIndices));

        var leftKeySchema = plan.Left.Schema.SubsetByIndex(leftIndices);
        var rightKeySchema = plan.Right.Schema.SubsetByIndex(rightIndices);
        // Parallel: shard both sides by the equi-key, as an INNER join does, so each
        // matched pair is produced on the worker its key hashes to. GroupProject at W<=1.
        var leftIndexed = builder.ExchangeIndex(
            ExchangeFormats.Attach(builder, validKeyLeft, plan.Left.Schema),
            row => StablePartitionHash.OfRow(row, leftIndices, leftKeySchema),
            KeyOf(codec, leftKeySchema, leftIndices));
        var rightIndexed = builder.ExchangeIndex(
            ExchangeFormats.Attach(builder, validKeyRight, plan.Right.Schema),
            row => StablePartitionHash.OfRow(row, rightIndices, rightKeySchema),
            KeyOf(codec, rightKeySchema, rightIndices));

        // Push the residual INTO the inner join's combine (flat path) instead of
        // materialising the full product and filtering above. matched is the same
        // set either way — σ_residual(L ⋈_key R) — so the unmatched anti-joins
        // below and the outer-join match-presence semantics are unchanged; only
        // the intermediate cross product shrinks (a temporal SCD join OOMs
        // building it). On the spine path EmitInnerJoin falls back to a post-join
        // filter internally.
        var residualScalar = ExpressionCompiler.CompileScalar(plan.Residual!);
        // DBSPNET_TRACE_BLOCKS=join: both traces as blocks, the residual read off the candidate
        // pair's cells (docs/design-flat-trace-state.md §3.26).
        var matchedBlocks = BlockedJoin(
            ctx, (leftKeySchema, plan.Left.Schema), (rightKeySchema, plan.Right.Schema), joinedSchema,
            residual: cells => residualScalar(cells) is true);
        var matched = EmitInnerJoin(
            builder, ctx,
            leftIndexed,
            rightIndexed,
            (_, lrow, rrow) => MergeRows(codec, joinedSchema, lrow, rrow, leftCount, rightCount),
            ctx.SnapshotCodecs?.CreateIndexedZSetTraceCodec(leftKeySchema, plan.Left.Schema),
            ctx.SnapshotCodecs?.CreateIndexedZSetTraceCodec(rightKeySchema, plan.Right.Schema),
            residual: row => residualScalar(row) is true,
            leftReshard: ctx.Workers > 1 ? ReshardPlacement.WholeRow(leftKeySchema) : null,
            rightReshard: ctx.Workers > 1 ? ReshardPlacement.WholeRow(rightKeySchema) : null,
            blocked: matchedBlocks);

        // Matched rows sit on the worker their (left = right) equi-key hashes to; the left
        // columns lead the joined row.
        var matchedPlace = ctx.Workers > 1
            ? new ReshardPlacement.Hash(row => StablePartitionHash.OfRow(row, leftIndices, leftKeySchema))
            : null;

        var parts = new List<Stream<ZSet<StructuralRow, Z64>>> { matched };

        if (plan.JoinType is DbspNet.Sql.Parser.Ast.JoinType.LeftOuter
            or DbspNet.Sql.Parser.Ast.JoinType.FullOuter)
        {
            var unmatchedLeft = UnmatchedPreservedRows(
                builder, ctx, left, matched, joinedSchema, plan.Left.Schema, offsetInCombined: 0, matchedPlace);
            parts.Add(builder.MapRows(
                unmatchedLeft,
                row => NullPadRight(codec, joinedSchema, row, leftCount, rightCount)));
        }

        if (plan.JoinType is DbspNet.Sql.Parser.Ast.JoinType.RightOuter
            or DbspNet.Sql.Parser.Ast.JoinType.FullOuter)
        {
            var unmatchedRight = UnmatchedPreservedRows(
                builder, ctx, right, matched, joinedSchema, plan.Right.Schema, offsetInCombined: leftCount, matchedPlace);
            parts.Add(builder.MapRows(
                unmatchedRight,
                row => NullPadLeft(codec, joinedSchema, row, leftCount, rightCount)));
        }

        var result = parts[0];
        for (var i = 1; i < parts.Count; i++)
        {
            result = builder.Union(result, parts[i]);
        }

        return result;
    }

    /// <summary>
    /// Set-ify by PRESENCE: every row whose accumulated weight is non-zero gets
    /// weight +1; rows at zero drop out.
    ///
    /// <para><c>Distinct</c> alone will not do. It defines presence as weight
    /// <c>&gt; 0</c> (<c>DistinctOp</c> tests <c>TWeight.IsPositive</c>), but the
    /// join operators define match-presence as weight <c>≠ 0</c>
    /// (<c>!oldR.IsEmpty</c>) — and the PBT feeds arbitrary ±1 streams, so
    /// accumulated weights genuinely go negative and the two notions diverge.
    /// <c>Distinct(x) + Distinct(−x)</c> reconciles them: for accumulated weight
    /// <c>w</c>, the first term fires iff <c>w &gt; 0</c>, the second iff
    /// <c>w &lt; 0</c>, and they cannot both fire — so the sum is exactly
    /// <c>w ≠ 0 ⇒ 1</c>. <c>Negate</c> is linear, so negating the delta stream
    /// negates the accumulation.</para>
    /// </summary>
    private static Stream<ZSet<StructuralRow, Z64>> NonZeroSet(
        CircuitBuilder builder,
        CompileContext ctx,
        Stream<ZSet<StructuralRow, Z64>> input,
        Schema schema,
        ReshardPlacement? reshard)
    {
        var positive = EmitDistinct(
            builder, ctx, input, schema,
            snapshotCodec: ctx.SnapshotCodecs?.CreateZSetTraceCodec(schema),
            reshard: reshard);
        var negative = EmitDistinct(
            builder, ctx, builder.Negate(input), schema,
            snapshotCodec: ctx.SnapshotCodecs?.CreateZSetTraceCodec(schema),
            reshard: reshard);
        return builder.Union(positive, negative);
    }

    /// <summary>
    /// Rows of a preserved side that contributed no <paramref name="matched"/>
    /// row: <c>S − antisemi(S, π_S(matched))</c>. Keys on the whole row, NULLs
    /// included (see <see cref="CompileOuterJoinWithResidual"/>).
    /// </summary>
    private static Stream<ZSet<StructuralRow, Z64>> UnmatchedPreservedRows(
        CircuitBuilder builder,
        CompileContext ctx,
        Stream<ZSet<StructuralRow, Z64>> side,
        Stream<ZSet<StructuralRow, Z64>> matched,
        Schema matchedSchema,
        Schema sideSchema,
        int offsetInCombined,
        ReshardPlacement? matchedPlace)
    {
        var codec = ctx.Codec;
        var width = sideSchema.Count;

        // Set-ify the matched PAIRS before projecting. Projecting first would
        // sum weights across a preserved row's matches, and Z-sets admit
        // negative weights, so those could cancel to zero — a row that matched
        // would look unmatched and emit a spurious NULL-pad. Set-ifying first
        // makes every surviving pair weight +1, so the projection below can only
        // sum upward.
        //
        // Parallel: this needs no shuffle. Equal matched pairs share a preserved row,
        // hence an equi-key, and the inner join produced every pair on the worker that
        // key hashes to, so all copies of a pair are already on one worker.
        var matchedPairs = NonZeroSet(builder, ctx, matched, matchedSchema, matchedPlace);

        // π_S(matchedPairs), rebuilt in the SIDE's own schema (not a slice of
        // the join's, whose nullability differs) so the rows compare equal to
        // the side's own.
        var projected = builder.MapRows<StructuralRow, StructuralRow, Z64>(
            matchedPairs,
            row =>
            {
                var vs = new object?[width];
                for (var i = 0; i < width; i++)
                {
                    vs[i] = row[offsetInCombined + i];
                }

                return codec.AdoptRow(sideSchema, vs);
            });

        // Parallel: from here on the key is the WHOLE preserved row, so shuffle by its
        // whole-row hash: `projected` before the Distinct (one Distinct must see every
        // copy of a row) and `side` into the semi-join below, so a preserved row meets
        // its distinct match on one worker. NULLs hash to a fixed sentinel, consistent
        // with the NULL = NULL row identity this anti-join needs. Identity / GroupProject
        // at W<=1. The final Difference subtracts the semi rows from the UNshuffled
        // `side`; it is linear, so a row and its cancelling semi row may sit on
        // different workers.
        int WholeRowPart(StructuralRow row) => StablePartitionHash.OfWholeRow(row, sideSchema);
        projected = builder.Exchange(ExchangeFormats.Attach(builder, projected, sideSchema), WholeRowPart);

        // Collapse the per-match multiplicity: a preserved row that matched k
        // rows must be subtracted exactly once, not k times. Weights here are
        // all +1, so plain Distinct is enough.
        var sidePlace = ctx.Workers > 1 ? ReshardPlacement.WholeRow(sideSchema) : null;
        var distinct = EmitDistinct(
            builder, ctx, projected, sideSchema,
            snapshotCodec: ctx.SnapshotCodecs?.CreateZSetTraceCodec(sideSchema),
            reshard: sidePlace);

        // Both sides are keyed by the whole row with an empty value: the row is the key, so each
        // trace holds it once (docs/design-flat-trace-state.md §3.26).
        var sideIndexed = builder.GroupProject<StructuralRow, StructuralRow, StructuralRow, Z64>(
            builder.Exchange(ExchangeFormats.Attach(builder, side, sideSchema), WholeRowPart), static row => row, static _ => s_noValue);
        var distinctIndexed = builder.GroupProject<StructuralRow, StructuralRow, StructuralRow, Z64>(
            distinct, static row => row, static _ => s_noValue);

        // Semi-join on row identity: emits each matched preserved row carrying
        // its ORIGINAL weight (distinct side contributes weight 1), so the
        // subtraction below cancels it exactly.
        var semi = EmitInnerJoin(
            builder, ctx,
            sideIndexed,
            distinctIndexed,
            static (sideRow, _, _) => sideRow,
            ctx.SnapshotCodecs?.CreateIndexedZSetTraceCodec(sideSchema, Schema.Empty),
            ctx.SnapshotCodecs?.CreateIndexedZSetTraceCodec(sideSchema, Schema.Empty),
            leftReshard: sidePlace,
            rightReshard: sidePlace,
            blocked: BlockedJoin(ctx, (sideSchema, Schema.Empty), (sideSchema, Schema.Empty), sideSchema, output: BlockedJoinOutput.Key));

        return builder.Difference(side, semi);
    }

    private static Stream<ZSet<StructuralRow, Z64>> CompileRightOuterJoin(
        CircuitBuilder builder,
        JoinPlan plan,
        CompileContext ctx)
    {
        // Implemented as LEFT JOIN with physical sides swapped: the right
        // stream becomes the "preserved" side fed to IncrementalLeftJoin.
        // Output rows are re-assembled in the user's written column order
        // (left columns first, then right) — for unmatched right rows the
        // left columns are NULL-padded.
        if (!ResidualInOperator(plan, ctx))
        {
            return CompileOuterJoinWithResidual(builder, plan, ctx);
        }

        var pairResidual = PairResidual(plan);

        var left = CompilePlan(builder, plan.Left, ctx);
        var right = CompilePlan(builder, plan.Right, ctx);

        var (leftIndices, rightIndices) = ExtractEquiKeyIndices(plan);
        var leftCount = plan.Left.Schema.Count;
        var rightCount = plan.Right.Schema.Count;
        var leftKeySchema = plan.Left.Schema.SubsetByIndex(leftIndices);
        var rightKeySchema = plan.Right.Schema.SubsetByIndex(rightIndices);

        // Parallel: the mirror of LEFT JOIN. Shuffle the whole preserved (right)
        // side by its key hash before the NULL-key split, and the probed (left) side
        // by the same key inside ExchangeIndex. Identity / GroupProject at W<=1.
        right = builder.Exchange(ExchangeFormats.Attach(builder, right, plan.Right.Schema), row => StablePartitionHash.OfRow(row, rightIndices, rightKeySchema));

        // NULL-keyed right rows bypass the join and emit as unmatched.
        // NULL-keyed left rows can never match and are dropped.
        var nullKeyRight = builder.Filter(right, row => !HasNoNullKey(row, rightIndices));
        var validKeyLeft = builder.Filter(left, row => HasNoNullKey(row, leftIndices));
        var validKeyRight = builder.Filter(right, row => HasNoNullKey(row, rightIndices));

        var joinedSchema = plan.Schema;
        var codec = ctx.Codec;
        var leftIndexed = builder.ExchangeIndex(
            ExchangeFormats.Attach(builder, validKeyLeft, plan.Left.Schema),
            row => StablePartitionHash.OfRow(row, leftIndices, leftKeySchema),
            KeyOf(codec, leftKeySchema, leftIndices));
        var rightIndexed = builder.GroupProject(
            validKeyRight,
            KeyOf(codec, rightKeySchema, rightIndices),
            row => row);

        // IncrementalLeftJoin treats its first arg as the preserved side.
        // Here: preserved = right; probed = left. In the combiners the
        // preserved-side row is the `b`/right row, probed is `a`/left.
        // Codecs follow the same swap: the operator's "left trace" carries
        // right rows, "right trace" carries left rows.
        var preservedCodec = ctx.SnapshotCodecs?.CreateIndexedZSetTraceCodec(rightKeySchema, plan.Right.Schema);
        var probedCodec = ctx.SnapshotCodecs?.CreateIndexedZSetTraceCodec(leftKeySchema, plan.Left.Schema);
        // Both-sides-monotone GC license, as for LEFT JOIN. ResolveJoinKeyFrontier
        // keys off the EquiKeys position, which the join-key row carries on both
        // physical sides — so the same extractor is correct despite the swap.
        var (gcFrontier, gcMonotoneKey) = ResolveJoinKeyFrontier(plan, ctx);
        var joined = EmitLeftJoin(
            builder, ctx,
            rightIndexed,
            leftIndexed,
            joinCombine: (_, rrow, lrow) => MergeRows(codec, joinedSchema, lrow, rrow, leftCount, rightCount),
            nullPadCombine: (_, rrow) => NullPadLeft(codec, joinedSchema, rrow, leftCount, rightCount),
            preservedCodec, probedCodec, gcFrontier, gcMonotoneKey,
            leftReshard: ctx.Workers > 1 ? ReshardPlacement.WholeRow(rightKeySchema) : null,
            rightReshard: ctx.Workers > 1 ? ReshardPlacement.WholeRow(leftKeySchema) : null,
            leftShape: (rightKeySchema, plan.Right.Schema), rightShape: (leftKeySchema, plan.Left.Schema),
            residual: pairResidual is null ? null : (_, r, l) => pairResidual(l, r)); // the operator's left is the user's right

        AttachDeltaFormat(joined, joinedSchema);
        var nullKeyPadded = builder.MapRows(
            nullKeyRight,
            row => NullPadLeft(codec, joinedSchema, row, leftCount, rightCount));

        var result = builder.Union(joined, nullKeyPadded);

        // Every output row carries its right row's key columns (offset past the
        // left columns) and sits on the worker that key hashed to.
        if (ctx.Workers > 1)
        {
            var outKey = new int[rightIndices.Length];
            for (var i = 0; i < rightIndices.Length; i++)
            {
                outKey[i] = leftCount + rightIndices[i];
            }

            ctx.SetPartition(result, new PartitionInfo(ShardDisjoint: false, PartitionKey: outKey, KeySchema: rightKeySchema));
        }

        return result;
    }

    private static Stream<ZSet<StructuralRow, Z64>> CompileFullOuterJoin(
        CircuitBuilder builder,
        JoinPlan plan,
        CompileContext ctx)
    {
        // A residual makes match-presence per (key, preserved row) on each side; the operator
        // handles it (§3.30) except where ResidualInOperator says the anti-join rewrite must.
        if (!ResidualInOperator(plan, ctx))
        {
            return CompileOuterJoinWithResidual(builder, plan, ctx);
        }

        var pairResidual = PairResidual(plan);

        var left = CompilePlan(builder, plan.Left, ctx);
        var right = CompilePlan(builder, plan.Right, ctx);

        var (leftIndices, rightIndices) = ExtractEquiKeyIndices(plan);
        var leftCount = plan.Left.Schema.Count;
        var rightCount = plan.Right.Schema.Count;

        // NULL-keyed rows can never match. A NULL-keyed left row emits straight
        // to the NULL-padded-right branch; a NULL-keyed right row to the
        // NULL-padded-left branch. Both bypass the keyed operator.
        var nullKeyLeft = builder.Filter(left, row => !HasNoNullKey(row, leftIndices));
        var validKeyLeft = builder.Filter(left, row => HasNoNullKey(row, leftIndices));
        var nullKeyRight = builder.Filter(right, row => !HasNoNullKey(row, rightIndices));
        var validKeyRight = builder.Filter(right, row => HasNoNullKey(row, rightIndices));

        var leftKeySchema = plan.Left.Schema.SubsetByIndex(leftIndices);
        var rightKeySchema = plan.Right.Schema.SubsetByIndex(rightIndices);
        var joinedSchema = plan.Schema;
        var codec = ctx.Codec;
        // Parallel: shuffle both valid-key sides by the equi-key. The NULL-keyed
        // bypass rows stay wherever they are; they only ever reach the output union,
        // which is linear. The output is left unpartitioned: an unmatched right row
        // has NULL left-key columns yet sits by its right key (and vice versa), so no
        // column set co-locates every row. GroupProject at W<=1.
        var leftIndexed = builder.ExchangeIndex(
            ExchangeFormats.Attach(builder, validKeyLeft, plan.Left.Schema),
            row => StablePartitionHash.OfRow(row, leftIndices, leftKeySchema),
            KeyOf(codec, leftKeySchema, leftIndices));
        var rightIndexed = builder.ExchangeIndex(
            ExchangeFormats.Attach(builder, validKeyRight, plan.Right.Schema),
            row => StablePartitionHash.OfRow(row, rightIndices, rightKeySchema),
            KeyOf(codec, rightKeySchema, rightIndices));

        var leftCodec = ctx.SnapshotCodecs?.CreateIndexedZSetTraceCodec(leftKeySchema, plan.Left.Schema);
        var rightCodec = ctx.SnapshotCodecs?.CreateIndexedZSetTraceCodec(rightKeySchema, plan.Right.Schema);
        // Both-sides-monotone GC license, as for LEFT / RIGHT.
        var (gcFrontier, gcMonotoneKey) = ResolveJoinKeyFrontier(plan, ctx);
        var joined = EmitFullJoin(
            builder, ctx,
            leftIndexed,
            rightIndexed,
            joinCombine: (_, lrow, rrow) => MergeRows(codec, joinedSchema, lrow, rrow, leftCount, rightCount),
            nullPadRightCombine: (_, lrow) => NullPadRight(codec, joinedSchema, lrow, leftCount, rightCount),
            nullPadLeftCombine: (_, rrow) => NullPadLeft(codec, joinedSchema, rrow, leftCount, rightCount),
            leftCodec, rightCodec, gcFrontier, gcMonotoneKey,
            leftReshard: ctx.Workers > 1 ? ReshardPlacement.WholeRow(leftKeySchema) : null,
            rightReshard: ctx.Workers > 1 ? ReshardPlacement.WholeRow(rightKeySchema) : null,
            leftShape: (leftKeySchema, plan.Left.Schema), rightShape: (rightKeySchema, plan.Right.Schema),
            residual: pairResidual is null ? null : (_, l, r) => pairResidual(l, r));

        AttachDeltaFormat(joined, joinedSchema);
        var nullKeyLeftPadded = builder.MapRows(
            nullKeyLeft,
            row => NullPadRight(codec, joinedSchema, row, leftCount, rightCount));
        var nullKeyRightPadded = builder.MapRows(
            nullKeyRight,
            row => NullPadLeft(codec, joinedSchema, row, leftCount, rightCount));

        return builder.Union(builder.Union(joined, nullKeyLeftPadded), nullKeyRightPadded);
    }

    private static StructuralRow NullPadLeft(IRowCodec<StructuralRow> codec, Schema schema, StructuralRow right, int leftCount, int rightCount)
    {
        var vs = new object?[leftCount + rightCount];
        // Left-side columns default to null; fill in the right side.
        for (var i = 0; i < rightCount; i++)
        {
            vs[leftCount + i] = right[i];
        }

        return codec.AdoptRow(schema, vs);
    }    // ---- Recursive CTE ----
    //
    // The recursive CTE compiles onto the Core nested-circuit (fixpoint)
    // primitive: the base and step subplans are wired as real Z-set operators
    // inside a NestedScopeBuilder, the self-reference resolves to the loop's
    // feedback stream, and each referenced base table is imported once. The
    // SemiNaiveFixpointOperator preserves the fixpoint across ticks and updates
    // it incrementally — semi-naive extension on inserts, delete-and-re-derive
    // on deletes — through the reusable Core construct rather than a bespoke
    // evaluation loop.
    //
    // Restrictions (v1):
    //   - body may reference only tables and views (ScanPlan) and the self-ref.
    //     Other CTE references are rejected here.
    //   - body may not contain aggregates, subqueries, outer joins, or
    //     nested recursive CTEs. CompileRecursiveBody rejects anything else.

    private static Stream<ZSet<StructuralRow, Z64>> CompileRecursiveCte(
        CircuitBuilder builder,
        RecursiveCtePlan plan,
        CompileContext ctx) =>
        CompileRecursiveCteFixpoint(
            builder, plan, LoopInputs(builder, plan, ctx), ctx.TableSchemas, ctx.Codec, ctx.SnapshotCodecs,
            RecursiveSpineConfig(ctx.Options));

    /// <summary>
    /// The streams a recursive CTE's loop imports, by name: the tables and views of
    /// <paramref name="ctx"/>, and every inlined view the body reads. An inlined view (a
    /// non-output program view read once) has no stream of its own; it compiles here, in
    /// front of the loop, and the loop imports it as it imports a table.
    /// </summary>
    private static IReadOnlyDictionary<string, Stream<ZSet<StructuralRow, Z64>>> LoopInputs(
        CircuitBuilder builder,
        RecursiveCtePlan plan,
        CompileContext ctx)
    {
        Dictionary<string, Stream<ZSet<StructuralRow, Z64>>>? inputs = null;
        Collect(plan.BasePlan);
        Collect(plan.RecursivePlan);
        return inputs ?? ctx.Scans;

        void Collect(LogicalPlan p)
        {
            if (p is ScanPlan s && !ctx.Scans.ContainsKey(s.TableName) && Unwrap(s, ctx) is { } view)
            {
                inputs ??= new Dictionary<string, Stream<ZSet<StructuralRow, Z64>>>(ctx.Scans, StringComparer.Ordinal);
                if (!inputs.ContainsKey(s.TableName))
                {
                    inputs[s.TableName] = CompilePlan(builder, view, ctx);
                }

                return;
            }

            ForEachChild(p, Collect);
        }
    }

    /// <summary>
    /// Spine import-trace config for a recursive CTE when the query is compiled
    /// in <see cref="TraceFamily.Spine"/> mode — the import integrals get the
    /// same LSM trace family as every other stateful site (structural rows are
    /// ordered by <see cref="StructuralRowComparer"/>); null for flat mode.
    /// </summary>
    internal static SpineImportConfig<StructuralRow>? RecursiveSpineConfig(CompileOptions options) =>
        options.TraceFamily == TraceFamily.Spine
            ? new SpineImportConfig<StructuralRow>(StructuralRowComparer.Instance, options.Compaction)
            : null;

    /// <summary>
    /// Build the recursive CTE on the Core nested-circuit (fixpoint) primitive.
    /// Shared by the structural compile and the typed fast path (which compiles
    /// the recursive body structurally and lifts the output to typed at the
    /// boundary), so the iteration loop is identical on both.
    /// </summary>
    internal static Stream<ZSet<StructuralRow, Z64>> CompileRecursiveCteFixpoint(
        CircuitBuilder builder,
        RecursiveCtePlan plan,
        IReadOnlyDictionary<string, Stream<ZSet<StructuralRow, Z64>>> scans,
        IReadOnlyDictionary<string, Schema> tableSchemas,
        IRowCodec<StructuralRow> codec,
        ISqlSnapshotCodecs? snapshotCodecs,
        SpineImportConfig<StructuralRow>? spineConfig = null)
    {
        var bodyCtx = new RecursiveBodyCtx(scans, tableSchemas, codec, snapshotCodecs);

        // Result codec persists the previous-tick fixpoint; per-import codecs
        // are built lazily as base tables are imported in CompileRecursiveBody.
        var resultCodec = snapshotCodecs?.CreateZSetTraceCodec(plan.Schema);

        // R = distinct(base ∪ step(R)). The driver preserves R across ticks and
        // updates it incrementally (semi-naive inserts, DRED deletes); both
        // subplans share one import per base table, and the operator applies the
        // set-collapse, so base and step are returned raw.
        return builder.SemiNaiveFixpoint<StructuralRow>(
            (scope, recRef) =>
            {
                var imports = new Dictionary<string, Stream<ZSet<StructuralRow, Z64>>>(StringComparer.Ordinal);
                var baseStream = CompileRecursiveBody(scope, recRef, plan.BasePlan, plan.SelfRef, bodyCtx, imports);
                var stepStream = CompileRecursiveBody(scope, recRef, plan.RecursivePlan, plan.SelfRef, bodyCtx, imports);
                return (baseStream, stepStream);
            },
            resultCodec,
            spineConfig);
    }

    /// <summary>Inputs the recursive-body compiler threads through its recursion.</summary>
    private sealed record RecursiveBodyCtx(
        IReadOnlyDictionary<string, Stream<ZSet<StructuralRow, Z64>>> Scans,
        IReadOnlyDictionary<string, Schema> TableSchemas,
        IRowCodec<StructuralRow> Codec,
        ISqlSnapshotCodecs? SnapshotCodecs);

    /// <summary>
    /// Wire one recursive-body subplan (base or step) into the nested scope,
    /// reproducing the structural-compile row semantics: <see cref="ScanPlan"/>
    /// imports a table or view (once, via <paramref name="imports"/>), the self-ref
    /// <see cref="CteScanPlan"/> resolves to <paramref name="recRef"/>, and
    /// Filter / Project / Inner-Join / UnionAll map to the scope's operators.
    /// </summary>
    private static Stream<ZSet<StructuralRow, Z64>> CompileRecursiveBody(
        NestedScopeBuilder<StructuralRow> scope,
        Stream<ZSet<StructuralRow, Z64>> recRef,
        LogicalPlan plan,
        CteRef selfRef,
        RecursiveBodyCtx ctx,
        Dictionary<string, Stream<ZSet<StructuralRow, Z64>>> imports)
    {
        var codec = ctx.Codec;
        switch (plan)
        {
            case ScanPlan s:
            {
                if (imports.TryGetValue(s.TableName, out var cached))
                {
                    return cached;
                }

                var snapshotCodec = ctx.SnapshotCodecs?.CreateZSetTraceCodec(ctx.TableSchemas[s.TableName]);
                var inner = scope.Import(ctx.Scans[s.TableName], s.TableName, snapshotCodec);
                imports[s.TableName] = inner;
                return inner;
            }

            case CteScanPlan c when ReferenceEquals(c.Cte, selfRef):
                return recRef;

            case CteScanPlan c:
                throw new InvalidOperationException(
                    $"recursive CTE body cannot reference other CTE '{c.Cte.Name}' in v1");

            case FilterPlan f:
            {
                var input = CompileRecursiveBody(scope, recRef, f.Input, selfRef, ctx, imports);
                var predicate = ExpressionCompiler.CompilePredicate(f.Predicate);
                return scope.Filter(input, row => predicate(row));
            }

            case ProjectPlan p:
            {
                var input = CompileRecursiveBody(scope, recRef, p.Input, selfRef, ctx, imports);
                var delegates = new Func<IReadOnlyList<object?>, object?>[p.Projections.Count];
                for (var i = 0; i < p.Projections.Count; i++)
                {
                    delegates[i] = ExpressionCompiler.CompileScalar(p.Projections[i].Expression);
                }

                var outSchema = p.Schema;
                return scope.Map(input, row =>
                {
                    var vs = new object?[delegates.Length];
                    for (var i = 0; i < delegates.Length; i++)
                    {
                        vs[i] = delegates[i](row);
                    }

                    return codec.AdoptRow(outSchema, vs);
                });
            }

            case JoinPlan { JoinType: DbspNet.Sql.Parser.Ast.JoinType.Inner } j:
            {
                var left = CompileRecursiveBody(scope, recRef, j.Left, selfRef, ctx, imports);
                var right = CompileRecursiveBody(scope, recRef, j.Right, selfRef, ctx, imports);
                var (leftIndices, rightIndices) = ExtractEquiKeyIndices(j);

                // INNER: NULL-keyed rows never match (mirrors CompileInnerJoin).
                var leftFiltered = j.AllowNullKeys ? left : scope.Filter(left, row => HasNoNullKey(row, leftIndices));
                var rightFiltered = j.AllowNullKeys ? right : scope.Filter(right, row => HasNoNullKey(row, rightIndices));

                var leftKeySchema = j.Left.Schema.SubsetByIndex(leftIndices);
                var rightKeySchema = j.Right.Schema.SubsetByIndex(rightIndices);
                var joinedSchema = j.Schema;
                var leftCount = j.Left.Schema.Count;
                var rightCount = j.Right.Schema.Count;

                var joined = scope.Join(
                    leftFiltered,
                    rightFiltered,
                    leftKey: KeyOf(codec, leftKeySchema, leftIndices),
                    rightKey: KeyOf(codec, rightKeySchema, rightIndices),
                    combine: (lrow, rrow) => MergeRows(codec, joinedSchema, lrow, rrow, leftCount, rightCount));

                if (j.Residual is { } residual)
                {
                    var residualPredicate = ExpressionCompiler.CompilePredicate(residual);
                    joined = scope.Filter(joined, row => residualPredicate(row));
                }

                return joined;
            }

            case UnionAllPlan u:
            {
                var result = CompileRecursiveBody(scope, recRef, u.Branches[0], selfRef, ctx, imports);
                for (var i = 1; i < u.Branches.Count; i++)
                {
                    result = scope.Union(result, CompileRecursiveBody(scope, recRef, u.Branches[i], selfRef, ctx, imports));
                }

                return result;
            }

            default:
                throw new InvalidOperationException(
                    $"{plan.GetType().Name} is not supported inside a recursive CTE body");
        }
    }

    // ---- Scalar subquery cross-product ----
    //
    // Each scalar subquery contributes one hidden column, appended to the
    // outer plan via an IncrementalLeftJoin on a constant unit key. An
    // empty subquery yields NULL for every outer row; a 1-row subquery
    // broadcasts its single value. More than one row in the subquery at
    // any tick is undefined (v1 does not validate).
    //
    // Runtime shape:  outer ⟕_unit (MapRows(subq, row => (row[0])))
    // The left-join's nullPadCombine handles empty-subquery → NULL; when
    // the subquery's value changes tick-over-tick, the left-join correctly
    // retracts outer×oldScalar and emits outer×newScalar.
    /// <summary>
    /// Singleton zero-column row used as the unit join key in scalar subquery
    /// fan-out. Two empty <see cref="StructuralRow"/>s are equal by value, so
    /// any allocation works — the singleton just avoids per-row allocation.
    /// </summary>
    private static readonly StructuralRow s_unitKey = new(Array.Empty<object?>());

    // The key of outer rows kept in a scalar comparison's order (ScalarOrder).
    private static readonly Schema s_bucketKey = new([new SchemaColumn("bucket", new SqlIntegerType(Nullable: false))]);

    /// <summary>
    /// Compile <c>WHERE probe IN (subquery)</c>: dedup the subquery's
    /// projection on the join key, equi-join with the outer rows on the
    /// composite key, project the outer columns. The composite key carries
    /// every <see cref="SemiJoinPlan.EquiKeys"/> entry — one for the IN-probe
    /// plus one per correlated reference (for the correlated-IN decorrelation).
    /// Output preserves outer schema and weights; the inner join's NULL-key
    /// filter gives SQL three-valued semantics at the WHERE boundary.
    /// </summary>
    private static Stream<ZSet<StructuralRow, Z64>> CompileSemiJoin(
        CircuitBuilder builder,
        SemiJoinPlan plan,
        CompileContext ctx)
    {
        if (plan.EquiKeys.Count == 0)
        {
            throw new InvalidOperationException("internal: SemiJoinPlan with no equi-keys");
        }

        var outer = CompilePlan(builder, plan.Input, ctx);
        var subqueryStream = CompilePlan(builder, plan.Subquery, ctx);
        var codec = ctx.Codec;

        // Compile every outer-side key expression once.
        var probeFns = new Func<IReadOnlyList<object?>, object?>[plan.EquiKeys.Count];
        for (var i = 0; i < plan.EquiKeys.Count; i++)
        {
            probeFns[i] = ExpressionCompiler.CompileScalar(plan.EquiKeys[i].OuterKey);
        }

        var innerIndices = new int[plan.EquiKeys.Count];
        var keySchemaCols = new SchemaColumn[plan.EquiKeys.Count];
        for (var i = 0; i < plan.EquiKeys.Count; i++)
        {
            innerIndices[i] = plan.EquiKeys[i].InnerColumnIndex;
            keySchemaCols[i] = new SchemaColumn("__semi_key_" + i, plan.EquiKeys[i].Type, null);
        }

        var keySchema = new Schema(keySchemaCols);

        // Drop the subquery columns we don't need on the join — keep only the
        // inner-key columns. This dedup-narrows the right side before Distinct.
        var subqueryProjected = builder.MapRows<StructuralRow, StructuralRow, Z64>(
            subqueryStream,
            row =>
            {
                var vs = new object?[innerIndices.Length];
                for (var i = 0; i < innerIndices.Length; i++)
                {
                    vs[i] = row[innerIndices[i]];
                }

                return codec.AdoptRow(keySchema, vs);
            });

        // Parallel: both sides shard on the key tuple's whole-row hash. The narrowed
        // subquery rows ARE key tuples, so shuffle them before the Distinct (which must
        // see every copy of a tuple); the outer rows shuffle by their probe tuple below.
        // Identity / GroupProject at W<=1.
        int KeyPart(StructuralRow keyRow) => StablePartitionHash.OfWholeRow(keyRow, keySchema);
        subqueryProjected = builder.Exchange(ExchangeFormats.Attach(builder, subqueryProjected, keySchema), KeyPart);

        var keyPlace = ctx.Workers > 1 ? ReshardPlacement.WholeRow(keySchema) : null;
        var subqueryDistinct = EmitDistinct(
            builder, ctx, subqueryProjected, keySchema,
            snapshotCodec: ctx.SnapshotCodecs?.CreateZSetTraceCodec(keySchema),
            reshard: keyPlace);

        // An anti-join's outer rows move to their key's worker first: the Difference below takes the matched ones
        // back there. A row on one worker and what takes it back on another sum to nothing, but an operator that
        // looks at a worker's rows by themselves would see both: a filter on NOW() drops what is below zero, an
        // expression fails for a row that is not there (docs/design-program-temporal.md §2 Q3).
        // Rows with a NULL key (a null-safe one aside, which matches) are taken back by nothing. They stay where
        // they are, so that many of them are not one worker's. Where the key's type has no NULL, every row moves, also one that has a NULL all the same.
        var nullSafe = NullSafeKeys(plan.EquiKeys);
        var moves = plan.IsAnti && ctx.Workers > 1;
        var nullsStay = moves && plan.EquiKeys.Any(k => k is not NullSafeSemiJoinEqui && k.OuterKey.Type.Nullable);
        var probed = nullsStay ? builder.Filter(outer, row => HasNoNullProbe(probeFns, nullSafe, row)) : outer;
        if (moves)
        {
            probed = builder.Exchange(ExchangeFormats.Attach(builder, probed, plan.Input.Schema), row => KeyPart(ProbeKeyOf(row)));
        }

        // Filter NULL probes (NULL = anything is NULL, never TRUE in WHERE)
        // and NULL inner-key tuples (same reason).
        var outerNonNull = nullsStay ? probed : builder.Filter(probed, row => HasNoNullProbe(probeFns, nullSafe, row));
        var subqNonNull = builder.Filter(subqueryDistinct, row => HasNoNullKeyRow(row, nullSafe));

        StructuralRow ProbeKeyOf(StructuralRow row)
        {
            var vs = new object?[probeFns.Length];
            for (var i = 0; i < probeFns.Length; i++)
            {
                vs[i] = probeFns[i](row);
            }

            return codec.AdoptRow(keySchema, vs);
        }

        var outerIndexed = moves
            ? builder.GroupProject<StructuralRow, StructuralRow, StructuralRow, Z64>(outerNonNull, ProbeKeyOf, static row => row)
            : builder.ExchangeIndex<StructuralRow, StructuralRow, Z64>(
                ExchangeFormats.Attach(builder, outerNonNull, plan.Input.Schema), row => KeyPart(ProbeKeyOf(row)), ProbeKeyOf);
        // The subquery's distinct key tuples are the keys; the value would repeat them, so it is
        // empty (docs/design-flat-trace-state.md §3.26).
        var subqIndexed = builder.GroupProject<StructuralRow, StructuralRow, StructuralRow, Z64>(
            subqNonNull,
            static row => row,
            static _ => s_noValue);

        var leftJoinCodec = ctx.SnapshotCodecs?.CreateIndexedZSetTraceCodec(keySchema, plan.Input.Schema);
        var rightJoinCodec = ctx.SnapshotCodecs?.CreateIndexedZSetTraceCodec(keySchema, Schema.Empty);

        // Combine emits ONLY the outer row — semi-join semantics.
        var matched = EmitInnerJoin(
            builder, ctx,
            outerIndexed,
            subqIndexed,
            (_, outerRow, _) => outerRow,
            leftJoinCodec, rightJoinCodec,
            leftReshard: keyPlace,
            rightReshard: keyPlace,
            blocked: BlockedJoin(ctx, (keySchema, plan.Input.Schema), (keySchema, Schema.Empty), plan.Input.Schema, output: BlockedJoinOutput.Left));

        if (plan.IsAnti)
        {
            // Anti-semi-join via Z-set subtraction: keep outer rows that did NOT match. A NULL key
            // matches nothing, so an outer row with a NULL probe or correlation key is kept: a
            // correlated NOT EXISTS over no rows is TRUE, and NOT IN's filter above (the resolver's
            // LayerStatusAndFilter) decides a NULL probe by whether the subquery is empty.
            matched = builder.Difference(probed, matched);
            if (nullsStay)
            {
                // Partitioned by no key: the rows with a NULL one are anywhere.
                return builder.Union(matched, builder.Filter(outer, row => !HasNoNullProbe(probeFns, nullSafe, row)));
            }
        }

        // A semi-join, and an anti-join whose key has no NULL, emits each outer row on the worker its probe tuple hashed to.
        // When every probe is a bare outer column, that is an honest partition on
        // those columns (the output schema is the outer schema).
        if (ctx.Workers > 1 && BareProbeIndices(plan.EquiKeys) is { } probeIndices)
        {
            ctx.SetPartition(matched, new PartitionInfo(ShardDisjoint: false, PartitionKey: probeIndices, KeySchema: keySchema));
        }

        return matched;
    }

    /// <summary>The outer column index of every semi-join probe, or null if any probe
    /// is not a bare column reference.</summary>
    private static int[]? BareProbeIndices(IReadOnlyList<SemiJoinEqui> equiKeys)
    {
        var indices = new int[equiKeys.Count];
        for (var i = 0; i < equiKeys.Count; i++)
        {
            if (equiKeys[i].OuterKey is not ResolvedColumn rc)
            {
                return null;
            }

            indices[i] = rc.Index;
        }

        return indices;
    }

    /// <summary>Which of <paramref name="keys"/> match NULL to NULL (<see cref="NullSafeSemiJoinEqui"/>); a
    /// NULL in any other key matches nothing, so a row with one is not joined.</summary>
    internal static bool[] NullSafeKeys(IReadOnlyList<SemiJoinEqui> keys)
    {
        var nullSafe = new bool[keys.Count];
        for (var i = 0; i < nullSafe.Length; i++)
        {
            nullSafe[i] = keys[i] is NullSafeSemiJoinEqui;
        }

        return nullSafe;
    }

    private static bool HasNoNullProbe(
        Func<IReadOnlyList<object?>, object?>[] probeFns, bool[] nullSafe, StructuralRow row)
    {
        for (var i = 0; i < probeFns.Length; i++)
        {
            if (!nullSafe[i] && probeFns[i](row) is null)
            {
                return false;
            }
        }

        return true;
    }

    private static bool HasNoNullKeyRow(StructuralRow row, bool[] nullSafe)
    {
        for (var i = 0; i < row.Count; i++)
        {
            if (!nullSafe[i] && row[i] is null)
            {
                return false;
            }
        }

        return true;
    }

    /// <summary>Whether the row's key columns <paramref name="indices"/> hold no NULL, a null-safe one aside.</summary>
    private static bool HasNoNullKey(StructuralRow row, int[] indices, bool[] nullSafe)
    {
        for (var i = 0; i < indices.Length; i++)
        {
            if (!nullSafe[i] && row[indices[i]] is null)
            {
                return false;
            }
        }

        return true;
    }

    private static Stream<ZSet<StructuralRow, Z64>> CompileScalarSubqueryJoin(
        CircuitBuilder builder,
        ScalarSubqueryJoinPlan plan,
        CompileContext ctx,
        ScalarFold? fold = null)
    {
        var current = CompilePlan(builder, plan.Input, ctx);
        var currentSchema = plan.Input.Schema;
        for (var i = 0; i < plan.Subqueries.Count; i++)
        {
            var subPlan = plan.Subqueries[i];
            var subStream = CompilePlan(builder, subPlan, ctx);
            // Project subquery rows to their single column wrapped in a 1-col StructuralRow.
            // (The subquery plan's output schema already has Count=1, so row[0] is the scalar.)
            current = AttachScalarColumn(
                builder, ctx, current, subStream, currentSchema, subPlan.Schema,
                i == plan.Subqueries.Count - 1 ? fold : null);
            // Output of AttachScalarColumn appends the subquery's single column.
            currentSchema = currentSchema.Concat(subPlan.Schema);
        }

        return current;
    }

    private static Stream<ZSet<StructuralRow, Z64>> AttachScalarColumn(
        CircuitBuilder builder,
        CompileContext ctx,
        Stream<ZSet<StructuralRow, Z64>> outer,
        Stream<ZSet<StructuralRow, Z64>> subq,
        Schema outerSchema,
        Schema subqSchema,
        ScalarFold? fold)
    {
        var codec = ctx.Codec;
        var snapshotCodecs = ctx.SnapshotCodecs;
        // Unit-key rekey of both sides: all outer rows under the same
        // 0-column key, and the subquery's (expected) single row under the
        // same key. LEFT JOIN ensures outer rows survive when the subquery
        // is empty (NULL-padded). Using a 0-column StructuralRow keeps the
        // operator's TKey aligned with StructuralRow throughout the SQL
        // layer, so the snapshot codec factory works uniformly.
        //
        // Parallel: the subquery's row, on whichever worker it was computed, goes to every worker,
        // and the outer rows stay on their incoming partition. Each worker then holds the whole
        // subquery, so its rows' matches and NULL pads are the serial ones.
        var parallel = ctx.Workers > 1;
        var outerPartition = parallel ? ctx.GetPartition(outer) : default;
        var outerArrival = parallel ? ctx.Arrival(outer) : null;
        if (parallel)
        {
            subq = builder.BroadcastExchange(ExchangeFormats.Attach(builder, subq, subqSchema));
        }

        var outerIndexed = builder.GroupProject<StructuralRow, StructuralRow, StructuralRow, Z64>(
            outer, _ => s_unitKey, r => r);
        var subqIndexed = builder.GroupProject<StructuralRow, StructuralRow, StructuralRow, Z64>(
            subq, _ => s_unitKey, r => r);

        var leftCodec = snapshotCodecs?.CreateIndexedZSetTraceCodec(Schema.Empty, outerSchema);
        var rightCodec = snapshotCodecs?.CreateIndexedZSetTraceCodec(Schema.Empty, subqSchema);

        if (fold is not null)
        {
            var leftKey = Schema.Empty;
            if (fold.Order is not null)
            {
                var ordered = snapshotCodecs?.CreateOrderedIndexedZSetTraceCodec(s_bucketKey, outerSchema, ScalarOrder.Hash);
                if (snapshotCodecs is not null && ordered is null)
                {
                    fold = fold with { Order = null };
                }
                else
                {
                    (leftCodec, leftKey) = (ordered, s_bucketKey);
                }
            }

            // The projection may drop or move the outer partition's columns, so the output claims none.
            return EmitFilteredScalarJoin(
                builder, ctx, outerIndexed, subqIndexed, unkeyed: null, fold, static row => row[0], scalarMayRaise: false, static () => null,
                leftCodec, rightCodec,
                parallel ? BroadcastLeftPlacement(outerPartition, outerArrival) : null, parallel ? ReshardPlacement.OnEveryWorker : null,
                (Schema.Empty, outerSchema), (Schema.Empty, subqSchema), leftKey);
        }

        // ScalarSubqueryJoin appends one column per subquery; the per-iteration
        // schema isn't readily available here, so we let the codec fall back to
        // its untyped path (passing null). Not on the Joined GROUP BY hot path.
        var joined = EmitLeftJoin(
            builder, ctx,
            outerIndexed,
            subqIndexed,
            joinCombine: (_, outerRow, scalarRow) => AppendColumn(codec, null, outerRow, scalarRow[0]),
            nullPadCombine: (_, outerRow) => AppendColumn(codec, null, outerRow, null),
            leftCodec, rightCodec,
            leftReshard: parallel ? BroadcastLeftPlacement(outerPartition, outerArrival) : null,
            rightReshard: parallel ? ReshardPlacement.OnEveryWorker : null,
            leftShape: (Schema.Empty, outerSchema), rightShape: (Schema.Empty, subqSchema));

        // The scalar is appended, so the outer columns keep their indices and the outer partition holds.
        if (parallel)
        {
            ctx.SetPartition(joined, outerPartition with { ShardDisjoint = false });
            ctx.SetArrival(joined, outerArrival);
        }

        return joined;
    }

    /// <summary>
    /// Compile a correlated scalar subquery LEFT JOIN: the inner subquery
    /// schema is <c>[__corr_0, ..., __corr_N, scalar]</c>; we equi-join
    /// outer with it on the composite correlation key, append the scalar
    /// (or the subquery's value over no rows, <see cref="EmptyScalar"/>, on no match) to the outer row.
    /// </summary>
    private static Stream<ZSet<StructuralRow, Z64>> CompileCorrelatedScalarSubqueryJoin(
        CircuitBuilder builder,
        CorrelatedScalarSubqueryJoinPlan plan,
        CompileContext ctx,
        ScalarFold? fold = null)
    {
        if (plan.CorrelationKeys.Count == 0)
        {
            throw new InvalidOperationException(
                "internal: CorrelatedScalarSubqueryJoinPlan with no correlation keys — " +
                "the resolver should have produced a ScalarSubqueryJoinPlan instead");
        }

        var outer = CompilePlan(builder, plan.Input, ctx);
        var subqueryStream = CompilePlan(builder, plan.Subquery, ctx);
        var codec = ctx.Codec;
        var outerSchema = plan.Input.Schema;
        var joinedSchema = plan.Schema;

        var probeFns = new Func<IReadOnlyList<object?>, object?>[plan.CorrelationKeys.Count];
        for (var i = 0; i < plan.CorrelationKeys.Count; i++)
        {
            probeFns[i] = ExpressionCompiler.CompileScalar(plan.CorrelationKeys[i].OuterKey);
        }

        var innerIndices = new int[plan.CorrelationKeys.Count];
        var keyCols = new SchemaColumn[plan.CorrelationKeys.Count];
        for (var i = 0; i < plan.CorrelationKeys.Count; i++)
        {
            innerIndices[i] = plan.CorrelationKeys[i].InnerColumnIndex;
            keyCols[i] = new SchemaColumn("__corr_key_" + i, plan.CorrelationKeys[i].Type, null);
        }

        var keySchema = new Schema(keyCols);
        var scalarOf = ScalarOf(plan);
        var empty = EmptyScalar(plan);

        StructuralRow OuterKeyOf(StructuralRow row)
        {
            var vs = new object?[probeFns.Length];
            for (var i = 0; i < probeFns.Length; i++)
            {
                vs[i] = probeFns[i](row);
            }

            return codec.AdoptRow(keySchema, vs);
        }

        StructuralRow InnerKeyOf(StructuralRow row)
        {
            var vs = new object?[innerIndices.Length];
            for (var i = 0; i < innerIndices.Length; i++)
            {
                vs[i] = row[innerIndices[i]];
            }

            return codec.AdoptRow(keySchema, vs);
        }

        // Parallel: both sides shard on the key tuple, cast to the keys' common types. The WHOLE outer
        // side is shuffled, before the NULL-key split, so a NULL-key row lands by key too and the output
        // can claim that partition (as CompileLeftOuterJoin does). Identity at W<=1.
        int KeyPart(StructuralRow keyRow) => StablePartitionHash.OfWholeRow(keyRow, keySchema);
        outer = builder.Exchange(ExchangeFormats.Attach(builder, outer, outerSchema), row => KeyPart(OuterKeyOf(row)));

        // Outer rows with a NULL component in the correlation key tuple
        // can never match (NULL = anything is NULL); route them to the
        // padded branch directly rather than through the join.
        var nullSafe = NullSafeKeys(plan.CorrelationKeys);
        var validKeyOuter = builder.Filter(outer, row => HasNoNullProbe(probeFns, nullSafe, row));
        var nullKeyOuter = builder.Filter(outer, row => !HasNoNullProbe(probeFns, nullSafe, row));

        // Drop inner rows whose correlation tuple has any NULL — they
        // wouldn't match a non-NULL outer key either (a null-safe key aside).
        var validInner = builder.Filter(subqueryStream, row => HasNoNullKey(row, innerIndices, nullSafe));

        var outerIndexed = builder.GroupProject<StructuralRow, StructuralRow, StructuralRow, Z64>(
            validKeyOuter, OuterKeyOf, row => row);
        var innerIndexed = builder.ExchangeIndex<StructuralRow, StructuralRow, Z64>(
            ExchangeFormats.Attach(builder, validInner, plan.Subquery.Schema), row => KeyPart(InnerKeyOf(row)), InnerKeyOf);

        var leftCodec = ctx.SnapshotCodecs?.CreateIndexedZSetTraceCodec(keySchema, outerSchema);
        var rightCodec = ctx.SnapshotCodecs?.CreateIndexedZSetTraceCodec(keySchema, plan.Subquery.Schema);

        var keyPlace = ctx.Workers > 1 ? ReshardPlacement.WholeRow(keySchema) : null;

        // A scalar the join computes: this operator asks for it only where the key has outer rows, and holds its error
        // until the step's weights are known. With no filter to run it appends the scalar.
        if (plan.Value is not null)
        {
            fold ??= new ScalarFold(null, row => codec.AdoptRow(joinedSchema, [.. row]), joinedSchema, ReadsScalar: true);
        }

        if (fold is not null)
        {
            if (fold.Order is { } order && ctx.SnapshotCodecs is { } codecs)
            {
                if (codecs.CreateValueOrderedIndexedZSetTraceCodec(keySchema, outerSchema, order.ValueHash) is { } ordered)
                {
                    leftCodec = ordered;
                }
                else
                {
                    fold = fold with { Order = null };
                }
            }

            var folded = EmitFilteredScalarJoin(
                builder, ctx, outerIndexed, innerIndexed, nullKeyOuter, fold, scalarOf, scalarMayRaise: plan.Value is not null, empty,
                leftCodec, rightCodec, keyPlace, keyPlace, (keySchema, outerSchema), (keySchema, plan.Subquery.Schema));
            if (fold.ReadsScalar)
            {
                ClaimKeyPartition(ctx, plan, keySchema, folded);
            }

            return folded;
        }

        var matched = EmitLeftJoin(
            builder, ctx,
            outerIndexed,
            innerIndexed,
            joinCombine: (_, outerRow, innerRow) =>
                AppendColumn(codec, joinedSchema, outerRow, scalarOf(innerRow)),
            nullPadCombine: (_, outerRow) =>
                AppendColumn(codec, joinedSchema, outerRow, empty()),
            leftCodec, rightCodec,
            leftReshard: keyPlace, rightReshard: keyPlace,
            leftShape: (keySchema, outerSchema), rightShape: (keySchema, plan.Subquery.Schema));

        // NULL-key outer rows bypass the join: no inner row matches them, so they are padded too.
        var nullPadded = builder.MapRows<StructuralRow, StructuralRow, Z64>(
            nullKeyOuter,
            row => AppendColumn(codec, joinedSchema, row, empty()));

        var result = builder.Union(matched, nullPadded);
        ClaimKeyPartition(ctx, plan, keySchema, result);
        return result;
    }

    // Every output row of the join sits on the worker its key tuple hashed to, NULL-key rows included. When every
    // key is a bare outer column, that is a partition on those columns.
    private static void ClaimKeyPartition(
        CompileContext ctx, CorrelatedScalarSubqueryJoinPlan plan, Schema keySchema, Stream<ZSet<StructuralRow, Z64>> joined)
    {
        if (ctx.Workers > 1 && BareProbeIndices(plan.CorrelationKeys) is { } keyIndices)
        {
            ctx.SetPartition(joined, new PartitionInfo(ShardDisjoint: false, PartitionKey: keyIndices, KeySchema: keySchema));
        }
    }

    /// <summary>The scalar of an outer row, from the subquery's row for its key: a column of it, or
    /// <see cref="CorrelatedScalarSubqueryJoinPlan.Value"/> over it. Shared with the batch oracle.</summary>
    internal static Func<StructuralRow, object?> ScalarOf(CorrelatedScalarSubqueryJoinPlan plan)
    {
        if (plan.Value is not null)
        {
            return ExpressionCompiler.CompileScalar(plan.Value);
        }

        var column = plan.ScalarColumnIndex;
        return row => row[column];
    }

    /// <summary>
    /// The scalar a correlated subquery appends to an outer row no inner row matches:
    /// <see cref="CorrelatedScalarSubqueryJoinPlan.EmptyValue"/>, the subquery's value over no rows
    /// (0 for <c>COUNT(*)</c>), evaluated for each padded row like the subquery's projection over a
    /// group; NULL without one. Shared by both compile paths and the batch oracle.
    /// </summary>
    internal static Func<object?> EmptyScalar(CorrelatedScalarSubqueryJoinPlan plan)
    {
        if (plan.EmptyValue is null)
        {
            return static () => null;
        }

        var scalar = ExpressionCompiler.CompileScalar(plan.EmptyValue);
        return () => scalar([]);
    }

    private static StructuralRow AppendColumn(IRowCodec<StructuralRow> codec, Schema? schema, StructuralRow row, object? value)
    {
        var vs = new object?[row.Count + 1];
        for (var i = 0; i < row.Count; i++)
        {
            vs[i] = row[i];
        }

        vs[row.Count] = value;
        return codec.AdoptRow(schema, vs);
    }

    // An outer join's residual goes to the outer-join operator (docs/design-flat-trace-state.md
    // §3.30) unless the trace family has no residual hook (spine) or there is no equi-key (a unit-key
    // cross product, whose padding scans would be quadratic): those keep the anti-join rewrite.
    private static bool ResidualInOperator(JoinPlan plan, CompileContext ctx) =>
        plan.Residual is null || (ctx.Options.TraceFamily != TraceFamily.Spine && plan.EquiKeys.Count > 0);

    // The residual over a (user's left row, user's right row) pair, read as the joined row it would
    // make (left columns, then right) without building it.
    private static Func<StructuralRow, StructuralRow, bool>? PairResidual(JoinPlan plan)
    {
        if (plan.Residual is null)
        {
            return null;
        }

        var predicate = ExpressionCompiler.CompilePredicate(plan.Residual);
        return (l, r) => predicate(new PairRowView(l, r));
    }

    private sealed class PairRowView(StructuralRow left, StructuralRow right) : IReadOnlyList<object?>
    {
        public int Count => left.Count + right.Count;

        public object? this[int index] => index < left.Count ? left[index] : right[index - left.Count];

        public IEnumerator<object?> GetEnumerator()
        {
            for (var i = 0; i < Count; i++)
            {
                yield return this[i];
            }
        }

        System.Collections.IEnumerator System.Collections.IEnumerable.GetEnumerator() => GetEnumerator();
    }

    private static (int[] LeftIndices, int[] RightIndices) ExtractEquiKeyIndices(JoinPlan plan)
    {
        var leftIndices = new int[plan.EquiKeys.Count];
        var rightIndices = new int[plan.EquiKeys.Count];
        for (var i = 0; i < plan.EquiKeys.Count; i++)
        {
            leftIndices[i] = plan.EquiKeys[i].LeftIndex;
            rightIndices[i] = plan.EquiKeys[i].RightIndex;
        }

        return (leftIndices, rightIndices);
    }

    private static StructuralRow NullPadRight(IRowCodec<StructuralRow> codec, Schema schema, StructuralRow left, int leftCount, int rightCount)
    {
        var vs = new object?[leftCount + rightCount];
        for (var i = 0; i < leftCount; i++)
        {
            vs[i] = left[i];
        }
        // Right-side columns default to null (object?[] initialises to nulls).
        return codec.AdoptRow(schema, vs);
    }

    private static bool HasNoNullKey(StructuralRow row, int[] indices)
    {
        for (var i = 0; i < indices.Length; i++)
        {
            if (row[indices[i]] is null)
            {
                return false;
            }
        }

        return true;
    }

    /// <summary>
    /// The key function for a key of bare columns. Under the default codec it is
    /// <see cref="StructuralKeyColumns.Of(StructuralRow)"/>, which lets an index operator probe its
    /// builder with the source row and build the key only for a new group
    /// (docs/design-tpcdi-batch1.md §8i); another codec builds its own key rows.
    /// </summary>
    private static Func<StructuralRow, StructuralRow> KeyOf(IRowCodec<StructuralRow> codec, Schema schema, int[] indices) =>
        codec is StructuralRowCodec ? new StructuralKeyColumns(indices).Of : row => ExtractKey(codec, schema, row, indices);

    private static StructuralRow ExtractKey(IRowCodec<StructuralRow> codec, Schema schema, StructuralRow row, int[] indices)
    {
        var vs = new object?[indices.Length];
        for (var i = 0; i < indices.Length; i++)
        {
            vs[i] = row[indices[i]];
        }

        return codec.AdoptRow(schema, vs);
    }

    private static StructuralRow MergeRows(IRowCodec<StructuralRow> codec, Schema schema, StructuralRow left, StructuralRow right, int leftCount, int rightCount)
    {
        var vs = new object?[leftCount + rightCount];
        for (var i = 0; i < leftCount; i++)
        {
            vs[i] = left[i];
        }

        for (var i = 0; i < rightCount; i++)
        {
            vs[leftCount + i] = right[i];
        }

        return codec.AdoptRow(schema, vs);
    }

    // ---- Aggregate ----

    private static Stream<ZSet<StructuralRow, Z64>> CompileAggregate(
        CircuitBuilder builder,
        AggregatePlan plan,
        CompileContext ctx)
    {
        // At W<=1 the input's Filter/Project chain runs inside the indexing pass
        // (docs/design-state-representation.md §9.9).
        // At W>1 it runs in the exchange's sender instead (§5.55), when the aggregate exchanges.
        Stream<ZSet<StructuralRow, Z64>> input;
        Func<StructuralRow, StructuralRow?>? pre = null;
        var preProjects = false;
        PartitionInfo pastProjection = default;
        if (ctx.Workers <= 1 && IndexFusionMode.Enabled)
        {
            (input, pre) = CompileIndexInput(builder, plan.Input, ctx, nullKeyIndices: null);
        }
        else if (FusesExchange(ctx))
        {
            (input, pre, preProjects, pastProjection) = CompileIndexInputCore(builder, plan.Input, ctx, nullKeyIndices: null);
        }
        else
        {
            input = CompilePlan(builder, plan.Input, ctx);
        }

        // The partition the unfused chain's output would carry (as CompileLinearChain records it).
        var inputPartition = ctx.Workers <= 1 ? default : preProjects ? pastProjection : ctx.GetPartition(input);

        // Group-key extractors. A key is any scalar expression (bare column,
        // CAST(ts AS DATE), a + b, …), compiled once to a delegate run per row —
        // the same model JOIN / IN-subquery use for composite equi-keys.
        var keyFns = new Func<IReadOnlyList<object?>, object?>[plan.GroupKeys.Count];
        var groupKeyCols = new SchemaColumn[plan.GroupKeys.Count];
        for (var i = 0; i < plan.GroupKeys.Count; i++)
        {
            keyFns[i] = ExpressionCompiler.CompileScalar(plan.GroupKeys[i]);
            // Synthetic key-row schema (the wrapping Project supplies the
            // user-facing names from plan.Schema); only the types matter here.
            groupKeyCols[i] = new SchemaColumn("$gk" + i, plan.GroupKeys[i].Type);
        }

        var groupKeySchema = new Schema(groupKeyCols);

        // Build per-aggregate extractor/aggregator pairs in resolver order.
        var aggs = new SqlAggregator[plan.Aggregates.Count];
        for (var i = 0; i < plan.Aggregates.Count; i++)
        {
            aggs[i] = BuildSqlAggregator(plan.Aggregates[i]);
        }

        // Build the composite aggregator's output-row schema directly from
        // plan.Aggregates: the resolver may collect more AggregateCalls than
        // it surfaces as columns in plan.Schema (e.g. when the same aggregate
        // appears in both SELECT and HAVING and dedup happens at the schema
        // level), so plan.Schema may be narrower than the actual runtime row.
        var aggColumns = new SchemaColumn[plan.Aggregates.Count];
        for (var i = 0; i < plan.Aggregates.Count; i++)
        {
            aggColumns[i] = new SchemaColumn("$agg" + i, plan.Aggregates[i].ResultType);
        }

        var aggOnlySchema = new Schema(aggColumns);
        var composite = new CompositeAggregator(aggs, ctx.Codec, aggOnlySchema);

        // Rekey input rows by the group key; value = the entire input row so each
        // aggregator can extract its argument independently.
        var keyCodec = ctx.Codec;
        StructuralRow KeyRowOf(StructuralRow row)
        {
            var vs = new object?[keyFns.Length];
            for (var i = 0; i < keyFns.Length; i++)
            {
                vs[i] = keyFns[i](row);
            }

            return keyCodec.AdoptRow(groupKeySchema, vs);
        }

        // Parallel: re-shard by the group key so every group's rows land on one
        // worker before the incremental aggregate. Elide the shuffle when the
        // input already co-locates each group — i.e. it is hash-partitioned by a
        // subset of the (bare-column) group key (docs/design-structural-parallel.md
        // §2). At W<=1 `ExchangeIndex` degrades to the same `GroupProject` this
        // emitted before parallelism, so W=1 is byte-identical either branch.
        var bareGroupIndices = BareColumnIndices(plan.GroupKeys);
        var needsExchange = ctx.Workers > 1
            && !(bareGroupIndices is { } gi
                 && inputPartition.PartitionKey is { } pk
                 && IsKeySubset(pk, gi));

        // A key of bare columns is projected (KeyOf), so the index probes its groups with the input
        // row and builds a key row only for a new group, and the partition hash reads the columns in
        // place: OfRow over the key columns is OfWholeRow over the key row they make
        // (docs/design-tpcdi-batch1.md §8i).
        Func<StructuralRow, StructuralRow> keyRowOf = bareGroupIndices is { } bareKey
            ? KeyOf(keyCodec, groupKeySchema, bareKey)
            : KeyRowOf;
        Func<StructuralRow, int> keyPartition = bareGroupIndices is { } bareKeyColumns && StructuralKeyColumns.ProbeEnabled
            ? row => StablePartitionHash.OfRow(row, bareKeyColumns, groupKeySchema)
            : row => StablePartitionHash.OfWholeRow(KeyRowOf(row), groupKeySchema);
        var indexed = needsExchange
            ? ExchangeIndexFused(
                builder,
                input,
                pre,
                keyPartition,
                keyRowOf,
                plan.Input.Schema)
            : pre is null
                ? builder.GroupProject(input, keyRowOf, row => row)
                : builder.MapFilterGroupProject<StructuralRow, StructuralRow, StructuralRow, StructuralRow, Z64>(
                    input, pre, keyRowOf, static row => row);

        // Snapshot codec for the IndexedZSet trace inside IncrementalAggregateOp.
        // Bootstrap rebuilds aggregator scratch from the trace on Load, so only
        // the trace itself is round-tripped.
        var aggCodec = ctx.SnapshotCodecs?.CreateIndexedZSetTraceCodec(
            groupKeySchema, plan.Input.Schema);

        // LATENESS GC: if a group-key column is monotone, drop groups below its
        // frontier. The group-key row stores keys in GROUP BY order, so the
        // monotone column sits at its group-key index.
        var (gcFrontier, gcMonotoneKey) = ResolveGroupKeyFrontier(plan, ctx);
        var reshard = ctx.Workers <= 1 ? null
            : needsExchange ? ReshardPlacement.WholeRow(groupKeySchema)
            : ElidedAggregatePlacement(inputPartition, bareGroupIndices!);

        var groupCount = plan.GroupKeys.Count;
        var aggCount = plan.Aggregates.Count;
        var codec = ctx.Codec;
        // The runtime row width here is groupCount + aggCount, which may
        // exceed plan.Schema.Count (see comment above). The wrapping Project
        // narrows to plan.Schema downstream, so we don't need a typed codec
        // for this intermediate row — pass null and let the codec fall back.
        StructuralRow Flatten(StructuralRow key, StructuralRow aggRow)
        {
            // (GroupKey, CompositeAggregate output)
            var vs = new object?[groupCount + aggCount];
            for (var i = 0; i < groupCount; i++)
            {
                vs[i] = key[i];
            }

            for (var i = 0; i < aggCount; i++)
            {
                vs[groupCount + i] = aggRow[i];
            }

            return codec.AdoptRow(null, vs);
        }

        // With in-step spilling on and the trace as blocks, the flatten runs inside the aggregate, so
        // its output rows go through a block-backed builder and no managed (key, aggregate) delta is
        // built (docs/design-bounded-memory.md §5.25). The rows' format is their runtime layout (group
        // key, then every aggregate), not plan.Schema, which can be narrower.
        var mapped = EmitAggregateRows(
                builder, ctx, indexed, composite, aggCodec, gcFrontier, gcMonotoneKey, reshard,
                (groupKeySchema, plan.Input.Schema), Flatten, new Schema([.. groupKeySchema.Columns, .. aggOnlySchema.Columns]))
            ?? builder.MapRows(
                EmitAggregate(
                    builder, ctx, indexed, composite, aggCodec, gcFrontier, gcMonotoneKey, reshard,
                    shape: (groupKeySchema, plan.Input.Schema)),
                pair => Flatten(pair.Key, pair.Value));

        // The output lays the group key out as the first groupCount columns and
        // every group is co-located on one worker, so the result is partitioned by
        // iota(groupCount) — record it for a downstream aggregate to elide on. The
        // claim names the columns the placement was hashed from: an elided
        // aggregate's are its input's, moved to their group-key positions. Iota
        // would be true as co-location but false as a hash, so an aggregate elided
        // below this one would re-shard its state by the wrong hash
        // (docs/design-bounded-memory.md §5.57.6).
        if (ctx.Workers > 1)
        {
            ctx.SetPartition(mapped, needsExchange
                ? new PartitionInfo(ShardDisjoint: false, PartitionKey: Iota(groupCount), KeySchema: groupKeySchema)
                : ElidedAggregatePartition(inputPartition, bareGroupIndices!));
        }

        return mapped;
    }

    /// <summary>
    /// The RANGE-frame order value of a NULL window key: the end of the value space the NULL rows
    /// sort to under <paramref name="key"/>, so a frame holds them exactly when the sort puts them
    /// before (or among) the current row. A value frame reads "before" as lower for ASC and higher for
    /// DESC, so NULLS FIRST is the minimum for ASC and the maximum for DESC, and NULLS LAST the
    /// reverse. A real BIGINT or TIMESTAMP can hold the same end value, so the window operator is
    /// also told which rows' keys are NULL (<c>orderIsNull</c>): a NULL is then a peer group of its
    /// own just outside every value, and a NULL row's bounded frame is exactly its NULL peers.
    /// </summary>
    internal static long NullOrderValue(SortKey key) => NullOrderValue(key.Descending, key.NullsFirst);

    /// <inheritdoc cref="NullOrderValue(SortKey)"/>
    internal static long NullOrderValue(bool descending, bool nullsFirst) =>
        nullsFirst != descending ? long.MinValue : long.MaxValue;

    /// <summary>
    /// An aggregate without GROUP BY has one row even over no input: COUNT 0 and every other
    /// aggregate NULL (<see cref="EmptySetRow"/>). The aggregate itself emits no row for an empty
    /// group, so this adds the empty-set row as Feldera's <c>ExpandAggregateZero</c> does:
    /// <c>output = aggregate − map(aggregate → zero) + zero</c>, the last term on the first tick only
    /// (<see cref="CircuitBuilder.FirstTick{T}"/>). Each aggregate row in the delta takes one zero row
    /// out or puts one back, so the zero row is in the view exactly while the aggregate's is not. At
    /// W&gt;1 the aggregate's rows go to worker 0 first, where the first-tick row is added, so both
    /// rows live on one worker.
    /// </summary>
    private static Stream<ZSet<StructuralRow, Z64>> WithEmptySetRow(
        CircuitBuilder builder,
        AggregatePlan plan,
        Stream<ZSet<StructuralRow, Z64>> output,
        CompileContext ctx)
    {
        if (plan.GroupKeys.Count > 0 || plan.Aggregates.Count == 0)
        {
            return output;
        }

        var zero = ctx.Codec.AdoptRow(null, EmptySetRow(plan));
        if (ctx.Workers > 1)
        {
            output = GatherToWorkerZero(
                builder, output, new Schema([.. plan.Aggregates.Select((a, i) => new SchemaColumn("$agg" + i, a.ResultType))]));
        }

        var first = builder.FirstTick(1L, 0L);
        var withZero = builder.Apply(output, first, (delta, once) =>
        {
            var w = once;
            foreach (var kv in delta)
            {
                w -= kv.Value.Value;
            }

            return w == 0 ? delta : delta + ZSet.Singleton(zero, new Z64(w));
        });
        return MarkGathered(ctx, Array.Empty<ResolvedExpression>(), withZero);
    }

    /// <summary>The row an aggregate without GROUP BY has over no input: each aggregate's empty value
    /// (0 for the counts, NULL for the rest).</summary>
    internal static object?[] EmptySetRow(AggregatePlan plan)
    {
        var vs = new object?[plan.Aggregates.Count];
        for (var i = 0; i < vs.Length; i++)
        {
            vs[i] = SqlAggregator.EmptyValueOf(plan.Aggregates[i].Kind);
        }

        return vs;
    }

    /// <summary>
    /// The column indices of a group-by / partition key when <em>every</em> key
    /// expression is a bare column reference (so the key survives in the output by
    /// identity and can be reasoned about for exchange elision); <c>null</c> if any
    /// key is a computed expression.
    /// </summary>
    private static int[]? BareColumnIndices(IReadOnlyList<ResolvedExpression> keys)
    {
        var indices = new int[keys.Count];
        for (var i = 0; i < keys.Count; i++)
        {
            if (keys[i] is not ResolvedColumn rc)
            {
                return null;
            }

            indices[i] = rc.Index;
        }

        return indices;
    }

    /// <summary>
    /// A synthetic key-row schema whose column types are those of a PARTITION BY /
    /// group-key expression list — the types <see cref="StablePartitionHash.OfWholeRow"/>
    /// dispatches on when hashing the projected key row.
    /// </summary>
    private static Schema SyntheticKeySchema(IReadOnlyList<ResolvedExpression> keys)
    {
        var cols = new SchemaColumn[keys.Count];
        for (var i = 0; i < keys.Count; i++)
        {
            cols[i] = new SchemaColumn("$pk" + i, keys[i].Type);
        }

        return new Schema(cols);
    }

    /// <summary>The identity index vector <c>[0, 1, …, n-1]</c>.</summary>
    private static int[] Iota(int n)
    {
        var a = new int[n];
        for (var i = 0; i < n; i++)
        {
            a[i] = i;
        }

        return a;
    }

    private static SqlAggregator BuildSqlAggregator(AggregateCall call)
    {
        switch (call.Kind)
        {
            case AggregateKind.CountStar:
                return new SqlCountStarAggregator();
            case AggregateKind.Count:
                return new SqlCountAggregator(ExpressionCompiler.CompileScalar(call.Argument!));
            // DBSPNET_SIGNED_INPUTS: the presence aggregates sum each value's weights (#25,
            // SignedPresenceAggregators.cs); the default build keeps the per-row forms.
            case AggregateKind.CountDistinct:
                return SignedInputsMode.Enabled
                    ? new SqlCountDistinctPerValueAggregator(ExpressionCompiler.CompileScalar(call.Argument!))
                    : new SqlCountDistinctAggregator(ExpressionCompiler.CompileScalar(call.Argument!));
            case AggregateKind.ApproxCountDistinct:
                return SignedInputsMode.Enabled
                    ? new SqlApproxCountDistinctPerValueAggregator(ExpressionCompiler.CompileScalar(call.Argument!))
                    : new SqlApproxCountDistinctAggregator(ExpressionCompiler.CompileScalar(call.Argument!));
            case AggregateKind.ApproxPercentile:
                return DdSketchSupport.BuildStructuralPercentile(call);
            case AggregateKind.Sum:
                // A NULLable argument's SUM takes DBSPNET_SIGNED_INPUTS's summed-weight NULL rule
                // (#25), as in the typed compiler. A NOT NULL argument's summed weight is the
                // group's total, whose zero drops the group (or, in a frame or global aggregate,
                // takes the empty values) before SUM's rule is read.
                return new SqlSumAggregator(
                    ExpressionCompiler.CompileScalar(call.Argument!),
                    call.ResultType,
                    summedWeightPresence: SignedInputsMode.Enabled && call.Argument!.Type.Nullable);
            case AggregateKind.Min:
                return StructuralCompactAggregatorStateMode.BuildMinMax(
                    ExpressionCompiler.CompileScalar(call.Argument!),
                    wantMin: true);
            case AggregateKind.Max:
                return StructuralCompactAggregatorStateMode.BuildMinMax(
                    ExpressionCompiler.CompileScalar(call.Argument!),
                    wantMin: false);
            case AggregateKind.Avg:
                return new SqlAvgAggregator(
                    ExpressionCompiler.CompileScalar(call.Argument!),
                    call.ResultType,
                    call.Argument!.Type);
            case AggregateKind.VarSamp:
                return new SqlStddevAggregator(ExpressionCompiler.CompileScalar(call.Argument!), sample: true, sqrt: false);
            case AggregateKind.VarPop:
                return new SqlStddevAggregator(ExpressionCompiler.CompileScalar(call.Argument!), sample: false, sqrt: false);
            case AggregateKind.StddevSamp:
                return new SqlStddevAggregator(ExpressionCompiler.CompileScalar(call.Argument!), sample: true, sqrt: true);
            case AggregateKind.StddevPop:
                return new SqlStddevAggregator(ExpressionCompiler.CompileScalar(call.Argument!), sample: false, sqrt: true);
            default:
                throw new InvalidOperationException($"unsupported aggregate kind {call.Kind}");
        }
    }
}
