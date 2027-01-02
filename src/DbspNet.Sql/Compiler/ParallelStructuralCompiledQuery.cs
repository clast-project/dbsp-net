// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Collections.Generic;
using DbspNet.Core.Algebra;
using DbspNet.Core.Circuit;
using DbspNet.Core.Collections;
using DbspNet.Sql.Plan;
using DbspNet.Sql.TypeSystem;

namespace DbspNet.Sql.Compiler;

/// <summary>
/// Data-parallel variant of <see cref="CompiledQuery"/>: the same structural
/// query replicated across a <see cref="ParallelCircuit"/>'s W workers. Inputs
/// are sharded across replicas (whole-row hash) and the output is gathered
/// (Z-set sum), so the boundary stays <c>ZSet&lt;StructuralRow, Z64&gt;</c>-shaped
/// and the observable result is identical to the single-circuit query for every
/// W — the exchange-insertion correctness invariant. At W=1 every exchange the
/// compiler emitted degrades to the identical <c>GroupProject</c> of the serial
/// path, so W=1 reproduces <see cref="CompiledQuery"/>'s circuit bit-for-bit.
/// </summary>
/// <remarks>
/// Owns the parallel circuit's worker threads — callers must <see cref="Dispose"/>.
/// </remarks>
public sealed class ParallelStructuralCompiledQuery : IDisposable
{
    private readonly ShardedOutputHandle<StructuralRow, Z64> _output;

    internal ParallelStructuralCompiledQuery(
        ParallelCircuit circuit,
        IReadOnlyDictionary<string, ShardedTableInput> inputs,
        ShardedOutputHandle<StructuralRow, Z64> output,
        Schema outputSchema)
    {
        Circuit = circuit;
        Inputs = inputs;
        _output = output;
        OutputSchema = outputSchema;
    }

    public ParallelCircuit Circuit { get; }

    /// <summary>Compiles this program again, from the same SQL, options and worker count, into new
    /// replicas with fresh state; see <see cref="CompiledProgram.Rebuild"/>. Set by
    /// <see cref="SqlProgram.TryCompileParallel"/>.</summary>
    internal Func<ParallelCompiledProgram>? Rebuild { get; set; }

    /// <summary>The replica count W the query runs across.</summary>
    public int Workers => Circuit.Workers;

    /// <summary>Sharded inputs by table name; a push splits across the replicas.</summary>
    public IReadOnlyDictionary<string, ShardedTableInput> Inputs { get; }

    public Schema OutputSchema { get; }

    public ShardedTableInput Table(string name) => Inputs[name];

    /// <summary>The <c>error_view</c> rows of the last tick (see <see cref="CompiledQuery.Errors"/>),
    /// gathered across the replicas.</summary>
    public ZSet<StructuralRow, Z64> Errors => ErrorRows?.Current ?? ZSet<StructuralRow, Z64>.Empty;

    internal QueryErrorRows? ErrorRows { get; init; }

    /// <summary>The query's ingest errors: its policy and counters.</summary>
    internal IngestErrorSink? ErrorSink { get; init; }

    /// <summary>Each source table's ingest errors and late rows so far.</summary>
    public IReadOnlyList<IngestErrorStat> IngestErrorStats() => ErrorSink?.Stats() ?? [];

    /// <summary>Push the queued deltas on every replica, then commit one tick. A failure is raised as the
    /// serial query raises it (<see cref="ParallelStepErrors"/>).</summary>
    public void Step()
    {
        ParallelStepErrors.Step(Circuit);
        ErrorSink?.PublishLate();
    }

    /// <summary>Advance the logical clock before the next <see cref="Step"/>.</summary>
    public void AdvanceClock(long microsSinceEpoch) => Circuit.AdvanceTime(microsSinceEpoch);

    /// <summary>
    /// The current gathered output <b>delta</b> Z-set — the sum of the replicas'
    /// per-worker shards, equal to the single-circuit query's output delta.
    /// </summary>
    public ZSet<StructuralRow, Z64> Current => _output.Current;

    /// <summary>Look up the weight of a specific row in the current gathered output.</summary>
    public Z64 WeightOf(params object?[] values) =>
        Current.WeightOf(new StructuralRow(BoundaryEncoder.Encode(OutputSchema, values)));

    public void Dispose() => Circuit.Dispose();
}

/// <summary>
/// Data-parallel variant of <see cref="CompiledProgram"/>: a whole multi-view DAG
/// replicated across a <see cref="ParallelCircuit"/>'s W workers. Source tables are
/// sharded (whole-row hash); each output view's per-tick delta is gathered (Z-set
/// sum) and integrated on the driver into the full materialised view, so
/// <see cref="ParallelProgramOutput.CurrentView"/> equals the serial
/// <see cref="ProgramOutput.CurrentView"/> for every W. Only valid when every
/// reachable view is shardable (<c>PlanToCircuit.TryCompileProgramParallel</c>
/// returns <c>null</c> otherwise, and the caller uses the serial program).
/// </summary>
/// <remarks>Owns the parallel circuit's worker threads — callers must <see cref="Dispose"/>.</remarks>
public sealed class ParallelCompiledProgram : IDisposable
{
    internal ParallelCompiledProgram(
        ParallelCircuit circuit,
        IReadOnlyDictionary<string, ShardedTableInput> inputs,
        IReadOnlyDictionary<string, ParallelProgramOutput> outputs,
        IReadOnlyDictionary<int, ReshardSpec>? reshardSpecs = null)
    {
        Circuit = circuit;
        Inputs = inputs;
        Outputs = outputs;
        ReshardSpecs = reshardSpecs ?? new Dictionary<int, ReshardSpec>();
    }

    /// <summary>
    /// For each stateful operator, by its index in a replica circuit: the files it persists and
    /// where their entries live, as the compiler stated when it built it. What
    /// <c>ParallelReshard</c> uses to move a snapshot to another worker count
    /// (docs/design-durable-state.md §1d). An index missing here cannot be re-sharded.
    /// </summary>
    public IReadOnlyDictionary<int, ReshardSpec> ReshardSpecs { get; }

    public ParallelCircuit Circuit { get; }

    /// <summary>Compiles this program again, from the same SQL, options and worker count, into new
    /// replicas with fresh state; see <see cref="CompiledProgram.Rebuild"/>. Set by
    /// <see cref="SqlProgram.TryCompileParallel"/>.</summary>
    internal Func<ParallelCompiledProgram>? Rebuild { get; set; }

    /// <summary>The replica count W the program runs across.</summary>
    public int Workers => Circuit.Workers;

    public IReadOnlyDictionary<string, ShardedTableInput> Inputs { get; }

    public IReadOnlyDictionary<string, ParallelProgramOutput> Outputs { get; }

    public ShardedTableInput Table(string name) => Inputs[name];

    /// <summary>The built-in <c>error_view</c>'s input, when something reads it; null otherwise
    /// (see <see cref="CompiledProgram.ErrorInput"/>).</summary>
    internal ShardedTableInput? ErrorInput { get; init; }

    /// <summary>The program's ingest errors: its policy and counters.</summary>
    internal IngestErrorSink ErrorSink { get; init; } = new(IngestErrorPolicy.Reject);

    /// <summary>The policy the program was compiled under (docs/design-data-errors.md).</summary>
    public IngestErrorPolicy IngestErrors => ErrorSink.Policy;

    /// <summary>Each source table's ingest errors and late rows so far.</summary>
    public IReadOnlyList<IngestErrorStat> IngestErrorStats() => ErrorSink.Stats();

    /// <summary>
    /// Advance the logical clock that <c>NOW()</c> reads, on every replica, before the next
    /// <see cref="Step"/>. Monotone non-decreasing; see <see cref="ParallelCircuit.AdvanceTime"/>.
    /// </summary>
    public void AdvanceClock(long microsSinceEpoch) => Circuit.AdvanceTime(microsSinceEpoch);

    /// <summary>The logical clock (<see cref="long.MinValue"/> until first advanced).</summary>
    public long LogicalTime => Circuit.LogicalTime;

    /// <summary>True when some view reads the clock (a temporal filter); see
    /// <see cref="CompiledProgram.UsesClock"/>.</summary>
    public bool UsesClock => _usesClock ??= Circuit.Replicas[0].Operators.Any(
        o => o is DbspNet.Core.Operators.Stateful.TemporalFilterOp<StructuralRow>);

    private bool? _usesClock;

    /// <summary>
    /// Commit queued input deltas and fire the whole circuit one tick. Output views
    /// are integrated in-circuit, per replica (§10.4), so there is no driver-side
    /// per-tick view work here. A failure is raised as the serial program raises it
    /// (<see cref="ParallelStepErrors"/>).
    /// </summary>
    public void Step()
    {
        ParallelStepErrors.Step(Circuit);
        AfterTick();
    }

    /// <summary>As <see cref="Step"/>, for a group of a cluster (<see cref="ParallelCircuit.RunTick"/>). A failure is raised as
    /// the circuit raises it. The late rows' counts are the cluster's, and come with the next "go" (D8): this publishes those
    /// of the ticks before.</summary>
    internal TickDone RunTick(in TickGo go)
    {
        var done = Circuit.RunTick(go);
        AfterTick();
        return done;
    }

    private void AfterTick()
    {
        ErrorSink.PublishLate();
        foreach (var output in Outputs.Values)
        {
            output.AfterStep();
        }
    }

    public void Dispose() => Circuit.Dispose();
}

/// <summary>
/// One output view of a <see cref="ParallelCompiledProgram"/>: its schema, its
/// per-tick gathered delta, and the full materialised view contents.
/// </summary>
/// <remarks>
/// <para><b>The view is integrated in-circuit, one integral per replica</b>
/// (docs/design-structural-parallel.md §10.4). Each worker folds its own shard of
/// the delta in place — O(|delta|) per tick, sharded across W — and
/// <see cref="CurrentView"/> is the sum of those W shard integrals, formed on
/// read. A row produced by two workers has its weights summed, exactly as the
/// delta gather does.</para>
/// <para>This replaced a driver-side <c>_view += delta</c>, which copied the whole
/// view on every tick (<c>ZSet.Plus</c> rebuilds the dictionary), making a run
/// quadratic in tick count. The cost moved from every tick to every read — and it
/// also put the view inside the per-worker snapshot subtrees, which is what makes
/// restore reproduce it (§10.1's gap).</para>
/// <para>Reads are cached per tick, so repeated reads between steps are free, and
/// at <c>W == 1</c> the single shard integral is returned directly with no copy.</para>
/// </remarks>
public sealed class ParallelProgramOutput
{
    private readonly ShardedOutputHandle<StructuralRow, Z64> _delta;
    private readonly IReadOnlyList<IntegratedViewHandle<StructuralRow>> _localShards;
    private readonly ParallelCircuit _circuit;
    private ZSet<StructuralRow, Z64>? _cached;
    private long _cachedTick = -1;
    private ZSet<StructuralRow, Z64>? _cachedDelta;
    private long _cachedDeltaTick = -1;

    internal ParallelProgramOutput(
        Schema schema,
        ShardedOutputHandle<StructuralRow, Z64> delta,
        IReadOnlyList<IntegratedViewHandle<StructuralRow>> shards,
        ParallelCircuit circuit)
    {
        Schema = schema;
        _delta = delta;
        _localShards = shards;
        _circuit = circuit;
    }

    public Schema Schema { get; }

    private int Workers => _circuit.Workers;

    /// <summary>Every worker's integral of the view. The view is their sum, so one process's share is not it.</summary>
    private IReadOnlyList<IntegratedViewHandle<StructuralRow>> Shards
    {
        get
        {
            _circuit.Shape.RequireWhole("read a view");
            return _localShards;
        }
    }

    /// <summary>Each worker's view held as blocks, or null unless every one is (§3h).</summary>
    internal IReadOnlyList<DbspNet.Core.Operators.Stateful.Blocks.BlockedIndexedTrace>? ShardTraces =>
        Shards.All(s => s.ViewTrace is not null) ? [.. Shards.Select(s => s.ViewTrace!)] : null;

    /// <summary>The view's bytes, in memory or spilled, summed over the workers (docs/design-memory-limits.md,
    /// D4 and D2): from counts, allocating nothing. Read between steps.</summary>
    internal long TotalBytes
    {
        get
        {
            long bytes = 0;
            for (var w = 0; w < Shards.Count; w++)
            {
                bytes += Shards[w].Memory.TotalBytes;
            }

            return bytes;
        }
    }

    /// <summary>Each worker's output delta of this tick, not summed.</summary>
    internal IReadOnlyList<ZSet<StructuralRow, Z64>> ShardDeltas => _delta.ShardCurrents;

    /// <summary>The deltas and views of this process's workers alone, in worker order: a group's share, which its cluster
    /// sums.</summary>
    internal IReadOnlyList<ZSet<StructuralRow, Z64>> LocalDeltas => _delta.LocalCurrents;

    internal IReadOnlyList<IEnumerable<KeyValuePair<StructuralRow, Z64>>> LocalViews =>
        [.. _localShards.Select(static s => s.EnumerateCurrent())];

    /// <summary>This tick's gathered output delta (summed across workers; cached per tick).</summary>
    public ZSet<StructuralRow, Z64> CurrentDelta
    {
        get
        {
            var tick = _circuit.TickCount;
            if (_cachedDelta is null || _cachedDeltaTick != tick)
            {
                _cachedDelta = _delta.Current;
                _cachedDeltaTick = tick;
            }

            return _cachedDelta;
        }
    }

    /// <summary>
    /// The number of rows in <see cref="CurrentView"/> counting duplicates (its weights summed,
    /// SQL <c>COUNT(*)</c>), without forming it: the sum of the W shard integrals' totals, each
    /// kept current by its own worker's step (<c>IntegrateOp.TotalWeight</c>), so a read is O(W).
    /// The first read sums every shard once, on the workers in parallel. Weights add across
    /// workers, so unlike a distinct count it needs no lookups of a delta's rows: a distinct count
    /// looked each changed row up in all W shards, serially, which cost ivm-bench's extended
    /// TPC-DS batch 2 ~440 s of a ~450 s tick.
    /// </summary>
    public long RowCount
    {
        get
        {
            if (Workers > 1 && Shards.Any(static s => !s.TotalWeightTracked))
            {
                // Workers are parked between steps; each sums its own shard.
                var totals = new Int128[Shards.Count];
                _circuit.RunDataParallel((w, _) => totals[w] = Shards[w].TotalWeightExact);
            }

            Int128 total = 0; // #49: summed exactly, narrowed once (a shard's total may not fit alone)
            foreach (var shard in Shards)
            {
                total += shard.TotalWeightExact;
            }

            return checked((long)total);
        }
    }

    /// <summary>Whether this tick's view is formed and cached (tests: a full write must not leave it held until the
    /// next step, issue #71).</summary>
    internal bool ViewFormed => _cached is not null && _cachedTick == _circuit.TickCount;

    /// <summary>After a step: the formed view is stale; let it go rather than hold every row
    /// until the next read.</summary>
    internal void AfterStep() => _cached = null;

    /// <summary>The full current view contents (valid until the next
    /// <see cref="ParallelCompiledProgram.Step"/>).</summary>
    // Diagnostic: DBSPNET_OUTPUT_TRACE=<file> gets the decode/sum split of each formed view.
    private static readonly string? OutputTrace = DbspNet.Core.Configuration.DbspNetSettings.Current.OutputTrace;

    public ZSet<StructuralRow, Z64> CurrentView
    {
        get
        {
            // One shard: its integral *is* the view — no sum, no copy.
            if (Workers == 1)
            {
                return Shards[0].Current;
            }

            var tick = _circuit.TickCount;
            if (_cached is not null && _cachedTick == tick)
            {
                return _cached;
            }

            _cached = FormView();
            _cachedTick = tick;
            return _cached;
        }
    }

    /// <summary>The full current view for one pass (a sink's full write): the cached
    /// <see cref="CurrentView"/> if this tick's is formed, otherwise formed for the caller only, so
    /// a decoded copy of every row is not kept until the next step (docs/design-flat-trace-state.md §3.10).</summary>
    public IEnumerable<KeyValuePair<StructuralRow, Z64>> EnumerateView() =>
        Workers == 1 ? Shards[0].EnumerateCurrent()
        : _cached is not null && _cachedTick == _circuit.TickCount ? _cached
        : FormView();

    /// <summary>Each worker's view, streamed as its integral enumerates (decoded from blocks as it is read), not
    /// summed: a full write by rows merges them itself (issue #71, docs/design-memory-limits.md §7.7).</summary>
    internal IReadOnlyList<IEnumerable<KeyValuePair<StructuralRow, Z64>>> ShardViews =>
        [.. Shards.Select(static s => s.EnumerateCurrent())];

    /// <summary>Each worker's view streamed from its runs, in ascending hash order with each row once, so a full write
    /// by rows can sum equal rows across the workers (issue #150). Not <see cref="ShardViews"/>: a worker's view read
    /// that way may be its cached set, in no particular order. Null unless every worker's view is held as blocks and
    /// can be streamed (no GC floor on a waiting level, no pending sum past a long).</summary>
    internal IReadOnlyList<IEnumerable<KeyValuePair<StructuralRow, Z64>>>? ShardViewsInHashOrder
    {
        get
        {
            if (Workers == 1 || ShardTraces is not { } traces)
            {
                return null;
            }

            var views = new IEnumerable<KeyValuePair<StructuralRow, Z64>>[traces.Count];
            for (var w = 0; w < traces.Count; w++)
            {
                if (traces[w].StreamRows() is not { } rows)
                {
                    return null;
                }

                views[w] = rows;
            }

            return views;
        }
    }

    // The sum of the shard integrals, formed (W > 1).
    private ZSet<StructuralRow, Z64> FormView()
    {
        // A lazily restored shard is read from its runs, without reading it into the shard
        // (increment 6) — the decoding is the expensive part, so the cold shards decode in
        // parallel first; the sum below is the same single pass either way.
        var t0 = System.Diagnostics.Stopwatch.GetTimestamp();
        var decoded = new IEnumerable<KeyValuePair<StructuralRow, Z64>>[Shards.Count];
        Parallel.For(0, Shards.Count, w =>
            decoded[w] = Shards[w].EnumerationDecodes ? Shards[w].EnumerateCurrent().ToList() : Shards[w].EnumerateCurrent());
        var tDecoded = System.Diagnostics.Stopwatch.GetTimestamp();

        var builder = new ZSetBuilder<StructuralRow, Z64>();
        foreach (var rows in decoded)
        {
            foreach (var (row, weight) in rows)
            {
                builder.Add(row, weight);
            }
        }

        var view = builder.Build();
        if (OutputTrace is { } trace)
        {
            DbspNet.Core.Configuration.DiagnosticFile.Append(trace, $"VIEW cold={Shards.Count(x => x.IsCold)} decode={System.Diagnostics.Stopwatch.GetElapsedTime(t0, tDecoded).TotalMilliseconds:F0} sum={System.Diagnostics.Stopwatch.GetElapsedTime(tDecoded).TotalMilliseconds:F0} rows={view.Count}\n");
        }

        return view;
    }
}

/// <summary>
/// Ergonomic input handle for a source table in a
/// <see cref="ParallelStructuralCompiledQuery"/>. Mirrors <see cref="TableInput"/>
/// but pushes to a <see cref="ShardedInputHandle{TKey,TWeight}"/>, which splits
/// each delta across the replicas by the table's whole-row partition hash.
/// </summary>
public sealed class ShardedTableInput
{
    private readonly ShardedInputHandle<StructuralRow, Z64> _handle;
    private readonly IRowCodec<StructuralRow> _codec;

    private readonly InputContract _contract;

    internal ShardedTableInput(
        ShardedInputHandle<StructuralRow, Z64> handle,
        Schema schema,
        IRowCodec<StructuralRow> codec,
        string name = "",
        bool appendOnly = false,
        IngestErrorSink? errors = null)
    {
        _handle = handle;
        _codec = codec;
        Schema = schema;
        _contract = new InputContract(name, schema, appendOnly);
        Errors = errors ?? new IngestErrorSink(IngestErrorPolicyMode.Current);
    }

    /// <summary>Where this table's quarantined rows go (see <see cref="TableInput.Errors"/>).</summary>
    internal IngestErrorSink Errors { get; }

    /// <summary>The source a runner is pushing from (see <see cref="TableInput.Source"/>).</summary>
    internal IngestSource? Source { get; set; }

    /// <summary>See <see cref="ShardedInputHandle{TKey,TWeight}.Counts"/>.</summary>
    internal (long Split, long Kept) Counts => _handle.Counts is var (split, kept) ? (split.Value, kept.Value) : default;

    public Schema Schema { get; }

    /// <summary>The table's name, as the errors of the input contract report it.</summary>
    public string Name => _contract.Table;

    /// <summary>Whether the table is declared <c>append_only</c>.</summary>
    public bool AppendOnly => _contract.AppendOnly;

    public void Insert(params object?[] values) => PushSingle(values, weight: 1);

    public void Delete(params object?[] values) => PushSingle(values, weight: -1);

    public void Push(IEnumerable<(object?[] Values, long Weight)> deltas)
    {
        ArgumentNullException.ThrowIfNull(deltas);
        _handle.RequireReachable();
        var b = deltas.TryGetNonEnumeratedCount(out var n)
            ? new ZSetBuilder<StructuralRow, Z64>(n)
            : new ZSetBuilder<StructuralRow, Z64>();
        var faults = Errors.NewFaults();
        long row = 0;
        foreach (var (vs, w) in deltas)
        {
            ValidateArity(vs);
            if (!_contract.Check(vs, w, row, faults))
            {
                faults!.Attach(row++, vs, w);
                continue;
            }

            row++;
            b.Add(_codec.BuildRow(Schema, BoundaryEncoder.Encode(Schema, vs)), new Z64(w));
        }

        _handle.Push(b.Build());
        LogFaults(faults);
        if (deltas is DecodedDeltas { Faults: { } decoded })
        {
            LogFaults(decoded);
        }
    }

    /// <summary>Log the bad rows of a push in error_view (nothing when there are none).</summary>
    internal void LogFaults(RowFaults? faults)
    {
        if (faults is { Any: true })
        {
            Errors.Log(Name, Schema, faults, Source);
        }

        faults?.Release();
    }

    /// <summary>Queue an encoded delta, split across the replicas (error_view's error rows).</summary>
    internal void PushEncoded(ZSet<StructuralRow, Z64> zset) => _handle.Push(zset);

    /// <summary>
    /// Push <paramref name="rowCount"/> rows given column-major (<c>columns[c][i]</c> is
    /// row <c>i</c>'s column <c>c</c>, boundary-typed as <see cref="Push"/> takes them),
    /// with <paramref name="weights"/> (all 1 when null; weight-0 rows are dropped). Same
    /// result as <see cref="Push"/>, but a large batch builds its rows and splits them
    /// across the replicas on up to <see cref="ParallelCompiledProgram.Workers"/> threads
    /// rather than on the caller's (the bulk-load ingest path).
    /// </summary>
    /// <summary>The rows a <see cref="PushColumnBlocks"/> range decodes at once: small enough
    /// that a block's per-column staging arrays (8 bytes a row) stay off the large-object heap.</summary>
    internal const int DecodeBlockRows = 4096;

    /// <summary>
    /// <see cref="PushColumns"/> without whole-batch column buffers: each parallel row range
    /// asks <paramref name="decode"/> for its rows in blocks of <see cref="DecodeBlockRows"/>
    /// (<c>decode(from, count)</c> returns one array per column for rows
    /// <c>[from, from + count)</c>) and builds those rows from the block. A whole-batch boxed
    /// column is an <c>object?[n]</c> on the large-object heap, card-scanned by every young GC
    /// until a background gen2 frees it (docs/design-chunked-deltas.md §8). Same rows, same order.
    /// </summary>
    public void PushColumnBlocks(int rowCount, long[]? weights, Func<int, int, object?[][]> decode) =>
        PushColumnBlocks(rowCount, weights, decode, decoded: false, Errors.NewFaults());

    /// <summary>Drop every push queued since the last step, on every replica
    /// (<see cref="InputHandle{T}.Discard"/>), and the error rows queued with them.</summary>
    internal void DiscardQueued()
    {
        _handle.Discard();
        Errors.Discard?.Invoke();
    }

    /// <param name="decoded">The Arrow decoder has checked every cell's type and value already:
    /// only NULLs and weights are checked here.</param>
    /// <param name="faults">Where the bad rows go under quarantine (the decoder records its own
    /// there too); null under reject, where the first throws. Each bad row is skipped, and logged
    /// once after the build, whichever thread found it.</param>
    internal void PushColumnBlocks(
        int rowCount, long[]? weights, Func<int, int, object?[][]> decode, bool decoded, RowFaults? faults)
    {
        ArgumentNullException.ThrowIfNull(decode);
        _handle.RequireReachable();
        if (weights is not null && Array.IndexOf(weights, 0L, 0, rowCount) >= 0)
        {
            // Zero weights drop rows, so the built rows are not contiguous source rows; decode
            // the batch whole, as before.
            PushColumns(decode(0, rowCount), weights, rowCount, decoded, faults);
            return;
        }

        var keys = new StructuralRow[rowCount];
        var zs = new Z64[rowCount];
        void Build(int from, int to)
        {
            for (var block = from; block < to; block += DecodeBlockRows)
            {
                var count = Math.Min(DecodeBlockRows, to - block);
                var columns = decode(block, count);
                for (var r = 0; r < count; r++)
                {
                    var values = new object?[columns.Length];
                    for (var c = 0; c < values.Length; c++)
                    {
                        values[c] = columns[c][r];
                    }

                    var i = block + r;
                    var w = weights is null ? 1 : weights[i];
                    var ok = decoded
                        ? _contract.CheckDecoded(values, w, i, faults)
                        : _contract.Check(values, w, i, faults);

                    // A row the decoder found bad (a cell of this block, checked on this thread) or
                    // the check above: left as a hole (weight 0), compacted out below.
                    if (!ok || (faults is not null && faults.IsBad(i)))
                    {
                        faults!.Attach(i, values, w);
                        continue;
                    }

                    keys[i] = _codec.AdoptRow(Schema, BoundaryEncoder.Encode(Schema, values));
                    zs[i] = new Z64(w);
                }
            }
        }

        if (_handle.LocalWorkers == 1 || rowCount < ShardedInputHandle<StructuralRow, Z64>.ParallelSplitThreshold)
        {
            Build(0, rowCount);
        }
        else
        {
            try
            {
                Parallel.ForEach(
                    System.Collections.Concurrent.Partitioner.Create(0, rowCount, Math.Max(4096, rowCount / (_handle.LocalWorkers * 4))),
                    new ParallelOptions { MaxDegreeOfParallelism = _handle.LocalWorkers },
                    range => Build(range.Item1, range.Item2));
            }
            catch (AggregateException e) when (e.InnerExceptions.Any(x => x is InputContractException))
            {
                // Report the first rejected row, as the serial build would.
                System.Runtime.ExceptionServices.ExceptionDispatchInfo.Throw(
                    e.InnerExceptions.OfType<InputContractException>().MinBy(x => x.Row)!);
            }
        }

        var pushed = rowCount;
        if (faults is { Any: true })
        {
            // Compact out the bad rows' holes, keeping the good rows in order.
            pushed = 0;
            for (var i = 0; i < rowCount; i++)
            {
                if (!faults.IsBad(i))
                {
                    keys[pushed] = keys[i];
                    zs[pushed++] = zs[i];
                }
            }
        }

        _handle.PushRows(keys, zs, pushed);
        LogFaults(faults);
    }

    public void PushColumns(object?[][] columns, long[]? weights, int rowCount) =>
        PushColumns(columns, weights, rowCount, decoded: false, Errors.NewFaults());

    private void PushColumns(object?[][] columns, long[]? weights, int rowCount, bool decoded, RowFaults? faults)
    {
        ArgumentNullException.ThrowIfNull(columns);
        _handle.RequireReachable();
        if (columns.Length != Schema.Count)
        {
            throw new ArgumentException(
                $"column count {columns.Length} does not match schema arity {Schema.Count}", nameof(columns));
        }

        _contract.CheckColumns(columns, weights, rowCount, firstRow: 0, cells: !decoded, faults);

        // Source row of every pushed row: all of them unless some weight is zero or some row is bad
        // (each bad row's cells kept for its error row).
        int[]? source = null;
        var count = rowCount;
        var anyBad = faults is { Any: true };
        if (anyBad || (weights is not null && Array.IndexOf(weights, 0L, 0, rowCount) >= 0))
        {
            source = new int[rowCount];
            count = 0;
            for (var i = 0; i < rowCount; i++)
            {
                if (anyBad && faults!.IsBad(i))
                {
                    var values = new object?[columns.Length];
                    for (var c = 0; c < values.Length; c++)
                    {
                        values[c] = columns[c][i];
                    }

                    faults.Attach(i, values, weights is null ? 1 : weights[i]);
                }
                else if (weights is null || weights[i] != 0)
                {
                    source[count++] = i;
                }
            }
        }

        var keys = new StructuralRow[count];
        var zs = new Z64[count];
        void Build(int from, int to)
        {
            for (var k = from; k < to; k++)
            {
                var i = source is null ? k : source[k];
                var values = new object?[columns.Length];
                for (var c = 0; c < values.Length; c++)
                {
                    values[c] = columns[c][i];
                }

                keys[k] = _codec.AdoptRow(Schema, BoundaryEncoder.Encode(Schema, values));
                zs[k] = new Z64(weights is null ? 1 : weights[i]);
            }
        }

        if (_handle.LocalWorkers == 1 || count < ShardedInputHandle<StructuralRow, Z64>.ParallelSplitThreshold)
        {
            Build(0, count);
        }
        else
        {
            Parallel.ForEach(
                System.Collections.Concurrent.Partitioner.Create(0, count, Math.Max(4096, count / (_handle.LocalWorkers * 4))),
                new ParallelOptions { MaxDegreeOfParallelism = _handle.LocalWorkers },
                range => Build(range.Item1, range.Item2));
        }

        _handle.PushRows(keys, zs, count);
        LogFaults(faults);
    }

    private void PushSingle(object?[] values, long weight)
    {
        _handle.RequireReachable();
        ValidateArity(values);
        var faults = Errors.NewFaults();
        if (!_contract.Check(values, weight, row: 0, faults))
        {
            faults!.Attach(0, values, weight);
            LogFaults(faults);
            return;
        }

        faults?.Release();

        var b = new ZSetBuilder<StructuralRow, Z64>(1);
        b.Add(_codec.BuildRow(Schema, BoundaryEncoder.Encode(Schema, values)), new Z64(weight));
        _handle.Push(b.Build());
    }

    private void ValidateArity(object?[] values)
    {
        if (values.Length != Schema.Count)
        {
            throw new ArgumentException(
                $"row arity {values.Length} does not match schema arity {Schema.Count}",
                nameof(values));
        }
    }
}
