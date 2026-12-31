// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Core.Algebra;
using DbspNet.Core.Circuit.Operators;
using DbspNet.Core.Collections;
using DbspNet.Core.Operators.Stateful;

namespace DbspNet.Core.Circuit;

/// <summary>
/// Build-time API for a <see cref="RootCircuit"/>. Register inputs, wire
/// operators, and declare outputs — each call returns a <see cref="Stream{T}"/>
/// or handle you can compose further.
/// </summary>
public sealed class CircuitBuilder
{
    private readonly RootCircuit _root;
    private readonly ParallelBuildContext? _parallel;

    internal CircuitBuilder(RootCircuit root, ParallelBuildContext? parallel = null)
    {
        _root = root;
        _parallel = parallel;
    }

    /// <summary>
    /// The circuit's logical clock as a read-only frontier — the <c>NOW()</c>
    /// value temporal-filter operators read each tick. See
    /// <see cref="RootCircuit.Clock"/>.
    /// </summary>
    internal DbspNet.Core.Operators.Stateful.IFrontier LogicalClock => _root.Clock;

    /// <summary>
    /// Enter <paramref name="participant"/> into the global-max collective at this build position
    /// (docs/design-parallel-frontier.md): after every parallel step the max over the W workers'
    /// participants is handed back to each. A no-op on a serial build and at W == 1, where the local
    /// value already is the global one.
    /// </summary>
    internal void JoinGlobalMax(IGlobalMaxParticipant participant)
    {
        ArgumentNullException.ThrowIfNull(participant);
        if (_parallel is null || _parallel.Workers <= 1)
        {
            return;
        }

        // A process folds the replicas it hosts, so the slots are local.
        var local = _parallel.Shape.LocalWorkers;
        _parallel.NextReduction(() => new GlobalMaxReduction(local)).Join(_parallel.Identity.LocalIndex, participant);
    }

    /// <summary>
    /// Enter <paramref name="counter"/>, a running total of this replica, into the sum at this build position, and return a
    /// reader of it over the W workers, as of the last completed tick. The reader is the same in every replica. On a serial
    /// build and at W == 1 it is <paramref name="counter"/> itself.
    /// </summary>
    internal Func<long> JoinGlobalSum(Func<long> counter)
    {
        ArgumentNullException.ThrowIfNull(counter);
        if (_parallel is null || _parallel.Workers <= 1)
        {
            return counter;
        }

        var local = _parallel.Shape.LocalWorkers;
        var reduction = _parallel.NextReduction(() => new GlobalSumReduction(local));
        reduction.Join(_parallel.Identity.LocalIndex, counter);
        return reduction.Total.Read;
    }

    /// <summary>The global worker count W this replica is built for; 1 outside a parallel build.</summary>
    internal int Workers => _parallel?.Workers ?? 1;

    /// <summary>Whether this is the first replica this process builds (or the only one): what the replicas share is
    /// recorded once, while building it.</summary>
    internal bool IsFirstReplica => _parallel is null || _parallel.Identity.LocalIndex == 0;

    /// <summary>Operators registered so far (for compilers that annotate what they just built).</summary>
    internal int OperatorCount => _root.Operators.Count;

    internal IOperator OperatorAt(int index) => _root.Operators[index];

    /// <summary>Label attributed to every operator registered while set — the SQL
    /// compiler sets it to the view being compiled so a profile can name each
    /// operator's view. See <see cref="RootCircuit.CurrentBuildLabel"/>.</summary>
    internal string? BuildLabel
    {
        get => _root.CurrentBuildLabel;
        set => _root.CurrentBuildLabel = value;
    }

    /// <summary>Measurement-only compile tag; see <see cref="RootCircuit.CurrentBuildTag"/>.</summary>
    internal object? BuildTag
    {
        get => _root.CurrentBuildTag;
        set => _root.CurrentBuildTag = value;
    }

    /// <summary>
    /// Create an input port with a zero value (used if no push is made on a
    /// given tick) and a merge function (used when <see cref="InputHandle{T}.Push"/>
    /// is called multiple times between two <see cref="RootCircuit.Step"/> calls).
    /// </summary>
    public (InputHandle<T> Handle, Stream<T> Stream) Input<T>(T zero, Func<T, T, T> merge) =>
        Input(zero, merge, mergeMany: null, name: null);

    /// <summary>
    /// As <see cref="Input{T}(T, Func{T, T, T})"/>, optionally named, with an optional
    /// <paramref name="mergeMany"/>: when given, a tick's pushes are queued and merged
    /// once at commit (equal to folding them with <paramref name="merge"/>).
    /// </summary>
    internal (InputHandle<T> Handle, Stream<T> Stream) Input<T>(
        T zero, Func<T, T, T> merge, Func<IReadOnlyList<T>, T>? mergeMany, string? name)
    {
        ArgumentNullException.ThrowIfNull(merge);
        var stream = new Stream<T>(zero);
        var handle = new InputHandle<T>(_root, stream, zero, merge, mergeMany);
        _root.AddInput(handle);
        if (name is not null)
        {
            ArgumentException.ThrowIfNullOrEmpty(name);
            _root.RegisterNamedPort(name, handle);
        }

        return (handle, stream);
    }

    /// <summary>
    /// As <see cref="Input{T}(T, Func{T, T, T})"/>, but also registers the input
    /// under a logical <paramref name="name"/>. Naming is inert for a plain
    /// single circuit; it exists so <see cref="ParallelCircuit"/> can reach each
    /// worker's copy of this input by name (see
    /// <see cref="ParallelCircuit.WorkerInput{T}"/>). Duplicate names within one
    /// circuit are a build error. (A separate overload, not an optional
    /// parameter, so the original arity stays stable for reflection-based
    /// callers such as the SQL compiler.)
    /// </summary>
    public (InputHandle<T> Handle, Stream<T> Stream) Input<T>(T zero, Func<T, T, T> merge, string name)
    {
        ArgumentException.ThrowIfNullOrEmpty(name);
        var port = Input(zero, merge);
        _root.RegisterNamedPort(name, port.Handle);
        return port;
    }

    /// <summary>Create an output handle observing the given stream.</summary>
    public OutputHandle<T> Output<T>(Stream<T> source)
    {
        ArgumentNullException.ThrowIfNull(source);
        var handle = new OutputHandle<T>(source);
        _root.AddPort(handle);
        return handle;
    }

    /// <summary>
    /// As <see cref="Output{T}(Stream{T})"/>, but also registers the output
    /// under a logical <paramref name="name"/>; see the named
    /// <see cref="Input{T}(T, Func{T, T, T}, string)"/> overload. Reachable per
    /// worker via <see cref="ParallelCircuit.WorkerOutput{T}"/>.
    /// </summary>
    public OutputHandle<T> Output<T>(Stream<T> source, string name)
    {
        ArgumentException.ThrowIfNullOrEmpty(name);
        var handle = Output(source);
        _root.RegisterNamedPort(name, handle);
        return handle;
    }

    /// <summary>
    /// Integrate a Z-set delta stream at the output boundary — the DBSP <c>I</c>
    /// operator. Returns the (pass-through) delta stream unchanged plus an
    /// <see cref="IntegratedViewHandle{TRow}"/> exposing the full materialized view
    /// contents (every delta folded in so far), for a truncate-mode sink to write a
    /// full snapshot per batch. Opt-in — a delta-only pipeline simply never calls
    /// this. Pass <paramref name="snapshotCodec"/> to include the view in the
    /// circuit's snapshot/commit.
    /// </summary>
    public (Stream<ZSet<TRow, Z64>> Output, IntegratedViewHandle<TRow> View) Integrate<TRow>(
        Stream<ZSet<TRow, Z64>> input,
        IZSetTraceCodec<TRow, Z64>? snapshotCodec = null)
        where TRow : notnull
    {
        ArgumentNullException.ThrowIfNull(input);
        var output = new Stream<ZSet<TRow, Z64>>(ZSet<TRow, Z64>.Empty);
        var op = new IntegrateOp<TRow>(input, output, snapshotCodec);
        AddRawOperator(op);
        var view = new IntegratedViewHandle<TRow>(op);
        _root.AddPort(view);
        return (output, view);
    }

    /// <summary>A stored output view of structural rows held as blocks
    /// (docs/design-flat-trace-state.md §3.7); otherwise as <see cref="Integrate{TRow}"/>.</summary>
    internal (Stream<ZSet<StructuralRow, Z64>> Output, IntegratedViewHandle<StructuralRow> View) BlockedIntegrate(
        Stream<ZSet<StructuralRow, Z64>> input,
        DbspNet.Core.Operators.Stateful.Blocks.ITraceBlockFormat format,
        IZSetTraceCodec<StructuralRow, Z64>? snapshotCodec)
    {
        ArgumentNullException.ThrowIfNull(input);
        var output = new Stream<ZSet<StructuralRow, Z64>>(ZSet<StructuralRow, Z64>.Empty);
        var op = new IntegrateOp<StructuralRow>(input, output, snapshotCodec, new DbspNet.Core.Operators.Stateful.Blocks.BlockedZSetTrace(format));
        AddRawOperator(op);
        var view = new IntegratedViewHandle<StructuralRow>(op);
        _root.AddPort(view);
        return (output, view);
    }

    /// <summary>
    /// Register a raw operator with the circuit in topological order.
    /// Internal hook used by stateful operators that need direct control
    /// over their inputs and outputs.
    /// </summary>
    internal void AddRawOperator(IOperator op)
    {
        ArgumentNullException.ThrowIfNull(op);
        _root.AddOperator(op);
    }

    /// <summary>
    /// Pointwise stateless unary transform. For every tick, the output
    /// equals <c>transform(input.Current)</c>.
    /// </summary>
    public Stream<TOut> Apply<TIn, TOut>(Stream<TIn> input, Func<TIn, TOut> transform)
    {
        ArgumentNullException.ThrowIfNull(input);
        ArgumentNullException.ThrowIfNull(transform);
        var output = new Stream<TOut>();
        _root.AddOperator(new ApplyOp<TIn, TOut>(input, output, transform));
        return output;
    }

    /// <summary>
    /// A source that is <paramref name="first"/> on the circuit's first tick and <paramref name="rest"/>
    /// on every later one. In a parallel build only worker 0 emits <paramref name="first"/>; every other
    /// replica always sees <paramref name="rest"/>. The first tick is <see cref="RootCircuit.TickCount"/>
    /// 0, and a restore restores the tick count, so a restored circuit does not emit it again.
    /// </summary>
    public Stream<T> FirstTick<T>(T first, T rest)
    {
        var output = new Stream<T>(rest);
        _root.AddOperator(new FirstTickOp<T>(_root, output, first, rest, _parallel is null || _parallel.Identity.GlobalId == 0));
        return output;
    }

    /// <summary>
    /// Pointwise stateless binary transform. For every tick, the output
    /// equals <c>transform(left.Current, right.Current)</c>.
    /// </summary>
    public Stream<TOut> Apply<TIn1, TIn2, TOut>(
        Stream<TIn1> left,
        Stream<TIn2> right,
        Func<TIn1, TIn2, TOut> transform)
    {
        ArgumentNullException.ThrowIfNull(left);
        ArgumentNullException.ThrowIfNull(right);
        ArgumentNullException.ThrowIfNull(transform);
        var output = new Stream<TOut>();
        _root.AddOperator(new Apply2Op<TIn1, TIn2, TOut>(left, right, output, transform));
        return output;
    }

    /// <summary>
    /// The z^-1 delay: on tick <c>t</c> the output emits the value that
    /// <paramref name="input"/> carried on tick <c>t-1</c>; on tick 0 it
    /// emits <paramref name="initial"/>.
    /// </summary>
    public Stream<T> Delay<T>(Stream<T> input, T initial)
    {
        ArgumentNullException.ThrowIfNull(input);
        var output = new Stream<T>(initial);
        _root.AddOperator(new DelayOp<T>(input, output, initial));
        return output;
    }

    /// <summary>
    /// The all-to-all shuffle: re-partition a sharded Z-set stream by
    /// <c>hash(key) % W</c> so that, downstream, every row for a given key is
    /// co-located on one worker — what a key-sensitive operator (join,
    /// group-by, distinct) needs when its key differs from the current
    /// sharding. <paramref name="partition"/> maps a key to a hash; the operator
    /// takes it modulo the worker count.
    /// </summary>
    /// <remarks>
    /// Outside a <see cref="ParallelCircuit"/>, or with a single worker, there
    /// is nothing to shuffle — every key already lives on the only shard — so
    /// this returns <paramref name="input"/> unchanged and adds no operator,
    /// keeping the single-threaded path free of exchange overhead.
    /// </remarks>
    public Stream<ZSet<TKey, TWeight>> Exchange<TKey, TWeight>(
        Stream<ZSet<TKey, TWeight>> input,
        Func<TKey, int> partition)
        where TKey : notnull
        where TWeight : struct, IZRing<TWeight>
    {
        ArgumentNullException.ThrowIfNull(input);
        ArgumentNullException.ThrowIfNull(partition);

        if (_parallel is null || _parallel.Workers <= 1)
        {
            return input;
        }

        var port = _parallel.OpenExchange<IReadOnlyList<KeyValuePair<TKey, TWeight>>>(
            "exchange", HasTransport ? ExchangePayload.Bucket(input) : null, BuildLabel);
        // The shuffle keeps the rows' layout, so the output spills in-step as its input does (§5.27).
        var output = new Stream<ZSet<TKey, TWeight>>(ZSet<TKey, TWeight>.Empty) { DeltaFormat = input.DeltaFormat };
        _root.AddOperator(new ExchangeOp<TKey, TWeight>(
            input, output, partition, port));
        return output;
    }

    /// <summary>
    /// <see cref="Exchange{TKey,TWeight}"/> with a fused pointwise pre-step (docs/design-bounded-memory.md
    /// §5.56): <paramref name="step"/> rewrites each input row or drops it (<c>Keep = false</c>) in the
    /// sender, before it is partitioned, so the upstream map/filter never materialises its own Z-set. The
    /// output has no delta format: the caller gives it the mapped rows' one. With a single worker (or
    /// outside a parallel build) it is just the map/filter.
    /// </summary>
    public Stream<ZSet<TKey, TWeight>> ExchangeStep<TIn, TKey, TWeight>(
        Stream<ZSet<TIn, TWeight>> input,
        Func<TIn, (bool Keep, TKey Row)> step,
        Func<TKey, int> partition)
        where TIn : notnull
        where TKey : notnull
        where TWeight : struct, IZRing<TWeight>
    {
        ArgumentNullException.ThrowIfNull(input);
        ArgumentNullException.ThrowIfNull(step);
        ArgumentNullException.ThrowIfNull(partition);

        if (_parallel is null || _parallel.Workers <= 1)
        {
            return this.Apply(input, z =>
            {
                var b = new ZSetBuilder<TKey, TWeight>(z.Count);
                foreach (var kv in z)
                {
                    var (keep, row) = step(kv.Key);
                    if (keep)
                    {
                        b.Add(row, kv.Value);
                    }
                }

                return b.Build();
            });
        }

        var output = new Stream<ZSet<TKey, TWeight>>(ZSet<TKey, TWeight>.Empty);
        var port = _parallel.OpenExchange<IReadOnlyList<KeyValuePair<TKey, TWeight>>>(
            "exchange-step", HasTransport ? ExchangePayload.Bucket(output) : null, BuildLabel);
        _root.AddOperator(new ExchangeStepOp<TIn, TKey, TWeight>(
            input, output, step, partition, port));
        return output;
    }

    /// <summary>
    /// This replica's port of an exchange for an operator that coordinates across workers itself (a
    /// range-partitioned rank's collectives, docs/design-bounded-memory.md §5.50). Null outside a parallel
    /// build or at W ≤ 1. Like <see cref="Exchange{TKey,TWeight}"/>, every replica must ask at the same point
    /// of its build.
    /// </summary>
    /// <param name="payload">What it sends; null is refused in a circuit with a transport.</param>
    internal ExchangePort<TBatch>? OpenExchange<TBatch>(string label, ExchangePayload? payload) =>
        _parallel is null || _parallel.Workers <= 1 ? null : _parallel.OpenExchange<TBatch>(label, payload, BuildLabel);

    /// <summary>Whether this circuit has exchanges that send bytes: the compiler then gives the streams they read a
    /// <see cref="Stream{T}.RowFormat"/>.</summary>
    internal bool HasTransport => _parallel is { Workers: > 1, HasTransport: true };

    /// <summary>
    /// The all-gather (broadcast) exchange: replicate a sharded Z-set stream so
    /// every worker holds the union of all shards. Used to broadcast a small
    /// dimension for a broadcast join — the large fact side keeps its balanced
    /// partition while the dimension is replicated to every worker, sidestepping
    /// the load skew a hash shuffle on a low-cardinality join key would create.
    /// </summary>
    /// <remarks>
    /// Outside a <see cref="ParallelCircuit"/>, or with a single worker, there is
    /// only one shard, which already holds everything — so this returns
    /// <paramref name="input"/> unchanged and adds no operator.
    /// </remarks>
    public Stream<ZSet<TRow, TWeight>> BroadcastExchange<TRow, TWeight>(
        Stream<ZSet<TRow, TWeight>> input)
        where TRow : notnull
        where TWeight : struct, IZRing<TWeight>
    {
        ArgumentNullException.ThrowIfNull(input);

        if (_parallel is null || _parallel.Workers <= 1)
        {
            return input;
        }

        var port = _parallel.OpenExchange<IReadOnlyList<KeyValuePair<TRow, TWeight>>>(
            "broadcast", HasTransport ? ExchangePayload.Bucket(input) : null, BuildLabel);
        var output = new Stream<ZSet<TRow, TWeight>>(ZSet<TRow, TWeight>.Empty);
        _root.AddOperator(new BroadcastExchangeOp<TRow, TWeight>(
            input, output, port));
        return output;
    }

    /// <summary>
    /// The exchange of one side of a join without a key: each row goes to every worker of the line of
    /// <paramref name="lines"/> that <paramref name="hash"/> gives. With one side by the rows and the other by the columns
    /// of the same <see cref="WorkerGrid"/>, every pair of rows meets on one worker, so the sum of the workers' joins is the
    /// join.
    /// </summary>
    /// <param name="input">The rows of this side.</param>
    /// <param name="hash">A row's hash, the same in every process.</param>
    /// <param name="lines">The lines the rows go to.</param>
    /// <param name="placement">How the grid is chosen for any number of workers. With the kind of the lines (rows or columns)
    /// it is part of a snapshot's fingerprint: one is only restored where the rows are placed in the same way.</param>
    /// <remarks>
    /// Outside a <see cref="ParallelCircuit"/>, or with a single worker, there is nothing to send, so this returns
    /// <paramref name="input"/> unchanged and adds no operator.
    /// </remarks>
    public Stream<ZSet<TRow, TWeight>> GridExchange<TRow, TWeight>(
        Stream<ZSet<TRow, TWeight>> input, Func<TRow, int> hash, WorkerLines lines, string placement)
        where TRow : notnull
        where TWeight : struct, IZRing<TWeight>
    {
        ArgumentNullException.ThrowIfNull(input);
        ArgumentNullException.ThrowIfNull(hash);
        ArgumentException.ThrowIfNullOrEmpty(placement);

        if (_parallel is null || _parallel.Workers <= 1)
        {
            return input;
        }

        ArgumentOutOfRangeException.ThrowIfGreaterThan(lines.Grid.Size, _parallel.Workers);
        var port = _parallel.OpenExchange<IReadOnlyList<KeyValuePair<TRow, TWeight>>>(
            "grid", HasTransport ? ExchangePayload.Bucket(input) : null, BuildLabel);
        var output = new Stream<ZSet<TRow, TWeight>>(ZSet<TRow, TWeight>.Empty) { DeltaFormat = input.DeltaFormat };
        _root.AddOperator(new GridExchangeOp<TRow, TWeight>(input, output, hash, lines, placement, port));
        return output;
    }

    /// <summary>
    /// Fused <see cref="Exchange{TKey,TWeight}"/> + <c>GroupProject(keyOf,
    /// identity)</c>: re-partition a sharded Z-set by <paramref name="partition"/>
    /// and group the result by <paramref name="keyOf"/> into an indexed Z-set,
    /// ready for a join or aggregate — without materializing the intermediate
    /// flat Z-set the two-operator form would. The row becomes the inner value.
    /// </summary>
    /// <remarks>
    /// Outside a <see cref="ParallelCircuit"/>, or with a single worker, there is
    /// nothing to shuffle, so this degrades to a plain
    /// <see cref="StatefulOperators.GroupProject{TKey,TRow,TValue,TWeight}"/> —
    /// keeping the single-threaded path byte-for-byte what it was before the fused
    /// operator existed.
    /// </remarks>
    public Stream<IndexedZSet<TKey, TRow, TWeight>> ExchangeIndex<TKey, TRow, TWeight>(
        Stream<ZSet<TRow, TWeight>> input,
        Func<TRow, int> partition,
        Func<TRow, TKey> keyOf)
        where TKey : notnull
        where TRow : notnull
        where TWeight : struct, IZRing<TWeight>
    {
        ArgumentNullException.ThrowIfNull(input);
        ArgumentNullException.ThrowIfNull(partition);
        ArgumentNullException.ThrowIfNull(keyOf);

        if (_parallel is null || _parallel.Workers <= 1)
        {
            return this.GroupProject(input, keyOf, static row => row);
        }

        var output = new Stream<IndexedZSet<TKey, TRow, TWeight>>(
            IndexedZSet<TKey, TRow, TWeight>.Empty);
        var port = _parallel.OpenExchange<IReadOnlyList<KeyValuePair<TRow, TWeight>>>(
            "exchange-index", HasTransport ? ExchangePayload.Bucket(input, keyOf, output) : null, BuildLabel);
        _root.AddOperator(new ExchangeIndexOp<TKey, TRow, TWeight>(
            input, output, partition, keyOf, port));
        return output;
    }

    /// <summary>
    /// <see cref="ExchangeIndex{TKey,TRow,TWeight}"/> with a fused pointwise pre-step:
    /// <paramref name="step"/> rewrites each input row or drops it (<c>Keep = false</c>)
    /// before it is partitioned and indexed, so the upstream map/filter never materialises
    /// its own Z-set. With a single worker it degrades to
    /// <see cref="StatefulOperators.StepGroupProject{TKey,TIn,TRow,TWeight}"/>.
    /// A distinct name (not an overload): the typed compiler binds these by name.
    /// </summary>
    public Stream<IndexedZSet<TKey, TRow, TWeight>> ExchangeIndexStep<TKey, TIn, TRow, TWeight>(
        Stream<ZSet<TIn, TWeight>> input,
        Func<TIn, (bool Keep, TRow Row)> step,
        Func<TRow, int> partition,
        Func<TRow, TKey> keyOf)
        where TKey : notnull
        where TIn : notnull
        where TRow : notnull
        where TWeight : struct, IZRing<TWeight>
    {
        ArgumentNullException.ThrowIfNull(input);
        ArgumentNullException.ThrowIfNull(step);
        ArgumentNullException.ThrowIfNull(partition);
        ArgumentNullException.ThrowIfNull(keyOf);

        if (_parallel is null || _parallel.Workers <= 1)
        {
            return this.StepGroupProject(input, step, keyOf);
        }

        var output = new Stream<IndexedZSet<TKey, TRow, TWeight>>(
            IndexedZSet<TKey, TRow, TWeight>.Empty);
        var port = _parallel.OpenExchange<IReadOnlyList<KeyValuePair<TRow, TWeight>>>(
            "exchange-index-step", HasTransport ? ExchangePayload.Bucket(output, keyOf, output) : null, BuildLabel);
        _root.AddOperator(new ExchangeIndexStepOp<TKey, TIn, TRow, TWeight>(
            input, output, step, partition, keyOf, port));
        return output;
    }

    /// <summary>
    /// A join's <em>dual</em> <see cref="ExchangeIndex{TKey,TRow,TWeight}"/>: shuffle
    /// and re-index both inputs by the same join key across <b>one</b> shared
    /// rendezvous instead of two independent ones. Returns the left and right
    /// indexed streams, identical to calling <see cref="ExchangeIndex{TKey,TRow,TWeight}"/>
    /// on each side, but with half the barrier/straggler cost
    /// (docs/design-row-representation.md §15). Outside a
    /// <see cref="ParallelCircuit"/>, or with a single worker, there is nothing to
    /// shuffle, so each side degrades to a plain
    /// <see cref="StatefulOperators.GroupProject{TKey,TRow,TValue,TWeight}"/> —
    /// byte-for-byte the W=1 shape of the unfused form.
    /// </summary>
    public (Stream<IndexedZSet<TKey, TLeftRow, TWeight>> Left, Stream<IndexedZSet<TKey, TRightRow, TWeight>> Right)
        ExchangeIndexJoin<TKey, TLeftRow, TRightRow, TWeight>(
            Stream<ZSet<TLeftRow, TWeight>> leftInput,
            Func<TLeftRow, int> leftPartition,
            Func<TLeftRow, TKey> leftKeyOf,
            Stream<ZSet<TRightRow, TWeight>> rightInput,
            Func<TRightRow, int> rightPartition,
            Func<TRightRow, TKey> rightKeyOf)
        where TKey : notnull
        where TLeftRow : notnull
        where TRightRow : notnull
        where TWeight : struct, IZRing<TWeight>
    {
        ArgumentNullException.ThrowIfNull(leftInput);
        ArgumentNullException.ThrowIfNull(leftPartition);
        ArgumentNullException.ThrowIfNull(leftKeyOf);
        ArgumentNullException.ThrowIfNull(rightInput);
        ArgumentNullException.ThrowIfNull(rightPartition);
        ArgumentNullException.ThrowIfNull(rightKeyOf);

        if (_parallel is null || _parallel.Workers <= 1)
        {
            return (
                this.GroupProject(leftInput, leftKeyOf, static row => row),
                this.GroupProject(rightInput, rightKeyOf, static row => row));
        }

        var port = _parallel.OpenExchange<ExchangeIndexJoinOp<TKey, TLeftRow, TRightRow, TWeight>.DualBucket>(
            "exchange-index-join", HasTransport ? ExchangePayload.Pair(leftInput, rightInput) : null, BuildLabel);
        var leftOutput = new Stream<IndexedZSet<TKey, TLeftRow, TWeight>>(
            IndexedZSet<TKey, TLeftRow, TWeight>.Empty);
        var rightOutput = new Stream<IndexedZSet<TKey, TRightRow, TWeight>>(
            IndexedZSet<TKey, TRightRow, TWeight>.Empty);
        _root.AddOperator(new ExchangeIndexJoinOp<TKey, TLeftRow, TRightRow, TWeight>(
            leftInput, rightInput, leftOutput, rightOutput,
            leftPartition, rightPartition, leftKeyOf, rightKeyOf,
            port));
        return (leftOutput, rightOutput);
    }
}
