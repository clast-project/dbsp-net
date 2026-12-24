// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Core.Algebra;
using DbspNet.Core.Circuit;
using DbspNet.Core.Circuit.Operators;
using DbspNet.Core.Collections;
using DbspNet.Core.Operators.Stateful;

namespace DbspNet.Core.Operators.Nested;

/// <summary>
/// Build-time API for the body of a nested (fixpoint) circuit — the loop that
/// computes a least fixpoint <c>R = body(I, R)</c> on a second, <em>inner</em>
/// clock nested inside the outer tick. The body is wired from ordinary Z-set
/// operators; the owning <see cref="FixpointOperator{TRow}"/> or
/// <see cref="SemiNaiveFixpointOperator{TRow}"/> drives them to a fixpoint each
/// outer tick. See <see cref="NestedOperators.Fixpoint{TRow}"/>.
/// </summary>
/// <remarks>
/// <para>
/// Every operator wired here is <b>stateless</b> (a pure function of its inputs
/// this iteration), so firing the body repeatedly within one outer tick is a
/// from-scratch recomputation — the parity-with-batch baseline. Persisting
/// per-operator traces across outer ticks for true cross-tick incrementality
/// (the DRED retraction story) is the next stage and would swap these for the
/// incremental Core operators; the loop driver and brackets stay the same.
/// </para>
/// <para>
/// <b>Occurrences.</b> <see cref="Import"/> and the self-reference handed to the
/// body are <em>handles</em>: no operator reads one directly. Each operator that
/// reads a handle gets a port of its own — one per occurrence of the import or
/// of the self-reference in the body — and the driver binds every port to its
/// source's value. The semi-naive driver binds the ports of one source to
/// different values (the change at one occurrence, the state before or after
/// the change at the others), which is what makes it right for a body that
/// reads the self-reference twice (<c>R ⋈ R</c>) or one input more than once.
/// </para>
/// <para>
/// All inner streams carry <c>ZSet&lt;TRow, Z64&gt;</c>, so the recursive
/// result and every imported relation share the row type <typeparamref name="TRow"/>
/// (for SQL that is <c>StructuralRow</c>). A body should normally end in
/// <see cref="Distinct"/> so the fixpoint is set-valued and the loop terminates.
/// </para>
/// </remarks>
/// <typeparam name="TRow">The row type flowing on every inner stream.</typeparam>
public sealed class NestedScopeBuilder<TRow>
    where TRow : notnull
{
    private readonly List<IOperator> _operators = [];
    private readonly List<ImportBinding<TRow>> _imports = [];
    private readonly List<PortBinding<TRow>> _ports = [];
    private readonly List<HashSet<int>> _alternatives = [];

    // Handle → source: an import's index, or PortBinding.SelfSource.
    private readonly Dictionary<Stream<ZSet<TRow, Z64>>, int> _handles = new(ReferenceEqualityComparer.Instance);

    // Every stream the scope produced (ports and operator outputs) → the ports it
    // depends on, and how often an operator or the driver reads it.
    private readonly Dictionary<Stream<ZSet<TRow, Z64>>, int[]> _portsOf = new(ReferenceEqualityComparer.Instance);
    private readonly Dictionary<Stream<ZSet<TRow, Z64>>, int> _reads = new(ReferenceEqualityComparer.Instance);

    internal NestedScopeBuilder()
    {
    }

    /// <summary>The body operators, in topological (wiring) order.</summary>
    internal IReadOnlyList<IOperator> Operators => _operators;

    /// <summary>The outer streams the driver integrates each tick, one per <see cref="Import"/>.</summary>
    internal IReadOnlyList<ImportBinding<TRow>> Imports => _imports;

    /// <summary>The occurrence ports, in wiring order, each bound to an import or to the self-reference.</summary>
    internal IReadOnlyList<PortBinding<TRow>> Ports => _ports;

    /// <summary>
    /// Per port, the ports that are its <em>union alternatives</em>: they meet it
    /// only at a <see cref="Union"/> (or at the driver's base ∪ step), never in a
    /// join, so a derivation reads either one or the other.
    /// </summary>
    internal IReadOnlyList<IReadOnlySet<int>> Alternatives => _alternatives;

    /// <summary>
    /// Bring an outer-circuit stream into the loop. The driver integrates the
    /// outer stream's per-tick delta into a trace and exposes the running
    /// integral here, constant across the inner iterations of one outer tick.
    /// The returned stream is a handle: read it as often as the body needs; each
    /// read is an occurrence of its own.
    /// </summary>
    /// <param name="outer">The outer-circuit delta stream to import.</param>
    /// <param name="name">
    /// Stable name disambiguating this import in a snapshot; required (with
    /// <paramref name="snapshotCodec"/>) for the fixpoint to be snapshottable.
    /// </param>
    /// <param name="snapshotCodec">Codec for the import's integrated trace.</param>
    public Stream<ZSet<TRow, Z64>> Import(
        Stream<ZSet<TRow, Z64>> outer,
        string? name = null,
        IZSetTraceCodec<TRow, Z64>? snapshotCodec = null)
    {
        ArgumentNullException.ThrowIfNull(outer);
        var handle = new Stream<ZSet<TRow, Z64>>(ZSet<TRow, Z64>.Empty);
        _handles.Add(handle, _imports.Count);
        _imports.Add(new ImportBinding<TRow>(outer, name, snapshotCodec));
        return handle;
    }

    /// <summary>The handle of the loop's self-reference (the feedback <c>R</c>).</summary>
    internal Stream<ZSet<TRow, Z64>> CreateSelf()
    {
        var handle = new Stream<ZSet<TRow, Z64>>(ZSet<TRow, Z64>.Empty);
        _handles.Add(handle, PortBinding<TRow>.SelfSource);
        return handle;
    }

    /// <summary>
    /// Read <paramref name="input"/> once, as an operator or the driver does: a
    /// handle yields a fresh occurrence port, any other stream of the scope counts
    /// the read.
    /// </summary>
    internal Stream<ZSet<TRow, Z64>> Read(Stream<ZSet<TRow, Z64>> input)
    {
        ArgumentNullException.ThrowIfNull(input);
        if (_handles.TryGetValue(input, out var source))
        {
            var port = new Stream<ZSet<TRow, Z64>>(ZSet<TRow, Z64>.Empty);
            var index = _ports.Count;
            _ports.Add(new PortBinding<TRow>(port, source));
            _alternatives.Add([]);
            _portsOf.Add(port, [index]);
            _reads.Add(port, 1);
            return port;
        }

        if (!_reads.TryGetValue(input, out var reads))
        {
            throw new ArgumentException(
                "the stream does not belong to this nested scope; bring an outer stream in with Import",
                nameof(input));
        }

        _reads[input] = reads + 1;
        return input;
    }

    /// <summary>
    /// Record that the ports of <paramref name="left"/> and of
    /// <paramref name="right"/> are union alternatives of each other.
    /// </summary>
    internal void MarkAlternatives(Stream<ZSet<TRow, Z64>> left, Stream<ZSet<TRow, Z64>> right)
    {
        foreach (var l in _portsOf[left])
        {
            foreach (var r in _portsOf[right])
            {
                _alternatives[l].Add(r);
                _alternatives[r].Add(l);
            }
        }
    }

    /// <summary>
    /// Require the body to be a tree above its ports: every inner stream read
    /// once. The semi-naive driver differentiates the body one occurrence at a
    /// time, which is exact only when no occurrence feeds a derivation twice.
    /// </summary>
    internal void RequireTree()
    {
        foreach (var (_, reads) in _reads)
        {
            if (reads > 1)
            {
                throw new NotSupportedException(
                    "a semi-naive fixpoint body reads an inner stream more than once; wire each use separately " +
                    "(each read of an Import or of the self-reference is an occurrence of its own already)");
            }
        }
    }

    private Stream<ZSet<TRow, Z64>> Produce(params int[][] ports)
    {
        var output = new Stream<ZSet<TRow, Z64>>(ZSet<TRow, Z64>.Empty);
        _portsOf.Add(output, ports.Length == 1 ? ports[0] : [.. ports.SelectMany(p => p)]);
        _reads.Add(output, 0);
        return output;
    }

    /// <summary>Keep only rows satisfying <paramref name="predicate"/>.</summary>
    public Stream<ZSet<TRow, Z64>> Filter(Stream<ZSet<TRow, Z64>> input, Func<TRow, bool> predicate)
    {
        ArgumentNullException.ThrowIfNull(input);
        ArgumentNullException.ThrowIfNull(predicate);
        input = Read(input);
        var output = Produce(_portsOf[input]);
        _operators.Add(new ApplyOp<ZSet<TRow, Z64>, ZSet<TRow, Z64>>(input, output, z => z.Filter(predicate)));
        return output;
    }

    /// <summary>Pointwise row transform; same-target rows accumulate weights.</summary>
    public Stream<ZSet<TRow, Z64>> Map(Stream<ZSet<TRow, Z64>> input, Func<TRow, TRow> projection)
    {
        ArgumentNullException.ThrowIfNull(input);
        ArgumentNullException.ThrowIfNull(projection);
        input = Read(input);
        var output = Produce(_portsOf[input]);
        _operators.Add(new ApplyOp<ZSet<TRow, Z64>, ZSet<TRow, Z64>>(input, output, z => z.MapKeys(projection)));
        return output;
    }

    /// <summary>Z-set addition of two inner streams (the recursive UNION ALL).</summary>
    public Stream<ZSet<TRow, Z64>> Union(Stream<ZSet<TRow, Z64>> left, Stream<ZSet<TRow, Z64>> right)
    {
        ArgumentNullException.ThrowIfNull(left);
        ArgumentNullException.ThrowIfNull(right);
        left = Read(left);
        right = Read(right);
        MarkAlternatives(left, right);
        var output = Produce(_portsOf[left], _portsOf[right]);
        _operators.Add(new Apply2Op<ZSet<TRow, Z64>, ZSet<TRow, Z64>, ZSet<TRow, Z64>>(
            left, right, output, (a, b) => a + b));
        return output;
    }

    /// <summary>
    /// Collapse to set semantics — weight 1 per distinct positive-weight row.
    /// A recursive body ends here so the fixpoint is set-valued and terminates.
    /// </summary>
    public Stream<ZSet<TRow, Z64>> Distinct(Stream<ZSet<TRow, Z64>> input)
    {
        ArgumentNullException.ThrowIfNull(input);
        input = Read(input);
        var output = Produce(_portsOf[input]);
        _operators.Add(new ApplyOp<ZSet<TRow, Z64>, ZSet<TRow, Z64>>(input, output, ToSet));
        return output;
    }

    /// <summary>
    /// Inner equi-join: for every left row whose <paramref name="leftKey"/>
    /// matches a right row's <paramref name="rightKey"/>, emit
    /// <paramref name="combine"/> of the two with the product of their weights.
    /// </summary>
    public Stream<ZSet<TRow, Z64>> Join<TKey>(
        Stream<ZSet<TRow, Z64>> left,
        Stream<ZSet<TRow, Z64>> right,
        Func<TRow, TKey> leftKey,
        Func<TRow, TKey> rightKey,
        Func<TRow, TRow, TRow> combine)
        where TKey : notnull
    {
        ArgumentNullException.ThrowIfNull(left);
        ArgumentNullException.ThrowIfNull(right);
        ArgumentNullException.ThrowIfNull(leftKey);
        ArgumentNullException.ThrowIfNull(rightKey);
        ArgumentNullException.ThrowIfNull(combine);
        left = Read(left);
        right = Read(right);
        var output = Produce(_portsOf[left], _portsOf[right]);
        _operators.Add(new Apply2Op<ZSet<TRow, Z64>, ZSet<TRow, Z64>, ZSet<TRow, Z64>>(
            left, right, output, (l, r) => BatchJoin(l, r, leftKey, rightKey, combine)));
        return output;
    }

    private static ZSet<TRow, Z64> ToSet(ZSet<TRow, Z64> z)
    {
        if (z.IsEmpty)
        {
            return z;
        }

        var builder = new ZSetBuilder<TRow, Z64>();
        foreach (var (row, w) in z)
        {
            if (Z64.IsPositive(w))
            {
                builder.Add(row, Z64.One);
            }
        }

        return builder.Build();
    }

    private static ZSet<TRow, Z64> BatchJoin<TKey>(
        ZSet<TRow, Z64> left,
        ZSet<TRow, Z64> right,
        Func<TRow, TKey> leftKey,
        Func<TRow, TKey> rightKey,
        Func<TRow, TRow, TRow> combine)
        where TKey : notnull
    {
        if (left.IsEmpty || right.IsEmpty)
        {
            return ZSet<TRow, Z64>.Empty;
        }

        var rightByKey = new Dictionary<TKey, List<(TRow Row, Z64 Weight)>>();
        foreach (var (row, w) in right)
        {
            var key = rightKey(row);
            if (!rightByKey.TryGetValue(key, out var list))
            {
                rightByKey[key] = list = [];
            }

            list.Add((row, w));
        }

        var builder = new ZSetBuilder<TRow, Z64>();
        foreach (var (lrow, lw) in left)
        {
            if (rightByKey.TryGetValue(leftKey(lrow), out var matches))
            {
                foreach (var (rrow, rw) in matches)
                {
                    builder.AddProduct(combine(lrow, rrow), lw, rw);
                }
            }
        }

        return builder.Build();
    }
}

/// <summary>
/// A loop import: the outer delta stream the driver integrates into a trace, and
/// (when the fixpoint is snapshottable) a stable name and codec for that trace.
/// The body reads the integral through the import's ports.
/// </summary>
internal sealed record ImportBinding<TRow>(
    Stream<ZSet<TRow, Z64>> Outer,
    string? Name,
    IZSetTraceCodec<TRow, Z64>? SnapshotCodec)
    where TRow : notnull;

/// <summary>
/// One occurrence of a loop input in the body: the stream one operator reads, and
/// its source — the index of an import, or <see cref="SelfSource"/> for the
/// self-reference.
/// </summary>
internal sealed record PortBinding<TRow>(Stream<ZSet<TRow, Z64>> Port, int Source)
    where TRow : notnull
{
    /// <summary>The source of a port that reads the self-reference.</summary>
    public const int SelfSource = -1;
}
