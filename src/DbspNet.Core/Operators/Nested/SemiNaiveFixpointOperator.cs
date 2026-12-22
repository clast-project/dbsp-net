// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Linq;
using System.Text;
using DbspNet.Core.Algebra;
using DbspNet.Core.Circuit;
using DbspNet.Core.Collections;
using DbspNet.Core.Operators.Stateful;

namespace DbspNet.Core.Operators.Nested;

/// <summary>
/// Cross-tick-incremental nested fixpoint for a positive recursion
/// <c>R = distinct(base(I) ∪ step(I, R))</c> — the shape of a SQL
/// <c>WITH RECURSIVE</c> built from Filter / Project / Inner-Join / UnionAll,
/// linear or not in the self-reference. It preserves the materialised fixpoint
/// <c>R</c> across outer ticks and updates it incrementally — cost proportional
/// to the affected region rather than to the whole closure — for both insertions
/// (semi-naive extension) and deletions (Delete-and-Re-Derive).
/// </summary>
/// <remarks>
/// <para>
/// The body is wired once into a single scope and exposes two output streams:
/// <c>base</c> (the non-recursive branch) and <c>step</c> (the recursive branch,
/// reading the feedback). Every read of an import or of the self-reference in
/// the body is a port of its own (an <em>occurrence</em>, see
/// <see cref="NestedScopeBuilder{TRow}"/>), and the operator binds each port to
/// a value per pass: the whole relation, its change, or its state before or
/// after the change.
/// </para>
/// <para>
/// <b>Change of the body, one occurrence at a time.</b> On sets, every body
/// operator distributes over union in each input, so for a change from
/// <c>low</c> to <c>high = low ∪ Δ</c> (by source)
/// <c>F(high) = F(low) ∪ ⋃ₖ Fₖ</c>, where the term <c>Fₖ</c> binds occurrence
/// <c>k</c> to its source's <c>Δ</c>, the occurrences before <c>k</c> to
/// <c>high</c>, those after it to <c>low</c>, and the union alternatives of
/// <c>k</c> to ∅ (they belong to other terms; see
/// <see cref="NestedScopeBuilder{TRow}.Alternatives"/>). A term whose
/// occurrence does not change is empty and skipped. For a non-linear rule
/// <c>R ⋈ R</c> that is <c>Δ ⋈ R_old ∪ R_new ⋈ Δ</c>; for a branch that reads
/// two inputs, <c>ΔA ⋈ B_old ∪ A_new ⋈ ΔB</c>.
/// </para>
/// <list type="bullet">
/// <item><b>Insertion</b> (semi-naive): seed with the change of the body from
/// the surviving inputs to the full inputs, then iterate: the change from
/// <c>Rₙ</c> to <c>Rₙ ∪ Dₙ</c>, minus what <c>R</c> already holds, is the next
/// frontier.</item>
/// <item><b>Deletion</b> (DRED): <i>over-delete</i> the R-tuples with a
/// derivation that uses a deleted input, propagated transitively through the old
/// state; then <i>re-derive</i> the ones still derivable from the survivors via
/// surviving inputs. Correct under alternative derivation paths and cycles.</item>
/// </list>
/// <para>A tick is processed delete-then-insert, each from a correct fixpoint to
/// the next. Multiset input deltas (a weight magnitude &gt; 1) fall outside the
/// set model and trigger a from-scratch recompute. Correctness is held by the
/// incremental≡batch recursive PBT over random insert/delete sequences.</para>
/// </remarks>
/// <typeparam name="TRow">The row type flowing on every inner stream.</typeparam>
internal sealed class SemiNaiveFixpointOperator<TRow> : IOperator, ISnapshotable, IIntrospectable
    where TRow : notnull
{
    private const string ResultFileName = "r.arrows";

    private readonly IReadOnlyList<IOperator> _body;
    private readonly Import[] _imports;
    private readonly PortBinding<TRow>[] _ports;
    private readonly bool[][] _alternative;
    private readonly ZSet<TRow, Z64>[] _unchanged;
    private readonly List<ZSet<TRow, Z64>> _parts = [];
    private readonly Stream<ZSet<TRow, Z64>> _baseStream;
    private readonly Stream<ZSet<TRow, Z64>> _stepStream;
    private readonly Stream<ZSet<TRow, Z64>> _output;
    private readonly IZSetTraceCodec<TRow, Z64>? _resultCodec;
    private readonly int _maxIterations;
    private ZSet<TRow, Z64> _r = ZSet<TRow, Z64>.Empty;

    public SemiNaiveFixpointOperator(
        IReadOnlyList<IOperator> body,
        IReadOnlyList<ImportBinding<TRow>> imports,
        IReadOnlyList<PortBinding<TRow>> ports,
        IReadOnlyList<IReadOnlySet<int>> alternatives,
        Stream<ZSet<TRow, Z64>> baseStream,
        Stream<ZSet<TRow, Z64>> stepStream,
        Stream<ZSet<TRow, Z64>> output,
        IZSetTraceCodec<TRow, Z64>? resultCodec,
        SpineImportConfig<TRow>? spineConfig,
        int maxIterations)
    {
        ArgumentNullException.ThrowIfNull(body);
        ArgumentNullException.ThrowIfNull(imports);
        ArgumentNullException.ThrowIfNull(ports);
        ArgumentNullException.ThrowIfNull(alternatives);
        ArgumentNullException.ThrowIfNull(baseStream);
        ArgumentNullException.ThrowIfNull(stepStream);
        ArgumentNullException.ThrowIfNull(output);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxIterations);
        if (alternatives.Count != ports.Count)
        {
            throw new ArgumentException("one set of union alternatives per port", nameof(alternatives));
        }

        _body = body;
        _imports = imports.Select(i => new Import(
            i.Outer,
            spineConfig is null
                ? new FlatImportTrace<TRow>(i.SnapshotCodec)
                : new SpineImportTrace<TRow>(spineConfig, i.SnapshotCodec),
            i.Name)).ToArray();
        _ports = [.. ports];
        _alternative = alternatives
            .Select(set => Enumerable.Range(0, ports.Count).Select(set.Contains).ToArray())
            .ToArray();
        _unchanged = Enumerable.Repeat(ZSet<TRow, Z64>.Empty, imports.Count).ToArray();
        _baseStream = baseStream;
        _stepStream = stepStream;
        _output = output;
        _resultCodec = resultCodec;
        _maxIterations = maxIterations;
    }

    // The materialised fixpoint R; it grows unbounded (the recursive retain-keys
    // story is deferred — see docs/skipped.md), so its size is worth watching.
    public string MetricName => "RecursiveCte";

    public long RetainedRows => _r.Count;

    /// <summary>The resident-bytes estimate (docs/design-memory-limits.md, D4).</summary>
    public MemoryEstimate Memory => MemoryEstimate.Managed(_r.Count);

    public long LastOutputRows => _output.LastCount;

    public long? GcFrontier => null;

    public long GcDroppedTotal => 0;

    public void Step()
    {
        var n = _imports.Length;

        // Multiset input deltas are outside DRED's set model — recompute instead.
        var multiset = false;
        for (var i = 0; i < n; i++)
        {
            if (AnyWeightMagnitudeAboveOne(_imports[i].Outer.Current))
            {
                multiset = true;
            }
        }

        foreach (var import in _imports)
        {
            import.Trace.Integrate(import.Outer.Current);
        }

        var previousResult = _r;

        if (multiset)
        {
            var raw = new ZSet<TRow, Z64>[n];
            for (var i = 0; i < n; i++)
            {
                raw[i] = _imports[i].Trace.Current;
            }

            FullRecompute(raw);
        }
        else
        {
            // Per-import set views: inserted (ΔI⁺), deleted (ΔI⁻), the integral
            // I, the survivors I∖ΔI⁺, and the pre-tick edges I_old = survivors∪ΔI⁻.
            var inserted = new ZSet<TRow, Z64>[n];
            var deleted = new ZSet<TRow, Z64>[n];
            var integral = new ZSet<TRow, Z64>[n];
            var surviving = new ZSet<TRow, Z64>[n];
            var old = new ZSet<TRow, Z64>[n];
            var hasDeletion = false;
            for (var i = 0; i < n; i++)
            {
                var delta = _imports[i].Outer.Current;
                inserted[i] = AsSet(delta);
                deleted[i] = NegativePartAsSet(delta);
                integral[i] = AsSet(_imports[i].Trace.Current);
                surviving[i] = SetDifference(integral[i], inserted[i]);
                old[i] = SetUnion(surviving[i], deleted[i]);
                hasDeletion |= !deleted[i].IsEmpty;
            }

            if (hasDeletion)
            {
                DredDelete(deleted, old, surviving);
            }

            InsertExtend(inserted, integral, surviving);
        }

        _output.SetCurrent(_r - previousResult);
    }

    // R₀ = ∅; Rₙ₊₁ = distinct(base(I) ∪ step(I, Rₙ)); stop at the first fixpoint.
    private void FullRecompute(ZSet<TRow, Z64>[] importValues)
    {
        var r = ZSet<TRow, Z64>.Empty;
        for (var i = 0; i < _maxIterations; i++)
        {
            var next = Evaluate(r, importValues, withBase: true);
            if (next.Equals(r))
            {
                _r = r;
                return;
            }

            r = next;
        }

        throw new InvalidOperationException(
            $"recursive fixpoint did not converge after {_maxIterations} iterations");
    }

    // Semi-naive extension of the preserved R by this tick's insertions.
    private void InsertExtend(ZSet<TRow, Z64>[] inserted, ZSet<TRow, Z64>[] integral, ZSet<TRow, Z64>[] surviving)
    {
        // Seed: rows newly derived from R by the inserted inputs, one term per
        // occurrence of an input.
        var frontier = SetDifference(
            Change(new(_r, surviving), new(_r, integral), new(ZSet<TRow, Z64>.Empty, inserted)),
            _r);

        // Iterate: what the frontier derives against the full integral, one term
        // per occurrence of the self-reference (Δ ⋈ R ∪ R ⋈ Δ for R ⋈ R).
        for (var i = 0; i < _maxIterations; i++)
        {
            if (frontier.IsEmpty)
            {
                return;
            }

            var before = _r;
            _r = SetUnion(_r, frontier);
            frontier = SetDifference(
                Change(new(before, integral), new(_r, integral), new(frontier, _unchanged)),
                _r);
        }

        throw new InvalidOperationException(
            $"recursive fixpoint did not converge after {_maxIterations} iterations");
    }

    // Delete-and-Re-Derive: bring R from the fixpoint over I_old to the fixpoint
    // over the surviving edges, incrementally.
    private void DredDelete(ZSet<TRow, Z64>[] deleted, ZSet<TRow, Z64>[] old, ZSet<TRow, Z64>[] surviving)
    {
        // Over-delete: every R-tuple with a derivation that uses a deleted input,
        // propagated transitively through the old state (tentatively removed).
        // The seed is the change of the body from the surviving inputs to the old
        // ones, one term per occurrence of an input; the propagation binds the
        // over-deleted rows to one occurrence of the self-reference at a time and
        // all of R to the others — a superset, which re-derivation corrects.
        var overDeleted = ZSet<TRow, Z64>.Empty;
        var frontier = SetIntersection(
            Change(new(_r, surviving), new(_r, old), new(ZSet<TRow, Z64>.Empty, deleted)),
            _r);
        for (var i = 0; i < _maxIterations; i++)
        {
            frontier = SetDifference(frontier, overDeleted);
            if (frontier.IsEmpty)
            {
                break;
            }

            overDeleted = SetUnion(overDeleted, frontier);
            frontier = SetIntersection(Change(new(_r, old), new(_r, old), new(frontier, _unchanged)), _r);
            if (i == _maxIterations - 1)
            {
                throw new InvalidOperationException(
                    $"recursive over-deletion did not converge after {_maxIterations} iterations");
            }
        }

        // Re-derive: over-deleted tuples still reachable from the survivors via
        // surviving edges are restored.
        var survivors = SetDifference(_r, overDeleted);
        var rederived = ZSet<TRow, Z64>.Empty;
        var rfront = SetIntersection(Evaluate(survivors, surviving, withBase: true), overDeleted);
        for (var i = 0; i < _maxIterations; i++)
        {
            rfront = SetDifference(rfront, rederived);
            if (rfront.IsEmpty)
            {
                break;
            }

            rederived = SetUnion(rederived, rfront);
            rfront = SetIntersection(
                Evaluate(SetUnion(survivors, rederived), surviving, withBase: false), overDeleted);
            if (i == _maxIterations - 1)
            {
                throw new InvalidOperationException(
                    $"recursive re-derivation did not converge after {_maxIterations} iterations");
            }
        }

        _r = SetUnion(survivors, rederived);
    }

    // The body over whole relations: every port reads its source's value, the
    // self-reference `self` and import i `importValues[i]`. As a set: base ∪ step,
    // or step alone.
    private ZSet<TRow, Z64> Evaluate(ZSet<TRow, Z64> self, ZSet<TRow, Z64>[] importValues, bool withBase)
    {
        var all = new Values(self, importValues);
        foreach (var port in _ports)
        {
            port.Port.SetCurrent(all.Of(port.Source));
        }

        Fire();
        return AsSet(withBase ? _baseStream.Current + _stepStream.Current : _stepStream.Current);
    }

    // The rows F(high) adds to F(low), as a set, where high = low ∪ delta per
    // source: one pass per occurrence k whose source changes, binding k to the
    // delta, the occurrences before k to high, those after k to low, and k's
    // union alternatives to ∅. (With low = high, each pass binds the others to
    // the same whole relation: the rows with a derivation that uses the delta.)
    private ZSet<TRow, Z64> Change(Values low, Values high, Values delta)
    {
        // The terms' non-empty outputs; usually one (a linear step), so it is
        // collapsed to a set as it is, without summing into a copy first.
        _parts.Clear();
        for (var k = 0; k < _ports.Length; k++)
        {
            var d = delta.Of(_ports[k].Source);
            if (d.IsEmpty)
            {
                continue;
            }

            var alternative = _alternative[k];
            for (var j = 0; j < _ports.Length; j++)
            {
                var value = j == k ? d
                    : alternative[j] ? ZSet<TRow, Z64>.Empty
                    : (j < k ? high : low).Of(_ports[j].Source);
                _ports[j].Port.SetCurrent(value);
            }

            Fire();
            if (!_baseStream.Current.IsEmpty)
            {
                _parts.Add(_baseStream.Current);
            }

            if (!_stepStream.Current.IsEmpty)
            {
                _parts.Add(_stepStream.Current);
            }
        }

        return _parts.Count switch
        {
            0 => ZSet<TRow, Z64>.Empty,
            1 => AsSet(_parts[0]),
            _ => Support(_parts),
        };
    }

    // The rows with a positive weight in any of the parts, each once.
    private static ZSet<TRow, Z64> Support(List<ZSet<TRow, Z64>> parts)
    {
        var builder = new ZSetBuilder<TRow, Z64>();
        foreach (var part in parts)
        {
            foreach (var (row, w) in part)
            {
                if (Z64.IsPositive(w))
                {
                    builder.Add(row, Z64.One);
                }
            }
        }

        return AsSet(builder.Build());
    }

    private void Fire()
    {
        foreach (var op in _body)
        {
            op.Step();
        }
    }

    private static ZSet<TRow, Z64> AsSet(ZSet<TRow, Z64> z)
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

    // Deleted rows (negative weight in the signed delta) as a positive set.
    private static ZSet<TRow, Z64> NegativePartAsSet(ZSet<TRow, Z64> z)
    {
        if (z.IsEmpty)
        {
            return z;
        }

        var builder = new ZSetBuilder<TRow, Z64>();
        foreach (var (row, w) in z)
        {
            if (w.Value < 0)
            {
                builder.Add(row, Z64.One);
            }
        }

        return builder.Build();
    }

    // A ∪ B as sets.
    private static ZSet<TRow, Z64> SetUnion(ZSet<TRow, Z64> a, ZSet<TRow, Z64> b) => AsSet(a + b);

    // A − B as sets: positive-weight rows of A absent (zero-weight) from B.
    private static ZSet<TRow, Z64> SetDifference(ZSet<TRow, Z64> a, ZSet<TRow, Z64> b)
    {
        if (a.IsEmpty)
        {
            return a;
        }

        var builder = new ZSetBuilder<TRow, Z64>();
        foreach (var (row, w) in a)
        {
            if (Z64.IsPositive(w) && !Z64.IsPositive(b.WeightOf(row)))
            {
                builder.Add(row, Z64.One);
            }
        }

        return builder.Build();
    }

    // A ∩ B as sets: positive-weight rows of A that are also positive in B.
    private static ZSet<TRow, Z64> SetIntersection(ZSet<TRow, Z64> a, ZSet<TRow, Z64> b)
    {
        if (a.IsEmpty || b.IsEmpty)
        {
            return ZSet<TRow, Z64>.Empty;
        }

        var builder = new ZSetBuilder<TRow, Z64>();
        foreach (var (row, w) in a)
        {
            if (Z64.IsPositive(w) && Z64.IsPositive(b.WeightOf(row)))
            {
                builder.Add(row, Z64.One);
            }
        }

        return builder.Build();
    }

    private static bool AnyWeightMagnitudeAboveOne(ZSet<TRow, Z64> z)
    {
        foreach (var (_, w) in z)
        {
            if (w.Value is > 1 or < -1)
            {
                return true;
            }
        }

        return false;
    }

    public async ValueTask SaveAsync(ISnapshotWriter writer, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(writer);
        EnsureSnapshottable();

        foreach (var import in _imports)
        {
            await import.Trace.SaveAsync(writer, ImportPrefix(import.Name!), cancellationToken).ConfigureAwait(false);
        }

        await _resultCodec!.SaveAsync(writer, ResultFileName, _r, cancellationToken).ConfigureAwait(false);
    }

    public async ValueTask LoadAsync(ISnapshotReader reader, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(reader);
        EnsureSnapshottable();

        foreach (var import in _imports)
        {
            await import.Trace.LoadAsync(reader, ImportPrefix(import.Name!), cancellationToken).ConfigureAwait(false);
        }

        _r = await _resultCodec!.LoadAsync(reader, ResultFileName, cancellationToken).ConfigureAwait(false);
    }

    public string SchemaFingerprint
    {
        get
        {
            if (!IsSnapshottable)
            {
                return string.Empty;
            }

            var sb = new StringBuilder();
            foreach (var import in _imports.OrderBy(i => i.Name, StringComparer.Ordinal))
            {
                sb.Append(import.Name).Append('=').Append(import.Trace.SchemaFingerprint).Append(';');
            }

            sb.Append("result=").Append(_resultCodec!.SchemaFingerprint);
            return sb.ToString();
        }
    }

    private bool IsSnapshottable =>
        _resultCodec is not null && _imports.All(i => i.Name is not null && i.Trace.CanSnapshot);

    private void EnsureSnapshottable()
    {
        if (!IsSnapshottable)
        {
            throw new NotSupportedException(
                "SemiNaiveFixpointOperator was constructed without snapshot codecs; supply a result codec and " +
                "name + codec for every import to enable snapshot save/load.");
        }
    }

    private static string ImportPrefix(string name) => "import_" + name;

    private sealed record Import(
        Stream<ZSet<TRow, Z64>> Outer,
        IImportTrace<TRow> Trace,
        string? Name);

    // A value per source: the self-reference's, and each import's.
    private readonly record struct Values(ZSet<TRow, Z64> Self, ZSet<TRow, Z64>[] Imports)
    {
        public ZSet<TRow, Z64> Of(int source) =>
            source == PortBinding<TRow>.SelfSource ? Self : Imports[source];
    }
}
