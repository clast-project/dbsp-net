// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Reflection;

namespace DbspNet.Core.Collections;

/// <summary>
/// A key that is some of a structural row's columns, in order: the key row of a join, exchange or
/// group-by over bare columns. Its <see cref="Of(StructuralRow)"/> method is the key function the
/// compiler hands an index operator, and that delegate's target tells the operator it may probe
/// its builder with the source row instead of building the key
/// (<see cref="IndexedZSetBuilder{TKey,TValue,TWeight}"/>; docs/design-tpcdi-batch1.md §8i). Most
/// rows of an indexed delta join a group that already exists, so building their keys only to find
/// that group was garbage on arrival.
/// </summary>
/// <remarks>
/// <para>The probe stands for the key row <see cref="Of(StructuralRow)"/> would build: its hash is
/// <see cref="StructuralRowHash.Of{TCells}(in TCells)"/> over the same cells (the function every
/// boxed row hash runs), and its equality is <see cref="StructuralRow.Equals(StructuralRow?)"/>'s
/// cell walk over the same cells. The key row is a plain <see cref="StructuralRow"/>, so the
/// compiler builds one of these only for the default row codec, whose <c>AdoptRow</c> is
/// <c>new StructuralRow(values)</c>.</para>
/// </remarks>
public sealed class StructuralKeyColumns
{
    private static readonly MethodInfo OfMethod =
        typeof(StructuralKeyColumns).GetMethod(nameof(Of), [typeof(StructuralRow)])!;

    private readonly int[] _columns;

    public StructuralKeyColumns(int[] columns)
    {
        ArgumentNullException.ThrowIfNull(columns);
        _columns = columns;
    }

    private static readonly AsyncLocal<bool?> ProbeOverride = new();

    /// <summary>Whether an index operator built now probes with the source row: always, except
    /// under a test's <see cref="UseProbe"/>. Read once, when the operator is built.</summary>
    internal static bool ProbeEnabled => ProbeOverride.Value ?? true;

    /// <summary>Tests: operators built in the current async context until disposed probe
    /// (<paramref name="on"/>) or build every key.</summary>
    internal static IDisposable UseProbe(bool on)
    {
        var previous = ProbeOverride.Value;
        ProbeOverride.Value = on;
        return new Restore(previous);
    }

    private sealed class Restore(bool? previous) : IDisposable
    {
        public void Dispose() => ProbeOverride.Value = previous;
    }

    /// <summary>The key row: the source row's key cells, by reference.</summary>
    public StructuralRow Of(StructuralRow row)
    {
        var columns = _columns;
        var values = new object?[columns.Length];
        for (var i = 0; i < columns.Length; i++)
        {
            values[i] = row[columns[i]];
        }

        return new StructuralRow(values);
    }

    /// <summary>The key columns a key function projects, when it is <see cref="Of(StructuralRow)"/>
    /// of an instance and probing is on; else null (build the key).</summary>
    internal static StructuralKeyColumns? Of(Delegate keyOf) =>
        ProbeEnabled && keyOf.Target is StructuralKeyColumns k && keyOf.Method == OfMethod ? k : null;

    /// <summary><see cref="StructuralRow.GetHashCode"/> of the key row <paramref name="row"/>
    /// would give.</summary>
    internal int HashOf(StructuralRow row) =>
        StructuralRowHash.Narrow(StructuralRowHash.Of(new ProjectedCells(row, _columns)));

    /// <summary>Whether <paramref name="key"/> equals the key row <paramref name="row"/> would
    /// give, as <see cref="StructuralRow.Equals(StructuralRow?)"/> decides it (the caller has
    /// already matched the hash).</summary>
    internal bool Matches(StructuralRow key, StructuralRow row)
    {
        if (key.GetType() != typeof(StructuralRow))
        {
            // Not a key this projection built (no builder mixes them today): compare as a row.
            return key.Equals(Of(row));
        }

        var columns = _columns;
        if (key.Count != columns.Length)
        {
            return false;
        }

        for (var i = 0; i < columns.Length; i++)
        {
            if (!Equals(key[i], row[columns[i]]))
            {
                return false;
            }
        }

        return true;
    }

    /// <summary><see cref="Of(StructuralRow)"/>, with the hash <see cref="HashOf"/> already gave.</summary>
    internal StructuralRow Of(StructuralRow row, int hash)
    {
        var columns = _columns;
        var values = new object?[columns.Length];
        for (var i = 0; i < columns.Length; i++)
        {
            values[i] = row[columns[i]];
        }

        return new StructuralRow(values, hash);
    }
}
