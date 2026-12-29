// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System;
using System.Collections.Generic;
using System.Linq;

namespace DbspNet.Sql.Plan;

/// <summary>
/// The tables a column is found under, as <c>t.c</c> and <c>t.*</c>. Of a table's column that is its alias, or its name
/// without one, and a string converts to it.
/// <para>A key of <c>JOIN ... USING</c> is one column by its bare name and in <c>*</c>, and a column of each side by
/// their names, which are other values where the join pads a side or casts its key. So the merged column is found under
/// the sides it is a copy of (both of an inner join, none of a full one), and a side it is no copy of has a column of
/// its own, which only that side's name finds. A query that reads no such column does not carry it: the merged column
/// knows the names it lacks (<see cref="Uncarried"/>), and a read of one is a <see cref="UncarriedKeyException"/>, never
/// an unknown name, which would be looked up in the enclosing query.</para>
/// <para>It only guides name lookup, so a <see cref="PlanFingerprint"/> leaves it out.</para>
/// </summary>
public sealed class ColumnQualifier : IEquatable<ColumnQualifier>
{
    // No name of a query holds it: identifiers come from the lexer, which reads no NUL.
    private const char Unspellable = '\0';

    private readonly string[] _tables;
    private readonly int[] _places; // of a USING key in each of _tables, else empty
    private readonly string[] _uncarried;

    private ColumnQualifier(
        IEnumerable<string> tables, IEnumerable<int> places, IEnumerable<string> uncarried, string reference, bool qualifiedOnly = false) =>
        (_tables, _places, _uncarried, Reference, QualifiedOnly) = ([.. tables], [.. places], [.. uncarried], reference, qualifiedOnly);

    /// <summary>The names of tables whose own column of this key is not in the schema.</summary>
    internal IReadOnlyList<string> Uncarried => _uncarried;

    /// <summary>The names the column is found under.</summary>
    internal IReadOnlyList<string> Tables => _tables;

    /// <summary>Whether the column's bare name and <c>*</c> leave it out: a side's own column of a USING key.</summary>
    internal bool QualifiedOnly { get; }

    /// <summary>A name that finds this column and no other of a FROM, for a reference that is made, not read.</summary>
    internal string Reference { get; }

    public static implicit operator ColumnQualifier?(string? table) => table is null ? null : new([table], [], [], table);

    /// <summary>The merged column of the USING keys <paramref name="left"/> and <paramref name="right"/>: a copy of the
    /// columns <paramref name="copyOf"/>, and what <paramref name="uncarried"/> names is not in the schema.</summary>
    internal static ColumnQualifier Merged(
        ColumnQualifier? left, ColumnQualifier? right, List<(string Table, int Place)> copyOf, List<string> uncarried) =>
        new(copyOf.Select(static t => t.Table), copyOf.Select(static t => t.Place), uncarried,
            copyOf.Count > 0 ? copyOf[0].Table : $"{Unspellable}{left?.Reference}{Unspellable}{right?.Reference}");

    /// <summary>A side's own column of a USING key.</summary>
    internal static ColumnQualifier OwnKey(IReadOnlyList<(string Table, int Place)> tables) =>
        new(tables.Select(static t => t.Table), tables.Select(static t => t.Place), [], tables[0].Table, qualifiedOnly: true);

    /// <summary>The position of a USING key among the columns of <paramref name="table"/>, which the join takes it from; null for
    /// another column, which stands behind those that stand before it in the table.</summary>
    internal int? PlaceIn(string table) =>
        Array.IndexOf(_tables, table) is >= 0 and var i && i < _places.Length ? _places[i] : null;

    /// <summary>Whether <c>table.c</c> finds the column.</summary>
    internal bool Finds(string table) => Array.IndexOf(_tables, table) >= 0 || Reference == table;

    /// <summary>Whether <paramref name="table"/> has a column of this key that is not in the schema.</summary>
    internal bool Lacks(string table) => Array.IndexOf(_uncarried, table) >= 0;

    /// <summary>A reference as a message shows it.</summary>
    internal static string Show(string? table, string column) =>
        string.IsNullOrEmpty(table) || table[0] == Unspellable ? column : table + "." + column;

    public bool Equals(ColumnQualifier? other) =>
        other is not null && QualifiedOnly == other.QualifiedOnly && Reference == other.Reference
        && _tables.AsSpan().SequenceEqual(other._tables) && _places.AsSpan().SequenceEqual(other._places)
        && _uncarried.AsSpan().SequenceEqual(other._uncarried);

    public override bool Equals(object? obj) => Equals(obj as ColumnQualifier);

    public override int GetHashCode() => StringComparer.Ordinal.GetHashCode(Reference);

    public override string ToString() => string.Join(",", _tables);
}

/// <summary>
/// A query read a side's own column of a USING key, which its FROM does not carry. <see cref="Resolver.Resolve"/> starts
/// over with the column carried, so it is not seen outside, and no <c>catch (ResolveException)</c> takes it for a name
/// that is not there.
/// </summary>
internal sealed class UncarriedKeyException(string table, string column)
    : Exception($"the key '{table}.{column}' of JOIN ... USING is not carried")
{
    public (string Table, string Column) Key { get; } = (table, column);
}
