// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Collections.Generic;

namespace DbspNet.Sql.Parser.Ast;

/// <summary>
/// Base of every AST node produced by <see cref="Parser"/>. Nodes are
/// immutable records; equality is structural (by-value), which is useful in
/// golden-AST tests.
/// </summary>
public abstract record SqlNode;

public abstract record SqlStatement : SqlNode;

/// <param name="Properties">
/// Table-level properties from a trailing <c>WITH ('key' = 'value', …)</c> clause,
/// in source order; null when the clause is absent. The parser stays dumb about
/// which keys are meaningful — the resolver validates them (see
/// <c>Resolver.ResolveCreateTable</c>). Spelled to match Feldera's table-property
/// surface.
/// </param>
public sealed record CreateTableStatement(
    string TableName,
    IReadOnlyList<ColumnDefinition> Columns,
    IReadOnlyList<TableProperty>? Properties = null) : SqlStatement;

/// <summary>One <c>'key' = 'value'</c> pair from a <c>CREATE TABLE … WITH (…)</c> clause.</summary>
public sealed record TableProperty(string Key, string Value);

public sealed record ColumnDefinition(
    string Name,
    SqlTypeSpec Type,
    bool NotNull,
    bool PrimaryKey,
    long? Lateness = null);

/// <summary>
/// The unresolved, parser-level spelling of a type. The resolver converts
/// this into a concrete <see cref="DbspNet.Sql.TypeSystem.SqlType"/>. Keeping
/// the AST type "string-ish" lets the parser stay dumb about the type system.
/// </summary>
/// <param name="Fields">
/// For a <c>ROW(...)</c> struct spec (<see cref="Name"/> == "ROW"), the ordered
/// nested fields; null for every scalar type. The resolver flattens a ROW column
/// into dotted-name scalar leaf columns at CREATE TABLE — there is no runtime
/// struct value. See <c>docs/design-nested-types.md</c>.
/// </param>
public sealed record SqlTypeSpec(
    string Name,
    int? Parameter1 = null,
    int? Parameter2 = null,
    DbspNet.Sql.TypeSystem.IntervalQualifier? IntervalQualifier = null,
    IReadOnlyList<RowFieldSpec>? Fields = null);

/// <summary>One named field of a <c>ROW(...)</c> type spec.</summary>
public sealed record RowFieldSpec(string Name, SqlTypeSpec Type, bool Nullable);

public sealed record CreateViewStatement(
    string ViewName,
    SqlQuery Query) : SqlStatement;

/// <summary>
/// A "query expression": anything that yields a relation. Includes a
/// single <see cref="SelectStatement"/> as well as <see cref="SetOpQuery"/>
/// concatenations. Holds an optional <c>WITH</c>-clause CTE list that
/// applies to the query as a whole (including every set-op branch).
/// </summary>
public abstract record SqlQuery(IReadOnlyList<CteDefinition> Ctes) : SqlStatement;

public sealed record SelectStatement(
    IReadOnlyList<SelectItem> Items,
    FromClause From,
    Expression? Where,
    IReadOnlyList<Expression> GroupBy,
    Expression? Having,
    IReadOnlyList<CteDefinition> Ctes,
    bool Distinct = false) : SqlQuery(Ctes);

/// <summary>Sort direction for one <see cref="SortItem"/>.</summary>
public enum SortDirection
{
    Ascending,
    Descending,
}

/// <summary>
/// Where NULLs sort relative to non-NULL values for one <see cref="SortItem"/>.
/// <see cref="Default"/> means "unspecified" — the resolver applies the
/// PostgreSQL convention (<c>ASC</c> ⇒ NULLS LAST, <c>DESC</c> ⇒ NULLS FIRST).
/// </summary>
public enum NullOrdering
{
    Default,
    NullsFirst,
    NullsLast,
}

/// <summary>One <c>ORDER BY</c> term: an expression plus its sort direction
/// and NULL ordering.</summary>
public sealed record SortItem(Expression Expression, SortDirection Direction, NullOrdering Nulls);

/// <summary>
/// A query expression with a trailing <c>ORDER BY</c> and/or
/// <c>LIMIT</c>/<c>OFFSET</c>/<c>FETCH FIRST</c>. Wraps any inner
/// <see cref="SqlQuery"/> (a <see cref="SelectStatement"/> or
/// <see cref="SetOpQuery"/>) — these clauses bind to the whole query
/// expression per the SQL grammar. <see cref="Limit"/>/<see cref="Offset"/>
/// are null when absent (<c>LIMIT ALL</c> also yields a null limit).
/// </summary>
/// <remarks>
/// In an incremental Z-set engine row order is unobservable in the output, so
/// a bare <c>ORDER BY</c> (both <see cref="Limit"/> and <see cref="Offset"/>
/// null) is a no-op the resolver discards; <c>ORDER BY … LIMIT/OFFSET</c>
/// lowers to a <c>TopKPlan</c>.
/// </remarks>
public sealed record OrderLimitQuery(
    SqlQuery Input,
    IReadOnlyList<SortItem> OrderBy,
    long? Limit,
    long? Offset,
    IReadOnlyList<CteDefinition> Ctes) : SqlQuery(Ctes);

public enum SetOpKind
{
    /// <summary>Bag semantics: weights add (duplicates preserved).</summary>
    UnionAll,

    /// <summary>Set semantics: bag union followed by dedup.</summary>
    Union,

    /// <summary>Set semantics: rows present in every branch (dedup'd).</summary>
    Intersect,

    /// <summary>Set semantics: rows in the first branch not in any subsequent branch (dedup'd).</summary>
    Except,
}

/// <summary>
/// A set-operation query: <c>q₁ OP q₂ [OP q₃ …]</c> where OP is
/// <c>UNION [ALL]</c>, <c>INTERSECT</c>, or <c>EXCEPT</c>. Branches are
/// flat (same-kind chains collapse to a single N-branch node). Every
/// branch must have the same arity; per-column types are unified at
/// resolution. UNION-ALL uses bag semantics; the other kinds use set
/// semantics (dedup applied).
/// </summary>
public sealed record SetOpQuery(
    SetOpKind Kind,
    IReadOnlyList<SqlQuery> Branches,
    IReadOnlyList<CteDefinition> Ctes) : SqlQuery(Ctes);

/// <summary>
/// A single CTE. When <see cref="IsRecursive"/> is true, the CTE body may
/// reference itself by <see cref="Name"/>; the resolver partitions the
/// query's UNION ALL branches into base cases (non-self-referencing) and
/// recursive cases and produces a <c>RecursiveCtePlan</c>. A
/// <c>WITH RECURSIVE</c> clause sets this flag on every CTE in the clause
/// (self-reference is then allowed but not required for each).
/// </summary>
public sealed record CteDefinition(string Name, SqlQuery Query, bool IsRecursive = false);

public abstract record SelectItem;

public record ExpressionSelectItem(Expression Expression, string? Alias) : SelectItem;

/// <summary>
/// <c>*</c> (unqualified) when <see cref="TableQualifier"/> is null, or
/// <c>t.*</c> when set.
/// </summary>
public sealed record StarSelectItem(string? TableQualifier) : SelectItem
{
    /// <summary>Also the columns a bare <c>*</c> leaves out, each side's own column of a <c>USING</c> key: for a star the
    /// resolver makes, over which the query's names are looked up.</summary>
    internal bool WithOwnKeys { get; init; }
}

public abstract record FromClause;

public sealed record TableReference(string TableName, string? Alias) : FromClause;

/// <summary>
/// A subquery appearing in <c>FROM</c>: <c>FROM (SELECT …) AS t</c>. The
/// alias is required (SQL standard — without it the inner columns have no
/// referenceable qualifier). Inside the query body every column of the
/// subquery is exposed qualified by <see cref="Alias"/>.
/// </summary>
public sealed record DerivedTableReference(SqlQuery Query, string Alias) : FromClause;

/// <summary>
/// A windowing table-valued function in <c>FROM</c> position —
/// <c>TABLE(TUMBLE(TABLE src, DESCRIPTOR(timecol), size))</c> or
/// <c>TABLE(HOP(TABLE src, DESCRIPTOR(timecol), slide, size))</c> (Feldera /
/// Flink streaming-windowing TVF syntax). The resolver lowers it to a window
/// assignment over <see cref="Source"/> that exposes two extra columns,
/// <c>window_start</c> and <c>window_end</c>: TUMBLE adds them with a single
/// projection (each row joins one non-overlapping window); HOP fans each row out
/// to <c>size / slide</c> overlapping windows via a <c>UNION ALL</c> of shifted
/// projections. <see cref="SizeArgs"/> is <c>[size]</c> for TUMBLE and
/// <c>[slide, size]</c> for HOP (each a constant day-time <c>INTERVAL</c>).
/// </summary>
public sealed record WindowTableFunction(
    string Kind,
    FromClause Source,
    string TimeColumn,
    IReadOnlyList<Expression> SizeArgs,
    string? Alias) : FromClause;

/// <summary>
/// A join. Exactly one of <see cref="OnCondition"/> (an <c>ON</c> predicate)
/// or <see cref="UsingColumns"/> (a <c>USING (c1, …)</c> column list) is set;
/// the parser never produces both. <c>USING</c> is resolved into an equi-join
/// on the named columns plus an output projection that merges each shared
/// column to a single unqualified copy (SQL standard).
/// </summary>
public sealed record JoinClause(
    FromClause Left,
    FromClause Right,
    JoinType Type,
    Expression? OnCondition,
    IReadOnlyList<string>? UsingColumns = null) : FromClause;

public enum JoinType
{
    Inner,
    LeftOuter,
    RightOuter,
    FullOuter,
}
