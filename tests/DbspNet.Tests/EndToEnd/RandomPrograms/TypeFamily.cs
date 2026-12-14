// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using Clast.DatabaseDecimal;
using Clast.DatabaseDecimal.Text;
using Clast.DatabaseDecimal.Values;
using DbspNet.Sql.TypeSystem;

namespace DbspNet.Tests.EndToEnd.RandomPrograms;

/// <summary>
/// One column-type family of the random-program generator (docs/design-robustness.md, Phase 1).
/// Every family has the same four tables, typed by the family:
/// <code>
///   a (k INT, x X, y Y, z INT)                       -- every column nullable
///   b (k INT, x X, w INT)                            -- every column nullable
///   c (k INT NOT NULL, x X NOT NULL)                 -- the NOT NULL contract (row C)
///   d (k INT, x X) WITH ('append_only' = 'true')     -- the append_only contract (row B)
/// </code>
/// <see cref="X"/> and <see cref="Y"/> are the family's types (the same type, or two related ones:
/// DECIMAL(9,2) and DECIMAL(12,4); DATE and TIMESTAMP; INT and BIGINT). A family supplies value
/// domains (small, so keys collide and groups form), SQL literals, and predicate and scalar
/// expression templates over a pair of column references.
/// </summary>
internal sealed class TypeFamily
{
    public required string Name { get; init; }

    public required string X { get; init; }

    public required string Y { get; init; }

    /// <summary>Canonical cell values of an x column (the CLR value the engine stores, never null).</summary>
    public required object[] XValues { get; init; }

    /// <summary>Canonical cell values of the y column (never null).</summary>
    public required object[] YValues { get; init; }

    /// <summary>SQL literals of type X (for comparisons, IN-lists, CASE arms).</summary>
    public required string[] XLiterals { get; init; }

    /// <summary>SQL literals of type Y.</summary>
    public required string[] YLiterals { get; init; }

    /// <summary>Boolean expressions over (x, y) column references of types (X, Y).</summary>
    public required Func<Random, string, string, string>[] Predicates { get; init; }

    /// <summary>Scalar expressions over (x, y) column references of types (X, Y).</summary>
    public required Func<Random, string, string, string>[] Expressions { get; init; }

    /// <summary>Comparisons between two X-typed references (join residuals).</summary>
    public required Func<Random, string, string, string>[] XPairPredicates { get; init; }

    /// <summary>Whether X and Y can be ORDER BY keys and MIN/MAX arguments.</summary>
    public bool Orderable { get; init; } = true;

    /// <summary>X can order a RANGE window (an integer or temporal type).</summary>
    public bool RangeOrderable { get; init; }

    /// <summary>The Y column is numeric: SUM/AVG over it are generated.</summary>
    public bool SummableY { get; init; }

    /// <summary>Why a family keeps a value out of <see cref="YValues"/> (documentation only).</summary>
    public string? DomainNote { get; init; }

    /// <summary>The dialect the family's programs compile under (every engine and the batch oracle).</summary>
    public SqlDialect Dialect { get; init; }

    /// <summary>
    /// A tick may hold several rows that raise different data errors, and which one an engine (or a
    /// parallel worker) meets first is not defined, so the engines may disagree on the error: each
    /// must still fail at the same tick with only recognized data errors
    /// (<see cref="ProgramOracle.AgreedError"/>). The <see cref="Edge"/> families; the others keep
    /// the strict rule (one type and message everywhere), which catches an unrelated failure
    /// beside the expected one. The same families also let the optimized plan decide an error
    /// whose evaluation order the optimizer picks (ProgramOracle); the others don't.
    /// </summary>
    public bool MixedErrors { get; init; }

    public string[] Ddl =>
    [
        $"CREATE TABLE a (k INT, x {X}, y {Y}, z INT)",
        $"CREATE TABLE b (k INT, x {X}, w INT)",
        $"CREATE TABLE c (k INT NOT NULL, x {X} NOT NULL)",
        $"CREATE TABLE d (k INT, x {X}) WITH ('append_only' = 'true')",
    ];

    public static readonly TypeFamily[] All =
    [
        Int(), Varchar(), Decimal(), Double(), Temporal(), Boolean(),
    ];

    /// <summary>
    /// The data-error families (docs/design-data-errors.md, the gate): boundary values and the
    /// expressions that raise on them (overflow, a zero divisor, a failed cast, a DATE or TIMESTAMP
    /// past 0001–9999, malformed JSON, a bad pattern), each under both dialects. Every program must
    /// end in a value equal to the batch oracle's, a NULL that TRY_CAST, SAFE_CAST or DIV_NULL
    /// gives, or one recognized data error raised by every engine at the same tick. Run by the
    /// engine oracle only: the DuckDB comparison is for SQL semantics, and these programs are
    /// about errors, whose texts are ours.
    /// </summary>
    public static readonly TypeFamily[] Edge =
    [
        EdgeText(SqlDialect.Default), EdgeText(SqlDialect.Feldera),
        EdgeTime(SqlDialect.Default), EdgeTime(SqlDialect.Feldera),
        EdgeDecimal(SqlDialect.Default), EdgeDecimal(SqlDialect.Feldera),
    ];

    /// <summary>
    /// The families of the gate's ingest family (docs/design-data-errors.md): every plain family, whose
    /// streams then carry Arrow batches and <c>object?[]</c> pushes with planted ingest errors, and
    /// <c>ingest-time</c>, the one family with a TIME column (TIME outside a day is a row error). Not in
    /// <see cref="All"/>: the other oracles keep their families.
    /// </summary>
    public static readonly TypeFamily[] Ingest = [.. All, IngestTime()];

    public static TypeFamily ByName(string name) =>
        All.Concat(Edge).Concat(Ingest).FirstOrDefault(f => f.Name == name) ?? throw new ArgumentException($"no type family '{name}'", nameof(name));

    private static string DialectSuffix(SqlDialect d) => d == SqlDialect.Feldera ? "-feldera" : "";

    private static T Pick<T>(Random r, T[] xs) => xs[r.Next(xs.Length)];

    private static string Cmp(Random r) => Pick(r, ["=", "<>", "<", "<=", ">", ">="]);

    // ---- int: INT and BIGINT (the old generator's ground, under the new oracles) ----

    private static TypeFamily Int()
    {
        var lits = new[] { "-1", "0", "1", "2", "3", "5" };
        return new TypeFamily
        {
            Name = "int",
            RangeOrderable = true,
            X = "INT",
            Y = "BIGINT",
            XValues = [-1, 0, 1, 2, 3, 4, int.MaxValue],
            YValues = [-3L, 0L, 1L, 2L, 7L, 1L << 40],
            XLiterals = lits,
            YLiterals = lits,
            SummableY = true,
            Predicates =
            [
                (r, x, y) => $"{x} {Cmp(r)} {Pick(r, lits)}",
                (r, x, y) => $"{x} {Cmp(r)} {y}",
                (r, x, y) => $"{x} + {y} > {Pick(r, lits)}",
                (r, x, y) => $"{x} IN ({Pick(r, lits)}, {Pick(r, lits)})",
                (r, x, y) => $"{x} BETWEEN {Pick(r, lits)} AND {Pick(r, lits)}",
                (r, x, y) => $"{y} % 2 = 0",
            ],
            Expressions =
            [
                (r, x, y) => $"{x} + {y}",
                (r, x, y) => $"{x} * {Pick(r, lits)}",
                (r, x, y) => $"{y} - {x}",
                (r, x, y) => $"{y} / NULLIF({x}, 0)",
                (r, x, y) => $"ABS({x})",
                (r, x, y) => $"-{y}",
                (r, x, y) => $"GREATEST({x}, {y})",
                (r, x, y) => $"CAST({x} AS VARCHAR)",
                (r, x, y) => $"CAST({y} AS DOUBLE)",
            ],
            XPairPredicates =
            [
                (r, p, q) => $"{p} {Cmp(r)} {q}",
                (r, p, q) => $"{p} + {q} > {Pick(r, lits)}",
            ],
        };
    }

    // ---- VARCHAR: UTF-8 cells — multi-byte, combining marks, case pairs, LIKE metacharacters ----

    private static TypeFamily Varchar()
    {
        string[] values = ["", "a", "A", "ab", "aB", "b", "é", "É", "é", "日本", "🙂x", " a ", "a%b", "_"];
        var lits = new[] { "''", "'a'", "'A'", "'ab'", "'b'", "'é'", "'日本'", "'🙂x'", "' a '", "'a%b'" };
        return new TypeFamily
        {
            Name = "varchar",
            X = "VARCHAR",
            Y = "VARCHAR",
            XValues = values,
            YValues = values,
            XLiterals = lits,
            YLiterals = lits,
            Predicates =
            [
                (r, x, y) => $"{x} {Cmp(r)} {Pick(r, lits)}",
                (r, x, y) => $"{x} {Cmp(r)} {y}",
                (r, x, y) => $"{x} {Pick(r, ["LIKE", "NOT LIKE", "ILIKE"])} {Pick(r, ["'a%'", "'%b'", "'_'", "'%é%'", "'a\\%b' ESCAPE '\\'"])}",
                (r, x, y) => $"LENGTH({x}) {Cmp(r)} {r.Next(0, 3)}",
                (r, x, y) => $"UPPER({x}) = UPPER({y})",
                (r, x, y) => $"POSITION('a' IN {x}) > 0",
                (r, x, y) => $"{x} IN ({Pick(r, lits)}, {Pick(r, lits)})",
                (r, x, y) => $"{x} BETWEEN {Pick(r, lits)} AND {Pick(r, lits)}",
                (r, x, y) => $"TRIM({x}) = {Pick(r, lits)}",
                (r, x, y) => $"REGEXP_LIKE({x}, '^[ab]')",
                (r, x, y) => $"{x} SIMILAR TO '(a|b)%'",
            ],
            Expressions =
            [
                (r, x, y) => $"{x} || {y}",
                (r, x, y) => $"CONCAT({x}, {y})",
                (r, x, y) => $"CONCAT_WS('-', {x}, {y})",
                (r, x, y) => $"UPPER({x})",
                (r, x, y) => $"LOWER({y})",
                (r, x, y) => $"LENGTH({x})",
                (r, x, y) => $"SUBSTRING({x}, 2, 2)",
                (r, x, y) => $"TRIM({y})",
                (r, x, y) => $"REPLACE({x}, 'a', 'zz')",
                (r, x, y) => $"COALESCE({x}, {y}, 'none')",
                (r, x, y) => $"MD5({x})",
                (r, x, y) => $"REGEXP_REPLACE({x}, 'a', 'Q')",
                (r, x, y) => $"GREATEST({x}, {y})",
            ],
            XPairPredicates =
            [
                (r, p, q) => $"{p} {Cmp(r)} {q}",
                (r, p, q) => $"LOWER({p}) = LOWER({q})",
                (r, p, q) => $"LENGTH({p}) < LENGTH({q})",
            ],
        };
    }

    // ---- DECIMAL(p,s): two scales, so x = y and x + y cross a rescale ----

    private static Decimal128 Dec(string text, int precision, int scale) =>
        DecimalText.ParseDecimal128(text.AsSpan(), DecimalType.Numeric(precision, scale));

    private static TypeFamily Decimal()
    {
        var xs = new[] { "-12.50", "-0.01", "0.00", "0.10", "1.00", "1.25", "2.50", "99.99", "1234567.89" };
        var ys = new[] { "-3.0000", "0.0000", "0.3333", "1.2500", "2.0000", "7.5000", "12345678.1234" };
        var lits = new[] { "0", "1.25", "-0.01", "2.5", "100", "0.333" };
        return new TypeFamily
        {
            Name = "decimal",
            X = "DECIMAL(9,2)",
            Y = "DECIMAL(12,4)",
            XValues = [.. xs.Select(s => (object)Dec(s, 9, 2))],
            YValues = [.. ys.Select(s => (object)Dec(s, 12, 4))],
            XLiterals = ["CAST(1.25 AS DECIMAL(9,2))", "CAST(0 AS DECIMAL(9,2))", "CAST(-0.01 AS DECIMAL(9,2))", "CAST(99.99 AS DECIMAL(9,2))"],
            YLiterals = ["CAST(1.25 AS DECIMAL(12,4))", "CAST(0 AS DECIMAL(12,4))", "CAST(0.3333 AS DECIMAL(12,4))"],
            SummableY = true,
            Predicates =
            [
                (r, x, y) => $"{x} {Cmp(r)} {Pick(r, lits)}",
                (r, x, y) => $"{x} {Cmp(r)} {y}",
                (r, x, y) => $"{x} + {y} {Cmp(r)} {Pick(r, lits)}",
                (r, x, y) => $"{x} IN (1.25, 2.5, 0)",
                (r, x, y) => $"ABS({x}) >= {y}",
                (r, x, y) => $"{y} BETWEEN {Pick(r, lits)} AND {Pick(r, lits)}",
                (r, x, y) => $"ROUND({y}, 2) = {x}",
            ],
            Expressions =
            [
                (r, x, y) => $"{x} + {y}",
                (r, x, y) => $"{x} - {y}",
                (r, x, y) => $"{x} * {y}",
                (r, x, y) => $"{x} * 3",
                (r, x, y) => $"{x} / NULLIF({y}, 0)",
                (r, x, y) => $"{y} / 3",
                (r, x, y) => $"ROUND({y}, {r.Next(0, 3)})",
                (r, x, y) => $"ABS({x})",
                (r, x, y) => $"FLOOR({y})",
                (r, x, y) => $"CEIL({x})",
                (r, x, y) => $"-{x}",
                (r, x, y) => $"SIGN({y})",
                (r, x, y) => $"GREATEST({x}, {y})",
                (r, x, y) => $"CAST({x} AS DOUBLE)",
                (r, x, y) => $"CAST({y} AS DECIMAL(9,2))",
                (r, x, y) => $"CAST({x} AS BIGINT)",
                (r, x, y) => $"CAST({x} AS VARCHAR)",
            ],
            XPairPredicates =
            [
                (r, p, q) => $"{p} {Cmp(r)} {q}",
                (r, p, q) => $"{p} + {q} > 1",
            ],
        };
    }

    // ---- DOUBLE: x carries the IEEE corners (NaN, ±Infinity, -0.0); y is finite and dyadic ----

    private static TypeFamily Double()
    {
        var lits = new[] { "0.0", "0.5", "-1.5", "2.25", "1e300" };
        return new TypeFamily
        {
            Name = "double",
            X = "DOUBLE",
            Y = "DOUBLE",
            XValues = [0.0, -0.0, 0.5, -1.5, 2.25, 3.0, 1e300, double.NaN, double.PositiveInfinity, double.NegativeInfinity],
            YValues = [0.0, 0.5, -1.5, 2.25, 3.0, 1024.0, -0.25],
            XLiterals = lits,
            YLiterals = lits,
            SummableY = true,
            DomainNote =
                "y has only finite dyadic values so SUM/AVG over it are exact in any order; "
                + "x carries NaN, ±Infinity and -0.0 and is never summed.",
            Predicates =
            [
                (r, x, y) => $"{x} {Cmp(r)} {Pick(r, lits)}",
                (r, x, y) => $"{x} {Cmp(r)} {y}",
                (r, x, y) => $"{x} <> {x}",
                (r, x, y) => $"{x} = 0.0",
                (r, x, y) => $"{x} + {y} > 0",
                (r, x, y) => $"{x} IN (0.0, 0.5, 3.0)",
                (r, x, y) => $"{y} BETWEEN -1 AND 3",
            ],
            Expressions =
            [
                (r, x, y) => $"{x} + {y}",
                (r, x, y) => $"{x} * {y}",
                (r, x, y) => $"{x} / NULLIF({y}, 0)",
                (r, x, y) => $"{y} / {x}",
                (r, x, y) => $"FLOOR({x})",
                (r, x, y) => $"ABS({x})",
                (r, x, y) => $"-{x}",
                (r, x, y) => $"SQRT(ABS({y}))",
                (r, x, y) => $"ROUND({y}, 1)",
                (r, x, y) => $"POWER({y}, 2)",
                (r, x, y) => $"GREATEST({x}, {y})",
                (r, x, y) => $"CAST({x} AS VARCHAR)",
                (r, x, y) => $"CAST({y} AS INT)",
                (r, x, y) => $"SIGN({x})",
            ],
            XPairPredicates =
            [
                (r, p, q) => $"{p} {Cmp(r)} {q}",
                (r, p, q) => $"{p} + {q} > 1",
            ],
        };
    }

    // ---- DATE / TIMESTAMP, with INTERVAL arithmetic in the expressions ----

    private static TypeFamily Temporal()
    {
        var dates = new[] { "1969-12-31", "1970-01-01", "2000-02-29", "2023-01-31", "2024-12-31", "1900-03-01" };
        var stamps = new[]
        {
            "1969-12-31 23:59:59.999999", "1970-01-01 00:00:00", "2000-02-29 12:00:00",
            "2023-01-31 23:00:00.5", "2024-12-31 23:59:59", "2000-02-29 00:00:00",
        };
        var dateLits = dates.Select(d => $"DATE '{d}'").ToArray();
        var stampLits = stamps.Select(t => $"TIMESTAMP '{t}'").ToArray();
        return new TypeFamily
        {
            Name = "temporal",
            RangeOrderable = true,
            X = "DATE",
            Y = "TIMESTAMP",
            XValues = [.. dates.Select(d => (object)Date32.Parse(d))],
            YValues = [.. stamps.Select(t => (object)Timestamp.Parse(t))],
            XLiterals = dateLits,
            YLiterals = stampLits,
            Predicates =
            [
                (r, x, y) => $"{x} {Cmp(r)} {Pick(r, dateLits)}",
                (r, x, y) => $"{y} {Cmp(r)} {Pick(r, stampLits)}",
                (r, x, y) => $"CAST({y} AS DATE) {Cmp(r)} {x}",
                (r, x, y) => $"EXTRACT(YEAR FROM {x}) = 2000",
                (r, x, y) => $"{y} - INTERVAL '1' DAY > CAST({x} AS TIMESTAMP)",
                (r, x, y) => $"{x} BETWEEN {Pick(r, dateLits)} AND {Pick(r, dateLits)}",
                (r, x, y) => $"{x} + INTERVAL '1' MONTH > {Pick(r, dateLits)}",
            ],
            Expressions =
            [
                (r, x, y) => $"{x} + INTERVAL '{r.Next(1, 13)}' MONTH",
                (r, x, y) => $"{y} + INTERVAL '1' DAY",
                (r, x, y) => $"{y} - INTERVAL '90' MINUTE",
                (r, x, y) => $"{y} - CAST({x} AS TIMESTAMP)",
                (r, x, y) => $"EXTRACT({Pick(r, ["YEAR", "MONTH", "DAY", "DOW", "HOUR"])} FROM {y})",
                (r, x, y) => $"DATE_TRUNC('{Pick(r, ["month", "day", "year", "hour"])}', {y})",
                (r, x, y) => $"CAST({y} AS DATE)",
                (r, x, y) => $"CAST({x} AS TIMESTAMP)",
                (r, x, y) => $"DATEDIFF('day', {x}, CAST({y} AS DATE))",
                (r, x, y) => $"CAST({x} AS VARCHAR)",
                (r, x, y) => $"CAST({y} AS VARCHAR)",
                (r, x, y) => $"GREATEST({x}, CAST({y} AS DATE))",
            ],
            XPairPredicates =
            [
                (r, p, q) => $"{p} {Cmp(r)} {q}",
                (r, p, q) => $"{p} + INTERVAL '1' MONTH > {q}",
            ],
        };
    }

    // ---- The ingest family's TIME column: INT x beside a TIME y, so queries over x stay ordinary ----

    private static TypeFamily IngestTime()
    {
        var times = new[] { "00:00:00", "00:00:00.000001", "06:30:00", "12:00:00", "23:59:59.999999" };
        var lits = new[] { "-1", "0", "1", "2", "3" };
        var timeLits = new[] { "CAST('06:30:00' AS TIME)", "CAST('12:00:00' AS TIME)" };
        return new TypeFamily
        {
            Name = "ingest-time",
            RangeOrderable = true,
            X = "INT",
            Y = "TIME",
            XValues = [-1, 0, 1, 2, 3],
            YValues = [.. times.Select(t => (object)Time64.Parse(t))],
            XLiterals = lits,
            YLiterals = timeLits,
            Predicates =
            [
                (r, x, y) => $"{x} {Cmp(r)} {Pick(r, lits)}",
                (r, x, y) => $"{y} {Cmp(r)} {Pick(r, timeLits)}",
                (r, x, y) => $"{y} IS NULL",
            ],
            Expressions =
            [
                (r, x, y) => $"{x} + {Pick(r, lits)}",
                (r, x, y) => $"CAST({y} AS VARCHAR)",
                (r, x, y) => y,
            ],
            XPairPredicates =
            [
                (r, p, q) => $"{p} {Cmp(r)} {q}",
            ],
        };
    }

    // ---- BOOLEAN: three-valued logic ----

    private static TypeFamily Boolean()
    {
        var lits = new[] { "TRUE", "FALSE" };
        return new TypeFamily
        {
            Name = "boolean",
            X = "BOOLEAN",
            Y = "BOOLEAN",
            XValues = [true, false],
            YValues = [true, false],
            XLiterals = lits,
            YLiterals = lits,
            Predicates =
            [
                (r, x, y) => x,
                (r, x, y) => $"NOT {x}",
                (r, x, y) => $"{x} AND {y}",
                (r, x, y) => $"{x} OR {y}",
                (r, x, y) => $"{x} IS {Pick(r, ["TRUE", "NOT TRUE", "FALSE", "NOT FALSE"])}",
                (r, x, y) => $"{x} = {y}",
                (r, x, y) => $"{x} IS DISTINCT FROM {y}",
                (r, x, y) => $"({x} AND NOT {y}) OR {y} IS NULL",
                (r, x, y) => $"{x} < {y}",
            ],
            Expressions =
            [
                (r, x, y) => $"{x} AND {y}",
                (r, x, y) => $"{x} OR NOT {y}",
                (r, x, y) => $"NOT {x}",
                (r, x, y) => $"{x} = {y}",
                (r, x, y) => $"CASE WHEN {x} THEN 1 WHEN {y} THEN 2 END",
                (r, x, y) => $"COALESCE({x}, {y})",
                (r, x, y) => $"{x} IS NOT DISTINCT FROM {y}",
                (r, x, y) => $"CAST({x} AS VARCHAR)",
            ],
            XPairPredicates =
            [
                (r, p, q) => $"{p} {Pick(r, ["=", "<>", "<", ">="])} {q}",
                (r, p, q) => $"{p} AND {q}",
            ],
        };
    }

    // ---- Data-error families (Edge): text that casts fail on, beside BIGINT at its limits ----

    private static TypeFamily EdgeText(SqlDialect dialect)
    {
        // Common values outnumber the ones that raise, so most programs run some ticks first.
        string[] xs =
        [
            "1", "2", "12", "a", "b", "1", "2", "a",
            " 12 ", "12.5", "1e3", "abc", "", "99999999999", "-0", "99.99", "123.456",
            "9999-12-31", "0001-01-01", "2024-02-30", "{\"a\":\"x\"}", "{bad", "(",
        ];
        var lits = new[] { "'1'", "'12'", "'a'", "'9999-12-31'", "'{\"a\":\"x\"}'" };
        var ylits = new[] { "0", "1", "-1", "2", "100000" };
        return new TypeFamily
        {
            Name = "edge-text" + DialectSuffix(dialect),
            Dialect = dialect,
            MixedErrors = true,
            X = "VARCHAR",
            Y = "BIGINT",
            XValues = xs,
            YValues = [0L, 1L, 2L, -1L, 7L, 0L, 1L, long.MaxValue, long.MinValue, 100_000L, 2_147_483_648L, 1L << 40],
            XLiterals = lits,
            YLiterals = ylits,
            SummableY = true,
            DomainNote = "y holds BIGINT's limits, so SUM(y) overflows iff the group's true sum does",
            Predicates =
            [
                (r, x, y) => $"CAST({x} AS INT) > {Pick(r, ylits)}",
                (r, x, y) => $"TRY_CAST({x} AS BIGINT) IS NULL",
                (r, x, y) => $"SAFE_CAST({x} AS DATE) IS NOT NULL",
                (r, x, y) => $"{y} + 1 > {Pick(r, ylits)}",
                (r, x, y) => $"REGEXP_LIKE('a(b', {x})",
                (r, x, y) => $"JSON_EXTRACT_STRING({x}, '$.a') = 'x'",
                (r, x, y) => $"CAST({y} AS SMALLINT) = {Pick(r, ylits)}",
                (r, x, y) => $"{x} {Cmp(r)} {Pick(r, lits)}",
            ],
            Expressions =
            [
                (r, x, y) => $"CAST({x} AS {Pick(r, ["INT", "BIGINT", "DOUBLE", "DATE", "TIMESTAMP"])})",
                (r, x, y) => $"TRY_CAST({x} AS {Pick(r, ["INT", "BIGINT", "DECIMAL(4,2)", "DATE"])})",
                (r, x, y) => $"SAFE_CAST({x} AS INT)",
                (r, x, y) => $"CAST({x} AS DECIMAL(4,2))",
                (r, x, y) => $"CAST({x} AS DATE) {Pick(r, ["+", "-"])} INTERVAL '1' {Pick(r, ["DAY", "YEAR"])}",
                (r, x, y) => $"JSON_EXTRACT_STRING({x}, '$.a')",
                (r, x, y) => $"{y} {Pick(r, ["+", "-", "*"])} {Pick(r, ["2", y])}",
                (r, x, y) => $"ABS({y})",
                (r, x, y) => $"-{y}",
                (r, x, y) => $"{y} / {Pick(r, ylits)}",
                (r, x, y) => $"DIV_NULL({y}, {Pick(r, ylits)})",
                (r, x, y) => $"CAST({y} AS {Pick(r, ["INT", "SMALLINT", "TINYINT", "DECIMAL(10,0)"])})",
                (r, x, y) => $"CAST({y} AS TIMESTAMP)",
                (r, x, y) => $"DATEADD('{Pick(r, ["day", "second", "year"])}', {y}, {Pick(r, ["DATE '2000-01-01'", "TIMESTAMP '2000-01-01 00:00:00'"])})",
            ],
            XPairPredicates =
            [
                (r, p, q) => $"{p} = {q}",
                (r, p, q) => $"CAST({p} AS INT) = CAST({q} AS INT)",
                (r, p, q) => $"JSON_EXTRACT_STRING({p}, '$.a') = {q}",
            ],
        };
    }

    // ---- Data-error families (Edge): DATE and TIMESTAMP at 0001-01-01 and 9999-12-31 ----

    private static TypeFamily EdgeTime(SqlDialect dialect)
    {
        var dates = new[] { "2000-01-01", "1970-01-01", "2000-01-01", "0001-01-01", "0001-01-02", "9999-12-31", "9999-12-30", "9999-06-30" };
        var stamps = new[]
        {
            "2000-02-29 12:00:00", "1970-01-01 00:00:00", "2000-02-29 12:00:00",
            "0001-01-01 00:00:00", "9999-12-31 23:59:59.999999", "9999-12-31 00:00:00", "0001-01-01 12:00:00",
        };
        var dateLits = new[] { "DATE '2000-01-01'", "DATE '9999-12-31'", "DATE '0001-01-01'" };
        var stampLits = new[] { "TIMESTAMP '2000-01-01 00:00:00'", "TIMESTAMP '9999-12-31 23:59:59'" };
        return new TypeFamily
        {
            Name = "edge-time" + DialectSuffix(dialect),
            Dialect = dialect,
            MixedErrors = true,
            RangeOrderable = true,
            X = "DATE",
            Y = "TIMESTAMP",
            XValues = [.. dates.Select(d => (object)Date32.Parse(d))],
            YValues = [.. stamps.Select(t => (object)Timestamp.Parse(t))],
            XLiterals = dateLits,
            YLiterals = stampLits,
            Predicates =
            [
                (r, x, y) => $"{x} + INTERVAL '1' DAY > {Pick(r, dateLits)}",
                (r, x, y) => $"{y} - INTERVAL '1' {Pick(r, ["SECOND", "DAY", "MONTH"])} < {Pick(r, stampLits)}",
                (r, x, y) => $"EXTRACT(YEAR FROM {y}) > 5000",
                (r, x, y) => $"DATEADD('month', 1, {x}) {Cmp(r)} {Pick(r, dateLits)}",
                (r, x, y) => $"{x} {Cmp(r)} {Pick(r, dateLits)}",
            ],
            Expressions =
            [
                (r, x, y) => $"{x} {Pick(r, ["+", "-"])} INTERVAL '{Pick(r, ["1", "2"])}' {Pick(r, ["DAY", "MONTH", "YEAR"])}",
                (r, x, y) => $"{y} {Pick(r, ["+", "-"])} INTERVAL '1' {Pick(r, ["SECOND", "DAY", "YEAR"])}",
                (r, x, y) => $"DATEADD('{Pick(r, ["day", "month", "hour"])}', {Pick(r, ["1", "-1", "100000"])}, {Pick(r, [x, y])})",
                (r, x, y) => $"DATE_TRUNC('{Pick(r, ["week", "year", "month", "day"])}', {y})",
                (r, x, y) => $"{y} - CAST({x} AS TIMESTAMP)",
                (r, x, y) => $"EXTRACT({Pick(r, ["YEAR", "DOW", "EPOCH"])} FROM {y})",
                (r, x, y) => $"CAST({y} AS DATE)",
                (r, x, y) => $"CAST({x} AS TIMESTAMP)",
                (r, x, y) => $"CAST({Pick(r, [x, y])} AS VARCHAR)",
                (r, x, y) => $"DATEDIFF('{Pick(r, ["day", "year", "second"])}', {x}, CAST({y} AS DATE))",
            ],
            XPairPredicates =
            [
                (r, p, q) => $"{p} = {q}",
                (r, p, q) => $"{p} + INTERVAL '1' DAY > {q}",
            ],
        };
    }

    // ---- Data-error families (Edge): DECIMAL at its precision ----

    private static TypeFamily EdgeDecimal(SqlDialect dialect)
    {
        var nines = new string('9', 38);
        var xs = new[] { "1.00", "0.01", "1.00", "99.99", "-99.99", "0.00", "50.00" };
        var ys = new[] { "1", "2", "1", nines, "-" + nines, "8" + new string('0', 37), "0" };
        return new TypeFamily
        {
            Name = "edge-decimal" + DialectSuffix(dialect),
            Dialect = dialect,
            MixedErrors = true,
            X = "DECIMAL(4,2)",
            Y = "DECIMAL(38,0)",
            XValues = [.. xs.Select(s => (object)Dec(s, 4, 2))],
            YValues = [.. ys.Select(s => (object)Dec(s, 38, 0))],
            XLiterals = ["CAST(1 AS DECIMAL(4,2))", "CAST(99.99 AS DECIMAL(4,2))", "CAST(0 AS DECIMAL(4,2))"],
            YLiterals = ["CAST(1 AS DECIMAL(38,0))", "CAST(0 AS DECIMAL(38,0))"],
            SummableY = true,
            DomainNote = "y holds DECIMAL(38,0)'s limits, so SUM(y) overflows iff the group's true sum needs 39 digits",
            Predicates =
            [
                (r, x, y) => $"{x} + {x} > 1",
                (r, x, y) => $"{y} * 2 > 0",
                (r, x, y) => $"CAST({x} * 100 AS DECIMAL(4,2)) > 0",
                (r, x, y) => $"{y} / {x} > 1",
                (r, x, y) => $"{x} {Cmp(r)} CAST(1 AS DECIMAL(4,2))",
            ],
            Expressions =
            [
                (r, x, y) => $"{x} {Pick(r, ["+", "-", "*"])} {x}",
                (r, x, y) => $"{y} {Pick(r, ["+", "-"])} {y}",
                (r, x, y) => $"{y} * {Pick(r, ["2", "-1"])}",
                (r, x, y) => $"{y} / {x}",
                (r, x, y) => $"{x} % {x}",
                (r, x, y) => $"DIV_NULL({y}, {x})",
                (r, x, y) => $"CAST({x} * 100 AS DECIMAL(4,2))",
                (r, x, y) => $"CAST({y} AS {Pick(r, ["BIGINT", "INT", "DECIMAL(10,2)", "DOUBLE"])})",
                (r, x, y) => $"TRY_CAST({y} AS DECIMAL(10,2))",
                (r, x, y) => $"ROUND({y}, -1)",
                (r, x, y) => $"-{y}",
            ],
            XPairPredicates =
            [
                (r, p, q) => $"{p} = {q}",
                (r, p, q) => $"{p} * {q} > 1",
            ],
        };
    }
}
