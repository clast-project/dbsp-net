// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Globalization;

namespace DbspNet.Tests.Persistence.CrashLoops;

/// <summary>
/// The memory-limit crash children's program (docs/design-memory-limits.md, D8 and §6.5): a skewed join
/// aggregated per key, a grouped aggregate and a projection of every row of <c>a</c>, so the stored state
/// grows with <c>a</c>. Each shape makes one phase need far more memory than anything the child does
/// before it, so that under a heap hard limit between the two the real out-of-memory lands in that phase:
/// <list type="bullet">
/// <item><c>step</c>: a small first batch, then a batch whose <c>b</c> version joins
/// <see cref="Shape.Skew"/>² rows on one key. The join's output is transient (it is aggregated to one
/// row), so the step needs far more than the state, the push or the checkpoint.</item>
/// <item><c>restore</c> and <c>checkpoint</c>: a first batch of <see cref="Shape.Rows"/> rows, so the
/// state (and what a checkpoint writes and a restore reads) is large; then small batches.</item>
/// </list>
/// The rows are a pure function of the seed. Insert-only: nothing here needs deletes, and the oracle stays
/// simple. No floating point.
/// </summary>
internal static class MemoryWorkload
{
    public static readonly string[] Tables = ["a", "b"];

    public static readonly string[] Statements =
    [
        "CREATE TABLE a (k INT NOT NULL, id BIGINT NOT NULL, s VARCHAR, x BIGINT)",
        "CREATE TABLE b (k INT NOT NULL, id BIGINT NOT NULL, t VARCHAR)",

        // Every joined pair is a distinct row (the ids are unique), so the join's output does not
        // consolidate after column pruning; the sum folds it to one row per key.
        "CREATE VIEW jg AS SELECT a.k, COUNT(*) AS n, SUM(a.id * 1000000 + b.id) AS sx FROM a JOIN b ON a.k = b.k GROUP BY a.k",
        "CREATE VIEW g AS SELECT k, COUNT(*) AS n, MAX(s) AS ms FROM a GROUP BY k",
        "CREATE VIEW av AS SELECT k, id, s, x FROM a",
    ];

    public static readonly HashSet<string> Views = new(["jg", "g", "av"], StringComparer.Ordinal);

    /// <summary>A shape: its name, the state's rows of <c>a</c>, the skewed batch's rows per side (0: none),
    /// and how many batches the state is spread over (1: all in the first).</summary>
    internal readonly record struct Shape(string Name, int Rows, int Skew, int Spread);

    /// <summary>A shape by name, optionally with its sizes: <c>name[:rows[:skew[:spread]]]</c>.</summary>
    public static CrashProgram For(string shape)
    {
        var s = Parse(shape);
        return new CrashProgram("memory-" + shape, Tables, Statements, Views, (seed, count) => Batches(s, seed, count));
    }

    internal static Shape Parse(string shape)
    {
        var parts = shape.Split(':');
        var (rows, skew, spread) = parts[0] switch
        {
            "step" => (4_000, 1_500, 1),
            "restore" => (200_000, 0, 1),
            "checkpoint" => (200_000, 0, 20),
            _ => throw new ArgumentException($"unknown memory workload shape '{shape}'", nameof(shape)),
        };
        if (parts.Length > 1)
        {
            rows = int.Parse(parts[1], CultureInfo.InvariantCulture);
        }

        if (parts.Length > 2)
        {
            skew = int.Parse(parts[2], CultureInfo.InvariantCulture);
        }

        if (parts.Length > 3)
        {
            spread = int.Parse(parts[3], CultureInfo.InvariantCulture);
        }

        return new Shape(parts[0], rows, Math.Max(0, skew), Math.Max(1, spread));
    }

    private static List<List<List<(object?[] Row, long Weight)>>> Batches(Shape shape, int seed, int count)
    {
        var r = new Random(unchecked(seed * 31 + 0x3c6ef372));
        long id = 0;
        var result = new List<List<List<(object?[] Row, long Weight)>>>();
        for (var b = 0; b < count; b++)
        {
            List<(object?[] Row, long Weight)> a = [], bb = [];
            if (b < shape.Spread)
            {
                // The state, an equal share per batch: keys 1..rows/4, about four rows of a and two of b
                // each, so the join is linear.
                var keys = Math.Max(1, shape.Rows / 4);
                for (var i = 0; i < shape.Rows / shape.Spread; i++)
                {
                    a.Add((RowA(1 + r.Next(keys), ++id, r), 1));
                }

                for (var i = 0; i < shape.Rows / 2 / shape.Spread; i++)
                {
                    bb.Add((RowB(1 + r.Next(keys), ++id, r), 1));
                }
            }
            else if (b == shape.Spread && shape.Skew > 0)
            {
                // Key 0 is in no earlier batch: a's version joins nothing, and b's joins skew × skew.
                for (var i = 0; i < shape.Skew; i++)
                {
                    a.Add((RowA(0, ++id, r), 1));
                    bb.Add((RowB(0, ++id, r), 1));
                }
            }
            else
            {
                var keys = Math.Max(1, shape.Rows / 4);
                for (var i = r.Next(6, 20); i > 0; i--)
                {
                    a.Add((RowA(1 + r.Next(keys), ++id, r), 1));
                    bb.Add((RowB(1 + r.Next(keys), ++id, r), 1));
                }
            }

            result.Add([a, bb]);
        }

        return result;
    }

    private static object?[] RowA(int k, long id, Random r) =>
        [k, id, r.Next(8) == 0 ? null : "s" + r.Next().ToString("x8", CultureInfo.InvariantCulture) + r.Next().ToString("x8", CultureInfo.InvariantCulture), (long)r.Next(-1000, 1000)];

    private static object?[] RowB(int k, long id, Random r) => [k, id, "t" + r.Next(1000).ToString(CultureInfo.InvariantCulture)];
}
