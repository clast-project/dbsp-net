// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
namespace DbspNet.Tests.EndToEnd.RandomPrograms;

/// <summary>
/// The weight-arithmetic gate's streams (#49, docs/design-data-errors.md): a signed program whose
/// pushes also carry <b>heavy</b> rows, at weight ±(2^63 − k) for k in 0..2, beside its ordinary rows
/// of weight ±1 or ±2. A heavy row is a copy of one of the push's rows or of an earlier row of its
/// table, so it lands in the same group, or on the same key once the plan projects columns away,
/// as rows of small weight; sometimes a second row carries the opposite weight. A delta's partial
/// sums then cross ±2^63 in some row orders and not in others, while its total may or may not fit.
/// <see cref="Reorder"/> gives the same program with each push's rows in another order: every
/// order must end in the same values, or the same recognized error at the same tick.
/// </summary>
internal static class WeightOrder
{
    /// <summary>How many row orders the gate runs besides the generated one.</summary>
    public const int Orders = 3;

    // Functions that give each copy of a row its own output row: ROW_NUMBER as a column numbers every
    // copy, and LAG / LEAD read the copy before or after, so a row of weight 2^63 is 2^63 output rows
    // (every engine and the batch oracle expand it copy by copy). A rank cut (`WHERE rn <= k`, any rank
    // function), RANK / DENSE_RANK as a column, and LIMIT / OFFSET / FETCH count positions without
    // expanding, so they take heavy rows (#55): a position past 2^63 is outside every cut, and a RANK
    // past BIGINT is an overflow every engine must raise. A rank read beside its cut (#106) is not such a
    // cut: the oracle ranks every row before it filters, copy by copy for ROW_NUMBER and past BIGINT for
    // RANK, where the engines rank only the TOP-K's rows.
    private static readonly string[] CopyWords = ["LAG(", "LEAD("];

    private const string RankCut = "WHERE rn <=";

    private static readonly string[] RankReads = ["SELECT * FROM (SELECT", ", rn FROM (SELECT"];

    /// <summary>Whether a view of <paramref name="program"/> outputs a row per copy (ROW_NUMBER as a
    /// column, <see cref="CopyWords"/>) or reads a rank beside its cut: <see cref="Heavy"/> plants no heavy row in such a program.</summary>
    public static bool Positional(RandomProgram program) =>
        program.Views.Any(v => CopyWords.Any(w => v.OracleSql.Contains(w, StringComparison.OrdinalIgnoreCase))
            || (v.OracleSql.Contains(RankCut, StringComparison.OrdinalIgnoreCase)
                && RankReads.Any(w => v.OracleSql.Contains(w, StringComparison.OrdinalIgnoreCase)))
            || (v.OracleSql.Contains("ROW_NUMBER", StringComparison.OrdinalIgnoreCase)
                && !v.OracleSql.Contains(RankCut, StringComparison.OrdinalIgnoreCase)));

    private static readonly string[] FloatSums = ["SUM(", "AVG(", "STDDEV", "VAR_"];

    /// <summary>Whether a DOUBLE-family view sums values: at weights near 2^63 a sum of doubles
    /// rounds differently in each order of its rows (float addition doesn't associate), which is
    /// floating point and not weight arithmetic, so <see cref="Heavy"/> plants no heavy row there.</summary>
    public static bool SumsFloats(RandomProgram program) =>
        program.Family.Name == "double"
        && program.Views.Any(v => FloatSums.Any(w => v.OracleSql.Contains(w, StringComparison.OrdinalIgnoreCase)));

    /// <summary><paramref name="program"/> (signed) with heavy rows planted in about two pushes in three,
    /// unless it reads row positions (<see cref="Positional"/>) or sums doubles (<see cref="SumsFloats"/>).</summary>
    public static RandomProgram Heavy(RandomProgram program)
    {
        if (!program.Signed)
        {
            throw new ArgumentException("A heavy weight of either sign needs a signed stream.", nameof(program));
        }

        if (Positional(program) || SumsFloats(program))
        {
            return program;
        }

        var r = new Random(unchecked((int)(program.Seed * 0x2545F491L) ^ 0x49));
        var seen = new Dictionary<string, List<object?[]>>(StringComparer.Ordinal);

        // Each table row's weight, in a push and integrated after it, stays a long: a row whose own
        // weight doesn't fit is an input no engine can hold, not a question of order. A group's or a
        // projected key's sum may still not fit: that is the overflow the gate wants every order to raise.
        // A tick's pushes into one table are one delta, so a row's change over the tick must fit too.
        var integrated = new Dictionary<string, Int128>(StringComparer.Ordinal);
        var tickDelta = new Dictionary<string, Int128>(StringComparer.Ordinal);
        static bool Fits(Int128 w) => w >= long.MinValue && w <= long.MaxValue;
        bool Valid(string table, IEnumerable<(object?[] Row, long Weight)> changes)
        {
            foreach (var g in changes.GroupBy(c => table + "\u0001" + Cells.RowKey(c.Row), StringComparer.Ordinal))
            {
                Int128 push = 0;
                foreach (var (_, w) in g)
                {
                    push += w;
                }

                if (!Fits(push) || !Fits(integrated.GetValueOrDefault(g.Key) + push) || !Fits(tickDelta.GetValueOrDefault(g.Key) + push))
                {
                    return false;
                }
            }

            return true;
        }

        // The push's changes, less every change on a row whose weight would leave the long range.
        List<(object?[] Row, long Weight)> Keep(string table, IReadOnlyList<(object?[] Row, long Weight)> changes)
        {
            var bad = new HashSet<string>(StringComparer.Ordinal);
            foreach (var g in changes.GroupBy(c => Cells.RowKey(c.Row), StringComparer.Ordinal))
            {
                if (!Valid(table, g))
                {
                    bad.Add(g.Key);
                }
            }

            return [.. changes.Where(c => !bad.Contains(Cells.RowKey(c.Row)))];
        }

        void Apply(string table, IEnumerable<(object?[] Row, long Weight)> changes)
        {
            foreach (var (row, w) in changes)
            {
                var key = table + "\u0001" + Cells.RowKey(row);
                integrated[key] = integrated.GetValueOrDefault(key) + w;
                tickDelta[key] = tickDelta.GetValueOrDefault(key) + w;
            }
        }

        var ticks = new List<IReadOnlyList<Push>>();
        foreach (var tick in program.Ticks)
        {
            tickDelta.Clear();
            var pushes = new List<Push>();
            foreach (var push in tick)
            {
                var earlier = seen.TryGetValue(push.Table, out var e) ? e : seen[push.Table] = [];
                if (push.Violates)
                {
                    pushes.Add(push); // its rows are no copy's source: a copy of its bad row would be bad too
                    continue;
                }

                // A generated row on a row a heavy weight left near the edge would push it past.
                var kept = Keep(push.Table, push.Changes);
                if (r.Next(3) == 0)
                {
                    Apply(push.Table, kept);
                    pushes.Add(push with { Changes = kept });
                    earlier.AddRange(kept.Select(c => c.Row));
                    continue;
                }

                var changes = kept;
                var pool = changes.Select(c => c.Row).Concat(earlier).ToList();
                var appendOnly = push.Table == "d"; // a negative weight there is a contract violation
                for (var h = r.Next(1, 3); h > 0; h--)
                {
                    var sign = appendOnly || r.Next(2) == 0 ? 1 : -1;
                    var weight = sign * (long.MaxValue - r.Next(0, 3));
                    List<(object?[] Row, long Weight)> planted = [(pool[r.Next(pool.Count)], weight)];
                    if (!appendOnly && r.Next(3) == 0)
                    {
                        // The opposite weight on another row: two heavy rows that cancel in a group.
                        planted.Add((pool[r.Next(pool.Count)], -weight));
                    }

                    if (Valid(push.Table, changes.Concat(planted)))
                    {
                        foreach (var p in planted)
                        {
                            changes.Insert(r.Next(changes.Count + 1), p);
                        }
                    }
                }

                Apply(push.Table, changes);
                pushes.Add(push with { Changes = changes });
                earlier.AddRange(push.Changes.Select(c => c.Row));
            }

            ticks.Add(pushes);
        }

        return program with { Ticks = ticks };
    }

    /// <summary>The same program with each push's rows in another order: reversed for
    /// <paramref name="variant"/> 0, else shuffled by a seed of the variant.</summary>
    public static RandomProgram Reorder(RandomProgram program, int variant)
    {
        var r = new Random(unchecked((int)program.Seed ^ (variant * 0x3C6EF372)));
        var ticks = program.Ticks
            .Select(tick => (IReadOnlyList<Push>)[.. tick.Select(push => push with { Changes = Order(push.Changes, variant, r) })])
            .ToList();
        return program with { Ticks = ticks };
    }

    /// <summary>Whether a push's partial sums cross ±2^63 in its generated order (coverage).</summary>
    public static bool Crosses(Push push)
    {
        Int128 sum = 0;
        foreach (var (_, w) in push.Changes)
        {
            sum += w;
            if (sum > long.MaxValue || sum < long.MinValue)
            {
                return true;
            }
        }

        return false;
    }

    private static List<(object?[] Row, long Weight)> Order(IReadOnlyList<(object?[] Row, long Weight)> changes, int variant, Random r)
    {
        var list = changes.ToList();
        if (variant == 0)
        {
            list.Reverse();
            return list;
        }

        for (var i = list.Count - 1; i > 0; i--)
        {
            var j = r.Next(i + 1);
            (list[i], list[j]) = (list[j], list[i]);
        }

        return list;
    }
}
