// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
namespace DbspNet.Core.Circuit;

/// <summary>One thing every group of a cluster must have the same: the <paramref name="Item"/> of a
/// <paramref name="Section"/>, and its value here.</summary>
internal readonly record struct PlanFact(string Section, string Item, string Value);

/// <summary>
/// What a group compiled, so that it can be compared with the others before the first tick (docs/design-distributed.md, D13).
/// Exchanges and collectives match by position, so groups that compiled different circuits would hang, or answer wrong. Plain
/// strings, in an order every group shares.
/// </summary>
/// <param name="Group">The group it describes.</param>
/// <param name="Facts">In the order they are compared: what explains a difference comes before what it causes.</param>
internal sealed record PlanSignature(int Group, IReadOnlyList<PlanFact> Facts)
{
    /// <summary>The first difference between the groups, or null when there is none.</summary>
    /// <param name="all">One of each group, in group order.</param>
    internal static string? Difference(IReadOnlyList<PlanSignature> all)
    {
        for (var g = 0; g < all.Count; g++)
        {
            if (all[g].Group != g)
            {
                return $"group {all[g].Group}'s plan was given as group {g}'s";
            }
        }

        // The earliest difference over all groups, not the first group's: a later group may show the cause.
        (int At, string What)? first = null;
        for (var g = 1; g < all.Count; g++)
        {
            if (Difference(all[0], all[g]) is { } found && (first is null || found.At < first.Value.At))
            {
                first = found;
            }
        }

        return first?.What;
    }

    private static (int At, string What)? Difference(PlanSignature a, PlanSignature b)
    {
        for (var i = 0; i < Math.Max(a.Facts.Count, b.Facts.Count); i++)
        {
            PlanFact? x = i < a.Facts.Count ? a.Facts[i] : null;
            PlanFact? y = i < b.Facts.Count ? b.Facts[i] : null;
            if (x == y)
            {
                continue;
            }

            if (x is { } p && y is { } q && p.Section == q.Section && p.Item == q.Item)
            {
                var (v, w) = Clip(p.Value, q.Value);
                return (i, $"{p.Section} {p.Item}: {v} in group {a.Group}, {w} in group {b.Group}");
            }

            return (i, $"{Name(x)} in group {a.Group}, where group {b.Group} has {Name(y)}");
        }

        return null;

        static string Name(PlanFact? f) => f is { } x ? $"{x.Section} {x.Item} ({Clip(x.Value, "").Item1})" : "nothing more";
    }

    // A long value is a schema: what matters is where the two part.
    private static (string A, string B) Clip(string a, string b)
    {
        const int Before = 40;
        const int Shown = 160;
        var same = b.Length == 0 ? 0 : a.AsSpan().CommonPrefixLength(b);
        var from = Math.Max(a.Length, b.Length) <= Shown ? 0 : Math.Max(0, same - Before);
        return (One(a), One(b));

        string One(string s) =>
            (from > 0 ? "…" : "") + (s.Length - from > Shown ? string.Concat(s.AsSpan(from, Shown), "…") : s[Math.Min(from, s.Length)..]);
    }
}

/// <summary>The groups of a cluster did not compile the same circuit (docs/design-distributed.md, D13). No tick has run.</summary>
public sealed class PlanDisagreementException : InvalidOperationException
{
    internal PlanDisagreementException(string difference)
        : base("the groups of the cluster did not compile the same plan: " + difference)
    {
    }
}
