// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;

namespace DbspNet.Sql.Plan;

/// <summary>
/// A property a plan or expression record gained since the previous release, and the values that mean
/// what that release meant without it: <paramref name="AsBefore"/> says whether a value is one.
/// </summary>
internal sealed record AddedPlanField(string Record, string Property, Func<object?, bool> AsBefore);

/// <summary>
/// Taking a <see cref="PlanFingerprint"/> as the previous release took it (docs/persistence.md, "Migrating
/// to the next release"): in this scope it leaves out each listed property that holds a value from before
/// the property existed. A property the list misses makes the fingerprints differ, and <c>migrate</c>
/// refuses: a missing entry never lets wrong state through.
/// </summary>
internal static class EarlierPlans
{
    private static readonly AsyncLocal<IReadOnlyList<AddedPlanField>?> Added = new();

    /// <summary>Whether a fingerprint taken here leaves out this property.</summary>
    internal static bool Omits(Type record, string property, object? value) =>
        Added.Value is { } added && added.Any(f => f.Record == record.Name && f.Property == property && f.AsBefore(value));

    /// <summary>Fingerprint without <paramref name="fields"/> in the current async context until the
    /// result is disposed.</summary>
    public static IDisposable Without(IReadOnlyList<AddedPlanField> fields)
    {
        var previous = Added.Value;
        Added.Value = fields;
        return new Restore(previous);
    }

    private sealed class Restore(IReadOnlyList<AddedPlanField>? previous) : IDisposable
    {
        public void Dispose() => Added.Value = previous;
    }
}
