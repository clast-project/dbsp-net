// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Globalization;

namespace DbspNet.Persistence;

/// <summary>
/// The tail of a refusal for a persisted format's version (docs/persistence.md, "Format
/// compatibility"): what the operator does about a file this build does not read.
/// </summary>
internal static class FormatAge
{
    /// <summary>"; …" saying why <paramref name="version"/> is not read when this build writes
    /// <paramref name="current"/>; empty when they are equal.</summary>
    public static string Advice(int version, int current) =>
        version < current
            ? "; this build does not read older versions, so start the program from empty state"
            : version > current
                ? string.Create(CultureInfo.InvariantCulture, $"; it was written by a newer build (format {version}), so run that build or start the program from empty state")
                : string.Empty;
}
