// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
namespace DbspNet.Sql.Compiler;

/// <summary>
/// Whether a filter folded into a scalar subquery's join (<see cref="ScalarFilterFoldMode"/>) keeps the outer rows in the
/// order of the value it compares with the scalar (<see cref="ScalarComparisonOrder"/>, issues #165 and #250). On by default;
/// clearing <see cref="Enabled"/> reads every outer row when the scalar moves (benchmarks and tests compare the two).
/// </summary>
internal static class ScalarOrderMode
{
    // Null = the default: see JoinProjectionFoldMode.
    [ThreadStatic]
    private static bool? _enabled;

    internal static bool Enabled
    {
        get => _enabled ?? true;
        set => _enabled = value;
    }
}
