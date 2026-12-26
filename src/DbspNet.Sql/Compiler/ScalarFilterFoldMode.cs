// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
namespace DbspNet.Sql.Compiler;

/// <summary>
/// Whether a filter and projection over a scalar subquery's join run inside the join
/// (<see cref="DbspNet.Core.Operators.Stateful.FilteredScalarJoinOp"/>, issue #165). On by default; clearing
/// <see cref="Enabled"/> compiles the join and the filter apart (tests compare the two).
/// </summary>
internal static class ScalarFilterFoldMode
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
