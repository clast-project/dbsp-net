// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
namespace DbspNet.Core.Operators.Stateful;

/// <summary>
/// Whether a partitioned TOP-K emits the rank its query reads beside the cut (issue #159), instead of a
/// second operator ranking the kept rows again. On by default; the thread-static <see cref="Enabled"/>
/// setter is for tests and the <c>rankbeside</c> benchmark. Read when the plan is compiled.
/// </summary>
internal static class RankInTopKMode
{
    // Null = the default ([ThreadStatic] fields start at their zero value on every thread).
    [ThreadStatic]
    private static bool? _enabled;

    internal static bool Enabled
    {
        get => _enabled ?? true;
        set => _enabled = value;
    }

    /// <summary>Clear the override (tests).</summary>
    internal static void Reset() => _enabled = null;
}
