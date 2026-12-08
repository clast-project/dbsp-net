// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
namespace DbspNet.Sql.Compiler;

/// <summary>
/// Whether a global <c>ROW_NUMBER</c> / <c>RANK</c> (no <c>PARTITION BY</c>) at W &gt; 1 ranks in ranges of
/// its ORDER BY keys, one per worker (docs/design-bounded-memory.md §5.50), instead of gathering to
/// worker 0. On by default; <see cref="Enabled"/> gathers, and with it
/// checkpoints written before the range rank restore. Below <see cref="MinRows"/> rows
/// (default 65,536) the rank stays on worker 0.
/// </summary>
internal static class RangeRankMode
{
    // Null = the default. A [ThreadStatic] field's zero value is what every thread sees,
    // so a default of "on" has to live behind a nullable.
    [ThreadStatic]
    private static bool? _enabled;

    [ThreadStatic]
    private static long? _minRows;

    /// <summary>Range ranks compiled since start (diagnostics).</summary>
    internal static long Built;

    internal static bool Enabled
    {
        // A global rank's ranges sum signed weights; DBSPNET_SIGNED_INPUTS keeps it on one worker
        // (docs/input-contract.md row A), whatever a test override asks for.
        get => (_enabled ?? true) && !SignedInputsMode.Enabled;
        set => _enabled = value;
    }

    internal static long MinRows
    {
        get => _minRows ?? 65_536;
        set => _minRows = value;
    }
}
