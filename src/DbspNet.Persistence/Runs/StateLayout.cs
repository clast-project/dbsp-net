// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
namespace DbspNet.Persistence.Runs;

/// <summary>
/// Which on-disk layout the trace codecs write (docs/design-durable-state.md §1f, increment 2):
/// a <see cref="RunFile"/> per trace (hash-ordered blocks with an index and a Bloom filter), giving
/// incremental checkpoints and lazy restore, or one Arrow stream per file, rewritten whole on every
/// checkpoint. Runs are the default (issue #4, 2026-11-27); <c>DBSPNET_STATE_LAYOUT=stream</c> opts
/// out. Reading does not depend on it — a codec recognises either format by the file's trailer, so
/// a snapshot written in one layout restores, and checkpoints on, in the other.
/// </summary>
public static class StateLayout
{
    /// <summary>The environment variable that selects the layout: <c>runs</c> (default) or <c>stream</c>.</summary>
    public const string EnvironmentVariable = "DBSPNET_STATE_LAYOUT";

    private static readonly bool FromEnvironment = Parse(Environment.GetEnvironmentVariable(EnvironmentVariable));

    // Flows with the async context (into Task.Run'd per-worker writes), so a test can switch it
    // for its own snapshots without touching any other test's.
    private static readonly AsyncLocal<bool?> Override = new();

    /// <summary>Whether the trace codecs write runs.</summary>
    public static bool Runs => Override.Value ?? FromEnvironment;

    /// <summary>
    /// Whether a <c>DBSPNET_STATE_LAYOUT</c> setting selects runs: unset, empty or <c>runs</c> do,
    /// <c>stream</c> does not (case-insensitive). Anything else throws, so a misspelt opt-out is not
    /// silently ignored.
    /// </summary>
    public static bool Parse(string? setting) => setting?.Trim().ToLowerInvariant() switch
    {
        null or "" or "runs" => true,
        "stream" => false,
        var s => throw new ArgumentException(
            $"{EnvironmentVariable}='{s}' is not a state layout; use 'runs' (the default) or 'stream'", nameof(setting)),
    };

    /// <summary>Write runs (or not) in the current async context until the result is disposed.</summary>
    public static IDisposable Use(bool runs)
    {
        var previous = Override.Value;
        Override.Value = runs;
        return new Scope(previous);
    }

    private sealed class Scope(bool? previous) : IDisposable
    {
        public void Dispose() => Override.Value = previous;
    }
}
