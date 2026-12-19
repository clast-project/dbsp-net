// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Globalization;
using System.Text.Json;
using DbspNet.Core.IO;

namespace DbspNet.Persistence;

/// <summary>
/// Markers of a checkpoint or a restore in progress (docs/design-memory-limits.md, D5): a small file at the
/// store's root, beside <c>current.txt</c>, written before the operation and removed when it ends, committed or
/// failed in process. A marker left behind means only that a process ended during the operation; the cause
/// (an out-of-memory kill, a SIGKILL from an operator, a crash, a power loss) is unknown, and is never claimed.
/// </summary>
/// <remarks>
/// A marker is diagnosis only: nothing reads it to decide what to restore, so the commit protocol is unchanged.
/// It is written with the store's small-file write (temp-then-rename where the store has one), not fsynced: a
/// kill keeps it, a power loss may not. Prune lists only snapshot directories, runs and the journal, so it
/// never removes a marker.
/// </remarks>
public static class OperationMarkers
{
    /// <summary>The checkpoint marker's key.</summary>
    public const string Checkpoint = "checkpoint-in-progress";

    /// <summary>The restore marker's key.</summary>
    public const string Restore = "restore-in-progress";

    private static readonly AsyncLocal<TextWriter?> LogOverride = new();

    /// <summary>
    /// Write a marker diagnostic line to stderr. Never throws: a marker is diagnosis only, and stderr that is
    /// closed or full must not fail the checkpoint or restore it describes. An out-of-memory still propagates.
    /// </summary>
    internal static void Log(string line)
    {
        try
        {
            (LogOverride.Value ?? Console.Error).WriteLine(line);
        }
        catch (Exception e) when (e is IOException or ObjectDisposedException or UnauthorizedAccessException or NotSupportedException)
        {
        }
    }

    /// <summary>Write marker diagnostics to <paramref name="writer"/> in the current async context until
    /// disposed (tests).</summary>
    internal static IDisposable UseLog(TextWriter writer)
    {
        var previous = LogOverride.Value;
        LogOverride.Value = writer;
        return new Undo(() => LogOverride.Value = previous);
    }

    private sealed class Undo(Action undo) : IDisposable
    {
        public void Dispose() => undo();
    }

    /// <summary>
    /// Write the marker <paramref name="key"/> for an operation at <paramref name="tick"/>, by this process. Best
    /// effort: a marker is diagnosis only, so a store it cannot be written to (read-only, full) does not fail the
    /// operation, which goes ahead unmarked (and fails on its own if it must write). Returns whether it was
    /// written. An out-of-memory is not caught: it is mapped and poisons as anywhere in the operation.
    /// </summary>
    internal static async ValueTask<bool> WriteAsync(ITableFileSystem fs, string key, long tick, CancellationToken cancellationToken)
    {
        var json = JsonSerializer.SerializeToUtf8Bytes(new Marker(
            tick, DateTimeOffset.UtcNow.ToString("O", CultureInfo.InvariantCulture), Environment.ProcessId));
        try
        {
            await fs.WriteAllBytesAsync(key, json, cancellationToken).ConfigureAwait(false);
            return true;
        }
        catch (Exception e) when (e is IOException or UnauthorizedAccessException)
        {
            Log($"dbspnet: could not write the marker '{key}' ({e.GetType().Name}: {e.Message}); going ahead without it");
            return false;
        }
    }

    /// <summary>
    /// Remove the marker <paramref name="key"/> when its operation ends, in a <c>finally</c>: never throws, so it
    /// cannot replace the operation's own failure (an out-of-memory must still poison, an <c>IOException</c> stay
    /// retryable). A marker that cannot be removed stays, and the next restore reports it as an operation that did
    /// not end; the next write of the same marker replaces it.
    /// </summary>
    internal static async ValueTask RemoveAsync(ITableFileSystem fs, string key)
    {
        try
        {
            await fs.DeleteAsync(key, CancellationToken.None).ConfigureAwait(false);
        }
#pragma warning disable CA1031 // best effort: the operation's own outcome stands
        catch (Exception e)
#pragma warning restore CA1031
        {
            Log($"dbspnet: could not remove the marker '{key}' ({e.GetType().Name}: {e.Message}); the next restore will report it");
        }
    }

    /// <summary>
    /// The markers a process left behind, each as the line a restore logs ("the process (pid P) ended during the
    /// checkpoint of tick T; cause unknown"), oldest operation kind first: checkpoint, then restore. Reads only.
    /// </summary>
    internal static async ValueTask<IReadOnlyList<(string Key, string Message)>> FindLeftoversAsync(
        ITableFileSystem fs, CancellationToken cancellationToken)
    {
        var found = new List<(string, string)>();
        foreach (var key in (string[])[Checkpoint, Restore])
        {
            byte[] bytes;
            try
            {
                if (!await fs.ExistsAsync(key, cancellationToken).ConfigureAwait(false))
                {
                    continue;
                }

                bytes = await fs.ReadAllBytesAsync(key, cancellationToken).ConfigureAwait(false);
            }
            catch (FileNotFoundException)
            {
                continue;
            }
            catch (Exception e) when (e is IOException or UnauthorizedAccessException)
            {
                // A marker that is there but cannot be read is still reported, and never blocks the restore.
                found.Add((key, Unreadable(key, e)));
                continue;
            }

            found.Add((key, Describe(key, bytes)));
        }

        return found;
    }

    /// <summary>The line a leftover marker <paramref name="key"/> holding <paramref name="bytes"/> is reported as.</summary>
    internal static string Describe(string key, ReadOnlySpan<byte> bytes)
    {
        var what = key == Restore ? "restore" : "checkpoint";
        Marker? marker = null;
        try
        {
            marker = JsonSerializer.Deserialize<Marker>(bytes);
        }
        catch (JsonException)
        {
        }

        return marker is { } m
            ? string.Create(CultureInfo.InvariantCulture,
                $"the process (pid {m.Pid}) ended during the {what} of {(m.Tick >= 0 ? "tick " + m.Tick.ToString(CultureInfo.InvariantCulture) : "an unknown tick")} (started {m.Time}); cause unknown")
            : $"a process ended during a {what} (its marker '{key}' is unreadable); cause unknown";
    }

    /// <summary>The line a leftover marker <paramref name="key"/> that could not be read is reported as.</summary>
    internal static string Unreadable(string key, Exception e) =>
        $"a process ended during a {(key == Restore ? "restore" : "checkpoint")} (its marker '{key}' could not be read: {e.GetType().Name}: {e.Message}); cause unknown";

    private sealed record Marker(long Tick, string Time, int Pid);
}
