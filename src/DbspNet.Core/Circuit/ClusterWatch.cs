// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Buffers.Binary;
using System.Globalization;
using DbspNet.Core.IO;

namespace DbspNet.Core.Circuit;

/// <summary>What the workers of a group can still do in a tick by themselves (docs/design-distributed.md, D10).</summary>
internal enum GroupState
{
    /// <summary>Something: one runs, has yet to begin, or has failed and is about to say so. Whatever else a report says may be old.</summary>
    Running,

    /// <summary>Nothing until another message comes: all wait, at least one of them for another group.</summary>
    Quiet,

    /// <summary>Nothing at all: all wait, and only for each other. The group's own hang watch sees that, and fails it.</summary>
    Stuck,

    /// <summary>The tick is over here: nothing of it can come that matters.</summary>
    Done,
}

/// <summary>The first message that is missing on a link.</summary>
/// <param name="Exchange">The exchange's position in the build, and</param>
/// <param name="Label">its name.</param>
/// <param name="Source">The global id of the worker that sent it.</param>
/// <param name="Position">Its place among those this worker sent the group in this tick and exchange.</param>
internal sealed record MissingMessage(int Exchange, string Label, int Source, int Position);

/// <summary>
/// Where a group is, at one moment: what the control side judges by (<see cref="ClusterWatch"/>). Each count is by the other
/// group, and since the circuit started. If the group is not running, none but <see cref="Marked"/> changes until another message comes.
/// </summary>
/// <param name="Sent">Messages sent to it.</param>
/// <param name="Received">Messages that came from it, each counted once.</param>
/// <param name="Marked">How many it had sent, as its last marker of this tick says; 0 without one. All of those have come that ever will.</param>
/// <param name="Missing">The first message it marked that did not come.</param>
/// <param name="Workers">Where the group's workers are.</param>
internal sealed record GroupReport(
    GroupState State, long[] Sent, long[] Received, long[] Marked, MissingMessage?[] Missing, IReadOnlyList<WorkerPosition> Workers)
{
    /// <summary>
    /// What <paramref name="workers"/> can still do in their tick. The caller sees to it that no message is filed meanwhile.
    /// </summary>
    /// <remarks>Read twice, as <see cref="HangWatch.Deadlock"/> does and for the same reasons: a worker read as waiting may be released
    /// by one that is read later; and one that failed releases its peers, which read as waiting until their threads run.</remarks>
    internal static GroupState StateOf(WorkerProgress[] workers, Action? betweenPasses = null)
    {
        var versions = new int[workers.Length];
        var (exchange, outside) = (false, false);
        for (var i = 0; i < workers.Length; i++)
        {
            versions[i] = workers[i].Version;
            if (workers[i].LiveWait() is not { } wait)
            {
                return GroupState.Running;
            }

            exchange |= wait.State == WorkerState.AtExchange;
            outside |= wait.Point.EndsFromOutside;
        }

        betweenPasses?.Invoke();
        foreach (var w in workers)
        {
            if (w.Status is { } status && Volatile.Read(ref status[w.LocalIndex]) == WorkerProgress.Failed)
            {
                return GroupState.Running;
            }
        }

        for (var i = 0; i < workers.Length; i++)
        {
            if (workers[i].LiveWait() is null || workers[i].Version != versions[i])
            {
                return GroupState.Running;
            }
        }

        // All at "done": the tick is about to end.
        return !exchange ? GroupState.Running : outside ? GroupState.Quiet : GroupState.Stuck;
    }
}

/// <summary>
/// What a group says it has sent another, on the link itself: it comes after all of that which will ever come (docs/design-distributed.md, D10).
/// </summary>
/// <param name="Total">Messages since the circuit started.</param>
/// <param name="Tick">Those of this tick, by exchange and source, in that order.</param>
internal sealed record GroupMarker(long Total, IReadOnlyList<(int Exchange, int Source, int Count)> Tick)
{
    private const uint Magic = 0x4B584244; // "DBXK"
    private const int HeaderBytes = 16;
    private const int EntryBytes = 12;
    private const int ChecksumBytes = 8;

    /// <summary>Little-endian: magic, entries (int32), total, each entry's three int32, and the <see cref="ContentChecksum"/> of all that.</summary>
    public byte[] Encode()
    {
        var bytes = new byte[HeaderBytes + (Tick.Count * EntryBytes) + ChecksumBytes];
        BinaryPrimitives.WriteUInt32LittleEndian(bytes, Magic);
        BinaryPrimitives.WriteInt32LittleEndian(bytes.AsSpan(4), Tick.Count);
        BinaryPrimitives.WriteInt64LittleEndian(bytes.AsSpan(8), Total);
        var to = bytes.AsSpan(HeaderBytes);
        foreach (var (exchange, source, count) in Tick)
        {
            BinaryPrimitives.WriteInt32LittleEndian(to, exchange);
            BinaryPrimitives.WriteInt32LittleEndian(to[4..], source);
            BinaryPrimitives.WriteInt32LittleEndian(to[8..], count);
            to = to[EntryBytes..];
        }

        BinaryPrimitives.WriteUInt64LittleEndian(to, ContentChecksum.Of(bytes.AsSpan(0, bytes.Length - ChecksumBytes)));
        return bytes;
    }

    /// <summary>What <see cref="Encode"/> wrote; anything else throws <see cref="InvalidDataException"/>.</summary>
    public static GroupMarker Decode(ReadOnlySpan<byte> bytes)
    {
        if (bytes.Length < HeaderBytes + ChecksumBytes
            || BinaryPrimitives.ReadUInt32LittleEndian(bytes) != Magic
            || BinaryPrimitives.ReadUInt64LittleEndian(bytes[^ChecksumBytes..]) != ContentChecksum.Of(bytes[..^ChecksumBytes])
            || HeaderBytes + ((long)BinaryPrimitives.ReadInt32LittleEndian(bytes[4..]) * EntryBytes) + ChecksumBytes != bytes.Length)
        {
            throw new InvalidDataException("a marker between groups is not what was sent");
        }

        var entries = new (int, int, int)[BinaryPrimitives.ReadInt32LittleEndian(bytes[4..])];
        for (var i = 0; i < entries.Length; i++)
        {
            var at = bytes[(HeaderBytes + (i * EntryBytes))..];
            entries[i] = (BinaryPrimitives.ReadInt32LittleEndian(at), BinaryPrimitives.ReadInt32LittleEndian(at[4..]), BinaryPrimitives.ReadInt32LittleEndian(at[8..]));
        }

        return new GroupMarker(BinaryPrimitives.ReadInt64LittleEndian(bytes[8..]), entries);
    }
}

/// <summary>What the control side is to do: fail every group with the verdict; or have the first group of each link send the
/// second a marker, and ask for reports again; or, with neither, only the latter.</summary>
internal sealed record ClusterFinding(DbspHangException? Verdict, IReadOnlyList<(int From, int To)> Unsettled);

/// <summary>
/// The cluster's hang watch (docs/design-distributed.md, D10): whether a tick can still end, from one report of every group. No group can
/// tell by itself: it waits for others, and they may be slow.
/// </summary>
/// <remarks>
/// <para><b>One round is enough</b>, though the reports are of different moments. Let every group be quiet or done in its own, and every link
/// settled: what was sent on it has come, or a marker shows that it never will. The first group to go on after its report would need a
/// message sent after its sender's report, so by a group that had gone on before it: there is none. (Mattern 1987: a second round is
/// for counts summed over the links, which can agree when no link's do.)</para>
/// <para><b>How often it is asked changes nothing.</b> It speaks only once nothing can move, and where a tick stops does not depend on
/// when anyone looked. So it waits for every link, not for the first that lost something; and it leaves to a group's own watch what that sees.</para>
/// </remarks>
internal static class ClusterWatch
{
    private static readonly ClusterFinding None = new(null, []);

    /// <param name="tick">The tick every group was told to run.</param>
    /// <param name="reports">One of each group, taken for that tick.</param>
    internal static ClusterFinding Decide(long tick, IReadOnlyList<GroupReport> reports)
    {
        if (reports.Any(r => r.State is GroupState.Running or GroupState.Stuck) || reports.All(r => r.State == GroupState.Done))
        {
            return None;
        }

        var unsettled = new List<(int From, int To)>();
        var lost = new List<(int From, int To, MissingMessage First)>();
        for (var to = 0; to < reports.Count; to++)
        {
            // A group that is done received all it waited for. What it did not take part in is its peers' deadlock, not a loss.
            if (reports[to].State == GroupState.Done)
            {
                continue;
            }

            for (var from = 0; from < reports.Count; from++)
            {
                if (from == to || reports[from].Sent[to] == reports[to].Received[from])
                {
                    continue;
                }

                if (reports[to].Marked[from] == reports[from].Sent[to] && reports[to].Missing[from] is { } missing)
                {
                    lost.Add((from, to, missing));
                }
                else
                {
                    unsettled.Add((from, to));
                }
            }
        }

        if (unsettled.Count > 0)
        {
            return new ClusterFinding(null, unsettled);
        }

        string verdict;
        if (lost.Count > 0)
        {
            var (from, to, m) = lost.OrderBy(l => l.First.Exchange).ThenBy(l => l.First.Source).ThenBy(l => l.To).First();
            verdict = string.Create(CultureInfo.InvariantCulture,
                $"a message from group {from} to group {to} was lost: message {m.Position} of worker {m.Source} in exchange {m.Exchange} ({m.Label})");
        }
        else
        {
            verdict = "every group waits for another, and nothing is on its way (a deadlock)";
        }

        var workers = reports.SelectMany(r => r.Workers).ToArray();
        return new ClusterFinding(
            new DbspHangException(
                string.Create(CultureInfo.InvariantCulture, $"Tick {tick} of the cluster hung: {verdict}.") + string.Concat(workers.Select(w => "\n  " + w)),
                workers, [], capacity: 0),
            []);
    }
}
