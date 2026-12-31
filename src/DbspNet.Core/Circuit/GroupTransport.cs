// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Buffers.Binary;
using DbspNet.Core.IO;

namespace DbspNet.Core.Circuit;

/// <summary>
/// What a message between two groups of workers is, whatever it carries (docs/design-distributed.md, D3 and D14). A frame
/// (<see cref="ExchangeFrames"/>) names none of this. It is enough to put messages back in order, and to tell a duplicate, a
/// missing one, and one of an earlier tick or an earlier life of the cluster.
/// </summary>
/// <param name="Incarnation">Which life of the cluster it belongs to.</param>
/// <param name="Tick">The tick it was sent in.</param>
/// <param name="Exchange">The exchange's position in the build, or <see cref="NoExchange"/> for a marker.</param>
/// <param name="Source">The sending worker's global id.</param>
/// <param name="Destination">The receiving worker's global id, or <see cref="WholeGroup"/>.</param>
/// <param name="Position">How many messages the source sent this group before it, in this tick and exchange. A
/// completion's is therefore the number of messages it follows.</param>
/// <param name="Completes">It is the source's completion. The frame says so too, but the header has a checksum that is cheap
/// to check when the message arrives: taken for a batch, a completion would leave its worker waiting for ever.</param>
internal readonly record struct GroupMessage(
    long Incarnation, long Tick, int Exchange, int Source, int Destination, int Position, bool Completes)
{
    /// <summary>The destination of a broadcast: every worker of the group it was sent to.</summary>
    public const int WholeGroup = -1;

    /// <summary>The exchange of a marker, which counts messages and is none (<see cref="GroupMarker"/>).</summary>
    public const int NoExchange = -1;

    public bool IsMarker => Exchange == NoExchange;

    /// <summary>A marker's header. Any worker of the group that sends it will do as its source.</summary>
    public static GroupMessage Marker(long incarnation, long tick, int source) =>
        new(incarnation, tick, NoExchange, source, WholeGroup, Position: 0, Completes: false);

    /// <summary>The length of <see cref="Write"/>'s bytes.</summary>
    public const int Bytes = 56;

    private const uint Magic = 0x4D584244; // "DBXM"
    private const uint Version = 1;

    /// <summary>Little-endian: magic, version, incarnation, tick, exchange, source, destination, position, completes (int64: 0 or 1), and
    /// the <see cref="ContentChecksum"/> of all that.</summary>
    public void Write(Span<byte> to)
    {
        BinaryPrimitives.WriteUInt32LittleEndian(to, Magic);
        BinaryPrimitives.WriteUInt32LittleEndian(to[4..], Version);
        BinaryPrimitives.WriteInt64LittleEndian(to[8..], Incarnation);
        BinaryPrimitives.WriteInt64LittleEndian(to[16..], Tick);
        BinaryPrimitives.WriteInt32LittleEndian(to[24..], Exchange);
        BinaryPrimitives.WriteInt32LittleEndian(to[28..], Source);
        BinaryPrimitives.WriteInt32LittleEndian(to[32..], Destination);
        BinaryPrimitives.WriteInt32LittleEndian(to[36..], Position);
        BinaryPrimitives.WriteInt64LittleEndian(to[40..], Completes ? 1 : 0);
        BinaryPrimitives.WriteUInt64LittleEndian(to[48..], ContentChecksum.Of(to[..48]));
    }

    /// <summary>What <see cref="Write"/> wrote; anything else throws <see cref="InvalidDataException"/>.</summary>
    public static GroupMessage Read(ReadOnlySpan<byte> from)
    {
        if (from.Length < Bytes || BinaryPrimitives.ReadUInt32LittleEndian(from) != Magic)
        {
            throw new InvalidDataException("a message between groups does not start as one");
        }

        if (BinaryPrimitives.ReadUInt32LittleEndian(from[4..]) is var version && version != Version)
        {
            throw new InvalidDataException($"a message between groups is of version {version}; this engine reads {Version}");
        }

        if (BinaryPrimitives.ReadUInt64LittleEndian(from[48..]) != ContentChecksum.Of(from[..48]))
        {
            throw new InvalidDataException("the checksum of a message between groups does not match its header");
        }

        if (BinaryPrimitives.ReadInt64LittleEndian(from[40..]) is var completes && completes is not (0 or 1))
        {
            throw new InvalidDataException($"a message between groups says {completes} where 0 or 1 is whether it completes its source");
        }

        return new GroupMessage(
            BinaryPrimitives.ReadInt64LittleEndian(from[8..]),
            BinaryPrimitives.ReadInt64LittleEndian(from[16..]),
            BinaryPrimitives.ReadInt32LittleEndian(from[24..]),
            BinaryPrimitives.ReadInt32LittleEndian(from[28..]),
            BinaryPrimitives.ReadInt32LittleEndian(from[32..]),
            BinaryPrimitives.ReadInt32LittleEndian(from[36..]),
            completes == 1);
    }
}

/// <summary>
/// One group's end of what joins the groups of a cluster (docs/design-distributed.md, D3 and D10). A message may come late, out of
/// order or more than once, and so may one of an earlier incarnation. It comes unaltered, or the transport says that it failed. One may also never come: a
/// marker (<see cref="GroupMessage.IsMarker"/>) then shows it. A marker is not lost, and comes after every message sent to
/// that group before it that will ever come, though copies may follow, of a marker too.
/// </summary>
/// <remarks>Disposing it, from any thread, ends a <see cref="Receive"/> that waits and lets go of whatever has not been
/// received.</remarks>
internal interface IGroupTransport : IDisposable
{
    /// <summary>Which life of the cluster this end belongs to. Whoever starts the cluster picks it, the same for every group and
    /// higher than any before, also when a program is rebuilt: a group ignores what comes from a lower one.</summary>
    long Incarnation { get; }

    /// <summary>Send <paramref name="frame"/> to <paramref name="group"/>. Its bytes are only read during the call, so the same
    /// frame can go to several groups. From any worker's thread. While the link is full it waits for the other group's receive thread, never
    /// for its workers (D5).</summary>
    /// <param name="abort">The circuit's. It ends the wait, with an <see cref="OperationCanceledException"/>: if the other group is gone, nothing else
    /// does, and the workers stop before the transport is disposed.</param>
    void Send(int group, in GroupMessage message, ReadOnlyMemory<byte> frame, CancellationToken abort);

    /// <summary>Send a marker, behind every message sent to <paramref name="group"/> before it. From the control side's thread, so it never waits: if the
    /// link is full, the transport keeps the marker until there is room. Its bytes are only read during the call.</summary>
    void SendMarker(int group, in GroupMessage marker, ReadOnlyMemory<byte> bytes);

    /// <summary>The next message for this group, waiting for one; false once this end is disposed. One thread calls it. The
    /// frame belongs to the caller. It throws when the link to a group failed, and a <see cref="GroupLeftException"/>, once, when a group
    /// closed its end in good order: after that one it can be called again.</summary>
    bool Receive(out GroupMessage message, out ExchangeFrame frame);
}
