// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Buffers.Binary;
using System.Net;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace DbspNet.Core.Circuit;

[JsonConverter(typeof(JsonStringEnumConverter<ControlKind>))]
internal enum ControlKind
{
    /// <summary>I am here. From either end; a group says how it is.</summary>
    Beat,

    // To a group.
    Compile,
    Join,
    Go,
    Ask,
    Mark,
    Abort,

    // From a group.
    Built,
    Planned,
    Ready,
    Done,
    Failed,
    Faulted,
    Report,
}

/// <summary>An exception, as another process can hear of it.</summary>
/// <param name="Type">Its type's name.</param>
/// <param name="Group">Of a <see cref="GroupFailedException"/>.</param>
/// <param name="Peer">Of that one, and of a <see cref="GroupLinkException"/>.</param>
/// <param name="Workers">Of a <see cref="DbspHangException"/>.</param>
internal sealed record FailureWords(string Type, string Message, int? Group = null, int? Peer = null, IReadOnlyList<WorkerPosition>? Workers = null)
{
    // An exception can say anything. What is longer is of no use to whoever reads it.
    private const int MostChars = 100_000;

    internal static FailureWords Of(Exception e)
    {
        // Only the first of several says which it is; the others are on the group's own side.
        var root = ClusterControl.Root(e);
        var message = root.Message.Length > MostChars ? root.Message[..MostChars] + "…" : root.Message;
        return root switch
        {
            DbspHangException h => new(nameof(DbspHangException), message, Workers: h.Workers),
            GroupFailedException g => new(nameof(GroupFailedException), message, g.Group, g.Peer),
            GroupLinkException l => new(nameof(GroupLinkException), message, Peer: l.Peer),
            RemoteFailureException r => new(r.Type, message),
            AggregateException { InnerException: DbspHangException h } => Of(h),
            _ => new(root.GetType().Name, message),
        };
    }

    /// <summary>The same, for whoever tells them apart; the rest is a <see cref="RemoteFailureException"/>.</summary>
    internal Exception ToException() => this switch
    {
        { Type: nameof(DbspHangException) } => new DbspHangException(Message, Workers ?? [], [], capacity: 0),
        { Type: nameof(GroupFailedException), Group: { } group } => new GroupFailedException(group, Peer, Message),
        { Type: nameof(GroupLinkException), Peer: { } peer } => new GroupLinkException(peer, Message),
        _ => new RemoteFailureException(Type, Message),
    };
}

/// <summary>One message of a control connection. What a kind does not need is null.</summary>
/// <param name="Tick">Of a go, an ask, a mark and a done.</param>
/// <param name="Previous">The tick that <paramref name="Values"/> are the result of, in a go.</param>
/// <param name="Values">A go's last boundary, or a done's partials.</param>
/// <param name="To">The group that a marker is for.</param>
/// <param name="Facts">What a group's process is, or what it compiled.</param>
/// <param name="Agreed">Of a join: <see cref="GroupIntroduction.Agreed"/>.</param>
/// <param name="Addresses">Of a join, by group; of a planned, the group's own.</param>
/// <param name="Input">Of a go: <see cref="TickGo.Input"/>.</param>
/// <param name="Ran">Of a done: <see cref="TickDone.Report"/>.</param>
/// <param name="Failure">Of an abort, a failed and a faulted; in a beat and a report, what failed the group earlier.</param>
internal sealed record ControlMessage(
    [property: JsonRequired] ControlKind Kind,
    long? Tick = null,
    long? Round = null,
    long? Clock = null,
    long? Previous = null,
    CollectiveValue[]? Values = null,
    int? To = null,
    FailureWords? Failure = null,
    GroupReport? Report = null,
    DiskWait? Disk = null,
    IReadOnlyList<PlanFact>? Facts = null,
    string? Agreed = null,
    string?[]? Addresses = null,
    string? Input = null,
    TickReport? Ran = null)
{
    /// <summary>The most that a message may take. A report takes a few hundred bytes for each worker.</summary>
    internal const int MostBytes = 16 << 20;

    /// <summary>What comes before the JSON: its length, and that again with every bit turned (int32 each, little-endian).</summary>
    internal const int PrefixBytes = 8;

    internal static ControlMessage Go(in TickGo go) => new(ControlKind.Go, go.Tick, Clock: go.Clock, Previous: go.Previous.Tick, Values: go.Previous.Values, Input: go.Input);

    internal static ControlMessage Done(in TickDone done) => new(ControlKind.Done, done.Tick, Values: done.Partials, Ran: done.Report);

    internal static ControlMessage Beat(in GroupHealth health) => new(ControlKind.Beat, Failure: Words(health.Fault), Disk: health.Disk);

    internal static ControlMessage Reported(long round, GroupReport report, in GroupHealth health) =>
        new(ControlKind.Report, Round: round, Report: report, Failure: Words(health.Fault), Disk: health.Disk);

    private static FailureWords? Words(Exception? fault) => fault is null ? null : FailureWords.Of(fault);

    /// <summary>A go with the result of the tick before it, which only the first has none of: whoever ran without it would hold other values than its peers, and not know.</summary>
    internal TickGo ToGo()
    {
        var go = new TickGo(Need(Tick), Need(Clock), new BoundaryResult(Need(Previous), Values), Input);
        return go.Previous.Tick == go.Tick - 1 && (Values is not null || go.Tick == 1)
            ? go
            : throw new InvalidDataException($"told to run tick {go.Tick} {(Values is null ? "without a result" : "with the result of tick " + go.Previous.Tick)}");
    }

    internal TickDone ToDone() =>
        Ran is null || (Ran.Tables is { } tables && tables.All(t => t?.Table is not null)) ? new(Need(Tick), Need(Values), Ran) : throw Incomplete();

    internal static ControlMessage Join(GroupIntroduction introduction) =>
        new(ControlKind.Join, Agreed: introduction.Agreed, Addresses: [.. introduction.Addresses.Select(a => a?.ToString())]);

    internal static ControlMessage Planned(PlanSignature plan, IPEndPoint? address) => new(ControlKind.Planned, Facts: plan.Facts, Addresses: [address?.ToString()]);

    internal GroupIntroduction ToIntroduction() => new(Need(Agreed), [.. Need(Addresses).Select(Address)]);

    /// <summary>Where the group that says this listens.</summary>
    internal IPEndPoint? OwnAddress => Need(Addresses) is [var own] ? Address(own) : throw Incomplete();

    private static IPEndPoint? Address(string? text) =>
        text is null ? null : IPEndPoint.TryParse(text, out var address) && address.Port != 0 ? address : throw new InvalidDataException("an address that is none");

    internal PlanSignature SignatureOf(int group)
    {
        var facts = Need(Facts);
        return facts.All(f => f.Section is not null && f.Item is not null && f.Value is not null) ? new PlanSignature(group, facts) : throw Incomplete();
    }

    internal GroupHealth Health => new(Failure?.ToException(), Disk);

    /// <summary>A report whose counts are of so many groups.</summary>
    internal GroupReport ReportOf(int groups)
    {
        var r = Need(Report);
        return r.Sent?.Length == groups && r.Received?.Length == groups && r.Marked?.Length == groups && r.Missing?.Length == groups && r.Workers is not null
            ? r
            : throw new InvalidDataException($"a report that is not of {groups} groups");
    }

    internal T Need<T>(T? part)
        where T : struct => part ?? throw Incomplete();

    internal T Need<T>(T? part)
        where T : class => part ?? throw Incomplete();

    private InvalidDataException Incomplete() => new($"a control message lacks what a {Kind} has");

    /// <summary>With its prefix, as it goes over the connection.</summary>
    internal byte[] Encode()
    {
        var json = JsonSerializer.SerializeToUtf8Bytes(this, ControlJson.Default.ControlMessage);
        if (json.Length > MostBytes)
        {
            if (Failure?.Workers is not null)
            {
                return (this with { Failure = Failure with { Workers = null } }).Encode(); // a hang's are those of every group; that it failed has to arrive
            }

            throw new InvalidDataException($"a control message ({Kind}) of {json.Length} bytes: {MostBytes} is the most");
        }

        var bytes = new byte[PrefixBytes + json.Length];
        BinaryPrimitives.WriteInt32LittleEndian(bytes, json.Length);
        BinaryPrimitives.WriteInt32LittleEndian(bytes.AsSpan(4), ~json.Length);
        json.CopyTo(bytes, PrefixBytes);
        return bytes;
    }

    /// <summary>The length that a prefix gives.</summary>
    internal static int ReadLength(ReadOnlySpan<byte> prefix)
    {
        var length = BinaryPrimitives.ReadInt32LittleEndian(prefix);
        if (length <= 0 || BinaryPrimitives.ReadInt32LittleEndian(prefix[4..]) != ~length)
        {
            throw new InvalidDataException("no control message starts so");
        }

        return length <= MostBytes ? length : throw new InvalidDataException($"a control message of {length} bytes: {MostBytes} is the most");
    }

    internal static ControlMessage Decode(ReadOnlySpan<byte> json)
    {
        try
        {
            return JsonSerializer.Deserialize(json, ControlJson.Default.ControlMessage) ?? throw new InvalidDataException("a control message that is null");
        }
        catch (JsonException e)
        {
            throw new InvalidDataException("a control message is not what was sent: " + e.Message, e);
        }
    }
}

[JsonSourceGenerationOptions(DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull)]
[JsonSerializable(typeof(ControlMessage))]
internal sealed partial class ControlJson : JsonSerializerContext;
