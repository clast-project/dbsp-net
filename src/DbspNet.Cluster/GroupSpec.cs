// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Net;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace DbspNet.Cluster;

/// <summary>What a group is started with: the first line of its standard input.</summary>
/// <param name="Group">Its number.</param>
/// <param name="Placement">The workers of every group.</param>
/// <param name="Incarnation">Which life of the cluster this is.</param>
/// <param name="Control">Where the control side listens.</param>
/// <param name="Workload">See <see cref="ClusterWorkloads"/>.</param>
/// <param name="Output">Where it writes its workers' deltas and views; null: nowhere.</param>
internal sealed record GroupSpec(
    int Group,
    int[][] Placement,
    long Incarnation,
    string Control,
    string Workload,
    string Arguments,
    ClusterInput Input,
    string? Output,
    ClusterTimes Times,
    [property: JsonConverter(typeof(ClusterSecret.Converter))] ClusterSecret Secret)
{
    internal string ToLine() => JsonSerializer.Serialize(this, ClusterJson.Default.GroupSpec);

    /// <summary>What is wrong with a line that is none is not said in full: it may hold the secret.</summary>
    internal static GroupSpec Parse(string line)
    {
        try
        {
            return JsonSerializer.Deserialize(line, ClusterJson.Default.GroupSpec) ?? throw new InvalidDataException("the first line of the standard input is null");
        }
        catch (JsonException e)
        {
            throw new InvalidDataException($"the first line of the standard input is not what starts a group (at {e.Path}, byte {e.BytePositionInLine})");
        }
    }

    [JsonIgnore]
    internal IPEndPoint ControlAddress => IPEndPoint.Parse(Control);
}

/// <summary>A line that the launcher sends to a process it started, after the first: to a group, how it is to end; to the guard, what to look after.</summary>
/// <param name="Kind">What it is.</param>
/// <param name="Why">Of a failed cluster.</param>
/// <param name="Process">To the guard, a group's process, or in its first line the launcher's,</param>
/// <param name="Spill">and that one's spill directory.</param>
/// <param name="Grace">The guard's first line: how long it waits once the launcher is gone.</param>
internal sealed record LauncherLine(LauncherWord Kind, string? Why = null, ProcessIdentity? Process = null, string? Spill = null, TimeSpan? Grace = null)
{
    internal string ToLine() => JsonSerializer.Serialize(this, ClusterJson.Default.LauncherLine);

    internal static LauncherLine Parse(string line) =>
        JsonSerializer.Deserialize(line, ClusterJson.Default.LauncherLine) ?? throw new InvalidDataException("a line that is null");
}

[JsonConverter(typeof(JsonStringEnumConverter<LauncherWord>))]
internal enum LauncherWord
{
    /// <summary>To a group: the cluster is done, end in good order.</summary>
    Stop,

    /// <summary>To a group: the cluster failed, end.</summary>
    Fail,

    /// <summary>To the guard: begin.</summary>
    Guard,

    /// <summary>To the guard: this process is of the cluster.</summary>
    Started,

    /// <summary>To the guard: all have ended, and nothing is left.</summary>
    Done,
}

[JsonSourceGenerationOptions(RespectRequiredConstructorParameters = true, RespectNullableAnnotations = true)] // a field that is missing is an error, not a null
[JsonSerializable(typeof(GroupSpec))]
[JsonSerializable(typeof(LauncherLine))]
internal sealed partial class ClusterJson : JsonSerializerContext;
