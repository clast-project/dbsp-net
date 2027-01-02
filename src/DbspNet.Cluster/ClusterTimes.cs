// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Core.Circuit;

namespace DbspNet.Cluster;

/// <summary>How long the processes of a cluster wait for each other. Every process has the same.</summary>
internal sealed record ClusterTimes
{
    internal static readonly ClusterTimes Shipped = new();

    /// <summary>How long a process may take, from its start, to connect to the control side.</summary>
    public TimeSpan Connect { get; init; } = TimeSpan.FromSeconds(30);

    /// <summary>See <see cref="ControlTimes.Build"/>, and so on.</summary>
    public TimeSpan Build { get; init; } = ControlTimes.Shipped.Build;

    public TimeSpan Compile { get; init; } = ControlTimes.Shipped.Compile;

    public TimeSpan Links { get; init; } = ControlTimes.Shipped.Links;

    public TimeSpan Ready { get; init; } = ControlTimes.Shipped.Ready;

    public TimeSpan Silence { get; init; } = ControlTimes.Shipped.Silence;

    /// <summary>How long a process may take to end when the cluster stops in good order,</summary>
    public TimeSpan Stop { get; init; } = TimeSpan.FromSeconds(30);

    /// <summary>and when the cluster has failed.</summary>
    public TimeSpan Failed { get; init; } = TimeSpan.FromSeconds(10);

    /// <summary>How long a group lives once its launcher is gone.</summary>
    public TimeSpan Orphaned { get; init; } = TimeSpan.FromSeconds(10);

    /// <summary>When the guard ends what is left then. Longer, so that a group has time to end by itself.</summary>
    public TimeSpan Guard { get; init; } = TimeSpan.FromSeconds(15);

    /// <summary>The control side says nothing to a group until all have connected, so that much silence is no sign of its end.</summary>
    internal ControlTimes ControlOfGroup => Control with { Silence = Silence > Connect ? Silence : Connect + Control.Word };

    internal ControlTimes Control => ControlTimes.Shipped with { Build = Build, Compile = Compile, Links = Links, Ready = Ready, Silence = Silence };
}
