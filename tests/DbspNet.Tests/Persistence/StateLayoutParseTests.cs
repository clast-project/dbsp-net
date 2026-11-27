// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Persistence.Runs;
using Xunit;

namespace DbspNet.Tests.Persistence;

/// <summary>Runs are the default layout (issue #4); <c>DBSPNET_STATE_LAYOUT=stream</c> opts out.</summary>
public class StateLayoutParseTests
{
    [Theory]
    [InlineData(null, true)]
    [InlineData("", true)]
    [InlineData("runs", true)]
    [InlineData(" RUNS ", true)]
    [InlineData("stream", false)]
    [InlineData("Stream", false)]
    public void Parse_defaults_to_runs_and_accepts_the_stream_opt_out(string? setting, bool runs) =>
        Assert.Equal(runs, StateLayout.Parse(setting));

    [Theory]
    [InlineData("off")]
    [InlineData("streams")]
    [InlineData("single")]
    public void Parse_rejects_anything_else(string setting)
    {
        var e = Assert.Throws<ArgumentException>(() => StateLayout.Parse(setting));
        Assert.Contains("DBSPNET_STATE_LAYOUT", e.Message, StringComparison.Ordinal);
    }
}
