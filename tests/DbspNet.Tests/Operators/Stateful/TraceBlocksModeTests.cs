// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Core.Operators.Stateful.Blocks;
using Xunit;

namespace DbspNet.Tests.Operators.Stateful;

/// <summary><c>DBSPNET_TRACE_BLOCKS</c>: blocks are on unless turned off (docs/design-flat-trace-state.md §3.25);
/// <c>DBSPNET_TRACE_BLOCKS_FREEZE</c>: every insert freezes by default.</summary>
public class TraceBlocksModeTests
{
    [Theory]
    [InlineData(null, new[] { "all" })]
    [InlineData("", new[] { "all" })]
    [InlineData("  ", new[] { "all" })]
    [InlineData("off", new string[0])]
    [InlineData("NONE", new string[0])]
    [InlineData("join,agg", new[] { "join", "agg" })]
    [InlineData("all", new[] { "all" })]
    public void Setting_ParsesToKinds(string? setting, string[] expected) =>
        Assert.Equal(expected, TraceBlocksMode.ParseKinds(setting));

    // DBSPNET_TRACE_BLOCKS_FREEZE: every insert freezes unless a positive threshold is set
    // (docs/design-tpcdi-batch1.md §7c; 65,536 restores the default before 2026-11-28).
    [Theory]
    [InlineData(null, 1)]
    [InlineData("", 1)]
    [InlineData("0", 1)]
    [InlineData("-5", 1)]
    [InlineData("x", 1)]
    [InlineData("65536", 65536)]
    [InlineData("4096", 4096)]
    public void FreezeSetting_DefaultsToEveryInsert(string? setting, int expected) =>
        Assert.Equal(expected, TraceBlocksMode.ParseFreeze(setting));
}
