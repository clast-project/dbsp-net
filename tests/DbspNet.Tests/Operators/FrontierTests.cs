// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Core.Operators.Stateful;

namespace DbspNet.Tests.Operators;

/// <summary>
/// The frontier combinators GC reads (<see cref="MinFrontier"/>, <see cref="TransformedFrontier"/>). A
/// frontier too high drops state a future row still needs, so a join of two LATENESS inputs must use the
/// lower of the two, and an unset frontier (<see cref="long.MinValue"/>) must stay unset through a
/// transform rather than wrap to a huge value.
/// </summary>
public class FrontierTests
{
    [Fact]
    public void MinFrontier_IsTheLowestSource_WhicheverItIs()
    {
        var a = new MutableFrontier();
        var b = new MutableFrontier();
        var min = new MinFrontier([a, b]);
        a.AdvanceTo(100);
        b.AdvanceTo(40);
        Assert.Equal(40, min.Value);

        b.AdvanceTo(500);
        Assert.Equal(100, min.Value);
    }

    [Fact]
    public void MinFrontier_UnsetWhileAnySourceIsUnset()
    {
        var a = new MutableFrontier();
        var b = new MutableFrontier();
        a.AdvanceTo(100);
        Assert.Equal(long.MinValue, new MinFrontier([a, b]).Value);
    }

    [Fact]
    public void TransformedFrontier_Unset_StaysUnset()
    {
        var inner = new MutableFrontier();
        var shifted = new TransformedFrontier(inner, v => v - 10);
        Assert.Equal(long.MinValue, shifted.Value);

        inner.AdvanceTo(25);
        Assert.Equal(15, shifted.Value);
    }

    [Fact]
    public void MutableFrontier_NeverRetreats()
    {
        var f = new MutableFrontier();
        f.AdvanceTo(10);
        f.AdvanceTo(5);
        Assert.Equal(10, f.Value);
    }
}
