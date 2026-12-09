// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Core.Collections;

namespace DbspNet.Tests.Collections;

/// <summary>
/// SQL's order of DOUBLE and REAL (<see cref="SqlValueOrder"/>, <see cref="SqlComparer{T}"/>): NaN is one
/// value, equal to itself and above every other value (+Infinity included); -0.0 equals 0.0; a NULL
/// sorts below every value. .NET's own <see cref="double.CompareTo(double)"/> puts NaN below everything.
/// </summary>
public class SqlValueOrderTests
{
    [Theory]
    [InlineData(1.0)]
    [InlineData(double.PositiveInfinity)]
    [InlineData(double.NegativeInfinity)]
    [InlineData(-0.0)]
    public void Double_NaN_IsAboveEveryValue(double value)
    {
        Assert.True(SqlValueOrder.Compare(double.NaN, value) > 0);
        Assert.True(SqlValueOrder.Compare(value, double.NaN) < 0);
        Assert.Equal(0, SqlValueOrder.Compare(double.NaN, double.NaN));
    }

    [Fact]
    public void Double_NegativeZero_EqualsZero()
    {
        Assert.Equal(0, SqlValueOrder.Compare(-0.0, 0.0));
        Assert.Equal(0, SqlValueOrder.Compare(0.0, -0.0));
    }

    [Theory]
    [InlineData(1.0f)]
    [InlineData(float.PositiveInfinity)]
    public void Float_NaN_IsAboveEveryValue(float value)
    {
        Assert.True(SqlValueOrder.Compare(float.NaN, value) > 0);
        Assert.True(SqlValueOrder.Compare(value, float.NaN) < 0);
        Assert.Equal(0, SqlValueOrder.Compare(float.NaN, float.NaN));
    }

    [Fact]
    public void Boxed_Double_UsesTheSqlOrder()
    {
        Assert.True(SqlValueOrder.Compare((object)double.NaN, (object)double.PositiveInfinity) > 0);
        Assert.True(SqlValueOrder.Compare((object)2.0, (object)double.NaN) < 0);
        Assert.True(SqlValueOrder.Compare((object)1L, (object)2L) < 0);
    }

    [Fact]
    public void Comparer_Double_PutsNaNLast()
    {
        var values = new List<double> { double.NaN, 3.0, double.PositiveInfinity, -1.0 };
        values.Sort(SqlComparer<double>.Default);
        Assert.Equal(-1.0, values[0]);
        Assert.Equal(3.0, values[1]);
        Assert.Equal(double.PositiveInfinity, values[2]);
        Assert.True(double.IsNaN(values[3]));
    }

    [Fact]
    public void Comparer_NullableDouble_NullBelowEveryValue_NaNAboveThem()
    {
        var cmp = SqlComparer<double?>.Default;
        Assert.True(cmp.Compare(null, double.NegativeInfinity) < 0);
        Assert.True(cmp.Compare(double.NegativeInfinity, null) > 0);
        Assert.Equal(0, cmp.Compare(null, null));
        Assert.True(cmp.Compare(double.NaN, double.PositiveInfinity) > 0);
    }

    [Fact]
    public void Comparer_NullableFloat_NullBelowEveryValue_NaNAboveThem()
    {
        var cmp = SqlComparer<float?>.Default;
        Assert.True(cmp.Compare(null, float.NegativeInfinity) < 0);
        Assert.True(cmp.Compare(float.NegativeInfinity, null) > 0);
        Assert.Equal(0, cmp.Compare(null, null));
        Assert.True(cmp.Compare(float.NaN, float.PositiveInfinity) > 0);
    }
}
