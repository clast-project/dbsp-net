// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Buffers;
using DbspNet.Sql.Compiler;

namespace DbspNet.Tests.Sql;

/// <summary>The accumulator behind the DOUBLE aggregates (#209): deleting a value undoes it, whatever it was.</summary>
public sealed class DoubleSumTests
{
    private static double Sum(params double[] values)
    {
        var sum = default(DoubleSum);
        foreach (var v in values)
        {
            sum.Add(v, 1);
        }

        return sum.Value;
    }

    [Fact]
    public void OrdinaryValues_AddAsAPlainTotal_BitForBit()
    {
        var random = new Random(209);
        var sum = default(DoubleSum);
        var plain = 0.0;
        for (var i = 0; i < 10_000; i++)
        {
            var v = (random.NextDouble() - 0.5) * Math.Pow(10, random.Next(-30, 200));
            var w = random.Next(-3, 4);
            sum.Add(v, w);
            plain += v * w;
            Assert.Equal(BitConverter.DoubleToInt64Bits(plain), BitConverter.DoubleToInt64Bits(sum.Value));
        }

        Assert.False(sum.HoldsRare);
    }

    [Theory]
    [InlineData(new[] { double.NaN })]
    [InlineData(new[] { double.PositiveInfinity })]
    [InlineData(new[] { double.NegativeInfinity })]
    [InlineData(new[] { double.PositiveInfinity, double.NegativeInfinity, double.NaN })]
    [InlineData(new[] { 1e308, 1.1e308 })]
    [InlineData(new[] { 1.7e308, -1.3e300, 9.9e250 })]
    public void DeletedValues_LeaveNothing(double[] values)
    {
        var sum = default(DoubleSum);
        sum.Add(0.1, 3);
        var before = sum.Value;
        foreach (var v in values)
        {
            sum.Add(v, 2);
        }

        Assert.True(sum.HoldsRare);
        foreach (var v in values)
        {
            sum.Add(v, -2);
        }

        Assert.False(sum.HoldsRare);
        Assert.Equal(before, sum.Value);
    }

    [Fact]
    public void Value_FollowsIeee()
    {
        Assert.Equal(double.NaN, Sum(1, double.NaN, double.PositiveInfinity));
        Assert.Equal(double.NaN, Sum(double.PositiveInfinity, double.NegativeInfinity));
        Assert.Equal(double.PositiveInfinity, Sum(double.PositiveInfinity, -1e308, 5));
        Assert.Equal(double.NegativeInfinity, Sum(double.NegativeInfinity, 1e308));
        Assert.Equal(double.PositiveInfinity, Sum(1e308, 1.1e308));
        Assert.Equal(double.NegativeInfinity, Sum(-1e308, -1.1e308));
        Assert.Equal(double.MaxValue, Sum(double.MaxValue, 1));
        Assert.Equal(-1.5e300, Sum(-1.5e300));
        Assert.Equal(1e300 + 3e299, Sum(1e300, 3e299));

        var negative = default(DoubleSum);
        negative.Add(double.PositiveInfinity, -1);
        Assert.Equal(double.NegativeInfinity, negative.Value);
    }

    // The exact sum has more than 64 bits, and only its lowest say that it is past the midpoint of two doubles.
    [Fact]
    public void HugeSum_RoundsToNearest()
    {
        var one = Math.ScaleB(1.0, 1000);
        Assert.Equal(one, Sum(one, Math.ScaleB(1.0, 947)));
        Assert.Equal(Math.BitIncrement(one), Sum(one, Math.ScaleB(1.0, 947), Math.ScaleB(1.0, 850)));
    }

    // The huge and the ordinary part are added before anything is rounded: rounded first, the huge part's low bit
    // is gone when the ordinary part cancels the rest, and it can't break the huge part's tie.
    [Fact]
    public void HugeAndOrdinarySums_AreRoundedTogether()
    {
        var huge = Math.ScaleB(1.0, 800);
        var half = Math.ScaleB(1.0, 799);
        Assert.Equal(Math.ScaleB(1.0, 748), Sum(-half, -half, -half, -half, huge, Math.BitIncrement(huge)));
        Assert.Equal(-Math.ScaleB(1.0, 748), Sum(half, half, half, half, -huge, -Math.BitIncrement(huge)));

        var one = Math.ScaleB(1.0, 1000);
        var tie = Math.ScaleB(1.0, 947); // half a unit in the last place of one
        Assert.Equal(one, Sum(one, tie));
        Assert.Equal(Math.BitIncrement(one), Sum(one, tie, 1));
        Assert.Equal(Math.BitIncrement(one), Sum(one, tie, double.Epsilon));
        Assert.Equal(one, Sum(one, tie, -double.Epsilon));
    }

    // A sum that passes the DOUBLE range on the way is not infinite, whatever the order.
    [Fact]
    public void HugeSum_DoesNotDependOnOrder()
    {
        Assert.Equal(1e308, Sum(1e308, 1.1e308, -1.1e308));
        Assert.Equal(1e308, Sum(1.1e308, -1.1e308, 1e308));
    }

    [Theory]
    [InlineData(new double[0])]
    [InlineData(new[] { 0.1, -7e40 })]
    [InlineData(new[] { 0.1, double.NaN, double.NaN, double.PositiveInfinity })]
    [InlineData(new[] { 0.1, double.NegativeInfinity })]
    [InlineData(new[] { 0.1, 1e308, 1.1e308, -1e250 })]
    public void WrittenState_ReadsBack_AndCanStillBeUndone(double[] values)
    {
        var sum = default(DoubleSum);
        foreach (var v in values)
        {
            sum.Add(v, 1);
        }

        var buffer = new ArrayBufferWriter<byte>();
        sum.Write(buffer);
        LinearStateIo.WriteInt64(buffer, 42);

        var reader = buffer.WrittenSpan;
        var read = DoubleSum.Read(ref reader);
        Assert.Equal(42, LinearStateIo.ReadInt64(ref reader)); // it took its own bytes and no more
        Assert.True(reader.IsEmpty);
        Assert.Equal(sum.Value, read.Value);

        foreach (var v in values.Where(v => !(Math.Abs(v) < 1e200)))
        {
            sum.Add(v, -1);
            read.Add(v, -1);
        }

        Assert.False(read.HoldsRare);
        Assert.Equal(sum.Value, read.Value);
    }
}
