// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Core.Algebra;
using DbspNet.Core.Circuit;
using DbspNet.Core.Collections;
using DbspNet.Core.Operators.Linear;
using DbspNet.Core.Operators.Stateful;
using DbspNet.Core.Operators.Stateful.Aggregators;

namespace DbspNet.Tests.Operators;

/// <summary>
/// The Core aggregators over multisets: a row of weight w counts w times (in AVG's divisor as in its
/// sum), and MIN / MAX use SQL's order of DOUBLE, where NaN is above every value.
/// </summary>
public class AggregatorWeightAndOrderTests
{
    private static (RootCircuit Circuit, InputHandle<ZSet<(string Key, T Value), Z64>> Input, OutputHandle<ZSet<(string Key, TOut Value), Z64>> Output)
        Build<T, TOut>(IAggregator<T, TOut> aggregator)
        where T : notnull
        where TOut : notnull
    {
        InputHandle<ZSet<(string, T), Z64>>? ih = null;
        OutputHandle<ZSet<(string Key, TOut Value), Z64>>? oh = null;
        var c = RootCircuit.Build(b =>
        {
            var (h, s) = b.ZSetInput<(string, T), Z64>();
            ih = h;
            oh = b.Output(b.IncrementalAggregate(b.GroupProject(s, r => r.Item1, r => r.Item2), aggregator));
        });
        return (c, ih!, oh!);
    }

    [Fact]
    public void Avg_CountsADuplicateRowByItsWeight()
    {
        var (c, ih, oh) = Build(new AvgAggregator<long>());
        ih.Push(ZSet.FromEntries([(("g", 10L), new Z64(2)), (("g", 40L), Z64.One)]));
        c.Step();

        // (10 + 10 + 40) / 3, not (2 * 10 + 40) / 2.
        Assert.Equal(Z64.One, oh.Current.WeightOf(("g", 20.0)));
        Assert.Equal(1, oh.Current.Count);
    }

    [Fact]
    public void Max_Double_NaNIsTheMaximum()
    {
        var (c, ih, oh) = Build(MinMaxAggregator<double>.Max());
        ih.Push(ZSet.FromEntries([(("g", 1.0), Z64.One), (("g", double.NaN), Z64.One), (("g", double.PositiveInfinity), Z64.One)]));
        c.Step();

        var (row, weight) = Assert.Single(oh.Current);
        Assert.Equal(Z64.One, weight);
        Assert.True(double.IsNaN(row.Value));
    }

    [Fact]
    public void Min_Double_NaNIsNotTheMinimum()
    {
        var (c, ih, oh) = Build(MinMaxAggregator<double>.Min());
        ih.Push(ZSet.FromEntries([(("g", double.NaN), Z64.One), (("g", 2.0), Z64.One)]));
        c.Step();

        Assert.Equal(Z64.One, oh.Current.WeightOf(("g", 2.0)));
        Assert.Equal(1, oh.Current.Count);
    }
}
