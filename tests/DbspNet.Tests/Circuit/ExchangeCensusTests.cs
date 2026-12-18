// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
// The exchange census (DBSPNET_EXCHANGE_CENSUS, docs/design-distributed.md I0.1): the byte estimate
// and the per-tick summary. The setting itself is read once per process, so these test the parts.
using DbspNet.Core.Algebra;
using DbspNet.Core.Circuit;
using DbspNet.Core.Collections;

namespace DbspNet.Tests.Circuit;

public class ExchangeCensusTests
{
    [Fact]
    public void RowBytes_CountsFixedWidthsStringsAndANullBitmap()
    {
        // 1 bitmap byte + long 8 + int 4 + null 0 + string (4 + 3 UTF-8 bytes) = 20.
        Assert.Equal(20, ExchangeCensus.RowBytes(new StructuralRow(1L, 2, null, "abc")));
    }

    [Fact]
    public void Measure_AddsTheWeightPerRow_AndAnEmptyBucketIsZero()
    {
        var bucket = new List<KeyValuePair<StructuralRow, Z64>>
        {
            new(new StructuralRow(1L), new Z64(1)),
            new(new StructuralRow(2L), new Z64(-1)),
        };

        // Each row: 1 bitmap byte + 8, plus an 8-byte weight.
        Assert.Equal((2L, 34L), ExchangeCensus.Measure(bucket));
        Assert.Equal((0L, 0L), ExchangeCensus.Measure<StructuralRow, Z64>(null));
    }

    [Fact]
    public void Measure_AnUnknownKeyType_CountsRowsAndReportsBytesUnknown()
    {
        var bucket = new List<KeyValuePair<Version, Z64>> { new(new Version(1, 0), new Z64(1)) };

        Assert.Equal((1L, -1L), ExchangeCensus.Measure(bucket));
    }

    [Fact]
    public void Matrix_SummarizesATick_SeparatesLocalTraffic_AndClears()
    {
        var m = new ExchangeCensusMatrix(2);
        m.Add(0, 0, (1, 10));
        m.Add(0, 1, (2, 30));
        m.Add(1, 1, (3, 5));

        // rows, bytes, local rows, local bytes, max destination, max source, max cell.
        Assert.Equal("6,45,4,15,35,40,30,10 30;0 5", m.EndTick());
        Assert.Null(m.EndTick());
        Assert.Equal("10 30;0 5", m.Matrix());
    }

    [Fact]
    public void Matrix_ATickWithBytesAndNoRows_IsKept()
    {
        // RangeRankOp's route sends its nets array even when no rows move.
        var m = new ExchangeCensusMatrix(2);
        m.Add(0, 1, (0, 32));

        Assert.Equal("0,32,0,0,32,32,32,0 32;0 0", m.EndTick());
        Assert.Equal("0 32;0 0", m.Matrix());
    }

    [Fact]
    public void Matrix_UnknownBytes_StayUnknownInTheTickAndTheWholeRun()
    {
        var m = new ExchangeCensusMatrix(2);
        m.Add(0, 1, (3, -1));
        m.Add(1, 0, (1, 8));

        Assert.Equal("4,-1,0,-1,-1,-1,-1,0 -1;8 0", m.EndTick());

        m.Add(0, 1, (1, 16)); // a later known measurement does not make the cell known
        Assert.NotNull(m.EndTick());
        Assert.Equal("0 -1;8 0", m.Matrix());
    }

    [Fact]
    public void Matrix_NothingMoved_WritesNoMatrix()
    {
        var m = new ExchangeCensusMatrix(2);

        Assert.Null(m.EndTick());
        Assert.Null(m.Matrix());
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)] // a first step taken profiled still names each stream's producer
    public void Graph_LinksEachExchangeToTheNearestExchangesFeedingIt(bool profiled)
    {
        // e0 → map → e1 ┐
        // in            ├→ combine → e3
        // in → e2 ──────┘
        using var pc = ParallelCircuit.Build(2, b =>
        {
            var (_, input) = b.Input<ZSet<long, Z64>>(ZSet.Empty<long, Z64>(), (x, y) => x.Plus(y), name: "in");
            var e0 = b.Exchange(input, static k => (int)k);
            var e1 = b.Exchange(b.Apply(e0, static z => z.ScalarMultiply(new Z64(2))), static k => (int)(k >> 1));
            var e2 = b.Exchange(input, static k => (int)(k >> 2));
            var e3 = b.Exchange(b.Apply(e1, e2, static (x, y) => x.Plus(y)), static k => (int)(k >> 3));
            b.Output(e3, name: "out");
        });
        pc.ProfileOperators = profiled;
        pc.Step();

        var lines = new System.Text.StringBuilder();
        ExchangeCensus.Graph(7, pc.Replicas[0].Operators, pc.Coordinators, lines);
        var graph = lines.ToString().Split('\n', StringSplitOptions.RemoveEmptyEntries);

        Assert.StartsWith("graphinfo,7,", graph[0]);
        Assert.Contains("unmapped=0", graph[0]);
        var feeds = graph.Skip(1).Select(l => l.Split(',')).ToDictionary(f => int.Parse(f[2], System.Globalization.CultureInfo.InvariantCulture), f => f[5]);
        Assert.Equal(4, feeds.Count);
        Assert.Equal(string.Empty, feeds[0]);
        Assert.Equal("0", feeds[1]);
        Assert.Equal(string.Empty, feeds[2]);
        Assert.Equal("1 2", feeds[3]);
    }
}
