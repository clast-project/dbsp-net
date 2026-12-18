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
        Assert.Equal("6,45,4,15,35,40,30", m.EndTick());
        Assert.Null(m.EndTick());
        Assert.Equal("10 30;0 5", m.Matrix());
    }
}
