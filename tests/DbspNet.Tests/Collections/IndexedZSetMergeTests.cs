// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Core.Algebra;
using DbspNet.Core.Collections;

namespace DbspNet.Tests.Collections;

/// <summary>
/// <see cref="IndexedZSet{TKey,TValue,TWeight}.MergeInPlace"/>, the fold every indexed trace uses: a group
/// whose weights cancel leaves the trace, so the trace holds no empty group (zero is absent, one
/// level up from the Z-set's zero-weight rule), and its group count is the keys it really holds.
/// </summary>
public class IndexedZSetMergeTests
{
    private static IndexedZSet<string, int, Z64> Of(params (string Key, int Value, long Weight)[] rows)
    {
        var b = new IndexedZSetBuilder<string, int, Z64>();
        foreach (var (k, v, w) in rows)
        {
            b.Add(k, v, new Z64(w));
        }

        return b.Build();
    }

    [Fact]
    public void MergeInPlace_GroupThatCancels_LeavesTheTrace()
    {
        var trace = IndexedZSet<string, int, Z64>.NewMutable();
        trace.MergeInPlace(Of(("a", 1, 1), ("a", 2, 1), ("b", 1, 1)));
        Assert.Equal(2, trace.GroupCount);

        trace.MergeInPlace(Of(("a", 1, -1), ("a", 2, -1)));

        Assert.Equal(1, trace.GroupCount);
        Assert.False(trace.ContainsKey("a"));
        Assert.Equal(["b"], trace.Keys);
        Assert.Equal(Of(("b", 1, 1)), trace);
    }

    [Fact]
    public void MergeInPlace_EveryGroupCancels_IsEmpty()
    {
        var trace = IndexedZSet<string, int, Z64>.NewMutable();
        trace.MergeInPlace(Of(("a", 1, 2)));
        trace.MergeInPlace(Of(("a", 1, -2)));

        Assert.True(trace.IsEmpty);
        Assert.Equal(0, trace.GroupCount);
    }
}
