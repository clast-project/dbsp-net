// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Core.Collections;
using DbspNet.Core.Operators.Stateful.Blocks;
using DbspNet.Tests.EndToEnd.RandomPrograms;

namespace DbspNet.Tests.Sql;

/// <summary>
/// Running window aggregates, over managed window state and over ordered chunks (blocks, with partitions
/// promoted to chunks of two rows), where an exact aggregate folds the chunks below the rows read from
/// their partial accumulators (<c>CompositeAggregator</c> as <c>IPartialAggregator</c>). COUNT(x) skips
/// NULLs; MIN reads only rows of positive weight; and a frame whose weights sum to zero takes each
/// aggregate's empty value (docs/design-robustness.md, Phase 1, random-program finding 3), whichever way
/// the frame is folded.
/// </summary>
public sealed class WindowFrameAggregateTests
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void RunningCount_SkipsNulls(bool chunked)
    {
        using var blocks = chunked ? TraceBlocksMode.Use(join: false, window: true) : null;
        using var chunks = chunked ? TraceBlocksMode.UseChunks(promoteRows: 2, chunkRows: 2) : null;
        const string Sql = "SELECT k, y, COUNT(x) OVER (PARTITION BY k ORDER BY y) AS c FROM a";
        var program = Program(Sql, signed: false,
            [A([1, 1, 1L], [1, null, 2L], [1, 3, 3L], [1, null, 4L], [1, 5, 5L], [1, 6, 6L])],
            [A([1, null, 7L])]); // a second tick, so the chunks are read back
        Assert.Equal("(n1, n1, n1)x1 (n1, n2, n1)x1 (n1, n3, n2)x1 (n1, n4, n2)x1 (n1, n5, n3)x1 (n1, n6, n4)x1 (n1, n7, n4)x1", Final(program));
        AllEnginesAgree(program);
    }

    /// <summary>Under signed inputs x = 3 is deleted though never inserted: MIN never reads it, and the
    /// frame of y = 2 sums to zero, so its MIN is NULL (its row, at weight -1, is still emitted).</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void SignedInputs_RunningMin_ReadsOnlyPositiveRows_AndAZeroFrameIsNull(bool chunked)
    {
        using var blocks = chunked ? TraceBlocksMode.Use(join: false, window: true) : null;
        using var chunks = chunked ? TraceBlocksMode.UseChunks(promoteRows: 2, chunkRows: 2) : null;
        const string Sql = "SELECT k, y, MIN(x) OVER (PARTITION BY k ORDER BY y) AS m FROM a";
        var program = Program(Sql, signed: true,
            [new Push("a", [
                (new object?[] { 1, 5, 1L, 0 }, 1L), (new object?[] { 1, 3, 2L, 0 }, -1L), (new object?[] { 1, 7, 3L, 0 }, 1L),
                (new object?[] { 1, 9, 4L, 0 }, 1L), (new object?[] { 1, 8, 5L, 0 }, 1L), (new object?[] { 1, 6, 6L, 0 }, 1L)])],
            [A([1, 4, 7L])]);
        Assert.Equal("(n1, n1, n5)x1 (n1, n2, ∅)x-1 (n1, n3, n5)x1 (n1, n4, n5)x1 (n1, n5, n5)x1 (n1, n6, n5)x1 (n1, n7, n4)x1", Final(program));
        AllEnginesAgree(program);
    }

    /// <summary>A whole-partition frame, folded once per side: partition 2's weights sum to zero, so
    /// MIN is NULL and COUNT 0 though x = 5 has positive weight.</summary>
    [Fact]
    public void SignedInputs_WholePartition_OfZeroWeight_TakesTheEmptyValues()
    {
        const string Sql = "SELECT k, y, MIN(x) OVER (PARTITION BY k) AS m, COUNT(*) OVER (PARTITION BY k) AS n FROM a";
        var program = Program(Sql, signed: true,
            [new Push("a", [
                (new object?[] { 1, 4, 1L, 0 }, 1L), (new object?[] { 2, 5, 1L, 0 }, 1L), (new object?[] { 2, 3, 2L, 0 }, -1L)])]);
        Assert.Equal("(n1, n1, n4, n1)x1 (n2, n1, ∅, n0)x1 (n2, n2, ∅, n0)x-1", Final(program));
        AllEnginesAgree(program);
    }

    /// <summary>
    /// The chunked fold's zero-frame gate, under signed inputs with only aggregates that keep exact
    /// partials (COUNT; signed MIN/MAX have none since #25, and SUM none at all): the frame of y = 2
    /// holds x = 5 at +1 and a NULL x at -1, so its weights sum to zero and it takes the empty values,
    /// though COUNT(x)'s own rule alone would give 1.
    /// </summary>
    [Fact]
    public void SignedInputs_ChunkedCounts_OfAZeroFrame_TakeTheEmptyValues()
    {
        using var blocks = TraceBlocksMode.Use(join: false, window: true);
        using var chunks = TraceBlocksMode.UseChunks(promoteRows: 2, chunkRows: 2);
        const string Sql = "SELECT k, y, COUNT(x) OVER (PARTITION BY k ORDER BY y) AS c, COUNT(*) OVER (PARTITION BY k ORDER BY y) AS n FROM a";
        var program = Program(Sql, signed: true,
            [new Push("a", [
                (new object?[] { 1, 5, 1L, 0 }, 1L), (new object?[] { 1, null, 2L, 0 }, -1L), (new object?[] { 1, 7, 3L, 0 }, 1L),
                (new object?[] { 1, 9, 4L, 0 }, 1L), (new object?[] { 1, 8, 5L, 0 }, 1L), (new object?[] { 1, 6, 6L, 0 }, 1L)])],
            [A([1, 4, 7L])]);
        Assert.Equal("(n1, n1, n1, n1)x1 (n1, n2, n0, n0)x-1 (n1, n3, n2, n1)x1 (n1, n4, n3, n2)x1 (n1, n5, n4, n3)x1 (n1, n6, n5, n4)x1 (n1, n7, n6, n5)x1", Final(program));
        AllEnginesAgree(program);
    }

    /// <summary>The per-row MIN partial reads only rows of positive weight. Under signed inputs MIN
    /// compiles per value without partials since #25, so no program reaches a negative weight here;
    /// the default build's frames hold none.</summary>
    [Fact]
    public void MinPartial_SkipsARowOfNonPositiveWeight()
    {
        var min = new DbspNet.Sql.Compiler.SqlMinMaxAggregator(r => r[0], wantMin: true);
        var acc = min.PartialNew();
        min.PartialAdd(acc, new StructuralRow([3L]), -1);
        min.PartialAdd(acc, new StructuralRow([4L]), 0);
        min.PartialAdd(acc, new StructuralRow([5L]), 1);
        Assert.Equal(5L, min.PartialResult(acc));
    }

    /// <summary>AVG over a frame whose x are all NULL is NULL, not 0 / 0.</summary>
    [Theory]
    [InlineData("SELECT k, y, AVG(x) OVER (PARTITION BY k) AS av FROM a")]
    [InlineData("SELECT k, y, AVG(x) OVER (PARTITION BY k ORDER BY y) AS av FROM a")]
    public void Avg_OfAnAllNullFrame_IsNull(string sql)
    {
        var program = Program(sql, signed: false, [A([1, null, 1L], [1, null, 2L], [2, 4, 1L])]);
        Assert.Equal("(n1, n1, ∅)x1 (n1, n2, ∅)x1 (n2, n1, d4)x1", Final(program));
        AllEnginesAgree(program);
    }

    private static Push A(params object?[][] rows) => new("a", [.. rows.Select(r => (new object?[] { r[0], r[1], r[2], 0 }, 1L))]);

    private static RandomProgram Program(string sql, bool signed, params IReadOnlyList<Push>[] ticks) =>
        new(TypeFamily.ByName("int"), 0, signed, [new ProgramView("v1", sql, sql)], ticks);

    private static void AllEnginesAgree(RandomProgram program)
    {
        var o = ProgramOracle.Run(program, workers: 3);
        Assert.True(o.Divergence is null, o.Divergence);
        Assert.Null(o.AgreedError);
    }

    /// <summary>The batch oracle's v1 after every tick, in key order.</summary>
    private static string Final(RandomProgram program)
    {
        var oracle = new BatchOracle(program);
        foreach (var push in program.Ticks.SelectMany(t => t))
        {
            oracle.Push(push.Table, push.Changes);
        }

        return string.Join(" ", oracle.View("v1").Select(kv => $"{kv.Key}x{kv.Value}"));
    }
}
