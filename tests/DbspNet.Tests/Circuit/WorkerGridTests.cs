// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Core.Algebra;
using DbspNet.Core.Circuit;
using DbspNet.Core.Collections;
using DbspNet.Persistence;

namespace DbspNet.Tests.Circuit;

/// <summary>A row of one side goes to a row of the grid, one of the other to a column: they meet on one worker.</summary>
public class WorkerGridTests
{
    [Theory]
    [InlineData(1, 1, 1)]
    [InlineData(2, 1, 2)]
    [InlineData(4, 2, 2)]
    [InlineData(6, 2, 3)]
    [InlineData(7, 1, 7)]
    [InlineData(8, 2, 4)]
    [InlineData(12, 3, 4)]
    [InlineData(16, 4, 4)]
    [InlineData(24, 4, 6)]
    public void TheGrid_IsTheOneNearestASquare(int workers, int rows, int columns) =>
        Assert.Equal(new WorkerGrid(rows, columns), WorkerGrid.Of(workers));

    /// <summary>The text a record gets by itself would not end: a grid has its lines, and a line its grid.</summary>
    [Fact]
    public void AGridAndItsLines_ArePrinted()
    {
        Assert.Equal("2 x 3", WorkerGrid.Of(6).ToString());
        Assert.Contains("2 x 3", WorkerGrid.Of(6).ByRow.ToString(), StringComparison.Ordinal);
    }

    [Fact]
    public void ARowAndAColumn_MeetOnOneWorker()
    {
        for (var workers = 1; workers <= 16; workers++)
        {
            foreach (var grid in new[] { WorkerGrid.Of(workers), new WorkerGrid(1, workers), new WorkerGrid(workers, 1), WorkerGrid.OneWorker })
            {
                for (var row = 0; row < grid.ByRow.Count; row++)
                {
                    for (var column = 0; column < grid.ByColumn.Count; column++)
                    {
                        Assert.Single(WorkersOf(grid.ByRow, row).Intersect(WorkersOf(grid.ByColumn, column)));
                    }
                }

                // Each worker of the grid is on one line of either kind, and in ascending order there.
                foreach (var lines in new[] { grid.ByRow, grid.ByColumn })
                {
                    Assert.Equal(Enumerable.Range(0, grid.Size), Enumerable.Range(0, lines.Count).SelectMany(l => WorkersOf(lines, l)).Order());
                    for (var line = 0; line < lines.Count; line++)
                    {
                        Assert.Equal(WorkersOf(lines, line).Order(), WorkersOf(lines, line));
                        Assert.All(WorkersOf(lines, line), w => Assert.Equal(line, lines.Through(w)));
                    }
                }
            }
        }
    }

    /// <summary>The line of a hash goes through the worker a hash exchange sends it to.</summary>
    [Fact]
    public void TheLineOfAHash_HasTheHashsOwnWorker()
    {
        foreach (var grid in new[] { WorkerGrid.Of(6), WorkerGrid.Of(7), new WorkerGrid(6, 1), WorkerGrid.OneWorker })
        {
            foreach (var hash in new[] { 0, 1, 5, 17, -1, -8, int.MaxValue, int.MinValue })
            {
                var owner = ((hash % grid.Size) + grid.Size) % grid.Size;
                Assert.Contains(owner, WorkersOf(grid.ByRow, grid.ByRow.LineOf(hash)));
                Assert.Contains(owner, WorkersOf(grid.ByColumn, grid.ByColumn.LineOf(hash)));
            }
        }
    }

    /// <summary>After the exchange every worker of a line has its rows, summed over the workers they came from, and no other
    /// worker has them; what was sent in one step is not there in the next.</summary>
    [Theory]
    [InlineData(6, 2, 3)]
    [InlineData(6, 1, 6)]
    [InlineData(5, 2, 2)]
    [InlineData(3, 1, 1)]
    [InlineData(1, 1, 1)]
    public void TheExchange_GivesEachWorkerOfALineItsRows(int workers, int rows, int columns)
    {
        var grid = new WorkerGrid(rows, columns);
        foreach (var lines in new[] { grid.ByRow, grid.ByColumn })
        {
            using var pc = ParallelCircuit.Build(workers, b =>
            {
                var (_, s) = b.Input<ZSet<int, Z64>>(ZSet.Empty<int, Z64>(), (x, y) => x.Plus(y), name: "in");
                b.Output(b.GridExchange(s, static k => -k, lines, "grid"), name: "out");
            });

            for (var step = 1; step <= 2; step++)
            {
                // 0 to 20 on every worker, and more on the last.
                for (var w = 0; w < workers; w++)
                {
                    pc.WorkerInput<ZSet<int, Z64>>("in", w).Push(ZSet.FromKeys<int, Z64>(Enumerable.Range(step, w == workers - 1 ? 40 : 20)));
                }

                pc.Step();
                for (var w = 0; w < workers; w++)
                {
                    var expected = Enumerable.Range(step, 40).Where(k => w < grid.Size && lines.LineOf(-k) == lines.Through(w))
                        .ToDictionary(k => k, k => k < step + 20 ? (long)workers : 1);
                    var got = pc.WorkerOutput<ZSet<int, Z64>>("out", w).Current.ToDictionary(kv => kv.Key, kv => kv.Value.Value);
                    Assert.Equal(expected.OrderBy(kv => kv.Key), got.OrderBy(kv => kv.Key));
                }
            }
        }
    }

    /// <summary>State behind the rows of a grid lies on other workers than behind its columns, or behind another grid: a
    /// snapshot of one is refused by the others. The number of workers makes no difference, so it can be re-sharded.</summary>
    [Fact]
    public void AFingerprint_TellsRowsFromColumns_AndOneWayFromAnother()
    {
        static string Of(int workers, Func<WorkerGrid, WorkerLines> lines, string placement)
        {
            using var pc = ParallelCircuit.Build(workers, b =>
            {
                var (_, s) = b.Input<ZSet<int, Z64>>(ZSet.Empty<int, Z64>(), (x, y) => x.Plus(y), name: "in");
                b.Output(b.GridExchange(s, static k => k, lines(WorkerGrid.Of(workers)), placement), name: "out");
            });
            return SnapshotManifest.ComputeCircuitFingerprint(pc.Replicas[0]);
        }

        var byRow = Of(4, static g => g.ByRow, "grid");
        Assert.Equal(byRow, Of(6, static g => g.ByRow, "grid"));
        Assert.NotEqual(byRow, Of(4, static g => g.ByColumn, "grid"));
        Assert.NotEqual(byRow, Of(4, static g => g.ByRow, "another"));
    }

    [Fact]
    public void AGridLargerThanTheWorkers_IsRefused() =>
        Assert.Throws<ArgumentOutOfRangeException>(() => ParallelCircuit.Build(3, b =>
        {
            var (_, s) = b.Input<ZSet<int, Z64>>(ZSet.Empty<int, Z64>(), (x, y) => x.Plus(y), name: "in");
            b.GridExchange(s, static k => k, WorkerGrid.Of(4).ByRow, "grid");
        }));

    private static IEnumerable<int> WorkersOf(WorkerLines lines, int line) =>
        Enumerable.Range(0, lines.Length).Select(i => lines.Worker(line, i));
}
