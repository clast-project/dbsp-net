// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
namespace DbspNet.Core.Circuit;

/// <summary>
/// The first <see cref="Size"/> workers laid out row by row in a grid. It places a join that has no key: a row of one side
/// goes to every worker of one grid row, a row of the other to every worker of one grid column, and each pair meets on the
/// one worker where the two cross.
/// </summary>
/// <remarks>
/// The other placements of such a join are grids too: 1 × W has a full copy of the row side on every worker, W × 1 one of
/// the column side, and 1 × 1 gathers both on worker 0.
/// </remarks>
public readonly record struct WorkerGrid(int Rows, int Columns)
{
    /// <summary>Everything on worker 0.</summary>
    public static WorkerGrid OneWorker => new(1, 1);

    /// <summary>The workers in the grid; those behind them hold nothing.</summary>
    public int Size => Rows * Columns;

    /// <summary>A line is a row of the grid.</summary>
    public WorkerLines ByRow => new(this, IsRow: true);

    /// <summary>A line is a column of the grid.</summary>
    public WorkerLines ByColumn => new(this, IsRow: false);

    /// <inheritdoc/>
    /// <remarks>Its own: the generated one would print the lines, which print their grid.</remarks>
    public override string ToString() => FormattableString.Invariant($"{Rows} x {Columns}");

    /// <summary>The grid nearest a square that has all <paramref name="workers"/>, its rows the fewer: 2 × 4 for 8, 1 × 7
    /// for 7.</summary>
    public static WorkerGrid Of(int workers)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(workers, 1);
        var rows = (int)Math.Sqrt(workers);
        while (workers % rows != 0)
        {
            rows--;
        }

        return new WorkerGrid(rows, workers / rows);
    }
}

/// <summary>The rows or the columns of a <see cref="WorkerGrid"/>.</summary>
public readonly record struct WorkerLines(WorkerGrid Grid, bool IsRow)
{
    /// <summary>How many lines there are.</summary>
    public int Count => IsRow ? Grid.Rows : Grid.Columns;

    /// <summary>How many workers a line has.</summary>
    public int Length => IsRow ? Grid.Columns : Grid.Rows;

    /// <summary>The line of a row with this hash: the one through the worker a hash exchange would send it to, so rows that
    /// are partitioned by the hash already have one of their copies where they are.</summary>
    public int LineOf(int hash) => Through(((hash % Grid.Size) + Grid.Size) % Grid.Size);

    /// <summary>The line through a worker of the grid.</summary>
    public int Through(int worker) => IsRow ? worker / Grid.Columns : worker % Grid.Columns;

    /// <summary>Worker <paramref name="i"/> of a line, in ascending order.</summary>
    public int Worker(int line, int i) => IsRow ? (line * Grid.Columns) + i : (i * Grid.Columns) + line;
}
