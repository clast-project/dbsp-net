// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Core.Circuit;
using DbspNet.Sql.Compiler;

namespace DbspNet.Cluster;

/// <summary>A cluster's whole input, fixed once, in the launcher, before any process starts (docs/design-distributed.md, D9). What a process finds out for itself could differ from what another finds.</summary>
/// <param name="Ticks">In the order in which they are run.</param>
/// <param name="RowCounts">The tables' row counts, for the compiler, whose plan can depend on them.</param>
internal sealed record ClusterInput(IReadOnlyList<TickInput> Ticks, IReadOnlyDictionary<string, long>? RowCounts = null)
{
    /// <summary>The same, of which nobody else holds a list that can change.</summary>
    internal ClusterInput Fixed() => new(
        Array.AsReadOnly(Ticks.Select(t => t with { Tables = Array.AsReadOnly(t.Tables.ToArray()) }).ToArray()),
        RowCounts is null ? null : new System.Collections.ObjectModel.ReadOnlyDictionary<string, long>(new Dictionary<string, long>(RowCounts)));
}

/// <summary>The input of one tick.</summary>
/// <param name="Version">Its name, which the "go" says. Each has another.</param>
/// <param name="Clock">The logical clock (<c>NOW()</c>) of the tick; null: it is not set.</param>
/// <param name="Tables">In the order in which every process reads them.</param>
internal sealed record TickInput(string Version, long? Clock, IReadOnlyList<TableVersion> Tables);

/// <summary>What is read of one table in a tick.</summary>
/// <param name="Version">The workload's: a batch, a version of a Delta table, a file.</param>
/// <param name="Rows">How many rows that is; null: nobody has counted them, and the groups are only compared with each other.</param>
internal sealed record TableVersion(string Table, string Version, long? Rows = null);

/// <summary>What a cluster runs. Its host has it, and makes it by name in every process (<see cref="ClusterWorkloads"/>): in the launcher, to fix the input, and in each group.</summary>
internal interface IClusterWorkload
{
    /// <summary>In the launcher, once.</summary>
    ClusterInput Fix();

    /// <summary>In a group, once, on the thread that runs its ticks.</summary>
    ParallelCompiledProgram Compile(ExecutionShape shape, ClusterInput input);

    /// <summary>In a group: read a table's rows for a tick, and push them all: the program keeps those of its own workers. Returns how many it read.</summary>
    long Read(ParallelCompiledProgram program, TickInput tick, TableVersion table);

    /// <summary>In a group, after the tick and before it is reported done: take what came of it. Writes its workers' deltas and views, if the cluster has somewhere to write them.</summary>
    /// <param name="workers">The group's workers, by global id, in the order of <see cref="ParallelProgramOutput.LocalDeltas"/>.</param>
    void Write(ParallelCompiledProgram program, TickInput tick, IReadOnlyList<int> workers, string? directory)
    {
        if (directory is not null)
        {
            ClusterOutput.Write(program, tick, workers, directory);
        }
    }
}

/// <summary>Makes a workload from its name and arguments. Throws for a name that the host does not have.</summary>
internal delegate IClusterWorkload ClusterWorkloads(string name, string arguments);
