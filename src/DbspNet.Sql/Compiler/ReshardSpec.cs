// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Core.Algebra;
using DbspNet.Core.Circuit;
using DbspNet.Core.Collections;
using DbspNet.Core.Operators.Stateful;
using DbspNet.Sql.Plan;

namespace DbspNet.Sql.Compiler;

/// <summary>
/// Where an entry of a stateful operator's persisted state lives in a data-parallel program,
/// stated by the compiler that built the operator (docs/design-durable-state.md §1d). Re-sharding a
/// snapshot to a different worker count sends each entry where this says.
/// </summary>
public abstract record ReshardPlacement
{
    private ReshardPlacement()
    {
    }

    /// <summary>On worker <c>hash % W</c>, with the hash computed from the persisted entry: the
    /// row of a Z-set trace, or the key of an indexed trace or keyed-blob file. Must be the same
    /// function the exchange in front of the operator uses.</summary>
    public sealed record Hash(Func<StructuralRow, int> Of) : ReshardPlacement;

    /// <summary>As <see cref="Hash"/>, computed from an indexed trace's value row instead of its key:
    /// a broadcast join's left, which stays where its input put it.</summary>
    public sealed record HashOfValue(Func<StructuralRow, int> Of) : ReshardPlacement;

    /// <summary>As <see cref="HashOfValue"/>, for an output that claims no partition: the sum over workers is right
    /// wherever a row sits, but a later delete goes where this says, and on another worker it would not meet the
    /// row, which would then still raise its errors there. An entry found elsewhere is moved, not refused: a
    /// re-shard before this placement existed spread such state anywhere.</summary>
    public sealed record Arrival(Func<StructuralRow, int> Of) : ReshardPlacement;

    /// <summary>Gathered: all of it on worker 0.</summary>
    public sealed record Worker0 : ReshardPlacement;

    /// <summary>A full, identical copy on every worker (the broadcast side of a join).</summary>
    public sealed record Replicated : ReshardPlacement;

    /// <summary>A copy on every worker of one line of a grid: a side of a join without a key
    /// (<see cref="JoinPlan.Spread"/>). The hash is computed from an indexed trace's value row and must be the one of the
    /// exchange before the join; the grid is a function of the worker count.</summary>
    public sealed record OnLine(Func<StructuralRow, int> Of, Func<int, WorkerLines> Lines) : ReshardPlacement;

    /// <summary>Any placement: the operator is linear and every consumer reads the sum over
    /// workers, so where an entry sits does not change the result. Not for an operator whose output
    /// claims a partition: a consumer that elides its exchange on the claim reads one worker (#145). Where the input's
    /// own placement is known, <see cref="Arrival"/> is better.</summary>
    public sealed record Linear : ReshardPlacement;

    /// <summary>All of it to worker 0, from whichever workers hold it: an operator that places its own
    /// state again after a re-shard (a range rank, docs/design-bounded-memory.md §5.50).</summary>
    public sealed record Gather : ReshardPlacement;

    public static ReshardPlacement OnWorker0 { get; } = new Worker0();

    public static ReshardPlacement ToWorker0 { get; } = new Gather();

    public static ReshardPlacement OnEveryWorker { get; } = new Replicated();

    public static ReshardPlacement Anywhere { get; } = new Linear();

    /// <summary>On <c>OfWholeRow(entry, schema) % W</c>.</summary>
    public static ReshardPlacement WholeRow(Schema schema) =>
        new Hash(row => StablePartitionHash.OfWholeRow(row, schema));
}

/// <summary>One file a stateful operator writes into its snapshot directory, the codec it is
/// written with, and where its entries live.</summary>
public abstract record ReshardFile(string Name, ReshardPlacement Placement);

/// <summary>A Z-set trace file (<c>trace.arrows</c>, <c>view.arrows</c>); placement over the row.</summary>
public sealed record ZSetReshardFile(
    string Name, ReshardPlacement Placement, IZSetTraceCodec<StructuralRow, Z64> Codec)
    : ReshardFile(Name, Placement);

/// <summary>An indexed trace file (<c>trace.arrows</c>, <c>left.arrows</c>, <c>right.arrows</c>);
/// placement over the key, or over each value row (<see cref="ReshardPlacement.HashOfValue"/>,
/// <see cref="ReshardPlacement.Arrival"/>, <see cref="ReshardPlacement.OnLine"/>).</summary>
public sealed record IndexedReshardFile(
    string Name, ReshardPlacement Placement, IIndexedZSetTraceCodec<StructuralRow, StructuralRow, Z64> Codec)
    : ReshardFile(Name, Placement);

/// <summary>A keyed-blob file (an aggregate's <c>aggstate.arrows</c>); placement over the key.
/// Optional: an operator may not write it.</summary>
public sealed record KeyedBlobsReshardFile(
    string Name, ReshardPlacement Placement, IIndexedZSetTraceCodec<StructuralRow, StructuralRow, Z64> Codec)
    : ReshardFile(Name, Placement);

/// <summary>A file a re-shard drops: state valid only at the worker count that wrote it, which the
/// operator rebuilds when it is missing (a range rank's splitters, docs/design-bounded-memory.md §5.50).</summary>
public sealed record DroppedReshardFile(string Name) : ReshardFile(Name, ReshardPlacement.Anywhere);

/// <summary>A small per-worker file every replica holds byte-identically (a LATENESS column's global
/// <c>maxSeen</c>, docs/design-parallel-frontier.md): the re-shard checks that the old workers agree
/// and copies it to every new worker.</summary>
public sealed record IdenticalBlobReshardFile(string Name) : ReshardFile(Name, ReshardPlacement.OnEveryWorker);

/// <summary>Every file one stateful operator writes, or why it cannot be re-sharded.</summary>
public sealed record ReshardSpec(string OperatorType, IReadOnlyList<ReshardFile> Files, string? Unsupported = null);

/// <summary>
/// Collects <see cref="ReshardSpec"/>s while the parallel compile builds replica 0: each stateful
/// build site marks the operator count, builds, and records the files and placement of the one
/// snapshotable operator it added. Replicas are built from the same plan, so replica 0's operator
/// indices hold for all of them.
/// </summary>
internal sealed class ReshardRecorder
{
    private readonly Dictionary<int, ReshardSpec> _specs = [];

    /// <summary>True only while replica 0 is being built.</summary>
    public bool Active { get; set; }

    public IReadOnlyDictionary<int, ReshardSpec> Specs => _specs;

    public static int Mark(CircuitBuilder builder) => builder.OperatorCount;

    public void Record(CircuitBuilder builder, int mark, params ReshardFile?[] files) =>
        Record(builder, mark, unsupported: null, files);

    /// <summary>Record that the one snapshotable operator a build site added cannot be re-sharded, and
    /// why: a re-shard then refuses rather than guessing where its state goes.</summary>
    public void RecordUnsupported(CircuitBuilder builder, int mark, string why) =>
        Record(builder, mark, why);

    private void Record(CircuitBuilder builder, int mark, string? unsupported, params ReshardFile?[] files)
    {
        if (!Active)
        {
            return;
        }

        var added = new List<int>();
        for (var i = mark; i < builder.OperatorCount; i++)
        {
            if (builder.OperatorAt(i) is ISnapshotable)
            {
                added.Add(i);
            }
        }

        if (added.Count != 1)
        {
            throw new InvalidOperationException(
                $"a stateful build site added {added.Count} snapshotable operators; reshard recording expects exactly one");
        }

        var type = builder.OperatorAt(added[0]).GetType().Name;
        var present = files.Where(f => f is not null).Cast<ReshardFile>().ToList();
        _specs[added[0]] = unsupported is not null
            ? new ReshardSpec(type, present, unsupported)
            : type.StartsWith("Spine", StringComparison.Ordinal)
            ? new ReshardSpec(type, present, "spine traces cannot be re-sharded yet (docs/design-durable-state.md §1d)")
            : new ReshardSpec(type, present);
    }
}
