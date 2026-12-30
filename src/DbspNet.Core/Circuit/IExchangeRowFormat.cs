// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Buffers;
using DbspNet.Core.Collections;
using DbspNet.Core.Operators.Stateful.Blocks;

namespace DbspNet.Core.Circuit;

/// <summary>
/// How an exchange's rows become bytes (docs/design-distributed.md, D3): the block encoding of the traces, given the rows'
/// schema. Implemented in DbspNet.Persistence, which knows Arrow and the SQL cell types.
/// </summary>
internal interface IExchangeRowFormat
{
    /// <summary>A hash of the layout's id (<see cref="ITraceBlockFormat.Id"/>). Every frame carries it.</summary>
    ulong Fingerprint { get; }

    /// <summary>Everything two ends must have the same to read each other's rows, as text (docs/design-distributed.md, D13). A
    /// decimal's scale is in it, which the fingerprint and the frames leave out.</summary>
    string Description { get; }

    /// <summary>The layout for a set of these rows held as blocks: a spilled bucket is rebuilt in it.</summary>
    ITraceBlockFormat Blocks { get; }

    /// <summary>Whether <paramref name="other"/>'s rows hold the same cells with the same meaning, column by column; names,
    /// nullability and a decimal's precision aside.</summary>
    bool SameLayout(IExchangeRowFormat other);

    /// <summary>The fewest bytes a row takes, whatever its cells: a frame that claims more rows than fit is refused
    /// before anything is allocated for them.</summary>
    int MinRowBytes { get; }

    /// <summary>About how many bytes <paramref name="row"/> takes.</summary>
    int RowBytes(StructuralRow row);

    /// <summary>Append rows <c>[0, count)</c>, at least one, with their weights and hashes, in the order given.</summary>
    void Write(StructuralRow[] rows, long[] weights, int[] hashes, int count, IBufferWriter<byte> output);

    /// <summary>
    /// Read back what <see cref="Write"/> wrote into <paramref name="rows"/> and <paramref name="weights"/>. The rows take
    /// the hashes sent with them and hold no reference to <paramref name="block"/>. Bytes <see cref="Write"/> cannot have
    /// written throw <see cref="InvalidDataException"/>.
    /// </summary>
    void Read(ReadOnlyMemory<byte> block, StructuralRow[] rows, long[] weights, int count);
}
