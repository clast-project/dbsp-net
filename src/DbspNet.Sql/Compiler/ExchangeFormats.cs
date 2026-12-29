// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Core.Algebra;
using DbspNet.Core.Circuit;
using DbspNet.Core.Collections;
using DbspNet.Sql.Plan;

namespace DbspNet.Sql.Compiler;

/// <summary>
/// Gives an exchange its rows' format (docs/design-distributed.md, D3). The compiler calls it at every exchange, on the stream
/// whose rows are sent, with their schema as they are at run time. In a circuit without a transport it does nothing.
/// </summary>
internal static class ExchangeFormats
{
    /// <summary>The format of a schema's rows; installed as <see cref="TraceBlockFormats.Factory"/> is.</summary>
    internal static Func<Schema, ExchangeRows>? Factory { get; set; }

    /// <summary><paramref name="stream"/>, whose rows are <paramref name="schema"/>'s.</summary>
    internal static Stream<ZSet<StructuralRow, Z64>> Attach(
        CircuitBuilder builder, Stream<ZSet<StructuralRow, Z64>> stream, Schema schema)
    {
        if (builder.HasTransport)
        {
            stream.RowFormat = Combine(stream.RowFormat, schema);
        }

        return stream;
    }

    /// <summary><paramref name="stream"/>, whose values are <paramref name="schema"/>'s rows.</summary>
    internal static Stream<IndexedZSet<StructuralRow, StructuralRow, Z64>> Attach(
        CircuitBuilder builder, Stream<IndexedZSet<StructuralRow, StructuralRow, Z64>> stream, Schema schema)
    {
        if (builder.HasTransport)
        {
            stream.RowFormat = Combine(stream.RowFormat, schema);
        }

        return stream;
    }

    // Two exchanges can read one stream under schemas that differ in names, nullability or decimal precision: the
    // first stands, in every process. One that holds other cells, or decimals of another scale, means that one of the two is wrong.
    private static ExchangeRows Combine(ExchangeRows? first, Schema schema)
    {
        var rows = Factory?.Invoke(schema) ?? new ExchangeRows(null, "no block encoding is installed (DbspNet.Persistence is not loaded)");
        return first switch
        {
            null => rows,
            { Format: null } => first,
            _ when rows.Format is null => rows,
            _ when first.Format.SameLayout(rows.Format) => first,
            _ => new ExchangeRows(null, "its rows were given two layouts"),
        };
    }
}
