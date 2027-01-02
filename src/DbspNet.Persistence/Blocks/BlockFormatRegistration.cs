// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Runtime.CompilerServices;
using DbspNet.Core.Operators.Stateful.Blocks;
using DbspNet.Sql.Compiler;

namespace DbspNet.Persistence.Blocks;

/// <summary>Installs the v3 run block as the compiler's trace block format when this assembly
/// loads (see <see cref="TraceBlockFormats"/>).</summary>
internal static class BlockFormatRegistration
{
    // A library module initializer on purpose: the compiler (DbspNet.Sql) cannot reference this
    // assembly, and the format must be in place before any circuit that might use it compiles.
#pragma warning disable CA2255
    [ModuleInitializer]
#pragma warning restore CA2255
    internal static void Register()
    {
        ExchangeFormats.Factory = ExchangeRowFormat.Of;
        TraceBlockFormats.Factory = static (key, value) => BlockSchema.TryCreate(key, value);
        TraceBlockFormats.OrderedFactory = static (key, value, order) =>
            BlockSchema.TryCreateOrdered(new ArrowIndexedZSetTraceCodec(key, value, valueOrder: order));

        // Mid-batch spilling (docs/design-bounded-memory.md §5.9), opt-in: DBSPNET_SPILL=on.
        if (SpillSettings.Spill)
        {
            BlockAccess.Spiller = RunSpiller.CreateDefault();

            // The thresholds follow memory pressure (§5.28): say what they follow, and when the level moves.
            Console.Error.WriteLine("dbspnet: spill on; " + MemoryPressure.Describe());
            MemoryPressure.Changed = static (from, to, used, limit) => Console.Error.WriteLine(
                $"dbspnet: memory pressure {from} -> {to} (used {used >> 20} MiB of {limit >> 20} MiB)");
        }
    }
}
