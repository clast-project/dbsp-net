// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Runtime.CompilerServices;
using Clast.DatabaseDecimal.Values;
using DbspNet.Core.Circuit;

namespace DbspNet.Sql.TypeSystem;

/// <summary>
/// Teaches the exchange census (<c>DBSPNET_EXCHANGE_CENSUS</c>, docs/design-distributed.md I0.1) the
/// encoded size of the SQL value types, which Core cannot see.
/// </summary>
internal static class ExchangeCensusCells
{
    // A library module initializer on purpose: Core cannot reference the SQL value types, and the
    // sizes must be in place before the first exchange is measured. Off, it returns at once.
#pragma warning disable CA2255
    [ModuleInitializer]
#pragma warning restore CA2255
    internal static void Register()
    {
        if (!ExchangeCensus.Enabled)
        {
            return;
        }

        ExchangeCensus.CellBytes = static cell => cell switch
        {
            Utf8String s => 4 + s.ByteLength,
            Decimal128 => 16,
            Date32 => 4,
            Time64 or Timestamp => 8,
            Interval => 12,
            _ => -1,
        };
    }
}
