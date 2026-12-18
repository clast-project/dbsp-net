// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Runtime.CompilerServices;
using Clast.DatabaseDecimal.Values;
using DbspNet.Core.Circuit;

namespace DbspNet.Sql.TypeSystem;

/// <summary>
/// Teaches the exchange census (<c>DBSPNET_EXCHANGE_CENSUS</c>, docs/design-distributed.md I0.1) the
/// encoded size of the SQL value types, which Core cannot see, and the exchange capture
/// (<c>DBSPNET_EXCHANGE_CAPTURE</c>, I3.1) how to write them.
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

        if (ExchangeCapture.Enabled)
        {
            ExchangeCapture.CellWriter = static (cell, w) =>
            {
                switch (cell)
                {
                    case Utf8String s:
                        w.Write((byte)ExchangeCapture.CellTag.Utf8);
                        w.Write(s.ByteLength);
                        w.Write(s.Span);
                        return true;
                    case Decimal128 d:
                        w.Write((byte)ExchangeCapture.CellTag.Decimal128);
                        Span<byte> mantissa = stackalloc byte[16];
                        System.Buffers.Binary.BinaryPrimitives.WriteInt128LittleEndian(mantissa, d.Mantissa);
                        w.Write(mantissa);
                        return true;
                    case Date32 d:
                        w.Write((byte)ExchangeCapture.CellTag.Date32);
                        w.Write(d.Days);
                        return true;
                    case Time64 t:
                        w.Write((byte)ExchangeCapture.CellTag.Time64);
                        w.Write(t.Microseconds);
                        return true;
                    case Timestamp t:
                        w.Write((byte)ExchangeCapture.CellTag.Timestamp);
                        w.Write(t.Microseconds);
                        return true;
                    case Interval i:
                        w.Write((byte)ExchangeCapture.CellTag.Interval);
                        w.Write(i.Months);
                        w.Write(i.Micros);
                        return true;
                    default:
                        return false;
                }
            };
        }
    }
}
