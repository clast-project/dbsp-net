// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Runtime.CompilerServices;
using System.Text;
using DbspNet.Core.Collections;

namespace DbspNet.Core.Circuit;

/// <summary>
/// Opt-in capture of the rows exchanges send (docs/design-distributed.md, I3.1 and I7.1): every
/// bucket worker 0 publishes, every tick, written to <c>DBSPNET_EXCHANGE_CAPTURE=&lt;directory&gt;</c>
/// for the codec and loopback benchmark (<c>DbspNet.Benchmarks exchangecodec</c>). Needs
/// <c>DBSPNET_EXCHANGE_CENSUS</c>: records carry the census's exchange ids and its byte estimate.
/// </summary>
/// <remarks>
/// <para><b>Free when off.</b> <see cref="Enabled"/> is a static readonly read of the settings, and every
/// call site sits behind <see cref="ExchangeCensus.Enabled"/> too.</para>
/// <para><b>Why worker 0 only.</b> Its buckets are whole buckets (the unit a network would send), from
/// every exchange and every tick, at about 1/W of the traffic: a sample that keeps real bucket sizes
/// for compression without writing the whole run. It only reads the rows it saves.</para>
/// <para><b>Format</b> (little-endian, one file per circuit, <c>capture-&lt;pid&gt;-&lt;circuit&gt;.bin</c>):
/// the magic <c>DBXC</c> and a version (int32 2), then records. <c>'S'</c>: a tick ended (int64 tick),
/// so every bucket record belongs to the next <c>'S'</c>. <c>'B'</c>: a bucket — int32 exchange, string
/// label, int32 source, int32 destination (-1 for a broadcast, sent to all), int32 part (0, or 1 for
/// the right side of a fused join exchange), int64 census estimate (-1 unknown), int64 bytes sent
/// beside the rows uncompressed and not saved (<c>RangeRankOp</c>'s route nets, its sizes all-gather
/// and its samples' population; counted in the estimate), int32 entries, then per entry the key as a cell and the weight as int64. A cell is a tag byte and its payload (see
/// <see cref="CellTag"/>); a row is its count and its cells. A bucket holding a cell no writer knows
/// becomes <c>'U'</c>: int32 exchange, string label, string the type's name.</para>
/// </remarks>
internal static class ExchangeCapture
{
    internal static readonly string? Directory = Configuration.DbspNetSettings.Current.ExchangeCapture;

    internal static readonly bool Enabled = ExchangeCensus.Enabled && Directory is not null;

    /// <summary>The worker whose buckets are saved.</summary>
    internal const int Source = 0;

    /// <summary>Cell tags. Core writes the CLR primitives; <c>DbspNet.Sql</c> registers
    /// <see cref="CellWriter"/> for its value types (30 and up).</summary>
    internal enum CellTag : byte
    {
        Null = 0,
        Bool = 1,
        Int32 = 2,
        Int64 = 3,
        Float32 = 4,
        Float64 = 5,
        String = 6,
        Bytes = 7,
        Decimal = 8,
        DateTime = 9,
        TimeSpan = 10,
        Int16 = 11,
        Byte = 12,
        Row = 20,
        Utf8 = 30,
        Decimal128 = 31,
        Date32 = 32,
        Time64 = 33,
        Timestamp = 34,
        Interval = 35,
    }

    /// <summary>Writes a cell of a type Core does not know (tag and payload) and returns true, or
    /// returns false. Set by <c>DbspNet.Sql</c> at load.</summary>
    internal static Func<object, BinaryWriter, bool>? CellWriter { get; set; }

    private static readonly object Gate = new();
    // A circuit's capture file; null once a write to it failed (the capture of that circuit stops).
    private static readonly Dictionary<int, FileStream?> Files = [];

    [ThreadStatic]
    private static MemoryStream? t_buffer;

    /// <summary>Save one bucket <paramref name="from"/> publishes, if it is the sampled worker's.
    /// <paramref name="raw"/> bytes go beside the rows (in the estimate, not saved); a bucket with no
    /// rows is saved only if there are some.</summary>
    internal static void Save<TKey, TWeight>(
        IExchangeCoordinator coordinator, int from, int to, int part, IReadOnlyList<KeyValuePair<TKey, TWeight>>? bucket, long estimate,
        long raw = 0)
        where TWeight : struct
    {
        if (from != Source || ((bucket is null || bucket.Count == 0) && raw == 0) || coordinator.Census is not { } census)
        {
            return;
        }

        var buffer = t_buffer ??= new MemoryStream();
        buffer.SetLength(0);
        using var w = new BinaryWriter(buffer, Encoding.UTF8, leaveOpen: true);
        w.Write((byte)'B');
        w.Write(coordinator.Id);
        w.Write(coordinator.Label);
        w.Write(from);
        w.Write(to);
        w.Write(part);
        w.Write(estimate);
        w.Write(raw);

        // The entries actually written, patched in after: a grouped bucket's Count is the rows its
        // split added, before consolidation, not the entries it enumerates.
        w.Flush();
        var countAt = (int)buffer.Position;
        w.Write(0);
        var entries = 0;
        foreach (var kv in bucket ?? [])
        {
            entries++;
            if (!WriteCell(w, kv.Key, out var unknown))
            {
                Unknown(census.Circuit, coordinator, unknown!);
                return;
            }

            var weight = kv.Value;
            w.Write(Unsafe.SizeOf<TWeight>() == sizeof(long) ? Unsafe.As<TWeight, long>(ref weight) : 1L);
        }

        w.Flush();
        System.Buffers.Binary.BinaryPrimitives.WriteInt32LittleEndian(buffer.GetBuffer().AsSpan(countAt), entries);
        Write(census.Circuit, buffer.GetBuffer().AsSpan(0, (int)buffer.Length));
    }

    /// <summary>Save a list of rows with no weights (<c>RangeRankOp</c>'s samples), each as weight 1,
    /// with <paramref name="raw"/> bytes sent beside them.</summary>
    internal static void SaveRows(IExchangeCoordinator coordinator, int from, int to, List<StructuralRow>? rows, long estimate, long raw)
    {
        var bucket = new List<KeyValuePair<StructuralRow, long>>(rows?.Count ?? 0);
        foreach (var r in rows ?? [])
        {
            bucket.Add(new(r, 1));
        }

        Save(coordinator, from, to, 0, bucket, estimate, raw);
    }

    /// <summary>Driver thread, every worker parked: mark the end of <paramref name="tick"/>.</summary>
    internal static void EndTick(int circuit, long tick)
    {
        Span<byte> record = stackalloc byte[9];
        record[0] = (byte)'S';
        System.Buffers.Binary.BinaryPrimitives.WriteInt64LittleEndian(record[1..], tick);
        Write(circuit, record);
    }

    /// <summary>Flush and close the circuit's file.</summary>
    internal static void EndCircuit(int circuit)
    {
        lock (Gate)
        {
            if (Files.Remove(circuit, out var f) && f is not null)
            {
                try
                {
                    f.Dispose();
                }
                catch (Exception e) when (IsFileError(e))
                {
                    // Best effort: the last flush can fail (a full disk); dispose goes on.
                }
            }
        }
    }

    private static void Unknown(int circuit, IExchangeCoordinator coordinator, string type)
    {
        var buffer = t_buffer!;
        buffer.SetLength(0);
        using var w = new BinaryWriter(buffer, Encoding.UTF8, leaveOpen: true);
        w.Write((byte)'U');
        w.Write(coordinator.Id);
        w.Write(coordinator.Label);
        w.Write(type);
        w.Flush();
        Write(circuit, buffer.GetBuffer().AsSpan(0, (int)buffer.Length));
    }

    private static void Write(int circuit, ReadOnlySpan<byte> record)
    {
        lock (Gate)
        {
            if (!Files.TryGetValue(circuit, out var f))
            {
                try
                {
                    System.IO.Directory.CreateDirectory(Directory!);
                    f = new FileStream(
                        Path.Combine(Directory!, FormattableString.Invariant($"capture-{Environment.ProcessId}-{circuit}.bin")),
                        FileMode.Create, FileAccess.Write, FileShare.Read, 1 << 20);
                    f.Write("DBXC"u8);
                    Span<byte> version = stackalloc byte[4];
                    System.Buffers.Binary.BinaryPrimitives.WriteInt32LittleEndian(version, 2);
                    f.Write(version);
                }
                catch (Exception e) when (IsFileError(e))
                {
                    Fail(circuit, f);
                    return;
                }

                Files[circuit] = f;
            }

            if (f is null)
            {
                return;
            }

            try
            {
                f.Write(record);
            }
            catch (Exception e) when (IsFileError(e))
            {
                // A record half written would misread every record after it: the capture of this
                // circuit stops here (a diagnostic never fails the run it measures).
                Fail(circuit, f);
            }
        }
    }

    // Under Gate: close the circuit's file, best effort, and write no more to it.
    private static void Fail(int circuit, FileStream? f)
    {
        Files[circuit] = null;
        try
        {
            f?.Dispose();
        }
        catch (Exception e) when (IsFileError(e))
        {
        }
    }

    private static bool IsFileError(Exception e) =>
        e is IOException or UnauthorizedAccessException or ArgumentException or NotSupportedException;

    private static bool WriteCell<T>(BinaryWriter w, T cell, out string? unknown)
    {
        unknown = null;
        switch (cell)
        {
            case null:
                w.Write((byte)CellTag.Null);
                return true;
            case StructuralRow row:
                w.Write((byte)CellTag.Row);
                w.Write(row.Count);
                for (var i = 0; i < row.Count; i++)
                {
                    if (!WriteCell(w, row[i], out unknown))
                    {
                        return false;
                    }
                }

                return true;
            case bool b:
                w.Write((byte)CellTag.Bool);
                w.Write(b);
                return true;
            case byte b:
                w.Write((byte)CellTag.Byte);
                w.Write(b);
                return true;
            case short s:
                w.Write((byte)CellTag.Int16);
                w.Write(s);
                return true;
            case int i:
                w.Write((byte)CellTag.Int32);
                w.Write(i);
                return true;
            case long l:
                w.Write((byte)CellTag.Int64);
                w.Write(l);
                return true;
            case float f:
                w.Write((byte)CellTag.Float32);
                w.Write(f);
                return true;
            case double d:
                w.Write((byte)CellTag.Float64);
                w.Write(d);
                return true;
            case decimal m:
                w.Write((byte)CellTag.Decimal);
                w.Write(m);
                return true;
            case string s:
                w.Write((byte)CellTag.String);
                w.Write(s);
                return true;
            case byte[] bytes:
                w.Write((byte)CellTag.Bytes);
                w.Write(bytes.Length);
                w.Write(bytes);
                return true;
            case DateTime t:
                w.Write((byte)CellTag.DateTime);
                w.Write(t.ToBinary());
                return true;
            case TimeSpan t:
                w.Write((byte)CellTag.TimeSpan);
                w.Write(t.Ticks);
                return true;
            default:
                if (CellWriter?.Invoke(cell, w) == true)
                {
                    return true;
                }

                unknown = cell.GetType().FullName ?? cell.GetType().Name;
                return false;
        }
    }
}
