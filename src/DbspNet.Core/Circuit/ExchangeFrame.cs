// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Buffers;
using System.Buffers.Binary;
using DbspNet.Core.IO;

namespace DbspNet.Core.Circuit;

/// <summary>An exchange was given bytes that are not what its peer encoded: cut short, altered, out of order, or of
/// another layout. The tick fails (docs/design-distributed.md, D10).</summary>
public sealed class ExchangeFrameException : Exception
{
    /// <summary>A frame of <paramref name="exchange"/> was refused for <paramref name="reason"/>.</summary>
    public ExchangeFrameException(string exchange, string reason, Exception? inner = null)
        : base($"exchange {exchange}: refused a frame: {reason}", inner)
    {
    }
}

/// <summary>One frame, in a pooled buffer that belongs to whoever holds the frame: disposing it returns the
/// buffer.</summary>
internal sealed class ExchangeFrame(byte[] buffer, int length) : IDisposable
{
    private byte[]? _buffer = buffer;

    public ReadOnlyMemory<byte> Memory =>
        new(_buffer ?? throw new ObjectDisposedException(nameof(ExchangeFrame)), 0, length);

    /// <summary>What it takes in memory: a pooled buffer may be longer than the frame.</summary>
    public int BufferBytes { get; } = buffer.Length;

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _buffer, null) is { } buffer)
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }
    }
}

/// <summary>What a frame's header says (<see cref="ExchangeFrames"/>).</summary>
/// <param name="Part">Which of the batch's row sections the rows belong to (1: a fused join's right side).</param>
/// <param name="Last">The batch ends here.</param>
/// <param name="Index">The frame's position in its batch.</param>
/// <param name="Rows">Rows in the frame.</param>
/// <param name="FirstRow">Rows of the batch in the frames before it.</param>
/// <param name="Format">The fingerprint of the rows' layout.</param>
internal readonly record struct FrameHeader(
    FrameType Type, byte Part, bool Last, int Index, int Rows, long FirstRow, ulong Format);

internal enum FrameType : byte
{
    /// <summary>Some of a batch's rows.</summary>
    Batch = 1,

    /// <summary>A source's completion.</summary>
    Completion = 2,
}

/// <summary>
/// The bytes around an exchange's rows (docs/design-distributed.md, D3). A frame is a header, a payload and the checksum
/// of both. It names neither the exchange nor the tick, the source or the destination: those belong to the transport that
/// carries it.
/// </summary>
/// <remarks>
/// Little-endian: magic (4), version (1), type (1), part (1), flags (1: last), the frame's length (int32), index (int32),
/// rows (int32), zero (4), first row (int64), format (uint64), the payload, <see cref="ContentChecksum"/> (uint64) of
/// everything before it. <see cref="Open"/> checks all of it before anything is allocated for the frame.
/// </remarks>
internal static class ExchangeFrames
{
    public const uint Magic = 0x46584244; // "DBXF"
    public const byte Version = 1;
    public const int HeaderBytes = 40;
    public const int ChecksumBytes = 8;

    private const byte LastFlag = 1;

    /// <summary>Finish <paramref name="frame"/>, whose
    /// payload is written: its header, then its checksum.</summary>
    public static void Seal(Span<byte> frame, in FrameHeader header)
    {
        BinaryPrimitives.WriteUInt32LittleEndian(frame, Magic);
        frame[4] = Version;
        frame[5] = (byte)header.Type;
        frame[6] = header.Part;
        frame[7] = header.Last ? LastFlag : (byte)0;
        BinaryPrimitives.WriteInt32LittleEndian(frame[8..], frame.Length);
        BinaryPrimitives.WriteInt32LittleEndian(frame[12..], header.Index);
        BinaryPrimitives.WriteInt32LittleEndian(frame[16..], header.Rows);
        BinaryPrimitives.WriteInt32LittleEndian(frame[20..], 0);
        BinaryPrimitives.WriteInt64LittleEndian(frame[24..], header.FirstRow);
        BinaryPrimitives.WriteUInt64LittleEndian(frame[32..], header.Format);
        BinaryPrimitives.WriteUInt64LittleEndian(frame[^ChecksumBytes..], ContentChecksum.Of(frame[..^ChecksumBytes]));
    }

    /// <summary>The checksum a frame says it has, whatever its bytes are.</summary>
    public static ulong ChecksumOf(ReadOnlySpan<byte> frame) => BinaryPrimitives.ReadUInt64LittleEndian(frame[^ChecksumBytes..]);

    /// <summary>Whether that is the checksum of its bytes.</summary>
    public static bool IsWhole(ReadOnlySpan<byte> frame) => ChecksumOf(frame) == ContentChecksum.Of(frame[..^ChecksumBytes]);

    /// <summary>The header of <paramref name="frame"/> and where its payload is, once the frame is known to be whole and
    /// unaltered; otherwise an <see cref="ExchangeFrameException"/>.</summary>
    public static FrameHeader Open(string exchange, ReadOnlyMemory<byte> frame, out ReadOnlyMemory<byte> payload)
    {
        var f = frame.Span;
        if (f.Length < HeaderBytes + ChecksumBytes)
        {
            throw new ExchangeFrameException(exchange, $"{f.Length} bytes, shorter than a header");
        }

        if (BinaryPrimitives.ReadUInt32LittleEndian(f) != Magic)
        {
            throw new ExchangeFrameException(exchange, "it does not start as one");
        }

        if (f[4] != Version)
        {
            throw new ExchangeFrameException(exchange, $"format version {f[4]}; this engine reads {Version}");
        }

        var length = BinaryPrimitives.ReadInt32LittleEndian(f[8..]);
        if (length != f.Length)
        {
            throw new ExchangeFrameException(exchange, $"{f.Length} bytes where its header says {length}");
        }

        if (!IsWhole(f))
        {
            throw new ExchangeFrameException(exchange, "its checksum does not match its bytes");
        }

        var header = new FrameHeader(
            (FrameType)f[5], f[6], f[7] == LastFlag,
            BinaryPrimitives.ReadInt32LittleEndian(f[12..]),
            BinaryPrimitives.ReadInt32LittleEndian(f[16..]),
            BinaryPrimitives.ReadInt64LittleEndian(f[24..]),
            BinaryPrimitives.ReadUInt64LittleEndian(f[32..]));
        if (header.Type is not (FrameType.Batch or FrameType.Completion) || f[7] > LastFlag || header.Rows < 0
            || BinaryPrimitives.ReadInt32LittleEndian(f[20..]) != 0)
        {
            throw new ExchangeFrameException(exchange, "its header is not one this engine writes");
        }

        payload = frame[HeaderBytes..^ChecksumBytes];
        return header;
    }
}

/// <summary>Builds one frame: the payload goes after the room left for the header, in a pooled buffer that grows as the
/// payload asks.</summary>
internal sealed class FrameWriter : IBufferWriter<byte>, IDisposable
{
    private byte[]? _buffer;
    private int _at = ExchangeFrames.HeaderBytes;

    public void Advance(int count) => _at += count;

    /// <summary>At least <paramref name="sizeHint"/> bytes, all zero.</summary>
    public Span<byte> GetSpan(int sizeHint = 0)
    {
        Reserve(sizeHint);
        var span = _buffer.AsSpan(_at, sizeHint);
        span.Clear();
        return span;
    }

    public Memory<byte> GetMemory(int sizeHint = 0)
    {
        GetSpan(sizeHint);
        return _buffer.AsMemory(_at, sizeHint);
    }

    private void Reserve(int bytes)
    {
        var needed = checked(_at + bytes + ExchangeFrames.ChecksumBytes);
        if (_buffer is not null && _buffer.Length >= needed)
        {
            return;
        }

        var larger = ArrayPool<byte>.Shared.Rent(needed);
        if (_buffer is { } old)
        {
            old.AsSpan(0, _at).CopyTo(larger);
            ArrayPool<byte>.Shared.Return(old);
        }

        _buffer = larger;
    }

    /// <summary>The finished frame, which now owns the buffer; the writer starts another.</summary>
    public ExchangeFrame Finish(in FrameHeader header)
    {
        Reserve(0);
        var buffer = _buffer!;
        var length = _at + ExchangeFrames.ChecksumBytes;
        ExchangeFrames.Seal(buffer.AsSpan(0, length), header);
        _buffer = null;
        _at = ExchangeFrames.HeaderBytes;
        return new ExchangeFrame(buffer, length);
    }

    public void Dispose()
    {
        if (_buffer is { } buffer)
        {
            _buffer = null;
            ArrayPool<byte>.Shared.Return(buffer);
        }
    }
}

/// <summary>What <see cref="ExchangePort{TBatch}.Complete"/> tells one destination: how many batches and rows the source
/// sent it this tick, and the metadata, which is the same for every destination.</summary>
internal readonly record struct ExchangeCompletion(long Batches, long Rows, Int128[]? Metadata)
{
    private const int FixedBytes = 24;

    public ExchangeFrame Encode()
    {
        using var writer = new FrameWriter();
        var count = Metadata?.Length ?? 0;
        var size = FixedBytes + (count * 16);
        var p = writer.GetSpan(size);
        BinaryPrimitives.WriteInt64LittleEndian(p, Batches);
        BinaryPrimitives.WriteInt64LittleEndian(p[8..], Rows);
        BinaryPrimitives.WriteInt64LittleEndian(p[16..], Metadata is null ? -1 : count);
        for (var i = 0; i < count; i++)
        {
            BinaryPrimitives.WriteInt128LittleEndian(p[(FixedBytes + (i * 16))..], Metadata![i]);
        }

        writer.Advance(size);
        return writer.Finish(new FrameHeader(FrameType.Completion, 0, true, 0, 0, 0, 0));
    }

    public static ExchangeCompletion Decode(string exchange, ReadOnlyMemory<byte> frame)
    {
        var header = ExchangeFrames.Open(exchange, frame, out var payload);
        if (header != new FrameHeader(FrameType.Completion, 0, true, 0, 0, 0, 0))
        {
            throw new ExchangeFrameException(exchange, "a completion was expected");
        }

        var p = payload.Span;
        var count = p.Length < FixedBytes ? -2 : BinaryPrimitives.ReadInt64LittleEndian(p[16..]);
        var (fits, over) = Math.DivRem(p.Length - FixedBytes, 16); // not count * 16, which a wrong count overflows
        if (count < -1 || over != 0 || fits != Math.Max(count, 0))
        {
            throw new ExchangeFrameException(exchange, "a completion's length does not fit its metadata");
        }

        var batches = BinaryPrimitives.ReadInt64LittleEndian(p);
        var rows = BinaryPrimitives.ReadInt64LittleEndian(p[8..]);
        if (batches < 0 || rows < 0)
        {
            throw new ExchangeFrameException(exchange, "a completion counts less than nothing");
        }

        Int128[]? metadata = count < 0 ? null : new Int128[count];
        for (var i = 0; i < count; i++)
        {
            metadata![i] = BinaryPrimitives.ReadInt128LittleEndian(p[(FixedBytes + (i * 16))..]);
        }

        return new ExchangeCompletion(batches, rows, metadata);
    }
}
