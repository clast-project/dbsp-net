// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Buffers;
using DbspNet.Core.IO;

namespace DbspNet.Persistence.Runs;

/// <summary>How one run-file block is stored (the footer records it per block, format 5).</summary>
internal enum BlockCodec
{
    /// <summary>The record-batch message as it is.</summary>
    None = 0,

    /// <summary>The whole message as one zstd frame.</summary>
    Zstd = 1,

    /// <summary>The whole message as one LZ4 block (no frame).</summary>
    Lz4 = 2,

    /// <summary>The whole message as one LZ4 frame: a giant block streamed from its parts.</summary>
    Lz4Frame = 3,
}

/// <summary>
/// Whole-block compression of run files (docs/design-bounded-memory.md §5.26): each block's record-batch
/// message is compressed as one unit, as Feldera compresses a data block, so a read decompresses one
/// block straight into the array it is parsed from. zstd level 1 measured best on real spill files
/// (4.97x against LZ4 3.25x and Snappy 3.01x, §5.26). Blocks a codec does not shrink are stored raw.
/// </summary>
/// <remarks>
/// <c>DBSPNET_RUN_COMPRESSION</c> = <c>zstd</c> (default, level 1), <c>lz4</c> or <c>none</c>. The codec is chosen on the writing thread, so a test may override it for its own writes.
/// The API is span to span with reusable per-thread contexts, the shape of .NET 11's
/// <c>ZstandardEncoder</c>/<c>ZstandardDecoder</c>, which can replace ZstdSharp here unchanged on disk.
/// </remarks>
internal static class BlockCompression
{
    /// <summary>The process default, from the environment.</summary>
    internal static readonly BlockCodec DefaultCodec = Core.Configuration.DbspNetSettings.Current.RunCompression switch
    {
        Core.Configuration.RunCompressionSetting.None => BlockCodec.None,
        Core.Configuration.RunCompressionSetting.Lz4 => BlockCodec.Lz4,
        _ => BlockCodec.Zstd,
    };

    /// <summary>The zstd level writes use (1 measured best, docs/design-bounded-memory.md §5.26; tests set it).</summary>
    internal static int ZstdLevel { get; set; } = 1;

    /// <summary>Blocks shorter than this are stored raw: a frame's overhead outweighs any saving.</summary>
    internal const int MinBytes = 256;

    [ThreadStatic]
    private static BlockCodec? t_override;

    [ThreadStatic]
    private static ZstdSharp.Compressor? t_compressor;

    [ThreadStatic]
    private static int t_compressorLevel;

    [ThreadStatic]
    private static ZstdSharp.Decompressor? t_decompressor;

    /// <summary>The codec this thread's writes use.</summary>
    internal static BlockCodec Codec => t_override ?? DefaultCodec;

    /// <summary>Override this thread's codec until the scope is disposed (tests).</summary>
    internal static IDisposable Use(BlockCodec codec)
    {
        var previous = t_override;
        t_override = codec;
        return new Restore(previous);
    }

    private sealed class Restore(BlockCodec? previous) : IDisposable
    {
        public void Dispose() => t_override = previous;
    }

    /// <summary>Bytes stored for one block: the data to write, how it is coded, and the pooled array
    /// behind it (returned once written).</summary>
    internal readonly record struct Stored(ReadOnlyMemory<byte> Data, BlockCodec Codec, byte[]? Rented)
    {
        public void Release()
        {
            if (Rented is { } r)
            {
                ArrayPool<byte>.Shared.Return(r);
            }
        }
    }

    /// <summary>The block <paramref name="message"/> coded with <paramref name="codec"/>; raw when that
    /// does not make it smaller. Thread-safe (per-thread contexts).</summary>
    internal static Stored Compress(ReadOnlyMemory<byte> message, BlockCodec codec)
    {
        if (codec == BlockCodec.None || message.Length < MinBytes)
        {
            return new Stored(message, BlockCodec.None, null);
        }

        if (codec == BlockCodec.Lz4)
        {
            var lz4 = ArrayPool<byte>.Shared.Rent(K4os.Compression.LZ4.LZ4Codec.MaximumOutputSize(message.Length));
            var m = K4os.Compression.LZ4.LZ4Codec.Encode(message.Span, lz4, K4os.Compression.LZ4.LZ4Level.L00_FAST);
            if (m <= 0 || m >= message.Length)
            {
                ArrayPool<byte>.Shared.Return(lz4);
                return new Stored(message, BlockCodec.None, null);
            }

            return new Stored(lz4.AsMemory(0, m), BlockCodec.Lz4, lz4);
        }

        var level = ZstdLevel;
        if (t_compressor is null || t_compressorLevel != level)
        {
            t_compressor?.Dispose();
            t_compressor = new ZstdSharp.Compressor(level);
            t_compressorLevel = level;
        }

        var bound = ZstdSharp.Compressor.GetCompressBound(message.Length);
        var rented = ArrayPool<byte>.Shared.Rent(bound);
        var n = t_compressor.Wrap(message.Span, rented);
        if (n >= message.Length)
        {
            ArrayPool<byte>.Shared.Return(rented);
            return new Stored(message, BlockCodec.None, null);
        }

        return new Stored(rented.AsMemory(0, n), BlockCodec.Zstd, rented);
    }

    /// <summary>Decode a stored block into <paramref name="destination"/>, which is exactly its
    /// message length.</summary>
    internal static void Decompress(BlockCodec codec, ReadOnlySpan<byte> stored, Span<byte> destination)
    {
        switch (codec)
        {
            case BlockCodec.None:
                stored.CopyTo(destination);
                return;
            case BlockCodec.Zstd:
                var n = (t_decompressor ??= new ZstdSharp.Decompressor()).Unwrap(stored, destination);
                if (n != destination.Length)
                {
                    throw new InvalidDataException($"a zstd run block decoded to {n} bytes, expected {destination.Length}");
                }

                return;
            case BlockCodec.Lz4:
                var m = K4os.Compression.LZ4.LZ4Codec.Decode(stored, destination);
                if (m != destination.Length)
                {
                    throw new InvalidDataException($"an LZ4 run block decoded to {m} bytes, expected {destination.Length}");
                }

                return;
            case BlockCodec.Lz4Frame:
                DecodeFrame(stored, destination);
                return;
            default:
                throw new InvalidDataException($"unknown run block codec {(int)codec}");
        }
    }

    // A frame is a giant block's, which is rare: its stored bytes are copied once so the frame reader
    // (which takes memory, not a span) can read them.
    private static void DecodeFrame(ReadOnlySpan<byte> stored, Span<byte> destination)
    {
        var copy = ArrayPool<byte>.Shared.Rent(stored.Length);
        try
        {
            stored.CopyTo(copy);
            using var lz4 = K4os.Compression.LZ4.Streams.LZ4Frame.Decode(copy.AsMemory(0, stored.Length));
            var at = 0;
            while (at < destination.Length)
            {
                var n = lz4.ReadManyBytes(destination[at..]);
                if (n <= 0)
                {
                    break;
                }

                at += n;
            }

            if (at != destination.Length || lz4.ReadOneByte() != -1)
            {
                throw new InvalidDataException($"an LZ4 frame run block did not decode to {destination.Length} bytes");
            }
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(copy);
        }
    }

    /// <summary>Read a block stored as <paramref name="index"/> describes into <paramref name="destination"/>
    /// (its message length): <paramref name="read"/> fills a span with the stored bytes, which are checked
    /// against the block's checksum (<paramref name="path"/> names the file in the error) before they are
    /// decompressed or the caller parses them.</summary>
    internal static void ReadInto(string path, RunBlock index, Span<byte> destination, ReadStored read)
    {
        if (index.Codec == BlockCodec.None)
        {
            read(destination);
            index.Verify(path, destination);
            return;
        }

        var rented = ArrayPool<byte>.Shared.Rent(index.Length);
        try
        {
            var stored = rented.AsSpan(0, index.Length);
            read(stored);
            index.Verify(path, stored);
            Decompress(index.Codec, stored, destination);
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(rented);
        }
    }

    /// <summary>Fills a span with stored bytes.</summary>
    internal delegate void ReadStored(Span<byte> into);

    /// <summary>A sequential file that compresses everything written to it into
    /// <paramref name="inner"/> as one zstd or LZ4 frame (a giant block streamed from its parts); disposing it ends
    /// the frame and leaves <paramref name="inner"/> open. <see cref="ISequentialFile.Position"/> counts
    /// uncompressed bytes.</summary>
    internal static CompressingFile Compressing(ISequentialFile inner, BlockCodec codec) => new(inner, codec);

    internal sealed class CompressingFile : ISequentialFile
    {
        private readonly Stream _sink;
        private readonly Stream _zstd;
        private long _position;

        internal CompressingFile(ISequentialFile inner, BlockCodec codec)
        {
            _sink = inner.AsStream(); // not disposed: disposing the adapter disposes the file
            (_zstd, Codec) = codec switch
            {
                BlockCodec.Zstd => ((Stream)new ZstdSharp.CompressionStream(_sink, ZstdLevel, leaveOpen: true), BlockCodec.Zstd),
                BlockCodec.Lz4 or BlockCodec.Lz4Frame => (K4os.Compression.LZ4.Streams.LZ4Stream.Encode(
                    _sink, K4os.Compression.LZ4.LZ4Level.L00_FAST, leaveOpen: true), BlockCodec.Lz4Frame),
                _ => throw new ArgumentOutOfRangeException(nameof(codec)),
            };
        }

        /// <summary>The codec the block is stored with.</summary>
        public BlockCodec Codec { get; }

        public long Position => _position;

        public async ValueTask WriteAsync(ReadOnlyMemory<byte> data, CancellationToken cancellationToken = default)
        {
            await _zstd.WriteAsync(data, cancellationToken).ConfigureAwait(false);
            _position += data.Length;
        }

        public ValueTask FlushAsync(CancellationToken cancellationToken = default) => ValueTask.CompletedTask;

        /// <summary>End the frame.</summary>
        public async ValueTask DisposeAsync()
        {
            await _zstd.DisposeAsync().ConfigureAwait(false);
            await _sink.FlushAsync().ConfigureAwait(false);
        }

        public void Dispose() => DisposeAsync().AsTask().GetAwaiter().GetResult();
    }
}
