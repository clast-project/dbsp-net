// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Globalization;
using System.IO.Hashing;

namespace DbspNet.Core.IO;

/// <summary>
/// The content checksum of persisted bytes (docs/design-robustness.md, Phase 2): 64-bit XxHash3 over
/// the bytes as stored (after compression), under a seed of its own so a value can never be mistaken
/// for a schema or plan fingerprint (those hash strings, unseeded, and say nothing about content).
/// </summary>
/// <remarks>
/// Every checkpoint and spill file carries one per block, per record or per file
/// (docs/persistence.md, "Content checksums"). A reader checks the bytes it read before it decodes
/// any of them; a mismatch is a <see cref="CorruptStateException"/> naming the file, the byte range
/// and both values.
/// </remarks>
public static class ContentChecksum
{
    /// <summary>"DBSPCHK1": the seed, so content checksums live in a space of their own.</summary>
    internal const long Seed = 0x31_4B_48_43_50_53_42_44;

    /// <summary>The checksum of <paramref name="bytes"/>.</summary>
    public static ulong Of(ReadOnlySpan<byte> bytes) => XxHash3.HashToUInt64(bytes, Seed);

    /// <summary>A fresh incremental hasher with the checksum's seed.</summary>
    internal static XxHash3 NewHasher() => new(Seed);

    /// <summary>The 16-hex-digit form manifests record.</summary>
    public static string Format(ulong checksum) => checksum.ToString("x16", CultureInfo.InvariantCulture);

    /// <summary>Parse <see cref="Format"/>'s form; false if it is not 16 hex digits.</summary>
    public static bool TryParse(ReadOnlySpan<char> text, out ulong checksum)
    {
        // Exactly what Format writes (lowercase): a flipped case bit is damage, not another spelling.
        checksum = 0;
        foreach (var c in text)
        {
            if (c is not ((>= '0' and <= '9') or (>= 'a' and <= 'f')))
            {
                return false;
            }
        }

        return text.Length == 16 && ulong.TryParse(text, NumberStyles.AllowHexSpecifier, CultureInfo.InvariantCulture, out checksum);
    }

    /// <summary>Throws <see cref="CorruptStateException"/> unless <paramref name="stored"/> (the bytes of
    /// <paramref name="path"/> at <paramref name="offset"/>) has checksum <paramref name="expected"/>.</summary>
    public static void Verify(string path, long offset, ReadOnlySpan<byte> stored, ulong expected, string what)
    {
        var actual = Of(stored);
        if (actual != expected)
        {
            throw CorruptStateException.Mismatch(path, offset, stored.Length, expected, actual, what);
        }
    }

    /// <summary>
    /// Read all of <paramref name="file"/> (the store's <paramref name="path"/>), in pooled chunks, and
    /// throw <see cref="CorruptStateException"/> unless it is <paramref name="length"/> bytes with
    /// checksum <paramref name="expected"/>: a whole-file check before any of it is decoded.
    /// </summary>
    public static async ValueTask VerifyFileAsync(
        IRandomAccessFile file, string path, long length, ulong expected, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(file);
        var actualLength = await file.GetLengthAsync(cancellationToken).ConfigureAwait(false);
        if (actualLength != length)
        {
            throw CorruptStateException.LengthMismatch(path, length, actualLength);
        }

        var hasher = NewHasher();
        const int chunk = 1 << 16; // under the large-object threshold
        for (long at = 0; at < length; at += chunk)
        {
            var n = (int)Math.Min(chunk, length - at);
            using var bytes = await file.ReadAsync(new FileRange(at, n), cancellationToken).ConfigureAwait(false);
            hasher.Append(bytes.Memory.Span[..n]);
        }

        var actual = hasher.GetCurrentHashAsUInt64();
        if (actual != expected)
        {
            throw CorruptStateException.Mismatch(path, 0, length, expected, actual, "file");
        }
    }

    /// <summary>
    /// Read all of <paramref name="file"/> and throw <see cref="CorruptStateException"/> unless its first
    /// <paramref name="length"/> bytes have checksum <paramref name="expected"/>. More may follow: returns
    /// the length and checksum of the whole file.
    /// </summary>
    public static async ValueTask<(long Length, ulong Checksum)> VerifyPrefixAsync(
        IRandomAccessFile file, string path, long length, ulong expected, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(file);
        var actualLength = await file.GetLengthAsync(cancellationToken).ConfigureAwait(false);
        if (length < 0 || actualLength < length)
        {
            throw CorruptStateException.LengthMismatch(path, length, actualLength);
        }

        var hasher = NewHasher();
        const int chunk = 1 << 16; // under the large-object threshold
        for (long at = 0; ;)
        {
            if (at == length && hasher.GetCurrentHashAsUInt64() is var actual && actual != expected)
            {
                throw CorruptStateException.Mismatch(path, 0, length, expected, actual, "file");
            }

            if (at == actualLength)
            {
                return (actualLength, hasher.GetCurrentHashAsUInt64());
            }

            var n = (int)Math.Min(chunk, (at < length ? length : actualLength) - at);
            using var bytes = await file.ReadAsync(new FileRange(at, n), cancellationToken).ConfigureAwait(false);
            hasher.Append(bytes.Memory.Span[..n]);
            at += n;
        }
    }
}

/// <summary>
/// Persisted state failed its content checksum (or its framing is damaged): the bytes were not
/// decoded. Names the file, the byte range and what was expected. A restore that throws it leaves the
/// circuit unrestored; a step that throws it (a cold block read under lazy restore, a spilled block
/// reloaded) fails, and the process keeps running.
/// </summary>
public sealed class CorruptStateException : IOException
{
    public CorruptStateException(string path, long offset, long length, string message)
        : base(message)
    {
        Path = path;
        Offset = offset;
        Length = length;
    }

    /// <summary>The store path of the damaged file.</summary>
    public string Path { get; }

    /// <summary>The first byte of the range that failed.</summary>
    public long Offset { get; }

    /// <summary>The length of the range that failed (-1: the file's framing, not a range).</summary>
    public long Length { get; }

    internal static CorruptStateException Mismatch(string path, long offset, long length, ulong expected, ulong actual, string what) =>
        new(path, offset, length, string.Create(
            CultureInfo.InvariantCulture,
            $"checksum mismatch in '{path}' at offset {offset} ({what}, {length} bytes): expected xxh3 {ContentChecksum.Format(expected)}, found {ContentChecksum.Format(actual)}; not decoded"));

    internal static CorruptStateException LengthMismatch(string path, long expected, long actual) =>
        new(path, 0, actual, string.Create(
            CultureInfo.InvariantCulture,
            $"'{path}' is {actual} bytes, its manifest says {expected}; not decoded"));

    /// <summary>Damaged framing: a magic, a length or a checksum line that cannot be what was written.</summary>
    public static CorruptStateException Framing(string path, long offset, string detail) =>
        new(path, offset, -1, string.Create(CultureInfo.InvariantCulture, $"'{path}' is damaged at offset {offset}: {detail}; not decoded"));
}

/// <summary>
/// An <see cref="ISequentialFile"/> that hashes everything written through it. <see cref="Cut"/>
/// returns the checksum of the bytes since the previous cut (a run's header, each block, its tail),
/// so a writer gets per-range checksums of exactly the bytes on disk without reading them back.
/// </summary>
public sealed class HashingSequentialFile : ISequentialFile
{
    private readonly ISequentialFile _inner;
    private readonly XxHash3 _hasher = ContentChecksum.NewHasher();

    private readonly long _start;

    public HashingSequentialFile(ISequentialFile inner)
    {
        _inner = inner ?? throw new ArgumentNullException(nameof(inner));
        _start = inner.Position;
        CutStart = _start;
    }

    public long Position => _inner.Position;

    /// <summary>Where the bytes the next <see cref="Cut"/> covers begin.</summary>
    public long CutStart { get; private set; }

    /// <summary>Bytes written through this wrapper (valid after the inner file is disposed).</summary>
    public long BytesWritten { get; private set; }

    public async ValueTask WriteAsync(ReadOnlyMemory<byte> data, CancellationToken cancellationToken = default)
    {
        _hasher.Append(data.Span);
        BytesWritten += data.Length;
        await _inner.WriteAsync(data, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>The checksum of the bytes written since the last cut (or the start), without cutting.</summary>
    public ulong Checksum => _hasher.GetCurrentHashAsUInt64();

    /// <summary>The checksum of the bytes written since the last cut (or the start); starts the next range here.</summary>
    public ulong Cut()
    {
        var hash = _hasher.GetCurrentHashAsUInt64();
        _hasher.Reset();
        CutStart = _start + BytesWritten; // not the inner file's: it may be closed already
        return hash;
    }

    public ValueTask FlushAsync(CancellationToken cancellationToken = default) => _inner.FlushAsync(cancellationToken);

    public ValueTask DisposeAsync() => _inner.DisposeAsync();

    public void Dispose() => _inner.Dispose();
}

/// <summary>
/// A small file that checks itself (a manifest, a pointer, a run index, a journal record): its
/// payload, then a last line <c>xxh3:&lt;16 hex&gt;</c> holding the payload's checksum. Text stays
/// readable with <c>cat</c>; a reader strips and checks the line before parsing anything.
/// </summary>
public static class SealedFile
{
    private static ReadOnlySpan<byte> Tag => "\nxxh3:"u8;

    /// <summary>Bytes the seal adds: newline, tag, 16 hex digits, newline.</summary>
    public const int SealBytes = 6 + 16 + 1;

    /// <summary><paramref name="payload"/> with its checksum line.</summary>
    public static byte[] Seal(ReadOnlySpan<byte> payload) => Seal(payload, out _);

    /// <summary><paramref name="payload"/> with its checksum line; <paramref name="checksum"/> is that checksum.</summary>
    public static byte[] Seal(ReadOnlySpan<byte> payload, out ulong checksum)
    {
        checksum = ContentChecksum.Of(payload);
        var sealedBytes = new byte[payload.Length + SealBytes];
        payload.CopyTo(sealedBytes);
        var at = payload.Length;
        Tag.CopyTo(sealedBytes.AsSpan(at));
        at += Tag.Length;
        System.Text.Encoding.ASCII.GetBytes(ContentChecksum.Format(checksum), sealedBytes.AsSpan(at, 16));
        sealedBytes[^1] = (byte)'\n';
        return sealedBytes;
    }

    /// <summary>
    /// Whether <paramref name="bytes"/> end in a checksum line (checked or not). A reader that refuses
    /// a file written before content checksums for its age asks this first: a file with a seal line was
    /// written by a build that seals, so a failed check of it is damage, even where the damage made its
    /// version field read as an older one.
    /// </summary>
    public static bool HasSealLine(ReadOnlySpan<byte> bytes)
    {
        var payloadLength = bytes.Length - SealBytes;
        return payloadLength >= 0 && bytes[^1] == (byte)'\n' && bytes.Slice(payloadLength, Tag.Length).SequenceEqual(Tag);
    }

    /// <summary>The payload of sealed file <paramref name="path"/>, checked; throws
    /// <see cref="CorruptStateException"/> if the seal is missing or does not match.</summary>
    public static ReadOnlyMemory<byte> Open(string path, ReadOnlyMemory<byte> bytes) => Open(path, bytes, out _);

    /// <summary>As <see cref="Open(string, ReadOnlyMemory{byte})"/>; <paramref name="checksum"/> is the payload's checksum.</summary>
    public static ReadOnlyMemory<byte> Open(string path, ReadOnlyMemory<byte> bytes, out ulong checksum)
    {
        var span = bytes.Span;
        var payloadLength = span.Length - SealBytes;
        if (!HasSealLine(span))
        {
            throw CorruptStateException.Framing(
                path, Math.Max(0, payloadLength),
                "no checksum line (truncated, damaged, or written before content checksums, which this build does not read)");
        }

        Span<char> hex = stackalloc char[16];
        for (var i = 0; i < 16; i++)
        {
            hex[i] = (char)span[payloadLength + Tag.Length + i];
        }

        if (!ContentChecksum.TryParse(hex, out var expected))
        {
            throw CorruptStateException.Framing(path, payloadLength, "the checksum line is not 16 hex digits");
        }

        ContentChecksum.Verify(path, 0, span[..payloadLength], expected, "sealed file");
        checksum = expected;
        return bytes[..payloadLength];
    }

    /// <summary>Read and open the sealed file <paramref name="path"/> of <paramref name="fs"/>.</summary>
    public static async ValueTask<ReadOnlyMemory<byte>> ReadAsync(ITableFileSystem fs, string path, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(fs);
        var bytes = await fs.ReadAllBytesAsync(path, cancellationToken).ConfigureAwait(false);
        return Open(path, bytes);
    }
}
