// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Collections.Concurrent;
using System.IO.Hashing;
using System.Text.Json.Serialization;
using DbspNet.Core.IO;

namespace DbspNet.Persistence;

/// <summary>A file's length and content checksum, as a manifest lists it.</summary>
public sealed record FileDigest(
    [property: JsonPropertyName("length")] long Length,
    [property: JsonPropertyName("xxh3")] string Xxh3)
{
    internal ulong Checksum => ContentChecksum.TryParse(Xxh3, out var c)
        ? c
        : throw new InvalidDataException($"a file digest's checksum '{Xxh3}' is not 16 hex digits");

    internal static FileDigest Of(long length, ulong checksum) => new(length, ContentChecksum.Format(checksum));
}

/// <summary>
/// The files of one snapshot directory (<c>snap-T</c>, or a parallel snapshot's <c>worker-w</c>) and
/// their content checksums (docs/design-robustness.md, Phase 2). Written: every file an operator
/// creates through the directory's <see cref="TableFileSystemSnapshotContext"/> is hashed as it is
/// written and recorded here, and the manifest lists them. Read: a context opens only files the
/// manifest lists, and checks each whole file before any of it is decoded.
/// </summary>
/// <remarks>Run files under <c>runs/</c> are not listed: they check themselves block by block
/// (<see cref="Runs.RunFile"/>), so a lazily restored state reads a block, not a file.</remarks>
internal sealed class SnapshotFiles
{
    private readonly ConcurrentDictionary<string, FileDigest> _written = new(StringComparer.Ordinal);
    private readonly IReadOnlyDictionary<string, FileDigest>? _expected;

    private SnapshotFiles(string dir, IReadOnlyDictionary<string, FileDigest>? expected)
    {
        Dir = dir.TrimEnd('/');
        _expected = expected;
    }

    /// <summary>A directory being written.</summary>
    internal static SnapshotFiles ForWrite(string dir) => new(dir, null);

    /// <summary>A directory being read, as its manifest lists it.</summary>
    internal static SnapshotFiles ForRead(string dir, IReadOnlyDictionary<string, FileDigest>? listed) =>
        new(dir, listed ?? new Dictionary<string, FileDigest>());

    /// <summary>The directory, store-absolute, without a trailing '/'.</summary>
    internal string Dir { get; }

    internal bool Reading => _expected is not null;

    /// <summary>The written files, relative to <see cref="Dir"/>, in a stable order.</summary>
    internal IReadOnlyDictionary<string, FileDigest> Written =>
        new SortedDictionary<string, FileDigest>(_written, StringComparer.Ordinal);

    /// <summary>The path of <paramref name="path"/> (store-absolute) relative to <see cref="Dir"/>.</summary>
    internal string Relative(string path) =>
        path.StartsWith(Dir + "/", StringComparison.Ordinal)
            ? path[(Dir.Length + 1)..]
            : throw new InvalidOperationException($"'{path}' is not under snapshot directory '{Dir}'");

    internal void Record(string path, long length, ulong checksum) => _written[Relative(path)] = FileDigest.Of(length, checksum);

    /// <summary>The digest the manifest lists for <paramref name="path"/>, or null if it lists none.</summary>
    internal FileDigest? Listed(string path) =>
        _expected!.TryGetValue(Relative(path), out var d) ? d : null;

    /// <summary>Wrap a file being written at <paramref name="path"/>: its digest is recorded when it is disposed.</summary>
    internal ISequentialFile Track(string path, ISequentialFile file) => new RecordingFile(this, path, file);

    /// <summary>Open <paramref name="path"/> for reading after checking it whole against the manifest.</summary>
    internal async ValueTask<IRandomAccessFile> OpenCheckedAsync(ITableFileSystem fs, string path, CancellationToken cancellationToken)
    {
        var digest = Listed(path) ?? throw new CorruptStateException(
            path, 0, -1, $"'{path}' is not listed in its snapshot manifest ('{Dir}'); not decoded");
        var file = await fs.OpenReadAsync(path, cancellationToken).ConfigureAwait(false);
        try
        {
            await ContentChecksum.VerifyFileAsync(file, path, digest.Length, digest.Checksum, cancellationToken).ConfigureAwait(false);
            return file;
        }
        catch
        {
            await file.DisposeAsync().ConfigureAwait(false);
            throw;
        }
    }

    /// <summary>Check bytes already read whole (a re-shard's identical blob) against the manifest.</summary>
    internal void Verify(string path, ReadOnlySpan<byte> bytes)
    {
        var digest = Listed(path) ?? throw new CorruptStateException(
            path, 0, -1, $"'{path}' is not listed in its snapshot manifest ('{Dir}'); not decoded");
        if (bytes.Length != digest.Length)
        {
            throw CorruptStateException.LengthMismatch(path, digest.Length, bytes.Length);
        }

        ContentChecksum.Verify(path, 0, bytes, digest.Checksum, "file");
    }

    private sealed class RecordingFile(SnapshotFiles owner, string path, ISequentialFile inner) : ISequentialFile
    {
        private readonly XxHash3 _hasher = ContentChecksum.NewHasher();
        private bool _recorded;

        public long Position => inner.Position;

        public async ValueTask WriteAsync(ReadOnlyMemory<byte> data, CancellationToken cancellationToken = default)
        {
            _hasher.Append(data.Span);
            await inner.WriteAsync(data, cancellationToken).ConfigureAwait(false);
        }

        public ValueTask FlushAsync(CancellationToken cancellationToken = default) => inner.FlushAsync(cancellationToken);

        public async ValueTask DisposeAsync()
        {
            Record();
            await inner.DisposeAsync().ConfigureAwait(false);
        }

        public void Dispose()
        {
            Record();
            inner.Dispose();
        }

        private void Record()
        {
            if (!_recorded)
            {
                _recorded = true;
                owner.Record(path, inner.Position, _hasher.GetCurrentHashAsUInt64());
            }
        }
    }
}
