// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using EngineeredWood.IO;
using EngineeredWood.IO.Local;

namespace DbspNet.Benchmarks;

/// <summary>A Delta table with the commits that are held back beside it, in <c>_pending/</c> (scripts/tpcdi-gold/regen-data.sh), as if they were in its log. Nothing is moved and nothing can be written, so several
/// processes can read it at once, and the data stays as it is.</summary>
internal sealed class HeldBackCommits(string directory) : ITableFileSystem
{
    private const string Log = "_delta_log/";

    private readonly LocalTableFileSystem _files = new(directory);
    private readonly Dictionary<string, string> _held = Directory.Exists(Path.Combine(directory, "_pending"))
        ? Directory.GetFiles(Path.Combine(directory, "_pending"), "*.json").Select(f => Path.GetFileName(f)!)
            .Where(f => !File.Exists(Path.Combine(directory, "_delta_log", f))).ToDictionary(f => Log + f, f => "_pending/" + f, StringComparer.Ordinal)
        : [];

    public PathNameConstraints PathConstraints => _files.PathConstraints;

    public async IAsyncEnumerable<TableFileInfo> ListAsync(
        string prefix, [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        var all = new List<TableFileInfo>();
        await foreach (var file in _files.ListAsync(prefix, cancellationToken).ConfigureAwait(false))
        {
            all.Add(file);
        }

        foreach (var (path, at) in _held.Where(h => h.Key.StartsWith(prefix, StringComparison.Ordinal)))
        {
            var file = new FileInfo(Path.Combine(directory, at));
            all.Add(new TableFileInfo(path, file.Length, file.LastWriteTimeUtc));
        }

        foreach (var file in all.OrderBy(f => f.Path, StringComparer.Ordinal))
        {
            yield return file;
        }
    }

    public ValueTask<IRandomAccessFile> OpenReadAsync(string path, CancellationToken cancellationToken = default) => _files.OpenReadAsync(At(path), cancellationToken);

    public ValueTask<bool> ExistsAsync(string path, CancellationToken cancellationToken = default) => _files.ExistsAsync(At(path), cancellationToken);

    public ValueTask<byte[]> ReadAllBytesAsync(string path, CancellationToken cancellationToken = default) => _files.ReadAllBytesAsync(At(path), cancellationToken);

    public ValueTask<ISequentialFile> CreateAsync(string path, bool overwrite = false, CancellationToken cancellationToken = default) => throw ReadOnly();

    public ValueTask DeleteAsync(string path, CancellationToken cancellationToken = default) => throw ReadOnly();

    public ValueTask<bool> TryWriteAllBytesAsync(string path, ReadOnlyMemory<byte> data, CancellationToken cancellationToken = default) => throw ReadOnly();

    public ValueTask WriteAllBytesAsync(string path, ReadOnlyMemory<byte> data, CancellationToken cancellationToken = default) => throw ReadOnly();

    private string At(string path) => _held.GetValueOrDefault(path, path);

    private NotSupportedException ReadOnly() => new($"the table in {directory} is only read");
}
