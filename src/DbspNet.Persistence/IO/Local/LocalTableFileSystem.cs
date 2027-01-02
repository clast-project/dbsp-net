// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Runtime.CompilerServices;
using DbspNet.Core.IO;

namespace DbspNet.Persistence.IO.Local;

/// <summary>
/// <see cref="ITableFileSystem"/> implementation for local filesystems.
/// Uses <see cref="LocalRandomAccessFile"/> and <see cref="LocalSequentialFile"/>
/// for file handle operations.
/// </summary>
/// <remarks>
/// Writes land in the OS page cache; <see cref="SyncAsync"/> and
/// <see cref="WriteAllBytesDurableAsync"/> make them survive power loss.
/// </remarks>
public sealed class LocalTableFileSystem : IDurableTableFileSystem
{
    private readonly string _rootPath;

    /// <summary>The full path of the directory this store is rooted at.</summary>
    internal string RootPath => _rootPath;

    /// <summary>What this process knows the store by, the same for every spelling of its root: with or without a separator
    /// at the end, in upper or lower case. Case never tells two stores apart, as in <see cref="LocalReadHandles"/>: where a
    /// file system does, they only wait for each other and keep each other's file names.</summary>
    internal string Identity { get; }

    private readonly BufferAllocator? _allocator;

    /// <summary>
    /// Creates a new local filesystem rooted at the specified directory.
    /// All paths are resolved relative to this root.
    /// </summary>
    public LocalTableFileSystem(string rootPath, BufferAllocator? allocator = null)
    {
        _rootPath = Path.GetFullPath(rootPath);
        Identity = Path.TrimEndingDirectorySeparator(_rootPath).ToUpperInvariant();
        _allocator = allocator;
    }

    /// <inheritdoc/>
    public async IAsyncEnumerable<TableFileInfo> ListAsync(
        string prefix,
        [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        if (!Directory.Exists(_rootPath))
            yield break;

        // Enumerate every file under the directory the prefix names, then filter by
        // full-relative-path prefix. This is correct for both filename prefixes ("table_part_") and
        // directory prefixes ("snap-5/", "snap-") — the upstream's search-pattern
        // approach only handles the filename case. Directories the prefix excludes are
        // not entered, so one that cannot be read matters only to a listing of it.
        var under = Path.Combine(_rootPath, prefix[..(prefix.LastIndexOf('/') + 1)]);
        if (!Directory.Exists(under))
            yield break;

        var entries = Directory.EnumerateFiles(under, "*", SearchOption.AllDirectories)
            .OrderBy(p => p, StringComparer.Ordinal);

        foreach (string fullPath in entries)
        {
            cancellationToken.ThrowIfCancellationRequested();

            string relativePath = Path.GetRelativePath(_rootPath, fullPath)
                .Replace('\\', '/');

            if (!relativePath.StartsWith(prefix, StringComparison.Ordinal))
                continue;

            // A file deleted between the walk and here (a background prune of an old snapshot, while
            // verify or a restore lists the store) is not in the store any more: leave it out.
            // Exists fills the FileInfo's cache, so the length and time below come from that stat.
            var info = new FileInfo(fullPath);
            if (!info.Exists)
                continue;

            yield return new TableFileInfo(
                relativePath,
                info.Length,
                new DateTimeOffset(info.LastWriteTimeUtc, TimeSpan.Zero));
        }

        await Task.CompletedTask;
    }

    /// <inheritdoc/>
    public ValueTask<IRandomAccessFile> OpenReadAsync(
        string path, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        string fullPath = ResolvePath(path);
        return new ValueTask<IRandomAccessFile>(
            new LocalRandomAccessFile(fullPath, _allocator));
    }

    /// <inheritdoc/>
    public ValueTask<ISequentialFile> CreateAsync(
        string path, bool overwrite = false,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        string fullPath = ResolvePath(path);
        LocalReadHandles.Invalidate(fullPath);

        if (!overwrite && File.Exists(fullPath))
            throw new IOException($"File already exists: {path}");

        LocalFileFaults.Before(LocalFileOp.Create, fullPath);

        string? directory = Path.GetDirectoryName(fullPath);
        if (directory is not null)
            Directory.CreateDirectory(directory);

        return new ValueTask<ISequentialFile>(new LocalSequentialFile(fullPath));
    }

    /// <inheritdoc/>
    public ValueTask<bool> RenameAsync(
        string sourcePath, string targetPath,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        string fullSource = ResolvePath(sourcePath);
        string fullTarget = ResolvePath(targetPath);
        LocalReadHandles.Invalidate(fullSource);
        LocalReadHandles.Invalidate(fullTarget);

        if (File.Exists(fullTarget))
            return new ValueTask<bool>(false);

        LocalFileFaults.Before(LocalFileOp.Rename, fullTarget);

        string? directory = Path.GetDirectoryName(fullTarget);
        if (directory is not null)
            Directory.CreateDirectory(directory);

        File.Move(fullSource, fullTarget);
        return new ValueTask<bool>(true);
    }

    /// <inheritdoc/>
    public ValueTask DeleteAsync(
        string path, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        string fullPath = ResolvePath(path);
        LocalReadHandles.Invalidate(fullPath);

        if (File.Exists(fullPath))
        {
            LocalFileFaults.Before(LocalFileOp.Delete, fullPath);
            File.Delete(fullPath);
        }

        return default;
    }

    /// <inheritdoc/>
    public ValueTask<bool> ExistsAsync(
        string path, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return new ValueTask<bool>(File.Exists(ResolvePath(path)));
    }

    /// <inheritdoc/>
    public ValueTask<byte[]> ReadAllBytesAsync(
        string path, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return new ValueTask<byte[]>(File.ReadAllBytes(ResolvePath(path)));
    }

    /// <inheritdoc/>
    public ValueTask WriteAllBytesAsync(
        string path, ReadOnlyMemory<byte> data,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        string fullPath = ResolvePath(path);
        LocalReadHandles.Invalidate(fullPath);
        LocalFileFaults.Before(LocalFileOp.WriteFile, fullPath);

        string? directory = Path.GetDirectoryName(fullPath);
        if (directory is not null)
            Directory.CreateDirectory(directory);

        // Write-then-rename so a reader (or a crash) sees the old contents or the new ones,
        // never a truncated file.
        var tmp = TempSibling(fullPath);
        try
        {
            File.WriteAllBytes(tmp, data.Span);
            File.Move(tmp, fullPath, overwrite: true);
        }
        catch
        {
            TryDelete(tmp);
            throw;
        }

        return default;
    }

    /// <inheritdoc/>
    public ValueTask SyncAsync(IReadOnlyCollection<string> paths, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(paths);
        if (LocalFileFaults.Mutating is not null && paths.Count > 0)
        {
            LocalFileFaults.Before(LocalFileOp.Sync, ResolvePath(paths.First()));
        }

        var directories = new HashSet<string>(StringComparer.Ordinal);
        foreach (var path in paths)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var fullPath = ResolvePath(path);
            LocalDurability.SyncFile(fullPath);

            // Every directory from the file's parent up to the root may be new, and each one's
            // entry lives in its own parent; the root's parent covers a freshly created root.
            var dir = Path.GetDirectoryName(fullPath);
            while (dir is not null && directories.Add(dir) && dir.Length > _rootPath.Length)
            {
                dir = Path.GetDirectoryName(dir);
            }
        }

        if (directories.Count == 0)
        {
            return default;
        }

        var rootParent = Path.GetDirectoryName(_rootPath);
        if (rootParent is not null)
        {
            directories.Add(rootParent);
        }

        foreach (var dir in directories)
        {
            if (Directory.Exists(dir))
            {
                LocalDurability.SyncDirectory(dir);
            }
        }

        LocalDurability.Barrier(_rootPath);
        return default;
    }

    /// <inheritdoc/>
    public ValueTask WriteAllBytesDurableAsync(
        string path, ReadOnlyMemory<byte> data, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        string fullPath = ResolvePath(path);
        LocalReadHandles.Invalidate(fullPath);
        LocalFileFaults.Before(LocalFileOp.WriteFileDurable, fullPath);
        string directory = Path.GetDirectoryName(fullPath) ?? _rootPath;
        Directory.CreateDirectory(directory);

        // The temp file's bytes must be durable BEFORE the rename publishes it, or a power loss can
        // leave the new name pointing at an empty file. The rename is durable once its directory is.
        var tmp = TempSibling(fullPath);
        try
        {
            File.WriteAllBytes(tmp, data.Span);
            LocalDurability.SyncFile(tmp);
            File.Move(tmp, fullPath, overwrite: true);
        }
        catch
        {
            TryDelete(tmp);
            throw;
        }

        LocalDurability.SyncDirectory(directory);
        LocalDurability.Barrier(directory);
        return default;
    }

    private static string TempSibling(string fullPath) =>
        fullPath + ".tmp-" + Guid.NewGuid().ToString("N");

    private static void TryDelete(string path)
    {
        try
        {
            File.Delete(path);
        }
        catch (IOException)
        {
        }
        catch (UnauthorizedAccessException)
        {
        }
    }

    /// <summary>The full path of <paramref name="relativePath"/> under the root.</summary>
    internal string FullPath(string relativePath) => ResolvePath(relativePath);

    private string ResolvePath(string relativePath) =>
        Path.GetFullPath(Path.Combine(_rootPath, relativePath.Replace('/', Path.DirectorySeparatorChar)));
}
