// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Core.IO;
using DbspNet.Core.Operators.Stateful.Blocks;
using DbspNet.Persistence.IO.Local;

namespace DbspNet.Persistence.Blocks;

/// <summary>
/// Run files that back a trace which no checkpoint writes (the output connector's row index,
/// docs/design-bounded-memory.md §3.9), so an evicting <see cref="BlockCache"/> can drop its blocks.
/// Not state: the files live in a private scratch directory, are written after each batch for the
/// runs that have none, are deleted once merges retire their runs, and go with the process.
/// </summary>
internal sealed class BlockSpill
{
    /// <summary>This process's spill root.</summary>
    internal static string RootPath => SpillDirectory.Root;

    /// <summary>As <see cref="SpillDirectory.RegisterCleanup"/>.</summary>
    internal static void RegisterCleanup()
    {
        SpillDirectory.Deleting = DropHandles;
        SpillDirectory.RegisterCleanup();
    }

    /// <summary>Delete a spill root and everything under it, if it can. The kept read handles on its
    /// files are dropped first (<see cref="LocalReadHandles.InvalidateUnder"/>): where a file is deleted
    /// only when its last handle closes (FAT, SMB, older Windows), the directory could not go otherwise.</summary>
    internal static void DeleteRoot(string root)
    {
        SpillDirectory.Deleting = DropHandles;
        SpillDirectory.Delete(root);
    }

    private static void DropHandles(string root)
    {
        LocalReadHandles.InvalidateUnder(root);
    }

    private readonly LocalTableFileSystem _fs;
    private readonly HashSet<string> _files = new(StringComparer.Ordinal);

    private BlockSpill(string dir) => _fs = new LocalTableFileSystem(dir);

    /// <summary>A spill for one trace, or null when no cache can evict.</summary>
    public static BlockSpill? Create()
    {
        if (!BlockCache.Enabled)
        {
            return null;
        }

        RegisterCleanup();
        var dir = Path.Combine(RootPath, Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(dir);
        return new BlockSpill(dir);
    }

    /// <summary>Write every run of <paramref name="trace"/> that has no file here and rebind it to
    /// its file; delete the files of runs merged away since.</summary>
    public void Spill(BlockedIndexedTrace trace, BlockSchema schema)
    {
        foreach (var run in trace.Runs.ToList())
        {
            if (run.Persisted is not null)
            {
                continue; // a file already (here, a checkpoint's, or a mid-batch spill's, §5.9)
            }

            var path = Guid.NewGuid().ToString("N") + ".run";
            BlockedTraceCheckpoint.SpillRun(_fs, path, schema.Codec, trace, run);
            _files.Add(path);
        }

        var live = trace.Runs.Select(r => r.Persisted?.Path).OfType<string>().ToHashSet(StringComparer.Ordinal);
        foreach (var stale in _files.Where(f => !live.Contains(f)).ToList())
        {
            _fs.DeleteAsync(stale).AsTask().GetAwaiter().GetResult();
            _files.Remove(stale);
        }
    }

    /// <summary>Files held (tests).</summary>
    internal int Files => _files.Count;

    /// <summary>Delete every file (the trace was replaced).</summary>
    public void Clear()
    {
        foreach (var f in _files)
        {
            _fs.DeleteAsync(f).AsTask().GetAwaiter().GetResult();
        }

        _files.Clear();
    }
}
