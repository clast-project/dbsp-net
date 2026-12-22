// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
namespace DbspNet.Persistence.IO.Local;

/// <summary>
/// Open read handles to local files, kept across reads (docs/design-bounded-memory.md §3.6): a block
/// fault reads ~60 KB at an offset, and opening and closing the file around it cost ~10× the read.
/// A small LRU, reference-counted so a handle evicted while a read uses it closes only after it.
/// Every create, rename, write and delete through <see cref="LocalTableFileSystem"/> invalidates its
/// path, so a handle never outlives the file it was opened on.
/// </summary>
/// <remarks>
/// A kept handle does not hold its file in place (docs/persistence.md, "Open read handles", 2026-12-20).
/// It shares the file for writing and deletion (<see cref="LocalRandomAccessFile"/>), so on a file system
/// that deletes with POSIX semantics (Unix, NTFS) the file and its directory can be deleted while the
/// handle is open. Where a file is deleted only when its last handle closes (FAT, SMB, older Windows),
/// code that deletes a directory first drops the handles under it (<see cref="InvalidateUnder"/>), as the
/// spill root's exit cleanup does. A restore drops the handles under its store's root first
/// (<see cref="InvalidateStore"/>, 2026-12-20), so a checkpoint directory replaced in the same process is read as
/// it is now. Invalidation ignores case: two stores opened under differently cased
/// roots of one directory (Windows and macOS file systems ignore case by default) still invalidate each
/// other's handles. A handle serves only the exact spelling of the path it was opened under, so on a
/// case-sensitive file system the rule can only close a handle early, never serve another file.
/// </remarks>
internal static class LocalReadHandles
{
    /// <summary>Handles kept open at most (<c>DBSPNET_READ_HANDLES</c>, default 512). A process
    /// under a lower descriptor limit still works: on "too many open files" the idle handles close
    /// and the open is retried.</summary>
    public static int Capacity { get; } =
        Core.Configuration.DbspNetSettings.Current.ReadHandles;

    internal sealed class Entry(string path, LocalRandomAccessFile file)
    {
        public readonly string Path = path;
        public readonly LocalRandomAccessFile File = file;
        public int Leases;
        public bool Retired;
        public LinkedListNode<Entry>? Node;
    }

    private static readonly object Gate = new();

    // One slot per path, case ignored; its entry serves only the exact spelling it was opened under.
    private static readonly Dictionary<string, Entry> Open = new(StringComparer.OrdinalIgnoreCase);
    private static readonly LinkedList<Entry> Lru = new();

    /// <summary>A handle on <paramref name="fullPath"/> until disposed.</summary>
    public readonly struct Lease : IDisposable
    {
        private readonly Entry _entry;

        internal Lease(Entry entry) => _entry = entry;

        public LocalRandomAccessFile File => _entry.File;

        public void Dispose()
        {
            bool close;
            lock (Gate)
            {
                close = --_entry.Leases == 0 && _entry.Retired;
            }

            if (close)
            {
                _entry.File.Dispose();
            }
        }
    }

    public static Lease Rent(string fullPath)
    {
        Entry? closeNow = null;
        Lease lease;
        lock (Gate)
        {
            if (Open.TryGetValue(fullPath, out var entry) && string.Equals(entry.Path, fullPath, StringComparison.Ordinal))
            {
                Lru.Remove(entry.Node!);
                Lru.AddFirst(entry.Node!);
            }
            else
            {
                if (entry is not null)
                {
                    // The slot holds another spelling of the path: never shared, replaced. An idle handle closes
                    // here, before the new spelling opens: nothing tracks it any more, so neither a failed open nor
                    // OpenOrShed at the descriptor limit could close it.
                    Retire(entry)?.File.Dispose();
                }

                entry = new Entry(fullPath, OpenOrShed(fullPath));
                entry.Node = Lru.AddFirst(entry);
                Open[fullPath] = entry;
                if (Open.Count > Capacity)
                {
                    closeNow = Retire(Lru.Last!.Value);
                }
            }

            entry.Leases++;
            lease = new Lease(entry);
        }

        closeNow?.File.Dispose();
        return lease;
    }

    // Under the gate. Out of descriptors: close every idle handle, then try once more. A file or directory that is
    // not there is not a shortage of descriptors: it fails at once, and the idle handles stay.
    private static LocalRandomAccessFile OpenOrShed(string fullPath)
    {
        try
        {
            return new LocalRandomAccessFile(fullPath);
        }
        catch (IOException error) when (Open.Count > 0 && error is not (FileNotFoundException or DirectoryNotFoundException))
        {
            foreach (var idle in Open.Values.Where(e => e.Leases == 0).ToList())
            {
                Retire(idle);
                idle.File.Dispose();
            }

            return new LocalRandomAccessFile(fullPath);
        }
    }

    /// <summary>Forget <paramref name="fullPath"/>'s handle (the file is changing or going).</summary>
    public static void Invalidate(string fullPath)
    {
        Entry? closeNow = null;
        lock (Gate)
        {
            if (Open.TryGetValue(fullPath, out var entry))
            {
                closeNow = Retire(entry);
            }
        }

        closeNow?.File.Dispose();
    }

    /// <summary>Forget the handle of every file under <paramref name="directory"/>, at any depth (the
    /// directory is going): idle handles close now, leased ones when their read ends.</summary>
    public static void InvalidateUnder(string directory)
    {
        var prefix = DirectoryPrefix(directory);
        List<Entry>? closeNow = null;
        lock (Gate)
        {
            foreach (var entry in Open.Values.Where(e => IsUnder(e.Path, prefix)).ToList())
            {
                if (Retire(entry) is { } idle)
                {
                    (closeNow ??= []).Add(idle);
                }
            }
        }

        closeNow?.ForEach(e => e.File.Dispose());
    }

    /// <summary>
    /// Forget the handle of every file under <paramref name="store"/>'s root, when it is a local store: a restore
    /// starts (docs/persistence.md, "Open read handles"). Its directory may have been replaced behind the store
    /// since a handle was opened, by a restore from a backup, and a kept handle would go on reading the replaced
    /// file. Another store keeps no handles.
    /// </summary>
    internal static void InvalidateStore(Core.IO.ITableFileSystem store)
    {
        if (store is LocalTableFileSystem local)
        {
            InvalidateUnder(local.RootPath);
        }
    }

    /// <summary>Whether a handle on a file under <paramref name="directory"/> is kept (tests).</summary>
    internal static bool HoldsUnder(string directory)
    {
        var prefix = DirectoryPrefix(directory);
        lock (Gate)
        {
            return Open.Values.Any(e => IsUnder(e.Path, prefix));
        }
    }

    /// <summary>Handles open now (tests).</summary>
    internal static int Count
    {
        get
        {
            lock (Gate)
            {
                return Open.Count;
            }
        }
    }

    // The directory's full path ending in one separator, so "a/b" does not take in "a/bc".
    private static string DirectoryPrefix(string directory)
    {
        var full = System.IO.Path.GetFullPath(directory);
        return System.IO.Path.EndsInDirectorySeparator(full) ? full : full + System.IO.Path.DirectorySeparatorChar;
    }

    private static bool IsUnder(string fullPath, string prefix) =>
        fullPath.StartsWith(prefix, StringComparison.OrdinalIgnoreCase);

    // Under the gate: drop the entry; the caller closes what this returns (unleased) outside it.
    private static Entry? Retire(Entry entry)
    {
        Open.Remove(entry.Path);
        Lru.Remove(entry.Node!);
        entry.Retired = true;
        return entry.Leases == 0 ? entry : null;
    }
}
