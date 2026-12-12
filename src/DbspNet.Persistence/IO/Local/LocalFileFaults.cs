// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
namespace DbspNet.Persistence.IO.Local;

/// <summary>A mutation of a local file, as <see cref="LocalFileFaults.Mutating"/> sees it.</summary>
internal enum LocalFileOp
{
    /// <summary>A file created for sequential writing.</summary>
    Create,

    /// <summary>One sequential write (it may stay in the stream's buffer until a flush or close).</summary>
    Write,

    /// <summary>A sequential file's buffer flushed to the OS.</summary>
    Flush,

    /// <summary>A sequential file closed (its buffer flushed to the OS).</summary>
    Close,

    /// <summary>A rename.</summary>
    Rename,

    /// <summary>A delete.</summary>
    Delete,

    /// <summary>A whole small file written (through a temporary and a rename).</summary>
    WriteFile,

    /// <summary>A small file written durably.</summary>
    WriteFileDurable,

    /// <summary>An fsync of files and their directories.</summary>
    Sync,
}

/// <summary>
/// Fault injection for the real-process crash loops (docs/design-robustness.md, Phase 2): every
/// mutation of a local file, in any <see cref="LocalTableFileSystem"/> of the process (checkpoints,
/// journals, WALs, compaction output, spill files), calls <see cref="Mutating"/> first, with the
/// operation and the file's full path. A crash-loop child process sets it to kill itself at a chosen
/// mutation, to fail a write as a full disk would, or to delay a sync as slow storage would.
/// </summary>
/// <remarks>
/// Not a setting: nothing outside a test sets it, and when it is null (always, in production) each
/// file operation pays one static read. The callback runs on the thread doing the I/O (background
/// compaction and parallel workers included), so it must be thread-safe; an exception it throws
/// surfaces as that operation's failure.
/// </remarks>
internal static class LocalFileFaults
{
    /// <summary>Called before each local file mutation; null: nothing.</summary>
    internal static volatile Action<LocalFileOp, string>? Mutating;

    internal static void Before(LocalFileOp op, string fullPath) => Mutating?.Invoke(op, fullPath);
}
