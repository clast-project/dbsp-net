// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Persistence;
using DbspNet.Persistence.IO.Local;

namespace DbspNet.Tests.Persistence;

/// <summary>
/// Deletes a directory that a test wrote checkpoints under. A checkpoint's cleanup goes on in the background after the checkpoint
/// returned and reads the snapshots' files (<see cref="CheckpointCleanup"/>); nothing waits for the last one, and on Windows a file
/// that is open cannot be deleted.
/// </summary>
internal static class TestDirectory
{
    // All below a directory, but nothing through a link, which may lead out of it or back into it.
    private static readonly EnumerationOptions Below = new()
    {
        RecurseSubdirectories = true,
        AttributesToSkip = FileAttributes.ReparsePoint,
        IgnoreInaccessible = false,
    };

    /// <summary>Waits for the cleanups in <paramref name="path"/> and deletes it with all that is in it.</summary>
    public static void Delete(string path)
    {
        // Any directory may be a store, since a test has them where it likes; mostly it is the one itself.
        Wait(path);
        foreach (var store in Directory.GetDirectories(path, "*", Below))
        {
            Wait(store);
        }

        Directory.Delete(path, recursive: true);
    }

    private static void Wait(string store) =>
        CheckpointCleanup.WaitAsync(new LocalTableFileSystem(store)).AsTask().GetAwaiter().GetResult();
}
