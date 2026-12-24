// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Persistence;
using DbspNet.Persistence.IO.Local;

namespace DbspNet.Tests.Persistence;

public sealed class TestDirectoryTests
{
    /// <summary>A cleanup that still has a snapshot's file open when the test is over, as in #151.</summary>
    [Theory]
    [InlineData("")]
    [InlineData("snap")]
    [InlineData("a/b")]
    public async Task Delete_WaitsForACleanupThatReads(string store)
    {
        var root = Path.Combine(Path.GetTempPath(), "dbspnet-testdir-" + Guid.NewGuid().ToString("N"));
        var dir = Path.Combine(root, store);
        Directory.CreateDirectory(dir);
        var file = Path.Combine(dir, "runs.txt");
        await File.WriteAllTextAsync(file, "run");

        var isOpen = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var isRead = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var isClosed = false;
        await CheckpointCleanup.RunAsync(
            new LocalTableFileSystem(dir),
            async _ =>
            {
                await using (new FileStream(file, FileMode.Open, FileAccess.Read, FileShare.Read))
                {
                    isOpen.SetResult();
                    await isRead.Task;
                }

                Volatile.Write(ref isClosed, true);
            },
            CancellationToken.None);
        await isOpen.Task;
        if (OperatingSystem.IsWindows())
        {
            Assert.ThrowsAny<IOException>(() => Directory.Delete(root, recursive: true));
        }

        var delete = Task.Run(() => TestDirectory.Delete(root));
        Assert.NotSame(delete, await Task.WhenAny(delete, Task.Delay(50)));
        isRead.SetResult();
        await delete;
        Assert.True(Volatile.Read(ref isClosed));
        Assert.False(Directory.Exists(root));
    }
}
