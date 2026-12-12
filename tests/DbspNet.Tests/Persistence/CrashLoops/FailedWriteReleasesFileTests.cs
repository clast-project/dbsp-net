// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using Apache.Arrow;
using Apache.Arrow.Types;
using DbspNet.Core.IO;
using DbspNet.Persistence.IO;
using DbspNet.Persistence.Runs;

namespace DbspNet.Tests.Persistence.CrashLoops;

/// <summary>
/// A write that fails must not leave its file open. A local file is created with an exclusive lock
/// (FileShare.None, which .NET enforces on Unix too), so a leaked handle makes a retried checkpoint
/// fail to recreate the same path: the crash loops found this in a parallel checkpoint on a full disk
/// (<see cref="CrashDiskFullTests"/>), where a run's first write, its Arrow stream header, failed
/// inside <see cref="RunStreamWriter.CreateAsync"/> before any caller held the writer.
/// </summary>
[Trait("Category", "CrashLoops")]
public sealed class FailedWriteReleasesFileTests
{
    [Fact]
    public async Task RunWriter_WhoseFirstWriteFails_ClosesItsFile()
    {
        var fs = new FailingWrites(new InMemoryTableFileSystem());
        var schema = new Schema.Builder().Field(f => f.Name("k").DataType(Int32Type.Default)).Build();
        await Assert.ThrowsAsync<IOException>(async () =>
            await RunStreamWriter.CreateAsync(fs, "runs/r.run", schema, RunFile.Kind.ZSet, 0, CancellationToken.None));
        Assert.Equal(1, fs.Created);
        Assert.Equal(fs.Created, fs.Closed);
    }

    /// <summary>A store whose every sequential write fails as a full disk's would; it counts the files
    /// it hands out and the ones closed.</summary>
    private sealed class FailingWrites(ITableFileSystem inner) : ITableFileSystem
    {
        private int _created;
        private int _closed;

        public int Created => _created;

        public int Closed => _closed;

        public async ValueTask<ISequentialFile> CreateAsync(string path, bool overwrite = false, CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref _created);
            return new File(await inner.CreateAsync(path, overwrite, cancellationToken), this);
        }

        public IAsyncEnumerable<TableFileInfo> ListAsync(string prefix, CancellationToken cancellationToken = default) => inner.ListAsync(prefix, cancellationToken);

        public ValueTask<IRandomAccessFile> OpenReadAsync(string path, CancellationToken cancellationToken = default) => inner.OpenReadAsync(path, cancellationToken);

        public ValueTask<bool> RenameAsync(string sourcePath, string targetPath, CancellationToken cancellationToken = default) => inner.RenameAsync(sourcePath, targetPath, cancellationToken);

        public ValueTask DeleteAsync(string path, CancellationToken cancellationToken = default) => inner.DeleteAsync(path, cancellationToken);

        public ValueTask<bool> ExistsAsync(string path, CancellationToken cancellationToken = default) => inner.ExistsAsync(path, cancellationToken);

        public ValueTask<byte[]> ReadAllBytesAsync(string path, CancellationToken cancellationToken = default) => inner.ReadAllBytesAsync(path, cancellationToken);

        public ValueTask WriteAllBytesAsync(string path, ReadOnlyMemory<byte> data, CancellationToken cancellationToken = default) =>
            throw new IOException("No space left on device (injected)", 28);

        private sealed class File(ISequentialFile inner, FailingWrites owner) : ISequentialFile
        {
            private int _disposed;

            public long Position => inner.Position;

            public ValueTask WriteAsync(ReadOnlyMemory<byte> data, CancellationToken cancellationToken = default) =>
                throw new IOException("No space left on device (injected)", 28);

            public ValueTask FlushAsync(CancellationToken cancellationToken = default) => inner.FlushAsync(cancellationToken);

            public void Dispose()
            {
                if (Interlocked.Exchange(ref _disposed, 1) == 0)
                {
                    Interlocked.Increment(ref owner._closed);
                }

                inner.Dispose();
            }

            public ValueTask DisposeAsync()
            {
                Dispose();
                return ValueTask.CompletedTask;
            }
        }
    }
}
