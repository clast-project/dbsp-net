// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Core.IO;

namespace DbspNet.Persistence.IO.Local;

/// <summary>
/// <see cref="ISequentialFile"/> implementation for local files using <see cref="FileStream"/>.
/// </summary>
public sealed class LocalSequentialFile : ISequentialFile
{
    private readonly FileStream _stream;
    private readonly string _path;
    private bool _closed;

    /// <summary>
    /// Creates a new file for writing. Overwrites existing files.
    /// </summary>
    public LocalSequentialFile(string path)
    {
        _path = path;
        _stream = new FileStream(path, FileMode.Create, FileAccess.Write,
            FileShare.None, bufferSize: 81920, useAsync: false);
    }

    /// <inheritdoc/>
    public long Position => _stream.Position;

    /// <inheritdoc/>
    public ValueTask WriteAsync(ReadOnlyMemory<byte> data, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        LocalFileFaults.Before(LocalFileOp.Write, _path);
        _stream.Write(data.Span);
        return default;
    }

    /// <inheritdoc/>
    public ValueTask FlushAsync(CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        LocalFileFaults.Before(LocalFileOp.Flush, _path);
        _stream.Flush();
        return default;
    }

    public void Dispose()
    {
        BeforeClose();
        _stream.Dispose();
    }

    public async ValueTask DisposeAsync()
    {
        BeforeClose();
        await _stream.DisposeAsync().ConfigureAwait(false);
    }

    // Once: a second dispose is a no-op, not a mutation. A fault thrown here still closes the stream
    // (the handle must not leak), and the caller sees the close fail.
    private void BeforeClose()
    {
        if (_closed)
        {
            return;
        }

        _closed = true;
        try
        {
            LocalFileFaults.Before(LocalFileOp.Close, _path);
        }
        catch
        {
            _stream.Dispose();
            throw;
        }
    }
}
