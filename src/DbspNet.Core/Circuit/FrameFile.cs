// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Buffers;
using Microsoft.Win32.SafeHandles;

namespace DbspNet.Core.Circuit;

/// <summary>
/// The frames that a group received and had no room for (docs/design-distributed.md, D5), in a file of their own. It is only appended to, by
/// the receive thread, and gone once the last of them is let go of. So it exists only while a frame is in it, and nothing of it is
/// left when a tick ends.
/// </summary>
/// <remarks>Not a run file, and not the block spiller's: that one keeps the runs of traces, whose readers it cannot count. The directory, its setting and
/// its cleanup after a process that died are the same (<see cref="IO.SpillDirectory"/>).</remarks>
internal sealed class FrameFile : IDisposable
{
    private readonly FileStream _stream; // for its options; nothing goes through it
    private readonly SafeFileHandle _handle;
    private readonly Lock _lock = new(); // the three below; never held for I/O
    private long _length;
    private int _frames;
    private bool _closed;
    private readonly DiskCalls? _calls;

    /// <param name="calls">Told while the disk is asked to delete it.</param>
    public FrameFile(string directory, int group, DiskCalls? calls = null)
    {
        _calls = calls;
        Directory.CreateDirectory(directory);
        Path = System.IO.Path.Combine(directory, $"group-{group}-{Guid.NewGuid():N}.frames");
        var options = new FileStreamOptions
        {
            Mode = FileMode.CreateNew, Access = FileAccess.ReadWrite, Share = FileShare.ReadWrite, Options = FileOptions.DeleteOnClose, BufferSize = 0,
        };
        if (!OperatingSystem.IsWindows())
        {
            options.UnixCreateMode = UnixFileMode.UserRead | UnixFileMode.UserWrite; // it holds rows, and the directory may be /tmp
        }

        _stream = new FileStream(Path, options);
        _handle = _stream.SafeFileHandle;
    }

    public string Path { get; }

    /// <summary>Bytes in the file, those of frames let go of included.</summary>
    public long Length
    {
        get
        {
            lock (_lock)
            {
                return _closed ? 0 : _length;
            }
        }
    }

    /// <summary>Room for a frame at the end, which counts until <see cref="Release"/>; false once the file is gone.</summary>
    public bool TryReserve(int bytes, out long at)
    {
        lock (_lock)
        {
            at = _length;
            if (_closed)
            {
                return false;
            }

            _length += bytes;
            _frames++;
            return true;
        }
    }

    public void Write(long at, ReadOnlySpan<byte> frame) => RandomAccess.Write(_handle, frame, at);

    /// <summary>Fills <paramref name="frame"/>, or throws.</summary>
    public void Read(long at, Span<byte> frame)
    {
        while (frame.Length > 0)
        {
            var read = RandomAccess.Read(_handle, frame, at);
            if (read == 0)
            {
                throw new EndOfStreamException("the file is shorter than what was written to it");
            }

            frame = frame[read..];
            at += read;
        }
    }

    /// <summary>A frame is read, or not wanted. The last one takes the file with it.</summary>
    public void Release()
    {
        lock (_lock)
        {
            if (--_frames > 0 || _closed)
            {
                return;
            }

            _closed = true;
        }

        Close();
    }

    /// <summary>Whatever is in it, it takes no more, and no <see cref="Release"/> closes it: the caller does. False if it was closed.</summary>
    public bool Retire()
    {
        lock (_lock)
        {
            return !_closed && (_closed = true);
        }
    }

    /// <summary>Delete it: a read after this throws. For whoever retired it.</summary>
    public void Close()
    {
        using var call = _calls?.Begin("deleting", Path);
        _stream.Dispose();
    }

    /// <summary>Delete it, whatever is in it.</summary>
    public void Dispose()
    {
        Retire();
        Close();
    }
}

/// <summary>What a group received from another and its workers have yet to decode, in memory or in a <see cref="FrameFile"/>. Its place among the
/// messages of its source is in memory in either case.</summary>
internal sealed class ReceivedFrame
{
    private readonly GroupExchanges _group;
    private readonly ExchangeFrame? _inMemory;
    private readonly FrameFile? _file;
    private readonly long _at;
    private readonly int _length;
    private readonly ulong _checksum;
    private int _readers = 1;

    /// <summary>In memory; owns <paramref name="frame"/>.</summary>
    public ReceivedFrame(GroupExchanges group, ExchangeFrame frame) => (_group, _inMemory, _length) = (group, frame, frame.BufferBytes);

    /// <summary>In <paramref name="file"/>, at <paramref name="at"/>, which was reserved.</summary>
    public ReceivedFrame(GroupExchanges group, FrameFile file, long at, int length, ulong checksum) =>
        (_group, _file, _at, _length, _checksum) = (group, file, at, length, checksum);

    public bool InFile => _file is not null;

    /// <summary>Before it is filed: how many workers read it, each once.</summary>
    public void SetReaders(int readers) => _readers = readers;

    /// <summary>Its bytes, for a worker's thread, until <see cref="Release"/>.</summary>
    public ExchangeFrame Open()
    {
        if (_inMemory is { } frame)
        {
            return frame;
        }

        var buffer = new ExchangeFrame(ArrayPool<byte>.Shared.Rent(_length), _length);
        _group.Hold();
        try
        {
            _group.ReadBack(_file!, _at, buffer, _checksum);
            return buffer;
        }
        catch
        {
            _group.Return(buffer);
            throw;
        }
    }

    /// <summary>One reader is done. The last one lets go of the buffer, or of the room in the file.</summary>
    /// <param name="opened">What <see cref="Open"/> returned; null if it did not, or was not called.</param>
    public void Release(ExchangeFrame? opened = null)
    {
        if (InFile && opened is not null)
        {
            _group.Return(opened); // the reader's own
        }

        if (Interlocked.Decrement(ref _readers) == 0)
        {
            Drop();
        }
    }

    /// <summary>Nobody will read it.</summary>
    public void Drop()
    {
        if (_file is { } file)
        {
            file.Release();
        }
        else
        {
            _group.Return(_inMemory!);
            _group.LeftMemory(_length);
        }
    }
}
