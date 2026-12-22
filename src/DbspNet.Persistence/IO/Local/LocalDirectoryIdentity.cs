// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Buffers.Binary;
using System.Globalization;
using System.Runtime.InteropServices;
using System.Text;
using Microsoft.Win32.SafeHandles;

namespace DbspNet.Persistence.IO.Local;

/// <summary>
/// Whether one directory is inside another, asked of the file system rather than of their names: links, case,
/// Unicode forms, bind mounts and short names all give a directory more than one. .NET has no API for a
/// directory's identity, so this goes to the platform.
/// </summary>
internal static class LocalDirectoryIdentity
{
    /// <summary>Whether <paramref name="dir"/> is <paramref name="top"/> or somewhere inside it. Both must exist.
    /// Needs no right to list any directory above them.</summary>
    /// <exception cref="IOException">It cannot be told.</exception>
    public static bool IsWithin(string dir, string top)
    {
        var above = SelfAndParents(dir);
        if (above.Contains(Identity(top)))
        {
            return true;
        }

        // A directory inside may have other parents too: a link in it leads elsewhere, or it is mounted elsewhere as
        // well. So the other way about: whether anything inside is a parent of dir.
        var seen = new HashSet<string>(StringComparer.Ordinal);
        var left = new Stack<string>([top]);
        while (left.TryPop(out var next))
        {
            try
            {
                var here = Identity(next);
                if (above.Contains(here))
                {
                    return true;
                }

                if (seen.Add(here))
                {
                    foreach (var child in Directory.EnumerateDirectories(next))
                    {
                        left.Push(child);
                    }
                }
            }
            catch (Exception e) when (e is IOException or UnauthorizedAccessException)
            {
                // Deleted since, or not readable. Not a refusal: a snapshot nobody can read is no reason to keep the
                // others from being migrated, and only a link or a mount somebody made inside it could lead to dir.
            }
        }

        return false;
    }

    private static HashSet<string> SelfAndParents(string dir)
    {
        var all = new HashSet<string>(StringComparer.Ordinal);
        if (OperatingSystem.IsWindows())
        {
            for (var path = FinalPath(dir); path is not null; path = Path.GetDirectoryName(path))
            {
                all.Add(Key(path));
            }

            return all;
        }

        // Up through "..", which the kernel resolves: so a link's target's parents, not the link's. The root is its own.
        while (all.Add(Identity(dir)))
        {
            dir += "/..";
        }

        return all;
    }

    // On Windows the handle's own path: links and substituted drives followed, long names, one namespace. Without
    // regard to case, as nearly every directory there is; where one is not, a name that differs only in case is taken
    // for the same, which refuses too much and never too little.
    private static string Identity(string path)
    {
        if (OperatingSystem.IsWindows())
        {
            return Key(FinalPath(path));
        }

        var (device, inode) = DeviceAndInode(path);
        return string.Create(CultureInfo.InvariantCulture, $"{device}:{inode}");
    }

    private static string Key(string finalPath) => finalPath.TrimEnd('\\').ToUpperInvariant();

    // Device and inode, links followed.
    internal static (ulong Device, ulong Inode) DeviceAndInode(string path)
    {
        var name = new byte[Encoding.UTF8.GetByteCount(path) + 1];
        Encoding.UTF8.GetBytes(path, name);
        var buffer = new byte[512]; // both structures fit
        if (OperatingSystem.IsMacOS())
        {
            // struct stat with 64-bit inodes: st_dev at 0 (4 bytes), st_ino at 8.
            var rc = RuntimeInformation.ProcessArchitecture == Architecture.X64 ? Native.Stat64(name, buffer) : Native.Stat(name, buffer);
            return rc == 0
                ? (BinaryPrimitives.ReadUInt32LittleEndian(buffer), BinaryPrimitives.ReadUInt64LittleEndian(buffer.AsSpan(8)))
                : throw Failed("stat", path);
        }

        if (OperatingSystem.IsLinux())
        {
            // struct statx (linux/stat.h), the same on every architecture: stx_ino at 0x20, stx_dev_major at 0x88 and
            // stx_dev_minor at 0x8c, which are filled in whatever the mask asks for.
            return Native.Statx(Native.AtFdCwd, name, 0, Native.StatxIno, buffer) == 0
                ? (MemoryMarshal.Read<ulong>(buffer.AsSpan(136)), MemoryMarshal.Read<ulong>(buffer.AsSpan(32)))
                : throw Failed("statx", path);
        }

        throw new IOException($"cannot identify '{path}' on this platform");
    }

    private static string FinalPath(string path)
    {
        using var handle = Native.CreateFile(
            path, 0, FileShare.ReadWrite | FileShare.Delete, 0, FileMode.Open, Native.FileFlagBackupSemantics, 0);
        if (handle.IsInvalid)
        {
            throw Failed("CreateFile", path);
        }

        var buffer = new char[short.MaxValue + 1];
        var length = Native.GetFinalPathNameByHandle(handle, buffer, buffer.Length, 0);
        return length > 0 && length < buffer.Length ? new string(buffer, 0, length) : throw Failed("GetFinalPathNameByHandle", path);
    }

    private static IOException Failed(string call, string path) => new($"{call}('{path}') failed: error {Marshal.GetLastPInvokeError()}");

    private static class Native
    {
        public const int AtFdCwd = -100;
        public const uint StatxIno = 0x100;
        public const uint FileFlagBackupSemantics = 0x02000000; // a directory can be opened only with this

        [DllImport("libc", EntryPoint = "stat", SetLastError = true)]
        public static extern int Stat(byte[] path, byte[] buffer);

        // On x64 macOS plain `stat` is the old structure with 32-bit inodes.
        [DllImport("libc", EntryPoint = "stat$INODE64", SetLastError = true)]
        public static extern int Stat64(byte[] path, byte[] buffer);

        [DllImport("libc", EntryPoint = "statx", SetLastError = true)]
        public static extern int Statx(int dirfd, byte[] path, int flags, uint mask, byte[] buffer);

        [DllImport("kernel32", EntryPoint = "CreateFileW", CharSet = CharSet.Unicode, SetLastError = true, ExactSpelling = true)]
        public static extern SafeFileHandle CreateFile(
            string name, uint access, FileShare share, nint security, FileMode mode, uint flags, nint template);

        [DllImport("kernel32", EntryPoint = "GetFinalPathNameByHandleW", CharSet = CharSet.Unicode, SetLastError = true, ExactSpelling = true)]
        public static extern int GetFinalPathNameByHandle(SafeFileHandle file, [Out] char[] path, int length, uint flags);
    }
}
