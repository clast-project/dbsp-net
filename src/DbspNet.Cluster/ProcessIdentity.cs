// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Buffers.Binary;
using System.ComponentModel;
using System.Diagnostics;
using System.Globalization;
using System.Runtime.InteropServices;

namespace DbspNet.Cluster;

/// <summary>A process, and not another that got its number later.</summary>
/// <param name="Started">When it started, as the system wrote it down then. Not <see cref="Process.StartTime"/>, but on Windows: elsewhere .NET computes that from the clock of now, so two processes, or one before and after the machine
/// slept, can see two times.</param>
internal sealed record ProcessIdentity(int Pid, string Started)
{
    /// <summary>Who has that number now; null if nobody runs under it. One that has ended and waits to be reaped does not run.</summary>
    internal static ProcessIdentity? Of(int pid)
    {
        var started = OperatingSystem.IsLinux() ? OnLinux(pid) : OperatingSystem.IsMacOS() ? OnMac(pid) : Elsewhere(pid);
        return started is null ? null : new(pid, started);
    }

    internal bool Runs => Of(Pid) == this;

    /// <summary>End it, if it is still the one. Returns whether it was.</summary>
    internal bool Kill()
    {
        try
        {
            using var process = Process.GetProcessById(Pid);
            _ = OperatingSystem.IsWindows() ? process.SafeHandle : null; // as long as this is open, the number is not given to another
            if (!Runs)
            {
                return false;
            }

            process.Kill();
            return true;
        }
        catch (Exception e) when (e is ArgumentException or InvalidOperationException or Win32Exception)
        {
            return false; // it has ended
        }
    }

    // Clock ticks since the machine started.
    private static string? OnLinux(int pid)
    {
        try
        {
            return FromStat(File.ReadAllText(string.Create(CultureInfo.InvariantCulture, $"/proc/{pid}/stat")));
        }
        catch (Exception e) when (e is IOException or UnauthorizedAccessException)
        {
            return null;
        }
    }

    /// <summary>The start time in a line of <c>/proc/pid/stat</c>; null if the process has ended. The program's name, in parentheses, can hold spaces and parentheses itself.</summary>
    internal static string? FromStat(string stat)
    {
        var fields = stat[(stat.LastIndexOf(')') + 1)..].Split(' ', StringSplitOptions.RemoveEmptyEntries); // from the third on
        return fields.Length > 19 && fields[0] is not ("Z" or "X") ? fields[19] : null;
    }

    private static string? OnMac(int pid)
    {
        const int AllInfo = 3; // PROC_PIDTBSDINFO, a struct proc_bsdinfo
        const int Zombie = 5;
        var info = new byte[136];
        if (ProcPidInfo(pid, AllInfo, 0, info, info.Length) != info.Length || BinaryPrimitives.ReadUInt32LittleEndian(info.AsSpan(4)) == Zombie)
        {
            return null;
        }

        return string.Create(
            CultureInfo.InvariantCulture, $"{BinaryPrimitives.ReadUInt64LittleEndian(info.AsSpan(120))}.{BinaryPrimitives.ReadUInt64LittleEndian(info.AsSpan(128)):D6}");
    }

    [DllImport("libproc", EntryPoint = "proc_pidinfo")]
    private static extern int ProcPidInfo(int pid, int flavor, ulong arg, byte[] buffer, int size);

    private static string? Elsewhere(int pid)
    {
        try
        {
            using var process = Process.GetProcessById(pid);
            return process.HasExited ? null : process.StartTime.ToFileTimeUtc().ToString(CultureInfo.InvariantCulture);
        }
        catch (Exception e) when (e is ArgumentException or InvalidOperationException or Win32Exception)
        {
            return null;
        }
    }
}
