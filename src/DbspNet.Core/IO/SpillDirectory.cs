// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Globalization;

namespace DbspNet.Core.IO;

/// <summary>
/// This process's scratch directory, for files that are no state: spilled runs, the output index's runs (docs/design-bounded-memory.md
/// §3.9), and what an exchange received (docs/design-distributed.md, D5). It goes with the process, and one that a dead process left is
/// deleted by the next.
/// </summary>
internal static class SpillDirectory
{
    private const string Prefix = "dbspnet-spill-";

    private static readonly string Parent = Configuration.DbspNetSettings.Current.BlockSpillDir ?? Path.GetTempPath();

    private static int _registered;

    /// <summary>Its path. Nothing creates it but the first file.</summary>
    internal static string Root { get; } = Of(Parent, Environment.ProcessId);

    /// <summary>That of another process, whose <c>DBSPNET_BLOCK_SPILL_DIR</c> is <paramref name="parent"/>.</summary>
    internal static string Of(string parent, int pid) => Path.Combine(parent, Prefix + pid.ToString(CultureInfo.InvariantCulture));

    /// <summary>Called with a directory before it is deleted: whoever keeps handles on its files lets go of them.</summary>
    internal static Action<string>? Deleting { get; set; }

    /// <summary>Delete the directory at process exit (once), and now those of processes that
    /// died without deleting theirs (docs/design-bounded-memory.md §5.20).</summary>
    internal static void RegisterCleanup()
    {
        if (Interlocked.Exchange(ref _registered, 1) == 0)
        {
            AppDomain.CurrentDomain.ProcessExit += (_, _) => Delete(Root); // first: the sweep may take long, or never end
            SweepStale(Parent);
        }
    }

    /// <summary>Delete a spill directory and everything under it, if it can.</summary>
    internal static void Delete(string root)
    {
        Deleting?.Invoke(root);
        try
        {
            Directory.Delete(root, recursive: true);
        }
        catch (IOException)
        {
        }
        catch (UnauthorizedAccessException)
        {
        }
    }

    /// <summary>
    /// Delete every <c>dbspnet-spill-&lt;pid&gt;</c> directory under <paramref name="parent"/> whose
    /// process is not running: a process killed (or out of memory) never ran its exit cleanup, and its
    /// spill files are only a cache. A directory whose pid is running is left alone, even if the pid was
    /// reused by an unrelated process. Returns the directories deleted.
    /// </summary>
    internal static int SweepStale(string parent)
    {
        string[] dirs;
        try
        {
            dirs = Directory.GetDirectories(parent, Prefix + "*");
        }
        catch (Exception e) when (e is IOException or UnauthorizedAccessException)
        {
            return 0;
        }

        var deleted = 0;
        foreach (var dir in dirs)
        {
            var name = Path.GetFileName(dir);
            if (!int.TryParse(name.AsSpan(Prefix.Length), NumberStyles.None, CultureInfo.InvariantCulture, out var pid)
                || pid == Environment.ProcessId || Running(pid))
            {
                continue;
            }

            try
            {
                Directory.Delete(dir, recursive: true);
                deleted++;
            }
            catch (Exception e) when (e is IOException or UnauthorizedAccessException)
            {
            }
        }

        return deleted;
    }

    private static bool Running(int pid)
    {
        try
        {
            using var process = System.Diagnostics.Process.GetProcessById(pid);
            return !process.HasExited;
        }
        catch (ArgumentException)
        {
            return false; // no such process
        }
        catch (InvalidOperationException)
        {
            return false;
        }
        catch (System.ComponentModel.Win32Exception)
        {
            return true; // exists, not ours to inspect
        }
    }
}
