// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Globalization;
using System.Text;

namespace DbspNet.Core.Configuration;

/// <summary>
/// The process's cgroup v2 memory limit, read from its files (docs/design-memory-limits.md, D2): a
/// startup check that an explicit heap limit leaves the container room, and the free room a native
/// output build may take. Linux only; outside a cgroup with a numeric <c>memory.max</c> every answer is
/// "nothing to say", and the callers behave as before.
/// </summary>
/// <remarks>
/// Only the process's own cgroup is read (the leaf named by <c>/proc/self/cgroup</c>), not its
/// ancestors: a container's limit is on its own cgroup, which a cgroup namespace shows at the mount
/// root. A limit set only on a parent slice is not seen. cgroup v1 is not read.
/// </remarks>
public static class CgroupMemory
{
    /// <summary>The share of <c>memory.max</c> above which an explicit heap limit is warned about (D2).</summary>
    internal const double WarnShare = 0.85;

    private const string MountRoot = "/sys/fs/cgroup";

    // Tests: the cgroup directory to read instead of the process's own (an empty string: no cgroup).
    private static readonly AsyncLocal<string?> DirectoryOverride = new();

    private static readonly Lazy<string?> ProcessDirectory = new(FindProcessDirectory);

    private static readonly Lazy<string?> Warning = new(() => ExplicitLimitWarning(Directory, ExplicitHeapLimitBytes(), PressureLimitBytes()));

    /// <summary>
    /// D2's startup check, computed once per process: a warning when an explicit heap hard limit
    /// (<c>GCHeapHardLimit</c>, <c>GCHeapHardLimitPercent</c>) is above 85% of the cgroup's <c>memory.max</c>,
    /// where a kernel OOM kill can strike before a managed out-of-memory does, and another, worded for what
    /// it is, when the memory-pressure threshold <c>DBSPNET_MEMORY_LIMIT_MIB</c> is (it caps nothing: spilling
    /// and the pressure monitor act only above it); null otherwise (no cgroup, an unlimited one, or neither set). <c>DbspNet.Server</c> logs
    /// it at startup and reports it in <c>/stats</c>.
    /// </summary>
    public static string? StartupWarning => Warning.Value;

    /// <summary>The cgroup directory whose <c>memory.*</c> files are read, or null outside one.</summary>
    internal static string? Directory => DirectoryOverride.Value is { } dir ? (dir.Length == 0 ? null : dir) : ProcessDirectory.Value;

    /// <summary>Read <paramref name="directory"/> as the process's cgroup in the current async context
    /// until disposed (tests); an empty string means no cgroup.</summary>
    internal static IDisposable UseDirectory(string directory)
    {
        var previous = DirectoryOverride.Value;
        DirectoryOverride.Value = directory;
        return new Restore(() => DirectoryOverride.Value = previous);
    }

    private sealed class Restore(Action undo) : IDisposable
    {
        public void Dispose() => undo();
    }

    /// <summary>
    /// The warning for an explicit heap hard limit of <paramref name="heapLimitBytes"/> and a memory-pressure
    /// threshold of <paramref name="pressureLimitBytes"/> in the cgroup at <paramref name="directory"/>, or null:
    /// one file read (<c>memory.max</c>).
    /// </summary>
    internal static string? ExplicitLimitWarning(string? directory, long? heapLimitBytes, long? pressureLimitBytes = null)
    {
        if (directory is null || (heapLimitBytes is null && pressureLimitBytes is null) || ReadMax(directory) is not { } max)
        {
            return null;
        }

        var heap = heapLimitBytes is { } limit && limit > max * WarnShare ? HeapWarning(limit, max, directory) : null;
        var pressure = pressureLimitBytes is { } threshold && threshold > max * WarnShare ? PressureWarning(threshold, max, directory) : null;
        return heap is null ? pressure : pressure is null ? heap : heap + " " + pressure;
    }

    private static string PressureWarning(long threshold, long max, string directory) =>
        string.Format(
            CultureInfo.InvariantCulture,
            "warning: the memory-pressure threshold ({0} MiB, from DBSPNET_MEMORY_LIMIT_MIB) is above {1}% of the container's "
            + "memory limit ({2} MiB, memory.max of {3}). It caps nothing: spilling and the pressure monitor act only once the heap "
            + "passes it, so the process can reach the container's limit, where the kernel kills it with no message, before they "
            + "do. Set it lower (docs/design-memory-limits.md, D2).",
            Mib(threshold),
            (int)Math.Round(WarnShare * 100),
            Mib(max),
            directory);

    private static string HeapWarning(long limit, long max, string directory)
    {
        return string.Format(
            CultureInfo.InvariantCulture,
            "warning: the explicit heap limit ({0} MiB, from GCHeapHardLimit or GCHeapHardLimitPercent) "
            + "is above {1}% of the container's memory limit ({2} MiB, memory.max of {3}). Memory outside "
            + "the heap (native output buffers, thread stacks, page cache) then reaches the container's limit first, and the kernel "
            + "kills the process with no message instead of a managed out-of-memory naming operators. Leave the heap limit to .NET's "
            + "default in a container (75% of its limit), or set it lower (docs/design-memory-limits.md, D2).",
            Mib(limit),
            (int)Math.Round(WarnShare * 100),
            Mib(max),
            directory);
    }

    /// <summary>
    /// The room left in the cgroup at <paramref name="directory"/>: <c>memory.max</c> less the working set
    /// (<c>memory.current</c> less <c>inactive_file</c> from <c>memory.stat</c>, the page cache the kernel
    /// reclaims first). Null when there is no limit, or a file cannot be read. May be negative.
    /// </summary>
    internal static long? FreeRoom(string? directory)
    {
        if (directory is null || ReadMax(directory) is not { } max || ReadLong(Path.Combine(directory, "memory.current")) is not { } current)
        {
            return null;
        }

        var inactive = ReadStat(directory, "inactive_file") ?? 0;
        return max - Math.Max(0, current - inactive);
    }

    /// <summary>
    /// Whether a native output of an estimated <paramref name="estimateBytes"/> fits the cgroup at
    /// <paramref name="directory"/> with D2's margin: estimate × <paramref name="factor"/> +
    /// <paramref name="headroomBytes"/> must be at most the free room. Null outside a limited cgroup
    /// (nothing to decide).
    /// </summary>
    internal static bool? NativeFits(string? directory, long estimateBytes, double factor, long headroomBytes)
    {
        if (FreeRoom(directory) is not { } room)
        {
            return null;
        }

        var need = (estimateBytes * factor) + headroomBytes;
        return need <= room;
    }

    /// <summary>The cgroup's <c>memory.max</c> in bytes; null for <c>max</c> (no limit), a missing file or an
    /// unreadable value.</summary>
    internal static long? ReadMax(string directory)
    {
        var path = Path.Combine(directory, "memory.max");
        try
        {
            if (!File.Exists(path))
            {
                return null;
            }

            var text = File.ReadAllText(path).Trim();
            return text == "max" ? null : ParseLong(text);
        }
        catch (Exception e) when (e is IOException or UnauthorizedAccessException)
        {
            return null;
        }
    }

    private static long? ReadLong(string path)
    {
        try
        {
            return File.Exists(path) ? ParseLong(File.ReadAllText(path).Trim()) : null;
        }
        catch (Exception e) when (e is IOException or UnauthorizedAccessException)
        {
            return null;
        }
    }

    private static long? ReadStat(string directory, string key)
    {
        var path = Path.Combine(directory, "memory.stat");
        try
        {
            if (!File.Exists(path))
            {
                return null;
            }

            foreach (var line in File.ReadLines(path))
            {
                var space = line.IndexOf(' ', StringComparison.Ordinal);
                if (space > 0 && line.AsSpan(0, space).SequenceEqual(key))
                {
                    return ParseLong(line[(space + 1)..].Trim());
                }
            }
        }
        catch (Exception e) when (e is IOException or UnauthorizedAccessException)
        {
        }

        return null;
    }

    // A mountinfo field with its octal escapes (\040 space, \011 tab, \012 newline, \134 backslash) decoded.
    internal static string Unescape(string field)
    {
        if (!field.Contains('\\', StringComparison.Ordinal))
        {
            return field;
        }

        var text = new StringBuilder(field.Length);
        for (var i = 0; i < field.Length; i++)
        {
            if (field[i] == '\\' && i + 3 < field.Length && IsOctal(field[i + 1]) && IsOctal(field[i + 2]) && IsOctal(field[i + 3]))
            {
                text.Append((char)(((field[i + 1] - '0') << 6) | ((field[i + 2] - '0') << 3) | (field[i + 3] - '0')));
                i += 3;
            }
            else
            {
                text.Append(field[i]);
            }
        }

        return text.ToString();

        static bool IsOctal(char c) => c is >= '0' and <= '7';
    }

    private static long? ParseLong(string text) =>
        long.TryParse(text, NumberStyles.None, CultureInfo.InvariantCulture, out var n) ? n : null;

    // The process's cgroup v2 directory: "0::<path>" in /proc/self/cgroup, resolved against the cgroup2 mount
    // in /proc/self/mountinfo.
    private static string? FindProcessDirectory()
    {
        if (!OperatingSystem.IsLinux())
        {
            return null;
        }

        try
        {
            return ResolveDirectory(File.ReadLines("/proc/self/cgroup"), File.ReadLines("/proc/self/mountinfo"));
        }
        catch (Exception e) when (e is IOException or UnauthorizedAccessException)
        {
        }

        return null;
    }

    /// <summary>
    /// The cgroup v2 directory of a process whose <c>/proc/self/cgroup</c> is <paramref name="cgroup"/> and whose
    /// <c>/proc/self/mountinfo</c> is <paramref name="mountinfo"/>. The path in <c>0::&lt;path&gt;</c> is relative to
    /// the hierarchy's root; a cgroup2 mount shows a subtree of it (its root, field 4) at a mount point (field 5).
    /// A container that shares the host's cgroup namespace but mounts only its own subtree sees its full path
    /// there with that subtree mounted at <c>/sys/fs/cgroup</c>: the mount's root is stripped from the path. Null
    /// when the path is not under any cgroup2 mount. With no cgroup2 mount listed, the usual mount point.
    /// </summary>
    internal static string? ResolveDirectory(IEnumerable<string> cgroup, IEnumerable<string> mountinfo)
    {
        string? path = null;
        foreach (var line in cgroup)
        {
            if (line.StartsWith("0::", StringComparison.Ordinal))
            {
                path = line[3..].Trim();
                break;
            }
        }

        if (path is null)
        {
            return null;
        }

        var mounts = new List<(string Root, string Point)>();
        foreach (var line in mountinfo)
        {
            var dash = line.IndexOf(" - ", StringComparison.Ordinal);
            if (dash < 0 || !line.AsSpan(dash + 3).StartsWith("cgroup2 ", StringComparison.Ordinal))
            {
                continue;
            }

            var fields = line[..dash].Split(' ');
            if (fields.Length >= 5)
            {
                mounts.Add((Unescape(fields[3]), Unescape(fields[4])));
            }
        }

        if (mounts.Count == 0)
        {
            mounts.Add(("/", MountRoot));
        }

        // The deepest mount root the path lies under.
        (string Root, string Point)? best = null;
        foreach (var mount in mounts)
        {
            var root = mount.Root.TrimEnd('/');
            if ((path == root || path.StartsWith(root + "/", StringComparison.Ordinal) || root.Length == 0)
                && (best is null || root.Length > best.Value.Root.TrimEnd('/').Length))
            {
                best = mount;
            }
        }

        if (best is not { } chosen)
        {
            return null;
        }

        // A Linux path whatever OS runs this (its tests run on every OS): joined with '/', which Path.Combine is not on Windows.
        var relative = path[chosen.Root.TrimEnd('/').Length..].TrimStart('/');
        return relative.Length == 0 ? chosen.Point : chosen.Point.TrimEnd('/') + "/" + relative;
    }

    /// <summary>
    /// Whether a GC heap hard limit is set explicitly, as the runtime takes one: <c>DOTNET_</c> or
    /// <c>COMPlus_</c> variables, or runtimeconfig settings. (In a container with none, .NET sets its own,
    /// 75% of the container's limit, which is not explicit.)
    /// </summary>
    internal static bool HeapHardLimitSet()
    {
        foreach (var name in (string[])["GCHeapHardLimit", "GCHeapHardLimitPercent"])
        {
            if (Environment.GetEnvironmentVariable("DOTNET_" + name) is { Length: > 0 } || Environment.GetEnvironmentVariable("COMPlus_" + name) is { Length: > 0 })
            {
                return true;
            }
        }

        return AppContext.GetData("GCHeapHardLimit") is not null || AppContext.GetData("System.GC.HeapHardLimit") is not null
            || AppContext.GetData("GCHeapHardLimitPercent") is not null || AppContext.GetData("System.GC.HeapHardLimitPercent") is not null;
    }

    // An explicit GC heap hard limit (its available memory is the hard limit when one is set); null when none.
    private static long? ExplicitHeapLimitBytes() =>
        HeapHardLimitSet() && GC.GetGCMemoryInfo().TotalAvailableMemoryBytes is > 0 and var available ? available : null;

    // DBSPNET_MEMORY_LIMIT_MIB, the memory-pressure threshold; null when unset.
    private static long? PressureLimitBytes() =>
        DbspNetSettings.Current.MemoryLimitMib > 0 ? DbspNetSettings.Current.MemoryLimitMib << 20 : null;

    private static long Mib(long bytes) => bytes >> 20;
}
