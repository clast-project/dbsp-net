// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System;
using System.IO;
using DbspNet.Core.Configuration;
using DbspNet.Persistence.Blocks;

namespace DbspNet.Tests.Configuration;

/// <summary>
/// docs/design-memory-limits.md, D2, read from a fake cgroup directory (the path is injected; nothing depends
/// on the host): the startup warning when an explicit heap limit is above 85% of <c>memory.max</c>, and the
/// write-time choice between native and managed output buffers at the edge of the margin.
/// </summary>
public sealed class CgroupMemoryTests : IDisposable
{
    private const long Mib = 1L << 20;

    private readonly string _dir = Path.Combine(Path.GetTempPath(), "dbspnet-cgroup-" + Guid.NewGuid().ToString("N"));

    public CgroupMemoryTests() => Directory.CreateDirectory(_dir);

    public void Dispose() => Directory.Delete(_dir, recursive: true);

    private void Files(string max, long? current = null, long? inactiveFile = null)
    {
        File.WriteAllText(Path.Combine(_dir, "memory.max"), max + "\n");
        if (current is { } c)
        {
            File.WriteAllText(Path.Combine(_dir, "memory.current"), c + "\n");
        }

        if (inactiveFile is { } i)
        {
            File.WriteAllText(Path.Combine(_dir, "memory.stat"), $"anon 123\nfile 999\ninactive_file {i}\nactive_file 5\n");
        }
    }

    [Fact]
    public void StartupWarning_AboveEightyFivePercent_Only()
    {
        Files((1000 * Mib).ToString(System.Globalization.CultureInfo.InvariantCulture));

        // 85% of 1000 MiB is 850 MiB: at it, no warning; one byte over, a warning naming both figures.
        Assert.Null(CgroupMemory.ExplicitLimitWarning(_dir, 850 * Mib));
        var warning = CgroupMemory.ExplicitLimitWarning(_dir, (850 * Mib) + 1);
        Assert.NotNull(warning);
        Assert.Contains("850 MiB", warning, StringComparison.Ordinal);
        Assert.Contains("1000 MiB", warning, StringComparison.Ordinal);
        Assert.Contains("above 85% of the container's memory limit", warning, StringComparison.Ordinal);
        Assert.Contains("kills the process", warning, StringComparison.Ordinal);

        Assert.DoesNotContain("DBSPNET_MEMORY_LIMIT_MIB", warning, StringComparison.Ordinal);

        // DBSPNET_MEMORY_LIMIT_MIB is a pressure threshold, not a heap cap: its own warning, worded as such,
        // at the same edge, beside the heap's or alone.
        Assert.Null(CgroupMemory.ExplicitLimitWarning(_dir, null, 850 * Mib));
        var pressure = CgroupMemory.ExplicitLimitWarning(_dir, null, (850 * Mib) + 1);
        Assert.NotNull(pressure);
        Assert.Contains("memory-pressure threshold (850 MiB, from DBSPNET_MEMORY_LIMIT_MIB)", pressure, StringComparison.Ordinal);
        Assert.Contains("caps nothing", pressure, StringComparison.Ordinal);
        Assert.DoesNotContain("heap limit", pressure, StringComparison.Ordinal);
        var both = CgroupMemory.ExplicitLimitWarning(_dir, (900 * Mib), (950 * Mib));
        Assert.Contains("explicit heap limit (900 MiB", both, StringComparison.Ordinal);
        Assert.Contains("memory-pressure threshold (950 MiB", both, StringComparison.Ordinal);
        Assert.Equal(warning, CgroupMemory.ExplicitLimitWarning(_dir, (850 * Mib) + 1, 100 * Mib));

        // No explicit limit, no warning.
        Assert.Null(CgroupMemory.ExplicitLimitWarning(_dir, null));
    }

    [Fact]
    public void StartupWarning_NothingWithoutALimitedCgroup()
    {
        // memory.max = max: no limit.
        Files("max");
        Assert.Null(CgroupMemory.ExplicitLimitWarning(_dir, 64L << 30));

        // No cgroup at all, or a directory without memory.max.
        Assert.Null(CgroupMemory.ExplicitLimitWarning(null, 64L << 30));
        Assert.Null(CgroupMemory.ExplicitLimitWarning(Path.Combine(_dir, "missing"), 64L << 30));
    }

    [Fact]
    public void FreeRoom_IsMaxLessTheWorkingSet()
    {
        // 4000 MiB limit, 3000 MiB charged, of which 500 MiB inactive page cache: 1500 MiB free.
        Files((4000 * Mib).ToString(System.Globalization.CultureInfo.InvariantCulture), 3000 * Mib, 500 * Mib);
        Assert.Equal(1500 * Mib, CgroupMemory.FreeRoom(_dir));

        // No memory.stat: the whole charge counts.
        File.Delete(Path.Combine(_dir, "memory.stat"));
        Assert.Equal(1000 * Mib, CgroupMemory.FreeRoom(_dir));

        Files("max", 3000 * Mib, 0);
        Assert.Null(CgroupMemory.FreeRoom(_dir));
    }

    /// <summary>
    /// The margin's edge: estimate × factor + headroom against the free room. Exactly fitting is native; a
    /// byte more is managed. Outside a cgroup, and without a heap hard limit, the choice is as before; an
    /// explicit on or off is not second-guessed.
    /// </summary>
    [Fact]
    public void NativeOrManaged_AtTheMarginsEdge()
    {
        // 1256 MiB free (4000 max, 3000 charged, 256 reclaimable).
        Files((4000 * Mib).ToString(System.Globalization.CultureInfo.InvariantCulture), 3000 * Mib, 256 * Mib);
        const double factor = 1.25;
        var headroom = 256 * Mib;

        // 800 MiB × 1.25 + 256 MiB = 1256 MiB: exactly the free room, so native; a byte more is managed.
        var fits = 800 * Mib;
        Assert.True(ViewArrow.NativeFor(fits, forced: null, heapLimit: true, _dir, factor, headroom));
        Assert.False(ViewArrow.NativeFor(fits + 1, forced: null, heapLimit: true, _dir, factor, headroom));

        // The working set grows (less reclaimable cache): the same view no longer fits.
        Files((4000 * Mib).ToString(System.Globalization.CultureInfo.InvariantCulture), 3000 * Mib, 255 * Mib);
        Assert.False(ViewArrow.NativeFor(fits, forced: null, heapLimit: true, _dir, factor, headroom));

        // No limited cgroup: native under a heap hard limit, as before; managed without one.
        Assert.True(ViewArrow.NativeFor(long.MaxValue / 4, forced: null, heapLimit: true, cgroup: null, factor, headroom));
        Files("max", 3000 * Mib, 0);
        Assert.True(ViewArrow.NativeFor(long.MaxValue / 4, forced: null, heapLimit: true, _dir, factor, headroom));
        Assert.False(ViewArrow.NativeFor(0, forced: null, heapLimit: false, _dir, factor, headroom));

        // DBSPNET_OUTPUT_NATIVE=on|off wins.
        Files((4000 * Mib).ToString(System.Globalization.CultureInfo.InvariantCulture), 4000 * Mib, 0);
        Assert.True(ViewArrow.NativeFor(fits, forced: true, heapLimit: true, _dir, factor, headroom));
        Assert.False(ViewArrow.NativeFor(0, forced: false, heapLimit: true, cgroup: null, factor, headroom));
    }

    /// <summary>
    /// The process's directory is its <c>0::</c> path resolved against the cgroup2 mount in mountinfo: under a
    /// private namespace the path is "/" at the mount; a container that shares the host's namespace but mounts
    /// only its own subtree sees its full path, whose mount root is stripped; a mount of the whole hierarchy
    /// takes the full path; a path under no cgroup2 mount is unknown; with no cgroup2 mount listed, the usual
    /// mount point. Cgroup v1 lines are ignored.
    /// </summary>
    [Fact]
    public void ResolveDirectory_IsThePathUnderTheCgroup2MountsRoot()
    {
        const string v1 = "35 25 0:30 / /sys/fs/cgroup/memory rw,nosuid - cgroup cgroup rw,memory";
        static string Mount(string root, string point) => $"36 25 0:31 {root} {point} rw,nosuid,nodev,noexec,relatime - cgroup2 cgroup2 rw";

        Assert.Equal("/sys/fs/cgroup", CgroupMemory.ResolveDirectory(["0::/"], [v1, Mount("/", "/sys/fs/cgroup")]));
        Assert.Equal("/sys/fs/cgroup",
            CgroupMemory.ResolveDirectory(["0::/system.slice/docker-ab.scope"], [Mount("/system.slice/docker-ab.scope", "/sys/fs/cgroup")]));
        Assert.Equal("/sys/fs/cgroup/inner",
            CgroupMemory.ResolveDirectory(["0::/system.slice/docker-ab.scope/inner"], [Mount("/system.slice/docker-ab.scope", "/sys/fs/cgroup")]));
        Assert.Equal(Path.Combine("/sys/fs/cgroup", "system.slice/dbspnet.service"),
            CgroupMemory.ResolveDirectory(["1:name=systemd:/x", "0::/system.slice/dbspnet.service"], [Mount("/", "/sys/fs/cgroup")]));
        Assert.Null(CgroupMemory.ResolveDirectory(["0::/other.slice/x"], [Mount("/system.slice/docker-ab.scope", "/sys/fs/cgroup")]));
        Assert.Null(CgroupMemory.ResolveDirectory(["0::/system.slice/docker-abc"], [Mount("/system.slice/docker-ab", "/sys/fs/cgroup")]));
        Assert.Equal(Path.Combine("/sys/fs/cgroup", "a"), CgroupMemory.ResolveDirectory(["0::/a"], [v1]));
        Assert.Null(CgroupMemory.ResolveDirectory(["1:memory:/a"], [Mount("/", "/sys/fs/cgroup")]));

        // mountinfo escapes a space, tab, newline or backslash in its fields as octal.
        Assert.Equal(Path.Combine("/mnt/my cgroup", "x"),
            CgroupMemory.ResolveDirectory(["0::/my slice/x"], [Mount(@"/my\040slice", @"/mnt/my\040cgroup")]));
        Assert.Equal(@"a\b c", CgroupMemory.Unescape(@"a\134b\040c"));
        Assert.Equal(@"\04", CgroupMemory.Unescape(@"\04"));
    }
}
