// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Globalization;

namespace DbspNet.Core.Operators.Stateful.Blocks;

/// <summary>Memory pressure, as Feldera's levels (docs/design-bounded-memory.md §5.28).</summary>
internal enum PressureLevel
{
    /// <summary>Below the Moderate threshold: the fixed spill thresholds.</summary>
    Low = 0,

    /// <summary>Every run is written to a file.</summary>
    Moderate = 1,

    /// <summary>Every insert freezes, every managed level is pushed once per epoch, window caches drop.</summary>
    High = 2,

    /// <summary>In-step delta chunks freeze at a floor too.</summary>
    Critical = 3,
}

/// <summary>
/// S3 (docs/design-bounded-memory.md §5.28): a memory-pressure level that the spill thresholds follow.
/// The measure is the GC heap still in use after the most recent collection
/// (<c>HeapSizeBytes - FragmentedBytes</c>), against <c>DBSPNET_MEMORY_LIMIT_MIB</c> or the GC's
/// <c>TotalAvailableMemoryBytes</c>. It is recomputed once per collection by a sentinel finalizer, so a
/// reader pays one static load. Levels (85%, 90% and 95%, as Feldera's constants) and
/// hysteresis are Feldera's: High holds until the raw level is Low, Critical until it is Moderate or below.
/// Each entry into High or Critical from below bumps <see cref="Epoch"/>. <c>DBSPNET_PRESSURE</c>:
/// <c>on</c> (default), <c>off</c> (always Low), or a level name to pin it (forced suite runs).
/// </summary>
internal static class MemoryPressure
{
    private static readonly Configuration.PressureSetting Setting = Configuration.DbspNetSettings.Current.Pressure;

    /// <summary>Whether the monitor runs (<c>DBSPNET_PRESSURE</c> not <c>off</c> and not a pinned level).</summary>
    public static bool Monitoring { get; } = Setting == Configuration.PressureSetting.On;

    private static readonly PressureLevel? Pinned = Setting switch
    {
        Configuration.PressureSetting.Low => PressureLevel.Low,
        Configuration.PressureSetting.Moderate => PressureLevel.Moderate,
        Configuration.PressureSetting.High => PressureLevel.High,
        Configuration.PressureSetting.Critical => PressureLevel.Critical,
        _ => null,
    };

    /// <summary>Moderate, High and Critical thresholds, as fractions of the limit (Feldera's).</summary>
    public static (double Moderate, double High, double Critical) Levels { get; } = (0.85, 0.90, 0.95);

    /// <summary>Managed entries a trace keeps at High or above: 0, every insert freezes (as Feldera).</summary>
    public const int HighFreezeEntries = 0;

    /// <summary>The in-step delta chunk at Critical.</summary>
    public const int CriticalStepRows = 1 << 16;

    private static readonly long LimitSetting = Configuration.DbspNetSettings.Current.MemoryLimitMib << 20;

    private static volatile int _level = (int)(Pinned ?? PressureLevel.Low);
    private static int _epoch = Pinned >= PressureLevel.High ? 1 : 0;

    // Tests pin a level in their async context (worker threads inherit it); until one does, a static read.
    private static readonly AsyncLocal<PressureLevel?> Override = new();
    private static volatile bool _overridden;

    /// <summary>Level changes since start, and the most used bytes seen (diagnostics).</summary>
    internal static long Changes, PeakUsedBytes, LastUsedBytes;

    /// <summary>Called on each level change (host logging); runs on the finalizer thread.</summary>
    internal static Action<PressureLevel, PressureLevel, long, long>? Changed { get; set; }

    /// <summary>Measurements the sentinel has taken (diagnostics, tests).</summary>
    internal static long Samples;

    /// <summary>Makes the next sentinel. Created here, by the explicit static constructor's initializers and
    /// so before the first sentinel exists: a field on <c>Sentinel</c> itself would be <c>beforefieldinit</c>,
    /// first created by the finalizer's read, outside <see cref="Rearm"/>'s catches. A test may swap it to
    /// inject an allocation failure into the real finalizer (<c>sentinel-oom-child</c>).</summary>
    internal static Func<object> SentinelFactory = static () => new Sentinel();

    static MemoryPressure()
    {
        if (Monitoring)
        {
            _ = new Sentinel();
        }
    }

    /// <summary>The current level: one volatile load.</summary>
    public static PressureLevel Current =>
        _overridden && Override.Value is { } o ? o : (PressureLevel)_level;

    /// <summary>Bumped on each entry into High or Critical from below: a circuit that last pushed in an older
    /// epoch pushes its managed levels at its next operator boundary.</summary>
    public static int Epoch => Volatile.Read(ref _epoch);

    // The GC's available bytes at the last collection (the monitor's read), for a reader that must not allocate.
    private static long _lastAvailable;

    /// <summary>The limit as of the last collection, without reading the GC's memory info (which
    /// allocates): <c>DBSPNET_MEMORY_LIMIT_MIB</c>, or the available bytes the monitor last read (0 before
    /// its first read, or with it off). For a memory-budget report (docs/design-memory-limits.md, D4).</summary>
    internal static long LimitBytesNoAlloc => LimitSetting > 0 ? LimitSetting : Interlocked.Read(ref _lastAvailable);

    /// <summary>The limit pressure is measured against, in bytes.</summary>
    public static long LimitBytes => LimitSetting > 0 ? LimitSetting : GC.GetGCMemoryInfo().TotalAvailableMemoryBytes;

    /// <summary>One line for a host's start-up log.</summary>
    public static string Describe() => string.Create(
        CultureInfo.InvariantCulture,
        $"pressure={(Pinned is { } p ? "pinned " + p : Monitoring ? "on" : "off")} limit_mib={LimitBytes >> 20} levels={Levels.Moderate:P0}/{Levels.High:P0}/{Levels.Critical:P0} high_freeze={HighFreezeEntries} critical_step_rows={CriticalStepRows}");

    /// <summary>Pin the level in the current async context until disposed (tests), bumping the epoch as a
    /// real entry into High would.</summary>
    public static IDisposable Use(PressureLevel level)
    {
        var previous = Override.Value;
        _overridden = true;
        Override.Value = level;
        if (level >= PressureLevel.High && (previous ?? (PressureLevel)_level) < PressureLevel.High)
        {
            Interlocked.Increment(ref _epoch);
        }

        return new Restore(() => Override.Value = previous);
    }

    /// <summary>The raw level of <paramref name="used"/> bytes against <paramref name="limit"/>.</summary>
    internal static PressureLevel Raw(long used, long limit, (double Moderate, double High, double Critical) levels)
    {
        if (limit <= 0)
        {
            return PressureLevel.Low;
        }

        var f = (double)used / limit;
        return f >= levels.Critical ? PressureLevel.Critical
            : f >= levels.High ? PressureLevel.High
            : f >= levels.Moderate ? PressureLevel.Moderate
            : PressureLevel.Low;
    }

    /// <summary>Feldera's hysteresis: Low and Moderate follow the raw level; High holds until it is Low;
    /// Critical holds while it is High.</summary>
    internal static PressureLevel Next(PressureLevel previous, PressureLevel raw) => previous switch
    {
        PressureLevel.High => raw switch
        {
            PressureLevel.Critical => PressureLevel.Critical,
            PressureLevel.Low => PressureLevel.Low,
            _ => PressureLevel.High,
        },
        PressureLevel.Critical => raw >= PressureLevel.High ? PressureLevel.Critical : raw,
        _ => raw,
    };

    // Once per collection, on the finalizer thread.
    private static void Update()
    {
        var info = GC.GetGCMemoryInfo(GCKind.Any);
        var used = Math.Max(0, info.HeapSizeBytes - info.FragmentedBytes);
        LastUsedBytes = used;
        if (used > PeakUsedBytes)
        {
            PeakUsedBytes = used;
        }

        Interlocked.Exchange(ref _lastAvailable, info.TotalAvailableMemoryBytes);
        var limit = LimitSetting > 0 ? LimitSetting : info.TotalAvailableMemoryBytes;
        var previous = (PressureLevel)_level;
        var next = Next(previous, Raw(used, limit, Levels));
        if (next == previous)
        {
            return;
        }

        if (previous < PressureLevel.High && next >= PressureLevel.High)
        {
            Interlocked.Increment(ref _epoch);
        }

        _level = (int)next;
        Changes++;
        try
        {
            Changed?.Invoke(previous, next, used, limit);
        }
        catch
        {
            // A logging hook must not take the finalizer thread down.
        }
    }

    /// <summary>Arm the next measurement from a finalizer, never throwing: an exception that leaves a
    /// finalizer is a runtime fail-fast (an <see cref="OutOfMemoryException"/> prints "Out of memory." and
    /// aborts, exit 134), and the sentinel runs exactly when the heap is fullest, after a caught step OOM
    /// too (#92). A fresh sentinel (<paramref name="make"/>) is gen0, so every collection measures; if it
    /// cannot be allocated, <paramref name="self"/> is re-registered instead, which allocates nothing on
    /// the managed heap: it is no longer young, so it measures only when its generation is collected, and
    /// then tries a fresh one again. Returns whether a fresh sentinel was made.</summary>
    internal static bool Rearm(object self, Func<object> make)
    {
        try
        {
            _ = make();
            return true;
        }
        catch
        {
            // Out of memory: fall back to the sentinel already in hand.
        }

        try
        {
            GC.ReRegisterForFinalize(self);
        }
        catch
        {
            // The finalization queue could not grow either: the level stays where it is (after an OOM, at
            // or near Critical, the safe side), and the monitor stops rather than the process.
        }

        return false;
    }

    // Dies in the next collection; its finalizer measures and arms the next one.
    private sealed class Sentinel
    {
        ~Sentinel()
        {
            if (Environment.HasShutdownStarted)
            {
                return;
            }

            try
            {
                Samples++;
                Update();
            }
            catch
            {
                // Never let a measurement fault stop the monitor.
            }

            _ = Rearm(this, SentinelFactory);
        }
    }

    private sealed class Restore(Action undo) : IDisposable
    {
        public void Dispose() => undo();
    }
}
