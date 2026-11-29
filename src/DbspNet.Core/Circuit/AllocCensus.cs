// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Diagnostics;
using System.Runtime.InteropServices;

namespace DbspNet.Core.Circuit;

/// <summary>
/// Measurement-only timeline for an allocation census (docs/design-tpcdi-batch1.md §8): with
/// <c>DBSPNET_ALLOC_CENSUS=1</c> (and <c>DBSPNET_PROFILE</c>, so operators step through the profiled
/// loop) it records, per OS thread, the Stopwatch interval of every operator step, and a process-wide
/// timeline of the runner's phases with the exact bytes allocated in each. A harness joins this to
/// sampled <c>GCAllocationTick</c> events (thread id, time, type) to split each operator's exact
/// allocation by type. The join needs the event clock and thread ids to agree with ours, so each
/// thread allocates one <see cref="Marker"/> array on first use: it is large enough to raise an
/// allocation event at once, and its event's time and thread pin the offset. Off and folded away
/// by default.
/// </summary>
internal static class AllocCensus
{
    public static readonly bool Enabled = Environment.GetEnvironmentVariable("DBSPNET_ALLOC_CENSUS") == "1";

    private static readonly object Gate = new();
    private static readonly List<ThreadLog> Logs = new();
    private static readonly List<(ulong Tid, long Before, long After)> MarkerList = new();
    private static readonly List<(long At, string Phase, long Allocated)> PhaseList = new();

    [ThreadStatic]
    private static ThreadLog? _log;

    private static readonly List<long[]> CounterSets = new();

    [ThreadStatic]
    private static long[]? _counters;

    [ThreadStatic]
    private static int _currentOpPlusOne; // 0 (a thread's default) = no operator

    /// <summary>The operator stepping on this thread (registration index), or -1.</summary>
    public static int CurrentOp
    {
        get => _currentOpPlusOne - 1;
        set => _currentOpPlusOne = value + 1;
    }

    /// <summary>Event counts kept per operator, for sizing candidate cuts (§8).</summary>
    public enum Counter
    {
        /// <summary>A join probe visiting a trace entry held in a block.</summary>
        JoinBlockEntries,

        /// <summary>Output rows built from such an entry (each decodes the entry's cells again).</summary>
        JoinBlockDecodes,

        /// <summary>A join probe visiting a managed trace row (no decode).</summary>
        JoinManagedRows,

        /// <summary>Groups in an indexed delta built by <c>IndexedZSetBuilder.Build</c>.</summary>
        IndexedGroups,

        /// <summary>Of those, groups holding exactly one row.</summary>
        IndexedSingletons,

        /// <summary>Rows in those groups.</summary>
        IndexedRows,

        /// <summary><c>StructuralRow.Of</c> calls: a row built by copying its cells into a new array.</summary>
        RowCopies,

        /// <summary>Bytes of the arrays those copies allocate.</summary>
        RowCopyBytes,
    }

    /// <summary>The counter slot for work outside any operator's step (ingest push, output).</summary>
    public const int OutsideOp = 4095;

    private const int Counters = 8;

    /// <summary>Add <paramref name="n"/> to <paramref name="counter"/> for the operator stepping on this thread.</summary>
    public static void Count(Counter counter, long n)
    {
        var op = CurrentOp;
        if (op < 0)
        {
            op = OutsideOp;
        }

        var c = _counters;
        var at = (op * Counters) + (int)counter;
        if (c is null || at >= c.Length)
        {
            c = GrowCounters(at);
        }

        c[at] += n;
    }

    private static long[] GrowCounters(int at)
    {
        var old = _counters;
        var c = new long[Math.Max(at + 1, 1024 * Counters)];
        if (old is not null)
        {
            Array.Copy(old, c, old.Length);
        }

        lock (Gate)
        {
            if (old is not null)
            {
                CounterSets.Remove(old);
            }

            CounterSets.Add(c);
        }

        _counters = c;
        return c;
    }

    /// <summary>The batch the harness is in (prefixes every phase name).</summary>
    public static int Batch { get; set; } = 1;

    /// <summary>The type the marker arrays are made of, so a sampled event can be recognised.</summary>
    public struct Marker
    {
        public long Value;
    }

    /// <summary>One operator step on one thread, in Stopwatch ticks.</summary>
    public readonly record struct Interval(long Start, long End, int Op);

    private sealed class ThreadLog(ulong tid)
    {
        public readonly ulong Tid = tid;
        public readonly List<Interval> Intervals = new(1 << 14);
    }

    /// <summary>Record operator <paramref name="op"/>'s step on this thread.</summary>
    public static void Op(int op, long start, long end)
    {
        var log = _log ??= Register();
        log.Intervals.Add(new Interval(start, end, op));
    }

    /// <summary>Start a runner phase (process-wide; the previous phase ends here).</summary>
    public static void Phase(string name)
    {
        var at = Stopwatch.GetTimestamp();
        var allocated = GC.GetTotalAllocatedBytes(precise: false);
        lock (Gate)
        {
            PhaseList.Add((at, "b" + Batch + ":" + name, allocated));
        }
    }

    /// <summary>Allocate a marker on this thread and remember when and where (the clock join).</summary>
    public static void Mark()
    {
        var tid = CurrentOsThreadId();
        var before = Stopwatch.GetTimestamp();
        var array = new Marker[32_768]; // 256 KiB: one large-object allocation, always sampled
        var after = Stopwatch.GetTimestamp();
        GC.KeepAlive(array);
        lock (Gate)
        {
            MarkerList.Add((tid, before, after));
        }
    }

    /// <summary>Write the timeline to <paramref name="directory"/>: intervals.tsv, phases.tsv, markers.tsv.</summary>
    public static void Dump(string directory)
    {
        Directory.CreateDirectory(directory);
        lock (Gate)
        {
            using (var w = new StreamWriter(Path.Combine(directory, "intervals.tsv")))
            {
                foreach (var log in Logs)
                {
                    foreach (var iv in log.Intervals)
                    {
                        w.Write(log.Tid);
                        w.Write('\t');
                        w.Write(iv.Start);
                        w.Write('\t');
                        w.Write(iv.End);
                        w.Write('\t');
                        w.WriteLine(iv.Op);
                    }
                }
            }

            using (var w = new StreamWriter(Path.Combine(directory, "phases.tsv")))
            {
                foreach (var (at, phase, allocated) in PhaseList)
                {
                    w.WriteLine($"{at}\t{phase}\t{allocated}");
                }
            }

            using (var w = new StreamWriter(Path.Combine(directory, "counters.tsv")))
            {
                var max = CounterSets.Count == 0 ? 0 : CounterSets.Max(c => c.Length);
                for (var at = 0; at + Counters <= max; at += Counters)
                {
                    var sums = new long[Counters];
                    foreach (var c in CounterSets)
                    {
                        for (var k = 0; k < Counters && at + k < c.Length; k++)
                        {
                            sums[k] += c[at + k];
                        }
                    }

                    if (sums.Any(x => x != 0))
                    {
                        w.WriteLine($"{at / Counters}\t{string.Join('\t', sums)}");
                    }
                }
            }

            using (var w = new StreamWriter(Path.Combine(directory, "markers.tsv")))
            {
                w.WriteLine($"# stopwatch_frequency\t{Stopwatch.Frequency}");
                foreach (var (tid, before, after) in MarkerList)
                {
                    w.WriteLine($"{tid}\t{before}\t{after}");
                }
            }
        }
    }

    private static ThreadLog Register()
    {
        var log = new ThreadLog(CurrentOsThreadId());
        lock (Gate)
        {
            Logs.Add(log);
        }

        Mark();
        return log;
    }

    // The id EventPipe stamps on an event: pthread_threadid_np on macOS, gettid on Linux.
    private static ulong CurrentOsThreadId()
    {
        if (OperatingSystem.IsMacOS())
        {
            _ = PthreadThreadIdNp(IntPtr.Zero, out var id);
            return id;
        }

        if (OperatingSystem.IsLinux())
        {
            return (ulong)Syscall(RuntimeInformation.ProcessArchitecture == Architecture.Arm64 ? 178 : 186);
        }

        return (ulong)Environment.CurrentManagedThreadId;
    }

    [DllImport("libc", EntryPoint = "pthread_threadid_np")]
    private static extern int PthreadThreadIdNp(IntPtr thread, out ulong id);

    [DllImport("libc", EntryPoint = "syscall")]
    private static extern long Syscall(long number);
}
