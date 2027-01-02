// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
// What a temporal filter costs (#255): the bulk load, the live heap after it, and ticks that change little
// (none or 100 rows arrive), move many rows across a bound, or insert and delete a row once the rest have expired.
//   dotnet run --project src/DbspNet.Benchmarks -c Release -- temporal [rows] [reps]
using System.Diagnostics;
using System.Globalization;
using DbspNet.Persistence;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.TypeSystem;

namespace DbspNet.Benchmarks;

internal static class TemporalFilterBenchmark
{
    private const long Hour = 3_600_000_000;
    private const long Start = 10 * Hour;

    // Ahead: the rows lie in the hour after the clock, not the hour before it, so the clock brings them in.
    private static readonly (string Name, string Where, bool Ahead)[] Filters =
    [
        ("no NOW()", "v >= 0", false),
        ("last hour", "ts > NOW() - INTERVAL '1' HOUR", false),
        ("ts <= NOW()", "ts <= NOW()", false),
        ("ts <= NOW(), ahead", "ts <= NOW()", true),
        ("both bounds, ahead", "ts <= NOW() AND ts > NOW() - INTERVAL '1' HOUR", true),
    ];

    public static int Run(string[] args)
    {
        var rows = args.Length > 1 ? int.Parse(args[1], CultureInfo.InvariantCulture) : 1_000_000;
        var reps = args.Length > 2 ? int.Parse(args[2], CultureInfo.InvariantCulture) : 3;
        foreach (var filter in Filters)
        {
            Measure(20_000, filter, shuffled: false, report: false); // compiles the code
            foreach (var shuffled in new[] { false, true })
            {
                for (var rep = 0; rep < reps; rep++)
                {
                    Measure(rows, filter, shuffled, report: true);
                }
            }
        }

        return 0;
    }

    private static void Measure(int n, (string Name, string Where, bool Ahead) filter, bool shuffled, bool report)
    {
        var p = SqlProgram.Compile(
            [
                "CREATE TABLE t (id BIGINT NOT NULL, ts TIMESTAMP NOT NULL, v BIGINT NOT NULL)",
                "CREATE VIEW w AS SELECT id, ts, v FROM t WHERE " + filter.Where,
                "CREATE VIEW c AS SELECT COUNT(*) AS n FROM w",
            ],
            new HashSet<string>(["c"], StringComparer.Ordinal), ArrowSqlSnapshotCodecs.Instance);

        // n rows spread over an hour. A tick's new rows continue the sequence, and the clock moves by the time they span.
        var gap = Hour / n;
        long next = n;
        var clock = filter.Ahead ? Start : Start + Hour;
        (object?[], long) Row(long id) => ([id, new Timestamp(Start + (id * gap)), 1L], 1L);

        var ids = Enumerable.Range(0, n).Select(i => (long)i).ToArray();
        if (shuffled)
        {
            new Random(1).Shuffle(ids);
        }

        var before = LiveBytes();
        p.Table("t").Push(ids.Select(Row).ToList());
        p.AdvanceClock(clock);
        var t0 = Stopwatch.GetTimestamp();
        p.Step();
        var load = Stopwatch.GetElapsedTime(t0).TotalMilliseconds;

        double Ticks(int arrive, int cross, int count)
        {
            GC.Collect();
            double ms = 0;
            for (var i = 0; i < count; i++)
            {
                if (arrive > 0)
                {
                    p.Table("t").Push(Enumerable.Range(0, arrive).Select(_ => Row(next++)).ToList());
                }

                clock += cross * gap;
                p.AdvanceClock(clock);
                var t = Stopwatch.GetTimestamp();
                p.Step();
                ms += Stopwatch.GetElapsedTime(t).TotalMilliseconds;
            }

            return ms / count;
        }

        Ticks(0, 0, 1); // the load's delta is garbage after it
        var live = LiveBytes() - before;
        var idle = Ticks(0, 0, 15);
        var small = Ticks(100, 100, 30);
        var cross1 = Ticks(0, n / 100, 5);
        var cross50 = Ticks(0, n / 2, 1);
        var steady = Ticks(0, 0, 5);
        var liveEnd = LiveBytes() - before;
        var count = p.Outputs["c"].CurrentView.First().Key[0];

        // Two hours on, every row that can expire has. Then rows come and go, one a tick: each delete may clean up.
        clock += 2 * Hour;
        p.AdvanceClock(clock);
        p.Step();
        double churn = 0;
        for (var i = 0; i < 200; i++)
        {
            p.Table("t").Push([([next + (i / 2), new Timestamp(clock), 1L], i % 2 == 0 ? 1L : -1L)]);
            var t = Stopwatch.GetTimestamp();
            p.Step();
            churn += Stopwatch.GetElapsedTime(t).TotalMilliseconds / 200;
        }

        if (report)
        {
            Console.WriteLine(string.Create(CultureInfo.InvariantCulture,
                $"{n,9} {filter.Name,-19} {(shuffled ? "shuffled" : "in order"),-8} load {load,7:F0} ms  live {live / 1048576.0,6:F1} MiB  idle {idle,8:F4}  100 rows {small,8:F4}  1% cross {cross1,8:F3}  50% cross {cross50,8:F2}  idle after {steady,8:F4} ms  live after {liveEnd / 1048576.0,6:F1}  churn {churn,7:F4} ms  n={count}"));
        }

        GC.KeepAlive(p);
    }

    private static long LiveBytes()
    {
        System.Runtime.GCSettings.LargeObjectHeapCompactionMode = System.Runtime.GCLargeObjectHeapCompactionMode.CompactOnce;
        GC.Collect(2, GCCollectionMode.Forced, blocking: true, compacting: true);
        GC.WaitForPendingFinalizers();
        GC.Collect(2, GCCollectionMode.Forced, blocking: true, compacting: true);
        var info = GC.GetGCMemoryInfo(GCKind.FullBlocking);
        return info.HeapSizeBytes - info.FragmentedBytes;
    }
}
