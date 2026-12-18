// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Globalization;
using System.Runtime.CompilerServices;
using System.Text;
using DbspNet.Core.Collections;

namespace DbspNet.Core.Circuit;

/// <summary>
/// Opt-in measurement of what each exchange would send over a network: rows and estimated encoded
/// bytes per tick, from every source worker to every destination (docs/design-distributed.md, I0.1).
/// Set <c>DBSPNET_EXCHANGE_CENSUS=&lt;file&gt;</c>; lines are appended to that file.
/// </summary>
/// <remarks>
/// <para><b>Free when off.</b> <see cref="Enabled"/> is a static readonly read of the settings, so the
/// JIT folds every call site away.</para>
/// <para><b>Recording.</b> A publishing worker adds its bucket's rows and bytes to its own row of the
/// coordinator's source-by-destination matrix, so workers never write the same cell. The driver reads
/// and clears every matrix between ticks (<see cref="EndTick"/>), when the workers are parked.</para>
/// <para><b>Bytes are an estimate</b> of a compact encoding: fixed widths, strings as length plus
/// UTF-8 bytes, a null bitmap per row, and the weight. A key type the estimator does not know
/// (typed-path rows) reports bytes as -1 and rows still count.</para>
/// <para>Output: a <c>circuit</c> line per parallel circuit; a <c>step</c> line every tick; one <c>tick</c> line per exchange that
/// moved rows in a tick, ending with that tick's source-by-destination bytes; and at dispose the
/// exchange dependency graph (<c>graph</c> lines, I0.2) and one <c>matrix</c> line per exchange with
/// whole-run source-by-destination bytes. From these the traffic of any process placement, per tick or
/// for the whole run, and the chain of exchanges on a tick's critical path can be computed.</para>
/// </remarks>
internal static class ExchangeCensus
{
    internal static readonly string? File = Configuration.DbspNetSettings.Current.ExchangeCensus;

    internal static readonly bool Enabled = File is not null;

    /// <summary>Encoded bytes of a cell type Core does not know (the SQL value types), or -1. Set by
    /// <c>DbspNet.Sql</c> at load.</summary>
    internal static Func<object, int>? CellBytes { get; set; }

    private static readonly object Gate = new();
    private static int _circuits;
    private static bool _headerWritten;

    internal static int NextCircuit() => Interlocked.Increment(ref _circuits);

    /// <summary>Rows and estimated bytes of one bucket (bytes -1 if a key type is unknown).</summary>
    internal static (long Rows, long Bytes) Measure<TKey, TWeight>(IReadOnlyList<KeyValuePair<TKey, TWeight>>? bucket)
        where TWeight : struct
    {
        if (bucket is null || bucket.Count == 0)
        {
            return (0, 0);
        }

        long bytes = 0;
        var weight = Unsafe.SizeOf<TWeight>();
        foreach (var kv in bucket)
        {
            var k = KeyBytes(kv.Key);
            if (k < 0)
            {
                return (bucket.Count, -1);
            }

            bytes += k + weight;
        }

        return (bucket.Count, bytes);
    }

    /// <summary><see cref="Measure{TKey,TWeight}(IReadOnlyList{KeyValuePair{TKey,TWeight}})"/> of the bucket
    /// worker <paramref name="from"/> publishes to <paramref name="to"/> (-1: to every worker) in
    /// <paramref name="coordinator"/>, saving it when <c>DBSPNET_EXCHANGE_CAPTURE</c> is set
    /// (<see cref="ExchangeCapture"/>). <paramref name="part"/> tells a fused join's two sides apart.</summary>
    internal static (long Rows, long Bytes) Measure<TKey, TWeight>(
        IExchangeCoordinator coordinator, int from, int to, IReadOnlyList<KeyValuePair<TKey, TWeight>>? bucket, int part = 0)
        where TWeight : struct
    {
        var measured = Measure(bucket);
        if (ExchangeCapture.Enabled)
        {
            ExchangeCapture.Save(coordinator, from, to, part, bucket, measured.Bytes);
        }

        return measured;
    }

    /// <summary>Rows and estimated bytes of a list of rows (no weights), as <c>RangeRankOp</c>'s
    /// sample sends.</summary>
    internal static (long Rows, long Bytes) MeasureRows(List<StructuralRow>? rows)
    {
        if (rows is null)
        {
            return (0, 0);
        }

        long bytes = 0;
        foreach (var r in rows)
        {
            var b = RowBytes(r);
            if (b < 0)
            {
                return (rows.Count, -1);
            }

            bytes += b;
        }

        return (rows.Count, bytes);
    }

    private static long KeyBytes<TKey>(TKey key) => key switch
    {
        null => 0,
        StructuralRow row => RowBytes(row),
        _ => CellBytesOf(key),
    };

    internal static long RowBytes(StructuralRow row)
    {
        var n = row.Count;
        long bytes = (n + 7) / 8;
        for (var i = 0; i < n; i++)
        {
            var c = CellBytesOf(row[i]);
            if (c < 0)
            {
                return -1;
            }

            bytes += c;
        }

        return bytes;
    }

    private static long CellBytesOf(object? cell) => cell switch
    {
        null => 0,
        bool or byte or sbyte => 1,
        short or ushort or char => 2,
        int or uint or float => 4,
        long or ulong or double or DateTime or TimeSpan => 8,
        decimal or Guid or DateTimeOffset or Int128 or UInt128 => 16,
        string s => 4 + Encoding.UTF8.GetByteCount(s),
        byte[] b => 4 + b.Length,
        StructuralRow r => RowBytes(r),
        _ => CellBytes?.Invoke(cell) ?? -1,
    };

    // Circuits built and not yet ended: one process-exit handler writes their matrices if the host
    // exits without disposing them. An ended circuit leaves, so the census never keeps it alive.
    private static readonly Dictionary<int, (IReadOnlyList<IExchangeCoordinator> Coordinators, IReadOnlyList<IOperator> Operators)> Active = [];
    private static bool _exitHooked;

    /// <summary>Record the circuit's shape once, at build, and make sure its matrices and dependency
    /// graph are written even if the host exits without disposing it. <paramref name="operators"/> is
    /// one replica's operator list (every replica has the same shape), read at the end.</summary>
    internal static void BeginCircuit(int circuit, int workers, IReadOnlyList<IExchangeCoordinator> coordinators, IReadOnlyList<IOperator> operators)
    {
        Append(FormattableString.Invariant($"circuit,{circuit},workers={workers},exchanges={coordinators.Count}"));
        foreach (var c in coordinators)
        {
            if (c.Census is { } m)
            {
                m.Circuit = circuit;
            }
        }

        lock (Gate)
        {
            Active[circuit] = (coordinators, operators);
            if (!_exitHooked)
            {
                _exitHooked = true;
                AppDomain.CurrentDomain.ProcessExit += (_, _) => EndAll();
            }
        }
    }

    private static void EndAll()
    {
        int[] open;
        lock (Gate)
        {
            open = [.. Active.Keys];
        }

        foreach (var circuit in open)
        {
            EndCircuit(circuit);
        }
    }

    /// <summary>Driver thread only, every worker parked: write one line per exchange that moved rows
    /// in <paramref name="tick"/>, fold the tick into the whole-run matrices, and clear it.</summary>
    internal static void EndTick(int circuit, long tick, IReadOnlyList<IExchangeCoordinator> coordinators)
    {
        // A step line every tick, even when nothing moved: the analyzer pairs ticks with other
        // per-tick output (DBSPNET_TICK_TIMES) in order, whatever the tick numbers (a restored
        // circuit's start past 1).
        var lines = new StringBuilder(FormattableString.Invariant($"step,{circuit},{tick}\n"));
        foreach (var c in coordinators)
        {
            if (c.Census is { } m && m.EndTick() is { } line)
            {
                lines.Append(CultureInfo.InvariantCulture, $"tick,{circuit},{tick},{c.Id},{c.Label},{line}\n");
            }
        }

        Append(lines.ToString().TrimEnd('\n'));
        if (ExchangeCapture.Enabled)
        {
            ExchangeCapture.EndTick(circuit, tick);
        }
    }

    /// <summary>At dispose (or process exit), before the replicas drop their operators: the exchange
    /// dependency graph, and one whole-run source-by-destination line per exchange that moved rows.</summary>
    internal static void EndCircuit(int circuit)
    {
        IReadOnlyList<IExchangeCoordinator> coordinators;
        IReadOnlyList<IOperator> operators;
        lock (Gate)
        {
            if (!Active.Remove(circuit, out var entry))
            {
                return;
            }

            (coordinators, operators) = entry;
        }

        if (ExchangeCapture.Enabled)
        {
            ExchangeCapture.EndCircuit(circuit);
        }

        var lines = new StringBuilder();
        try
        {
            Graph(circuit, operators, coordinators, lines);
        }
        catch (InvalidOperationException e)
        {
            // A diagnostic never fails the run it measures (the operator list changed under the scan).
            lines.Clear().Append(CultureInfo.InvariantCulture, $"graphinfo,{circuit},error={e.GetType().Name}\n");
        }

        foreach (var c in coordinators)
        {
            if (c.Census is { } m && m.Matrix() is { } matrix)
            {
                lines.Append(CultureInfo.InvariantCulture, $"matrix,{circuit},{c.Id},{c.Label},{matrix}\n");
            }
        }

        if (lines.Length > 0)
        {
            Append(lines.ToString().TrimEnd('\n'));
        }
    }

    /// <summary>
    /// The exchange dependency graph (docs/design-distributed.md, I0.2): for each exchange, the
    /// exchanges nearest upstream of it through the operator graph, whose output it waits for within a
    /// tick. Edges come from the stream-release scan: an operator reads the streams its fields reach, and
    /// each stream's producer is the operator that wrote it on the first tick (so the graph needs
    /// stream release on and one tick stepped). Only forward edges count; a stream read before it is
    /// written is last tick's value (feedback through a delay), not a dependency within the tick.
    /// Exchanges in one operator (<c>RangeRankOp</c>'s rendezvous) run in id order, each after the last.
    /// </summary>
    internal static void Graph(int circuit, IReadOnlyList<IOperator> operators, IReadOnlyList<IExchangeCoordinator> coordinators, StringBuilder lines)
    {
        var n = operators.Count;
        var readers = StreamRelease.ScanReaders(operators, recordDiagnostics: false);

        // Producer → readers, forward only.
        var preds = new List<int>?[n];
        var producers = 0;
        foreach (var (stream, refs) in readers.ByStream)
        {
            var p = stream.Producer;
            if (p < 0 || p >= n)
            {
                continue;
            }

            producers++;
            foreach (var r in refs)
            {
                if (r > p)
                {
                    (preds[r] ??= []).Add(p);
                }
            }
        }

        // Which operator holds each exchange.
        var opOf = new int[coordinators.Count];
        Array.Fill(opOf, -1);
        var held = new List<IExchangeCoordinator>?[n];
        for (var i = 0; i < n; i++)
        {
            var found = new List<IExchangeCoordinator>();
            FindCoordinators(operators[i], 0, operators, found, new HashSet<object>(ReferenceEqualityComparer.Instance));
            if (found.Count > 0)
            {
                found.Sort((a, b) => a.Id.CompareTo(b.Id));
                held[i] = found;
                foreach (var c in found)
                {
                    if (c.Id >= 0 && c.Id < opOf.Length && opOf[c.Id] < 0)
                    {
                        opOf[c.Id] = i;
                    }
                }
            }
        }

        // Nearest exchanges upstream of each operator's output, in step (topological) order.
        var outOf = new HashSet<int>[n];
        var feeds = new SortedSet<int>?[coordinators.Count];
        for (var i = 0; i < n; i++)
        {
            var up = new HashSet<int>();
            foreach (var p in preds[i] ?? [])
            {
                up.UnionWith(outOf[p]);
            }

            if (held[i] is { } mine)
            {
                var previous = -1;
                foreach (var c in mine)
                {
                    if (c.Id < 0 || c.Id >= feeds.Length || opOf[c.Id] != i)
                    {
                        continue;
                    }

                    feeds[c.Id] = previous < 0 ? new SortedSet<int>(up) : new SortedSet<int> { previous };
                    previous = c.Id;
                }

                outOf[i] = previous < 0 ? up : [previous];
            }
            else
            {
                outOf[i] = up;
            }
        }

        var unmapped = opOf.Count(o => o < 0);
        lines.Append(CultureInfo.InvariantCulture,
            $"graphinfo,{circuit},operators={n},streams_with_producer={producers},opaque={readers.Opaque.Count},unmapped={unmapped},release={(StreamRelease.Enabled ? "on" : "off")}\n");
        foreach (var c in coordinators)
        {
            var id = c.Id;
            var op = id >= 0 && id < opOf.Length ? opOf[id] : -1;
            var from = op >= 0 && feeds[id] is { } f ? string.Join(' ', f) : string.Empty;
            lines.Append(CultureInfo.InvariantCulture, $"graph,{circuit},{id},{c.Label},{op},{from}\n");
        }
    }

    // The exchanges an operator holds: its fields, through wrappers and closures, never into another
    // operator, a stream or a Z-set's rows. Shallow: exchanges sit in an operator's own fields.
    private static void FindCoordinators(object o, int depth, IReadOnlyList<IOperator> operators, List<IExchangeCoordinator> found, HashSet<object> seen)
    {
        if (o is IExchangeCoordinator c)
        {
            if (!found.Contains(c))
            {
                found.Add(c);
            }

            return;
        }

        if (depth > 4 || o is IReleasableStream || o is RootCircuit || o is string || !seen.Add(o)
            || (depth > 0 && o is IOperator))
        {
            return;
        }

        var t = o.GetType();
        if (t.IsPrimitive || t.IsEnum || (t.Namespace ?? string.Empty).StartsWith("DbspNet.Core.Collections", StringComparison.Ordinal))
        {
            return;
        }

        if (o is Delegate d)
        {
            foreach (var inner in d.GetInvocationList())
            {
                if (inner.Target is { } target)
                {
                    FindCoordinators(target, depth + 1, operators, found, seen);
                }
            }

            return;
        }

        if (o is System.Collections.ICollection { Count: <= 64 } small && o is not Array { Rank: > 1 })
        {
            foreach (var e in small)
            {
                if (e is not null)
                {
                    FindCoordinators(e, depth + 1, operators, found, seen);
                }
            }

            return;
        }

        if (o is System.Collections.ICollection || !(t.Assembly.GetName().Name ?? string.Empty).StartsWith("DbspNet", StringComparison.Ordinal))
        {
            return;
        }

        for (var ty = t; ty is not null && ty != typeof(object); ty = ty.BaseType)
        {
            foreach (var field in ty.GetFields(System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.Public
                | System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.DeclaredOnly))
            {
                if (!field.FieldType.IsPointer && !field.FieldType.IsPrimitive && field.GetValue(o) is { } v)
                {
                    FindCoordinators(v, depth + 1, operators, found, seen);
                }
            }
        }
    }

    private static void Append(string text)
    {
        lock (Gate)
        {
            if (!_headerWritten)
            {
                _headerWritten = true;
                text =
                    "# exchange census (docs/design-distributed.md, I0.1 and I0.2); bytes are estimates, -1 = unknown\n" +
                    "# circuit,<circuit>,workers=<W>,exchanges=<n>\n" +
                    "# step,<circuit>,<tick> (every tick)\n" +
                    "# tick,<circuit>,<tick>,<exchange>,<label>,rows,bytes,local_rows,local_bytes,max_dest_bytes,max_src_bytes,max_cell_bytes\n" +
                    "#   ,<this tick's bytes from src 0 to dst 0..W-1, -1 = unknown>;<src 1 ...>;... (appended to each tick line)\n" +
                    "# matrix,<circuit>,<exchange>,<label>,<bytes from src 0 to dst 0..W-1, -1 = unknown>;<src 1 ...>;...\n" +
                    "# graphinfo,<circuit>,operators=<n>,streams_with_producer=<n>,opaque=<n>,unmapped=<n>,release=<on|off>\n" +
                    "# graph,<circuit>,<exchange>,<label>,<operator index>,<exchanges feeding it, space-separated>\n" +
                    text;
            }

            // A write that fails is dropped: a diagnostic never fails the batch it measures.
            Configuration.DiagnosticFile.Append(File!, text + "\n");
        }
    }
}

/// <summary>One exchange's census: this tick's source-by-destination rows and bytes, and the whole
/// run's bytes. Each publishing worker writes only its own row.</summary>
internal sealed class ExchangeCensusMatrix(int workers)
{
    private readonly long[,] _rows = new long[workers, workers];
    private readonly long[,] _bytes = new long[workers, workers];
    private readonly long[,] _total = new long[workers, workers];
    private readonly bool[,] _unknownTotal = new bool[workers, workers];
    private readonly bool[,] _unknownTick = new bool[workers, workers];
    private bool _moved;

    /// <summary>The census's number for the circuit this exchange belongs to (set at build).</summary>
    internal int Circuit { get; set; }

    internal void Add(int from, int to, (long Rows, long Bytes) measured)
    {
        _rows[from, to] += measured.Rows;
        if (measured.Bytes < 0)
        {
            _unknownTick[from, to] = true;
        }
        else
        {
            _bytes[from, to] += measured.Bytes;
        }
    }

    /// <summary>Summarize and clear this tick, with its source-by-destination bytes; null if nothing moved.</summary>
    internal string? EndTick()
    {
        long rows = 0, bytes = 0, localRows = 0, localBytes = 0, maxCell = 0;
        var unknown = false;
        var dest = new long[workers];
        var src = new long[workers];
        for (var f = 0; f < workers; f++)
        {
            for (var t = 0; t < workers; t++)
            {
                rows += _rows[f, t];
                var b = _bytes[f, t];
                bytes += b;
                dest[t] += b;
                src[f] += b;
                maxCell = Math.Max(maxCell, b);
                _total[f, t] += b;
                if (_unknownTick[f, t])
                {
                    unknown = true;
                    _unknownTotal[f, t] = true;
                }

                if (f == t)
                {
                    localRows += _rows[f, t];
                    localBytes += b;
                }
            }
        }

        // A tick can carry bytes and no rows (RangeRankOp's route sends its nets either way).
        string? line = null;
        if (rows != 0 || bytes != 0 || unknown)
        {
            _moved = true;
            line = (unknown
                ? FormattableString.Invariant($"{rows},-1,{localRows},-1,-1,-1,-1,")
                : FormattableString.Invariant($"{rows},{bytes},{localRows},{localBytes},{dest.Max()},{src.Max()},{maxCell},"))
                + Cells(_bytes, _unknownTick);
        }

        Array.Clear(_rows);
        Array.Clear(_bytes);
        Array.Clear(_unknownTick);
        return line;
    }

    // Source-by-destination bytes: rows separated by ';', cells by ' ', -1 for unknown.
    private string Cells(long[,] bytes, bool[,] unknown)
    {
        var sb = new StringBuilder();
        for (var f = 0; f < workers; f++)
        {
            if (f > 0)
            {
                sb.Append(';');
            }

            for (var t = 0; t < workers; t++)
            {
                if (t > 0)
                {
                    sb.Append(' ');
                }

                sb.Append(unknown[f, t] ? "-1" : bytes[f, t].ToString(CultureInfo.InvariantCulture));
            }
        }

        return sb.ToString();
    }

    /// <summary>Whole-run bytes, rows separated by ';', -1 for a cell that ever carried rows of
    /// unknown size; null if nothing moved.</summary>
    internal string? Matrix()
    {
        return _moved ? Cells(_total, _unknownTotal) : null;
    }
}
