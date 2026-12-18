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
/// <para>Output: a <c>circuit</c> line per parallel circuit, one <c>tick</c> line per exchange that
/// moved rows in a tick, and at dispose one <c>matrix</c> line per exchange with whole-run
/// source-by-destination bytes, from which the traffic of any process placement can be computed.</para>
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
    private static readonly Dictionary<int, IReadOnlyList<IExchangeCoordinator>> Active = [];
    private static bool _exitHooked;

    /// <summary>Record the circuit's shape once, at build, and make sure its matrices are written even
    /// if the host exits without disposing it.</summary>
    internal static void BeginCircuit(int circuit, int workers, IReadOnlyList<IExchangeCoordinator> coordinators)
    {
        Append(FormattableString.Invariant($"circuit,{circuit},workers={workers},exchanges={coordinators.Count}"));
        lock (Gate)
        {
            Active[circuit] = coordinators;
            if (!_exitHooked)
            {
                _exitHooked = true;
                AppDomain.CurrentDomain.ProcessExit += (_, _) => EndAll();
            }
        }
    }

    private static void EndAll()
    {
        KeyValuePair<int, IReadOnlyList<IExchangeCoordinator>>[] open;
        lock (Gate)
        {
            open = [.. Active];
        }

        foreach (var (circuit, coordinators) in open)
        {
            EndCircuit(circuit, coordinators);
        }
    }

    /// <summary>Driver thread only, every worker parked: write one line per exchange that moved rows
    /// in <paramref name="tick"/>, fold the tick into the whole-run matrices, and clear it.</summary>
    internal static void EndTick(int circuit, long tick, IReadOnlyList<IExchangeCoordinator> coordinators)
    {
        StringBuilder? lines = null;
        foreach (var c in coordinators)
        {
            if (c.Census is { } m && m.EndTick() is { } line)
            {
                (lines ??= new StringBuilder()).Append(CultureInfo.InvariantCulture, $"tick,{circuit},{tick},{c.Id},{c.Label},{line}\n");
            }
        }

        if (lines is not null)
        {
            Append(lines.ToString().TrimEnd('\n'));
        }
    }

    /// <summary>At dispose: one whole-run source-by-destination line per exchange that moved rows.</summary>
    internal static void EndCircuit(int circuit, IReadOnlyList<IExchangeCoordinator> coordinators)
    {
        lock (Gate)
        {
            if (!Active.Remove(circuit))
            {
                return;
            }
        }

        var lines = new StringBuilder();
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

    private static void Append(string text)
    {
        lock (Gate)
        {
            if (!_headerWritten)
            {
                _headerWritten = true;
                text =
                    "# exchange census (docs/design-distributed.md, I0.1); bytes are estimates, -1 = unknown\n" +
                    "# circuit,<circuit>,workers=<W>,exchanges=<n>\n" +
                    "# tick,<circuit>,<tick>,<exchange>,<label>,rows,bytes,local_rows,local_bytes,max_dest_bytes,max_src_bytes,max_cell_bytes\n" +
                    "# matrix,<circuit>,<exchange>,<label>,<bytes from src 0 to dst 0..W-1, -1 = unknown>;<src 1 ...>;...\n" +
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

    /// <summary>Summarize and clear this tick; null if nothing moved.</summary>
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

        Array.Clear(_rows);
        Array.Clear(_bytes);
        Array.Clear(_unknownTick);

        // A tick can carry bytes and no rows (RangeRankOp's route sends its nets either way).
        if (rows == 0 && bytes == 0 && !unknown)
        {
            return null;
        }

        _moved = true;
        return unknown
            ? FormattableString.Invariant($"{rows},-1,{localRows},-1,-1,-1,-1")
            : FormattableString.Invariant($"{rows},{bytes},{localRows},{localBytes},{dest.Max()},{src.Max()},{maxCell}");
    }

    /// <summary>Whole-run bytes, rows separated by ';', -1 for a cell that ever carried rows of
    /// unknown size; null if nothing moved.</summary>
    internal string? Matrix()
    {
        if (!_moved)
        {
            return null;
        }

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

                sb.Append(_unknownTotal[f, t] ? "-1" : _total[f, t].ToString(CultureInfo.InvariantCulture));
            }
        }

        return sb.ToString();
    }
}
