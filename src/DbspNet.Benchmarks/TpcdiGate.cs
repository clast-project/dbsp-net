// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Diagnostics;
using System.Globalization;
using System.IO.Hashing;
using System.Runtime.InteropServices;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using Apache.Arrow;
using Apache.Arrow.Types;
using DbspNet.Connectors.EngineeredWood;
using DbspNet.Server;
using EngineeredWood.DeltaLake.Table;
using EngineeredWood.IO.Local;

namespace DbspNet.Benchmarks;

/// <summary>
/// The TPC-DI gold-output gate (docs/design-robustness.md, Phase 0; nightly workflow job
/// <c>tpcdi-gold</c>; docs/benchmarks-tpcdi-gate.md). Runs the ivm-bench TPC-DI program at SF=3
/// through <see cref="DbspNetEngine"/>, the same deploy / resume / wait path the server ships, over
/// batch 1 (the bulk load) and the incremental batches 2 and 3. After each batch it reads every
/// output Delta table back (deletion vectors applied) and digests it: row count, an
/// order-independent whole-row hash, and one order-independent hash per column. It compares the
/// digests with a pinned baseline of our own validated output, exactly.
///
/// <para>Usage: <c>tpcdigate check|write [baseline.json] [dataRoot] [workers]</c>. The data root
/// mirrors ivm-bench's <c>/data/raw/delta</c>: <c>batch1/</c>, <c>audit/</c>, and <c>staging/</c>
/// with batches 2 and 3 held back as <c>_pending/</c> commits (scripts/tpcdi-gold/regen-data.sh).
/// It defaults to <c>TPCDI_DATA</c>. <c>check</c> exits 1 on any difference; <c>write</c> re-pins.</para>
/// </summary>
internal static class TpcdiGate
{
    internal const string DefaultBaseline = "src/DbspNet.Benchmarks/Baselines/tpcdi-gold.json";
    internal const string DefaultSpec = "src/DbspNet.Benchmarks/Baselines/tpcdi-spec.json";
    private const string DataPrefix = "/data/raw/delta/";
    private const int Batches = 3;

    internal static readonly JsonSerializerOptions Json = new()
    {
        WriteIndented = true,
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
        DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull,
        Encoder = System.Text.Encodings.Web.JavaScriptEncoder.UnsafeRelaxedJsonEscaping,
    };

    private static readonly JsonSerializerOptions SpecJson = new() { PropertyNameCaseInsensitive = true };

    internal sealed record ColumnDigest(string Type, string Hash);

    internal sealed record ViewDigest(long Rows, string Hash, SortedDictionary<string, ColumnDigest> Columns);

    /// <summary>An input table: its row count once each batch's commits are visible (from the Delta
    /// log's file statistics), and the row count and whole-row hash of its final contents.</summary>
    internal sealed record InputDigest(long[] RowsByBatch, long Rows, string Hash);

    internal sealed record BatchDigest(int Batch, SortedDictionary<string, ViewDigest> Views);

    /// <summary>Timing and memory of the run: recorded for diagnosis, never compared.</summary>
    internal sealed record RunInfo(double[] BatchSeconds, long[] BatchTicks, double PeakRssGiB, string? SerialFallback = null);

    internal sealed record Baseline(
        int ScaleFactor, int Workers, string? IvmBenchCommit, string? Runtime, string? Architecture, string? Commit,
        RunInfo? Run,
        SortedDictionary<string, InputDigest> Inputs,
        List<BatchDigest> Batches);

    private sealed record Spec(
        List<string> Program,
        List<string>? Outputs,
        List<SpecBinding> Inputs,
        List<SpecBinding> Output_Bindings);

    private sealed record SpecBinding(string? Table, string? View, string Uri, string? Mode);

    public static int Run(string[] args) => RunAsync(args).GetAwaiter().GetResult();

    private static async Task<int> RunAsync(string[] args)
    {
        var mode = args.Length > 1 ? args[1] : "check";
        if (mode is not ("check" or "write"))
        {
            Console.Error.WriteLine("usage: tpcdigate check|write [baseline.json] [dataRoot] [workers]");
            return 2;
        }

        var path = args.Length > 2 ? args[2] : DefaultBaseline;
        var dataRoot = args.Length > 3 ? args[3] : Environment.GetEnvironmentVariable("TPCDI_DATA");
        if (string.IsNullOrEmpty(dataRoot) || !Directory.Exists(Path.Combine(dataRoot, "staging")))
        {
            Console.Error.WriteLine(
                $"tpcdigate: no TPC-DI data at '{dataRoot}' (pass dataRoot or set TPCDI_DATA; it needs batch1/, audit/ " +
                "and a multi-version staging/, see scripts/tpcdi-gold/regen-data.sh)");
            return 2;
        }

        Baseline? pinned = null;
        if (File.Exists(path))
        {
            pinned = JsonSerializer.Deserialize<Baseline>(File.ReadAllText(path), Json)
                ?? throw new InvalidDataException($"empty baseline {path}");
        }
        else if (mode == "check")
        {
            Console.Error.WriteLine($"tpcdigate: no baseline at {Path.GetFullPath(path)}");
            return 2;
        }

        // A check runs at the baseline's worker count. The digests were identical at W=1, 4 and 14
        // when first pinned, but a float aggregate's result can depend on how rows are split across
        // workers, so W is part of what is pinned.
        var workers = mode == "write" && args.Length > 4
            ? int.Parse(args[4], CultureInfo.InvariantCulture)
            : pinned?.Workers ?? 4;
        // The committed spec, whatever baseline path was given; TPCDI_SPEC points elsewhere.
        var specPath = Environment.GetEnvironmentVariable("TPCDI_SPEC") is { Length: > 0 } sp ? sp : DefaultSpec;
        var overrides = Environment.GetEnvironmentVariables().Keys.Cast<string>()
            .Where(k => k.StartsWith("DBSPNET_", StringComparison.Ordinal)).Order(StringComparer.Ordinal).ToList();
        Console.WriteLine(
            $"=== TPC-DI gold gate: {mode} (SF=3, batches 1-{Batches}, workers={workers}, data={dataRoot}, " +
            $".NET {Environment.Version}, {RuntimeInformation.ProcessArchitecture}) ===");
        if (overrides.Count > 0)
        {
            Console.WriteLine("DBSPNET_* settings in effect: " +
                string.Join(", ", overrides.Select(k => $"{k}={Environment.GetEnvironmentVariable(k)}")));
        }

        var staging = Path.Combine(dataRoot, "staging");
        var outRoot = Path.Combine(Path.GetTempPath(), $"tpcdigate-out-{Environment.ProcessId}");
        if (Directory.Exists(outRoot))
        {
            Directory.Delete(outRoot, recursive: true);
        }

        var programSpec = Program(specPath, dataRoot, outRoot);
        var inputs = programSpec.Inputs.Select(i => (i.Table, Dir: i.Uri)).ToList();
        var bound = programSpec.Outputs.Select(o => o.View).ToList();

        RewindPendingCommits(staging);
        var rowsByBatch = inputs.ToDictionary(i => i.Table, _ => new long[Batches], StringComparer.Ordinal);
        var batches = new List<BatchDigest>();
        var seconds = new double[Batches];
        var ticks = new long[Batches];
        int deployedWorkers;
        string? serialFallback;
        try
        {
            var engine = new DbspNetEngine(workers);
            var deploy = await engine.DeployAsync(programSpec).ConfigureAwait(false);
            Console.WriteLine(
                $"deployed in {deploy.CompileTimeS:F1} s: {deploy.InputCount} inputs, {deploy.OutputCount} outputs, " +
                $"{deploy.Workers} worker(s){(deploy.SerialFallback is null ? "" : $" (SERIAL: {deploy.SerialFallback})")}");

            // DeployAsync falls back to the serial program when a view does not shard. The digests
            // also match at W=1, so without this check a fallback would leave the gate green while it
            // no longer exercised the parallel program.
            deployedWorkers = deploy.Workers;
            serialFallback = deploy.SerialFallback;
            if (mode == "write" && (deployedWorkers != workers || serialFallback is not null))
            {
                Console.Error.WriteLine(
                    $"tpcdigate: asked for {workers} workers but the program deployed on {deployedWorkers}" +
                    $"{(serialFallback is null ? "" : $" ({serialFallback})")}; refusing to pin that baseline");
                return 2;
            }

            for (var batch = 1; batch <= Batches; batch++)
            {
                if (batch > 1)
                {
                    PromotePendingCommits(staging, batch - 1);
                }

                foreach (var (table, dir) in inputs)
                {
                    rowsByBatch[table][batch - 1] = await DeltaRowCounts.TryReadAsync(dir).ConfigureAwait(false) ?? -1;
                }

                engine.Resume();
                var wait = await engine.WaitAsync().ConfigureAwait(false);
                seconds[batch - 1] = Math.Round(wait.DurationS, 2);
                ticks[batch - 1] = wait.Ticks;
                var views = new SortedDictionary<string, ViewDigest>(StringComparer.Ordinal);
                foreach (var view in bound.Order(StringComparer.Ordinal))
                {
                    views[view] = await DigestViewAsync(Path.Combine(outRoot, view)).ConfigureAwait(false);
                }

                batches.Add(new BatchDigest(batch, views));
                Console.WriteLine(
                    $"batch {batch}: {wait.Ticks} ticks, {wait.DurationS:F1} s, " +
                    $"{views.Values.Sum(v => v.Rows):N0} output rows in {views.Count} views");
            }
        }
        finally
        {
            RewindPendingCommits(staging);
            if (Directory.Exists(outRoot))
            {
                Directory.Delete(outRoot, recursive: true);
            }
        }

        // The inputs' final contents (all three batches visible): a regenerated dataset that differs
        // from the pinned one fails here, separately from any engine change.
        PromotePendingCommits(staging, 1);
        PromotePendingCommits(staging, 2);
        var inputDigests = new SortedDictionary<string, InputDigest>(StringComparer.Ordinal);
        try
        {
            foreach (var (table, dir) in inputs)
            {
                var (rows, hash, _) = await DigestTableAsync(dir, perColumn: false).ConfigureAwait(false);
                inputDigests[table] = new InputDigest(rowsByBatch[table], rows, hash);
            }
        }
        finally
        {
            RewindPendingCommits(staging);
        }

        var measured = new Baseline(
            3, deployedWorkers, pinned?.IvmBenchCommit, Environment.Version.ToString(),
            RuntimeInformation.ProcessArchitecture.ToString(), CurrentCommit(path),
            new RunInfo(seconds, ticks, Math.Round(PeakRssGiB(), 2), serialFallback),
            inputDigests, batches);
        Console.WriteLine(
            $"batch seconds: {string.Join(" / ", seconds.Select(s => s.ToString("F1", CultureInfo.InvariantCulture)))}; " +
            $"peak RSS {measured.Run!.PeakRssGiB:F2} GiB");
        if (mode == "write")
        {
            WriteBaseline(path, measured);
            return 0;
        }

        var measuredOut = Environment.GetEnvironmentVariable("TPCDIGATE_MEASURED_OUT");
        if (!string.IsNullOrEmpty(measuredOut))
        {
            WriteBaseline(measuredOut, measured);
        }

        return Compare(pinned!, measured);
    }

    /// <summary>The program of a spec, over the tables under <paramref name="dataRoot"/>, with its outputs under <paramref name="outRoot"/>.</summary>
    internal static ProgramSpec Program(string specPath, string dataRoot, string outRoot)
    {
        var spec = JsonSerializer.Deserialize<Spec>(File.ReadAllText(specPath), SpecJson)
            ?? throw new InvalidDataException($"empty spec {specPath}");
        string InUri(string uri) => uri.StartsWith(DataPrefix, StringComparison.Ordinal)
            ? Path.Combine(dataRoot, uri[DataPrefix.Length..])
            : throw new InvalidDataException($"input uri outside {DataPrefix}: {uri}");
        var bound = spec.Output_Bindings.Select(o => o.View!).ToHashSet(StringComparer.Ordinal);
        return new ProgramSpec(
            spec.Program,
            spec.Inputs.Select(i => new InputSpec(i.Table!, InUri(i.Uri))).ToList(),
            spec.Output_Bindings.Select(o => new OutputSpec(o.View!, Path.Combine(outRoot, o.View!))).ToList(),
            StoredViews: (spec.Outputs ?? []).Where(v => !bound.Contains(v)).ToList());
    }

    internal static async Task<ViewDigest> DigestViewAsync(string dir)
    {
        var (rows, hash, columns) = await DigestTableAsync(dir, perColumn: true).ConfigureAwait(false);
        return new ViewDigest(rows, hash, columns!);
    }

    /// <summary>
    /// Read a Delta table's current contents and digest them independently of row order and file
    /// layout: each row's cells are encoded canonically (a type tag, then the raw value: UTF-8 bytes,
    /// little-endian integers, IEEE bits with -0.0 folded into 0.0, decimal mantissas), the row's
    /// encoding is hashed with XxHash64, and the hashes are summed mod 2^64. Per column, the same over
    /// that column's cells. NULL encodes as its own tag, distinct from every value.
    /// </summary>
    private static async Task<(long Rows, string Hash, SortedDictionary<string, ColumnDigest>? Columns)> DigestTableAsync(
        string dir, bool perColumn)
    {
        using var table = await DeltaTable.OpenAsync(new LocalTableFileSystem(dir)).ConfigureAwait(false);
        var digest = new TableDigest(perColumn);
        await foreach (var batch in table.ReadAllAsync(null, CancellationToken.None).ConfigureAwait(false))
        {
            digest.Add(batch);
        }

        return (digest.Rows, Hex(digest.Hash), digest.Columns());
    }

    /// <summary>The digest of rows that come in batches. Sums, so those of two parts of a table add up to the table's (<see cref="Sum"/>).</summary>
    internal sealed class TableDigest(bool perColumn)
    {
        private readonly ArrayBufferWriter _row = new(256);
        private readonly ArrayBufferWriter _cell = new(64);
        private string[]? _names;
        private string[]? _types;
        private ulong[]? _columnSums;

        public long Rows { get; private set; }

        public ulong Hash { get; private set; }

        /// <param name="weights">How often each row is there; negative: how often less than in the other parts of the table. Null: once.</param>
        public void Add(RecordBatch batch, long[]? weights = null)
        {
            if (_names is null)
            {
                _names = batch.Schema.FieldsList.Select(f => f.Name).ToArray();
                _types = batch.Schema.FieldsList.Select(f => TypeName(f.DataType)).ToArray();
                _columnSums = new ulong[_names.Length];
            }

            for (var i = 0; i < batch.Length; i++)
            {
                var weight = weights is null ? 1 : weights[i];
                _row.Clear();
                for (var c = 0; c < batch.ColumnCount; c++)
                {
                    _cell.Clear();
                    Encode(batch.Column(c), i, _cell);
                    if (perColumn)
                    {
                        _columnSums![c] = unchecked(_columnSums[c] + ((ulong)weight * XxHash64.HashToUInt64(_cell.Written)));
                    }

                    _row.Write(_cell.Written);
                }

                Hash = unchecked(Hash + ((ulong)weight * XxHash64.HashToUInt64(_row.Written)));
                Rows += weight;
            }
        }

        public SortedDictionary<string, ColumnDigest>? Columns()
        {
            if (!perColumn)
            {
                return null;
            }

            var columns = new SortedDictionary<string, ColumnDigest>(StringComparer.Ordinal);
            for (var c = 0; c < (_names?.Length ?? 0); c++)
            {
                columns[_names![c]] = new ColumnDigest(_types![c], Hex(_columnSums![c]));
            }

            return columns;
        }
    }

    /// <summary>The digest of a view from those of its parts.</summary>
    internal static ViewDigest Sum(IReadOnlyList<ViewDigest> parts)
    {
        string Add(IEnumerable<string> hashes) => Hex(hashes.Aggregate(0UL, (sum, h) => unchecked(sum + ulong.Parse(h, NumberStyles.HexNumber, CultureInfo.InvariantCulture))));
        var columns = new SortedDictionary<string, ColumnDigest>(StringComparer.Ordinal);
        foreach (var column in parts.SelectMany(p => p.Columns).GroupBy(c => c.Key, StringComparer.Ordinal))
        {
            var types = column.Select(c => c.Value.Type).Distinct(StringComparer.Ordinal).ToList();
            columns[column.Key] = new ColumnDigest(
                types.Count == 1 ? types[0] : throw new InvalidDataException($"column {column.Key} is {string.Join(" in one part and ", types)} in another"),
                Add(column.Select(c => c.Value.Hash)));
        }

        return new ViewDigest(parts.Sum(p => p.Rows), Add(parts.Select(p => p.Hash)), columns);
    }

    internal static string Hex(ulong value) => value.ToString("x16", CultureInfo.InvariantCulture);

    private static string TypeName(IArrowType type) => type switch
    {
        Decimal128Type d => $"decimal({d.Precision},{d.Scale})",
        TimestampType t => $"timestamp[{t.Unit}{(string.IsNullOrEmpty(t.Timezone) ? "" : "," + t.Timezone)}]",
        _ => type.Name,
    };

    private static void Encode(IArrowArray array, int i, ArrayBufferWriter into)
    {
        if (array.IsNull(i))
        {
            into.WriteByte(0);
            return;
        }

        switch (array)
        {
            case BinaryArray b: // StringArray too: its UTF-8 bytes
                var bytes = b.GetBytes(i);
                into.WriteByte(1);
                into.WriteInt64(bytes.Length);
                into.Write(bytes);
                break;
            case BooleanArray a:
                into.WriteByte(2);
                into.WriteByte(a.GetValue(i)!.Value ? (byte)1 : (byte)0);
                break;
            case DoubleArray a:
                into.WriteByte(3);
                into.WriteInt64(BitConverter.DoubleToInt64Bits(a.GetValue(i)!.Value is var v && v == 0.0 ? 0.0 : v));
                break;
            case FloatArray a:
                into.WriteByte(3);
                into.WriteInt64(BitConverter.DoubleToInt64Bits(a.GetValue(i)!.Value is var f && f == 0f ? 0.0 : f));
                break;
            // A decimal's mantissa as a 16-byte little-endian Int128 at every physical width, so the
            // digest does not move if the reader picks Decimal32/64 for a narrow DECIMAL (as
            // engineered-wood can; ArrowColumns.Extract reads all three).
            case Decimal128Array a:
                into.WriteByte(4);
                into.Write(a.ValueBuffer.Span.Slice((a.Offset + i) * 16, 16));
                break;
            case Decimal64Array a:
                into.WriteByte(4);
                into.WriteInt128(System.Buffers.Binary.BinaryPrimitives.ReadInt64LittleEndian(a.ValueBuffer.Span.Slice((a.Offset + i) * 8, 8)));
                break;
            case Decimal32Array a:
                into.WriteByte(4);
                into.WriteInt128(System.Buffers.Binary.BinaryPrimitives.ReadInt32LittleEndian(a.ValueBuffer.Span.Slice((a.Offset + i) * 4, 4)));
                break;
            case Int8Array a: into.WriteByte(5); into.WriteInt64(a.GetValue(i)!.Value); break;
            case Int16Array a: into.WriteByte(5); into.WriteInt64(a.GetValue(i)!.Value); break;
            case Int32Array a: into.WriteByte(5); into.WriteInt64(a.GetValue(i)!.Value); break;
            case Int64Array a: into.WriteByte(5); into.WriteInt64(a.GetValue(i)!.Value); break;
            case Date32Array a: into.WriteByte(6); into.WriteInt64(a.GetValue(i)!.Value); break;
            case Date64Array a: into.WriteByte(6); into.WriteInt64(a.GetValue(i)!.Value); break;
            case TimestampArray a: into.WriteByte(7); into.WriteInt64(a.GetValue(i)!.Value); break;
            case Time32Array a: into.WriteByte(8); into.WriteInt64(a.GetValue(i)!.Value); break;
            case Time64Array a: into.WriteByte(8); into.WriteInt64(a.GetValue(i)!.Value); break;
            case StructArray s: // nested inputs (customer_mgmt): each field, in order
                into.WriteByte(9);
                foreach (var field in s.Fields)
                {
                    // Fields are already sliced to the struct's offset: index by the logical row.
                    Encode(field, i, into);
                }

                break;
            case ListArray l:
                into.WriteByte(10);
                into.WriteInt64(l.GetValueLength(i));
                for (int k = l.ValueOffsets[i], end = k + l.GetValueLength(i); k < end; k++)
                {
                    Encode(l.Values, k, into);
                }

                break;
            default:
                throw new NotSupportedException($"tpcdigate: no digest encoding for {array.GetType().Name}");
        }
    }

    /// <summary>A minimal growable byte buffer (no per-row allocation).</summary>
    private sealed class ArrayBufferWriter(int capacity)
    {
        private byte[] _buffer = new byte[capacity];
        private int _length;

        public ReadOnlySpan<byte> Written => _buffer.AsSpan(0, _length);

        public void Clear() => _length = 0;

        public void Write(ReadOnlySpan<byte> bytes)
        {
            Ensure(bytes.Length);
            bytes.CopyTo(_buffer.AsSpan(_length));
            _length += bytes.Length;
        }

        public void WriteByte(byte value)
        {
            Ensure(1);
            _buffer[_length++] = value;
        }

        public void WriteInt128(Int128 value)
        {
            Ensure(16);
            System.Buffers.Binary.BinaryPrimitives.WriteInt128LittleEndian(_buffer.AsSpan(_length), value);
            _length += 16;
        }

        public void WriteInt64(long value)
        {
            Ensure(8);
            System.Buffers.Binary.BinaryPrimitives.WriteInt64LittleEndian(_buffer.AsSpan(_length), value);
            _length += 8;
        }

        private void Ensure(int more)
        {
            if (_length + more > _buffer.Length)
            {
                System.Array.Resize(ref _buffer, Math.Max(_buffer.Length * 2, _length + more));
            }
        }
    }

    // Batches 2 and 3 are held back as each staging table's _pending/<version>.json; a batch
    // becomes visible when its commit is copied into _delta_log (as the batch loader's append would).
    internal static void RewindPendingCommits(string staging)
    {
        foreach (var table in Directory.GetDirectories(staging))
        {
            var pending = Path.Combine(table, "_pending");
            if (!Directory.Exists(pending))
            {
                continue;
            }

            foreach (var p in Directory.GetFiles(pending, "*.json"))
            {
                var target = Path.Combine(table, "_delta_log", Path.GetFileName(p));
                if (File.Exists(target))
                {
                    File.Delete(target);
                }
            }
        }
    }

    internal static void PromotePendingCommits(string staging, int version)
    {
        var name = version.ToString("D20", CultureInfo.InvariantCulture) + ".json";
        var promoted = 0;
        foreach (var table in Directory.GetDirectories(staging))
        {
            var pending = Path.Combine(table, "_pending", name);
            if (File.Exists(pending))
            {
                File.Copy(pending, Path.Combine(table, "_delta_log", name), overwrite: true);
                promoted++;
            }
        }

        if (promoted == 0)
        {
            throw new InvalidDataException($"tpcdigate: no staging table has a pending commit {name}: is staging/ multi-version?");
        }
    }

    // Peak RSS of this process: getrusage's ru_maxrss is bytes on macOS, KiB on Linux.
    internal static double PeakRssGiB()
    {
        if (!OperatingSystem.IsMacOS() && !OperatingSystem.IsLinux())
        {
            return Process.GetCurrentProcess().PeakWorkingSet64 / (double)(1L << 30);
        }

        var usage = new RUsage();
        if (GetRUsage(0, ref usage) != 0)
        {
            return 0;
        }

        var bytes = OperatingSystem.IsMacOS() ? usage.MaxRss : usage.MaxRss * 1024;
        return bytes / (double)(1L << 30);
    }

    [StructLayout(LayoutKind.Sequential)]
    private struct RUsage
    {
        public long UTimeSec;
        public long UTimeUsec;
        public long STimeSec;
        public long STimeUsec;
        public long MaxRss;
        public long IxRss;
        public long IdRss;
        public long IsRss;
        public long MinFlt;
        public long MajFlt;
        public long NSwap;
        public long InBlock;
        public long OuBlock;
        public long MsgSnd;
        public long MsgRcv;
        public long NSignals;
        public long NvCsw;
        public long NivCsw;
    }

    [DllImport("libc", EntryPoint = "getrusage")]
    private static extern int GetRUsage(int who, ref RUsage usage);

    private static void WriteBaseline(string path, Baseline baseline)
    {
        Directory.CreateDirectory(Path.GetDirectoryName(Path.GetFullPath(path))!);
        File.WriteAllText(path, JsonSerializer.Serialize(baseline, Json) + "\n");
        Console.WriteLine($"Baseline written to {Path.GetFullPath(path)}");
    }

    private static string? CurrentCommit(string baselinePath)
    {
        var sha = Environment.GetEnvironmentVariable("GITHUB_SHA");
        if (!string.IsNullOrEmpty(sha))
        {
            return sha;
        }

        var head = BevGate.Git("rev-parse HEAD");
        if (head is null)
        {
            return null;
        }

        var baseline = Path.GetFullPath(baselinePath);
        var top = BevGate.Git("rev-parse --show-toplevel");
        var dirty = BevGate.Git("status --porcelain")?
            .Split('\n', StringSplitOptions.RemoveEmptyEntries)
            .Select(line => line.Length > 3 ? line[3..].Trim('"') : line)
            .Any(rel => top is null || !string.Equals(
                Path.GetFullPath(Path.Combine(top, rel)), baseline, StringComparison.Ordinal)) ?? false;
        return dirty ? head + "+dirty" : head;
    }

    private static int Compare(Baseline pinned, Baseline measured)
    {
        var lines = new List<string>();
        var failures = 0;

        void Fail(string what, string detail)
        {
            failures++;
            lines.Add($"| {what} | {detail} |");
            Console.WriteLine($"::error title=TPC-DI gold output::{what}: {detail}. If intended, re-baseline (docs/benchmarks-tpcdi-gate.md).");
        }

        if (pinned.Workers != measured.Workers)
        {
            Fail("workers", $"baseline {pinned.Workers}, but the program deployed on {measured.Workers}" +
                (measured.Run?.SerialFallback is { } why ? $" (serial fallback: {why})" : ""));
        }

        // Inputs first: a dataset that changed says nothing about the engine.
        var inputFailures = 0;
        foreach (var t in pinned.Inputs.Keys.Union(measured.Inputs.Keys).Order(StringComparer.Ordinal))
        {
            pinned.Inputs.TryGetValue(t, out var b);
            measured.Inputs.TryGetValue(t, out var m);
            if (b is null || m is null)
            {
                Fail($"input {t}", b is null ? "NEW (not in baseline)" : "MISSING");
                inputFailures++;
            }
            else if (b.Rows != m.Rows || b.Hash != m.Hash || !b.RowsByBatch.SequenceEqual(m.RowsByBatch))
            {
                Fail($"input {t}", $"INPUT CHANGED: rows by batch {string.Join("/", b.RowsByBatch)} → {string.Join("/", m.RowsByBatch)}, " +
                    $"hash {b.Hash} → {m.Hash}");
                inputFailures++;
            }
        }

        var viewFailures = 0;
        for (var i = 0; i < Math.Max(pinned.Batches.Count, measured.Batches.Count); i++)
        {
            var bb = i < pinned.Batches.Count ? pinned.Batches[i] : null;
            var mb = i < measured.Batches.Count ? measured.Batches[i] : null;
            var batch = (bb ?? mb)!.Batch;
            var views = (bb?.Views.Keys ?? Enumerable.Empty<string>()).Union(mb?.Views.Keys ?? Enumerable.Empty<string>()).Order(StringComparer.Ordinal);
            foreach (var v in views)
            {
                ViewDigest? b = null, m = null;
                bb?.Views.TryGetValue(v, out b);
                mb?.Views.TryGetValue(v, out m);
                if (b is null || m is null)
                {
                    Fail($"batch {batch} {v}", b is null ? "NEW (not in baseline)" : "MISSING");
                    viewFailures++;
                    continue;
                }

                if (b.Rows == m.Rows && b.Hash == m.Hash
                    && b.Columns.Count == m.Columns.Count
                    && b.Columns.All(c => m.Columns.TryGetValue(c.Key, out var mc) && mc == c.Value))
                {
                    continue;
                }

                var changed = b.Columns.Keys.Union(m.Columns.Keys).Order(StringComparer.Ordinal)
                    .Where(c => !b.Columns.TryGetValue(c, out var x) || !m.Columns.TryGetValue(c, out var y) || x != y)
                    .Select(c => b.Columns.TryGetValue(c, out var x) && m.Columns.TryGetValue(c, out var y) && x.Type != y.Type
                        ? $"{c} ({x.Type} → {y.Type})"
                        : !b.Columns.ContainsKey(c) ? $"{c} (new)" : !m.Columns.ContainsKey(c) ? $"{c} (gone)" : c)
                    .ToList();
                Fail($"batch {batch} {v}",
                    $"OUTPUT CHANGED: rows {b.Rows:N0} → {m.Rows:N0}; " +
                    (changed.Count == 0 ? "every column's values match, the rows pair them differently" : "columns: " + string.Join(", ", changed)));
                viewFailures++;
            }
        }

        var summary = new List<string>
        {
            $"### TPC-DI gold gate: {(failures == 0 ? "pass" : $"{failures} difference(s)")}",
            "",
            $"SF=3, batches 1–{Batches}, W={measured.Workers}. Baseline: .NET {pinned.Runtime ?? "?"} {pinned.Architecture ?? "?"}" +
            $"{(pinned.Commit is null ? "" : $" @ {pinned.Commit[..Math.Min(7, pinned.Commit.Length)]}")}, ivm-bench " +
            $"{pinned.IvmBenchCommit?[..Math.Min(7, pinned.IvmBenchCommit.Length)] ?? "?"}; measured: .NET {measured.Runtime} {measured.Architecture}. " +
            $"Inputs: {measured.Inputs.Count} tables, {(inputFailures == 0 ? "all match" : $"{inputFailures} differ")}. " +
            $"Outputs: {measured.Batches.Sum(b => b.Views.Count)} view digests, {(viewFailures == 0 ? "all match" : $"{viewFailures} differ")}.",
            "",
            $"Batch seconds {string.Join(" / ", measured.Run!.BatchSeconds.Select(s => s.ToString("F1", CultureInfo.InvariantCulture)))}, " +
            $"ticks {string.Join(" / ", measured.Run.BatchTicks)}, peak RSS {measured.Run.PeakRssGiB:F2} GiB (not gated).",
            "",
        };
        if (lines.Count > 0)
        {
            summary.Add("| What | Difference |");
            summary.Add("|:--|:--|");
            summary.AddRange(lines);
        }

        var text = string.Join('\n', summary) + "\n";
        Console.WriteLine();
        Console.WriteLine(text);
        var stepSummary = Environment.GetEnvironmentVariable("GITHUB_STEP_SUMMARY");
        if (!string.IsNullOrEmpty(stepSummary))
        {
            File.AppendAllText(stepSummary, text);
        }

        return failures == 0 ? 0 : 1;
    }
}
