// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Buffers.Binary;
using System.Diagnostics;
using System.Globalization;
using System.Net;
using System.Net.Sockets;
using System.Text;
using Apache.Arrow.Ipc;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.DependencyInjection;
using Clast.DatabaseDecimal.Values;
using DbspNet.Core.Algebra;
using DbspNet.Core.Circuit;
using DbspNet.Core.Collections;
using DbspNet.Persistence;
using DbspNet.Persistence.Blocks;
using DbspNet.Persistence.Runs;
using DbspNet.Sql.Plan;
using DbspNet.Sql.TypeSystem;

namespace DbspNet.Benchmarks;

/// <summary>
/// I3.1 and I7.1 (docs/design-distributed.md §6.3): what real codecs send for the rows exchanges
/// carry, how fast they encode and decode on one core, and what a loopback TCP round trip costs
/// against handing the bucket over in memory. I3.2 (§6.4): the same loopback over one HTTP/2 stream
/// (Kestrel and HttpClient, cleartext h2c), the stand-in for D3(b). Input: the buckets <c>DBSPNET_EXCHANGE_CAPTURE</c>
/// saved (worker 0's, every exchange, every tick).
/// </summary>
/// <remarks>
/// <para>Usage: <c>exchangecodec &lt;captureDir&gt; [runs=5] [outDir=captureDir] [--loopback-only] [--frames-only]</c>.
/// Writes <c>sizes.csv</c> (bytes per tick, exchange and codec; deterministic), <c>timing.csv</c>
/// (every run), <c>loopback.csv</c> (every loopback run: wall, process CPU and allocated bytes) and
/// prints a summary. <c>--loopback-only</c> skips the codec timing and the hash share (sizes and the
/// lossless check still run).</para>
/// <para>Codecs. <c>block</c>: the flat trace block (<see cref="BlockWriter"/>, an Arrow IPC record-batch
/// message written by hand: row columns, <c>__weight</c>, <c>__hash</c>), decoded by the direct header
/// read (<see cref="TraceBlock"/>). <c>arrow</c>: the run codec (<see cref="ArrowZSetTraceCodec"/>), the
/// same columns through Apache.Arrow's builders, <see cref="ArrowStreamWriter"/> and
/// <see cref="ArrowStreamReader"/>. Each raw, LZ4 and zstd level 1 (<see cref="BlockCompression"/>,
/// the whole message as one unit, as run files store it). A bucket's schema message is not counted:
/// a connection sends each exchange's schema once. Bytes a bucket carries beside its rows
/// (<c>RangeRankOp</c>'s route nets, 16 per worker, to every destination) are in the estimate and are
/// added uncompressed to every codec's size; a bucket of nets alone has no rows to encode.</para>
    /// <para><c>--frames-only</c> compares <c>block</c> with <c>frames</c>, the codec an exchange has
/// (<see cref="BucketCodec"/>): the same blocks cut into checksummed frames in pooled buffers, checked in full when they are
/// read, and rebuilt as the bucket they were.</para>
/// <para>The capture directory must hold one capture file: exchange ids restart in each circuit.</para>
/// <para>Rows are typed from their cells (the capture does not record SQL types): a DECIMAL as
/// DECIMAL(38,0), which has the same 16-byte layout as any precision.</para>
/// </remarks>
internal static class ExchangeCodecBenchmark
{
    private sealed record Bucket(
        int Ordinal, long Tick, int Exchange, string Label, int From, int To, int Part, long Estimate, long Raw, StructuralRow[] Rows, long[] Weights)
    {
        public Shape? Shape { get; set; }

        public int[] Hashes { get; } = Rows.Select(r => r.GetHashCode()).ToArray();
    }

    private sealed class Shape
    {
        public required Schema Schema { get; init; }

        public required BlockSchema Block { get; init; }

        public required ArrowZSetTraceCodec Arrow { get; init; }

        public required byte[] ArrowSchemaMessage { get; init; }

        public required StructuralRow[] EmptyValues { get; set; }
    }

    private enum Family
    {
        Block,
        Arrow,
    }

    private sealed record Variant(string Name, Family Family, BlockCodec Codec);

    private static readonly Variant[] Variants =
    [
        new("block", Family.Block, BlockCodec.None),
        new("block+lz4", Family.Block, BlockCodec.Lz4),
        new("block+zstd", Family.Block, BlockCodec.Zstd),
        new("arrow", Family.Arrow, BlockCodec.None),
        new("arrow+lz4", Family.Arrow, BlockCodec.Lz4),
        new("arrow+zstd", Family.Arrow, BlockCodec.Zstd),
    ];

    public static int Run(string[] args)
    {
        if (args.Length < 2)
        {
            Console.Error.WriteLine("usage: exchangecodec <captureDir> [runs=5] [outDir=captureDir] [--loopback-only] [--frames-only]");
            return 2;
        }

        var loopbackOnly = args.Contains("--loopback-only");
        var framesOnly = args.Contains("--frames-only");
        args = [.. args.Where(a => a is not ("--loopback-only" or "--frames-only"))];

        var dir = args[1];
        var runs = args.Length > 2 ? int.Parse(args[2], CultureInfo.InvariantCulture) : 5;
        if (runs < 1)
        {
            Console.Error.WriteLine($"exchangecodec: runs must be at least 1, not {runs}");
            return 2;
        }
        var outDir = args.Length > 3 ? args[3] : dir;
        Directory.CreateDirectory(outDir);

        var sw = Stopwatch.StartNew();
        var (buckets, unknown, wrapped) = Load(dir);
        Console.WriteLine($"loaded {buckets.Count:N0} buckets, {buckets.Sum(b => (long)b.Rows.Length):N0} rows, " +
            $"estimate {buckets.Sum(b => b.Estimate) / 1048576.0:N1} MiB in {sw.Elapsed.TotalSeconds:N1} s; " +
            $"{unknown} buckets with unknown cells skipped; {wrapped} non-row keys");

        var skipped = AssignShapes(buckets);
        var usable = buckets.Where(b => b.Shape is not null).ToList();
        var rawOnly = buckets.Where(b => b.Rows.Length == 0).ToList();
        Console.WriteLine($"{usable.Count:N0} buckets have a block layout; {rawOnly.Count:N0} carry only raw bytes ({rawOnly.Sum(b => b.Raw):N0}); " +
            $"{skipped.Count} exchange shapes have no block layout: {string.Join(", ", skipped)}");

        if (framesOnly)
        {
            Frames(usable, runs);
            return 0;
        }

        // Sizes (deterministic) and a lossless check, once per variant.
        var sizes = new long[Variants.Length][];
        for (var v = 0; v < Variants.Length; v++)
        {
            sizes[v] = new long[usable.Count];
            for (var i = 0; i < usable.Count; i++)
            {
                var b = usable[i];
                var (stored, raw) = Encode(Variants[v], b);
                sizes[v][i] = stored.Length + b.Raw;
                var (rows, weights) = Decode(Variants[v], b.Shape!, stored, raw);
                Check(Variants[v], b, rows, weights);
            }
        }

        // The two families write the same Arrow message; check that once.
        WriteSizes(Path.Combine(outDir, "sizes.csv"), usable, sizes, rawOnly);
        SummarizeSizes(usable, sizes, rawOnly);

        if (loopbackOnly)
        {
            Loopback(usable, runs, outDir);
            return 0;
        }

        // Timing: every variant, every run, all buckets, one core.
        var timing = new StringBuilder("run,variant,class,buckets,rows,estimate,wire,encode_ns,decode_ns,encode_alloc,decode_alloc\n");
        var classes = new (string Name, Func<Bucket, bool> In)[]
        {
            ("all", _ => true),
            ("small(<1K rows)", b => b.Rows.Length < 1024),
            ("medium(1K-64K)", b => b.Rows.Length is >= 1024 and < 65536),
            ("large(>=64K)", b => b.Rows.Length >= 65536),
        };
        var results = new Dictionary<(string Variant, string Class), List<(double EncNs, double DecNs, long EncAlloc, long DecAlloc)>>();
        for (var run = 0; run < runs; run++)
        {
            foreach (var variant in Variants)
            {
                // Start each arm on a collected heap, so one arm's garbage does not pause the next.
                GC.Collect();
                GC.WaitForPendingFinalizers();
                var enc = new long[usable.Count];
                var dec = new long[usable.Count];
                var encAlloc = new long[usable.Count];
                var decAlloc = new long[usable.Count];
                for (var i = 0; i < usable.Count; i++)
                {
                    var b = usable[i];
                    var a0 = GC.GetAllocatedBytesForCurrentThread();
                    var t0 = Stopwatch.GetTimestamp();
                    var (stored, raw) = Encode(variant, b);
                    var t1 = Stopwatch.GetTimestamp();
                    var a1 = GC.GetAllocatedBytesForCurrentThread();
                    var (rows, _) = Decode(variant, b.Shape!, stored, raw);
                    var t2 = Stopwatch.GetTimestamp();
                    var a2 = GC.GetAllocatedBytesForCurrentThread();
                    GC.KeepAlive(rows);
                    enc[i] = t1 - t0;
                    dec[i] = t2 - t1;
                    encAlloc[i] = a1 - a0;
                    decAlloc[i] = a2 - a1;
                }

                foreach (var (name, inClass) in classes)
                {
                    long e = 0, d = 0, ea = 0, da = 0, rows = 0, est = 0, wire = 0;
                    var n = 0;
                    var vi = Array.IndexOf(Variants, variant);
                    for (var i = 0; i < usable.Count; i++)
                    {
                        if (!inClass(usable[i]))
                        {
                            continue;
                        }

                        n++;
                        e += enc[i];
                        d += dec[i];
                        ea += encAlloc[i];
                        da += decAlloc[i];
                        rows += usable[i].Rows.Length;
                        est += usable[i].Estimate;
                        wire += sizes[vi][i];
                    }

                    var encNs = e * 1e9 / Stopwatch.Frequency;
                    var decNs = d * 1e9 / Stopwatch.Frequency;
                    timing.Append(CultureInfo.InvariantCulture,
                        $"{run},{variant.Name},{name},{n},{rows},{est},{wire},{encNs:F0},{decNs:F0},{ea},{da}\n");
                    if (!results.TryGetValue((variant.Name, name), out var list))
                    {
                        results[(variant.Name, name)] = list = [];
                    }

                    list.Add((encNs, decNs, ea, da));
                }
            }
        }

        File.WriteAllText(Path.Combine(outDir, "timing.csv"), timing.ToString());
        SummarizeTiming(usable, sizes, results, classes.Select(c => c.Name).ToArray(), classes.Select(c => c.In).ToArray());

        HashShare(usable, runs);

        // I7.1: loopback against in-memory handover.
        Loopback(usable, runs, outDir);
        return 0;
    }

    // ---- The exchange's own codec ----------------------------------------------------------

    private static void Frames(List<Bucket> usable, int runs)
    {
        var buckets = new List<(Bucket Bucket, ChunkedList<KeyValuePair<StructuralRow, Z64>> List, BucketCodec Codec)>();
        var codecs = new Dictionary<string, BucketCodec>(StringComparer.Ordinal);
        foreach (var b in usable)
        {
            var list = new ChunkedList<KeyValuePair<StructuralRow, Z64>>();
            for (var i = 0; i < b.Rows.Length; i++)
            {
                list.Add(new(b.Rows[i], new Z64(b.Weights[i])));
            }

            // One codec per layout, as a port has one for its exchange.
            if (!codecs.TryGetValue(b.Shape!.Block.Id, out var codec))
            {
                codecs[b.Shape.Block.Id] = codec = new BucketCodec(b.Label, new SectionFormat(ExchangeRowFormat.TryCreate(b.Shape.Schema)!));
            }

            buckets.Add((b, list, codec));
        }

        var classes = new (string Name, Func<Bucket, bool> In)[]
        {
            ("all", _ => true),
            ("<1K rows", b => b.Rows.Length < 1024),
            ("1K-64K", b => b.Rows.Length is >= 1024 and < 65536),
            (">=64K", b => b.Rows.Length >= 65536),
        };
        var results = new Dictionary<(string Arm, string Class), List<double[]>>();
        for (var run = -1; run < runs; run++) // the first warms up and checks
        {
            foreach (var arm in new[] { "block", "frames" })
            {
                GC.Collect();
                GC.WaitForPendingFinalizers();
                var totals = classes.Select(_ => new double[6]).ToArray(); // rows, bytes, encode, decode, allocated by each
                foreach (var (b, list, codec) in buckets)
                {
                    var frames = new List<ExchangeFrame>();
                    byte[] stored = [];
                    var raw = 0;
                    var a0 = GC.GetAllocatedBytesForCurrentThread();
                    var t0 = Stopwatch.GetTimestamp();
                    if (arm == "block")
                    {
                        (stored, raw) = Encode(Variants[0], b);
                    }
                    else
                    {
                        codec.Encode(list, list.Count, frames.Add);
                    }

                    var t1 = Stopwatch.GetTimestamp();
                    var a1 = GC.GetAllocatedBytesForCurrentThread();
                    long bytes;
                    if (arm == "block")
                    {
                        bytes = stored.Length;
                        var (rows, weights) = Decode(Variants[0], b.Shape!, stored, raw);
                        GC.KeepAlive(rows);
                    }
                    else
                    {
                        bytes = 0;
                        var decoder = codec.NewDecoder();
                        foreach (var frame in frames)
                        {
                            bytes += frame.Memory.Length;
                            decoder.Add(frame.Memory);
                            frame.Dispose();
                        }

                        var back = decoder.Finish(out _);
                        if (run < 0 && !back.SequenceEqual(list))
                        {
                            throw new InvalidOperationException($"{b.Label}: a bucket did not come back equal");
                        }
                    }

                    var t2 = Stopwatch.GetTimestamp();
                    var a2 = GC.GetAllocatedBytesForCurrentThread();
                    for (var c = 0; c < classes.Length; c++)
                    {
                        if (classes[c].In(b))
                        {
                            var t = totals[c];
                            t[0] += b.Rows.Length;
                            t[1] += bytes + b.Raw;
                            t[2] += (t1 - t0) * 1e9 / Stopwatch.Frequency;
                            t[3] += (t2 - t1) * 1e9 / Stopwatch.Frequency;
                            t[4] += a1 - a0;
                            t[5] += a2 - a1;
                        }
                    }
                }

                for (var c = 0; run >= 0 && c < classes.Length; c++)
                {
                    var key = (arm, classes[c].Name);
                    if (!results.TryGetValue(key, out var list))
                    {
                        results[key] = list = [];
                    }

                    list.Add(totals[c]);
                }
            }
        }

        Console.WriteLine("\narm     class       B/row   encode ns/row        decode ns/row        alloc B/row (encode, decode)");
        foreach (var ((arm, name), list) in results)
        {
            double[] Sorted(int i) => [.. list.Select(t => t[i] / t[0]).Order()];
            var (e, d) = (Sorted(2), Sorted(3));
            Console.WriteLine(string.Create(CultureInfo.InvariantCulture,
                $"{arm,-7} {name,-10} {list[0][1] / list[0][0],6:F1}   {e[e.Length / 2],4:F0} [{e[0]:F0}-{e[^1]:F0}]   {d[d.Length / 2],4:F0} [{d[0]:F0}-{d[^1]:F0}]   {Sorted(4)[runs / 2]:F0}, {Sorted(5)[runs / 2]:F0}"));
        }
    }

    // ---- Loading ----------------------------------------------------------------------------

    private static (List<Bucket> Buckets, int Unknown, long Wrapped) Load(string dir)
    {
        var buckets = new List<Bucket>();
        var unknown = 0;
        long wrapped = 0;
        var files = Directory.GetFiles(dir, "capture-*.bin");
        if (files.Length != 1)
        {
            throw new InvalidDataException($"{dir} holds {files.Length} capture files; give one circuit's capture alone (exchange ids restart in each circuit)");
        }

        foreach (var file in files)
        {
            using var stream = new BufferedStream(File.OpenRead(file), 1 << 20);
            using var r = new BinaryReader(stream, Encoding.UTF8);
            if (Encoding.ASCII.GetString(r.ReadBytes(4)) != "DBXC" || r.ReadInt32() != 2)
            {
                throw new InvalidDataException($"{file}: not an exchange capture (version 2)");
            }

            var pending = new List<Bucket>();
            var ordinal = 0;
            while (stream.Position < stream.Length)
            {
                var kind = (char)r.ReadByte();
                switch (kind)
                {
                    case 'S':
                        var tick = r.ReadInt64();
                        foreach (var p in pending)
                        {
                            buckets.Add(p with { Ordinal = ordinal, Tick = tick });
                        }

                        pending.Clear();
                        ordinal++;
                        break;
                    case 'U':
                        r.ReadInt32();
                        r.ReadString();
                        r.ReadString();
                        unknown++;
                        break;
                    case 'B':
                        var exchange = r.ReadInt32();
                        var label = r.ReadString();
                        var from = r.ReadInt32();
                        var to = r.ReadInt32();
                        var part = r.ReadInt32();
                        var estimate = r.ReadInt64();
                        var raw = r.ReadInt64();
                        var n = r.ReadInt32();
                        var rows = new StructuralRow[n];
                        var weights = new long[n];
                        for (var i = 0; i < n; i++)
                        {
                            var cell = ReadCell(r);
                            if (cell is StructuralRow row)
                            {
                                rows[i] = row;
                            }
                            else
                            {
                                rows[i] = new StructuralRow(cell);
                                wrapped++;
                            }

                            weights[i] = r.ReadInt64();
                        }

                        pending.Add(new Bucket(-1, -1, exchange, label, from, to, part, estimate, raw, rows, weights));
                        break;
                    default:
                        throw new InvalidDataException($"{file}: unknown record '{kind}' at {stream.Position - 1}");
                }
            }
        }

        return (buckets, unknown, wrapped);
    }

    private static object? ReadCell(BinaryReader r)
    {
        var tag = (ExchangeCapture.CellTag)r.ReadByte();
        switch (tag)
        {
            case ExchangeCapture.CellTag.Null: return null;
            case ExchangeCapture.CellTag.Bool: return r.ReadBoolean();
            case ExchangeCapture.CellTag.Byte: return r.ReadByte();
            case ExchangeCapture.CellTag.Int16: return r.ReadInt16();
            case ExchangeCapture.CellTag.Int32: return r.ReadInt32();
            case ExchangeCapture.CellTag.Int64: return r.ReadInt64();
            case ExchangeCapture.CellTag.Float32: return r.ReadSingle();
            case ExchangeCapture.CellTag.Float64: return r.ReadDouble();
            case ExchangeCapture.CellTag.Decimal: return r.ReadDecimal();
            case ExchangeCapture.CellTag.String: return r.ReadString();
            case ExchangeCapture.CellTag.Bytes: return r.ReadBytes(r.ReadInt32());
            case ExchangeCapture.CellTag.DateTime: return DateTime.FromBinary(r.ReadInt64());
            case ExchangeCapture.CellTag.TimeSpan: return new TimeSpan(r.ReadInt64());
            case ExchangeCapture.CellTag.Row:
                var cells = new object?[r.ReadInt32()];
                for (var i = 0; i < cells.Length; i++)
                {
                    cells[i] = ReadCell(r);
                }

                return new StructuralRow(cells);
            case ExchangeCapture.CellTag.Utf8: return Utf8String.FromBytes(r.ReadBytes(r.ReadInt32()));
            case ExchangeCapture.CellTag.Decimal128:
                return new Decimal128(BinaryPrimitives.ReadInt128LittleEndian(r.ReadBytes(16)));
            case ExchangeCapture.CellTag.Date32: return new Date32(r.ReadInt32());
            case ExchangeCapture.CellTag.Time64: return new Time64(r.ReadInt64());
            case ExchangeCapture.CellTag.Timestamp: return new Timestamp(r.ReadInt64());
            case ExchangeCapture.CellTag.Interval: return new Interval(r.ReadInt32(), r.ReadInt64());
            default: throw new InvalidDataException($"unknown cell tag {(byte)tag}");
        }
    }

    // One row schema per (exchange, part), typed from the cells of all its buckets. Null when a
    // column's cells disagree or have no block encoding.
    private static List<string> AssignShapes(List<Bucket> buckets)
    {
        var skipped = new List<string>();
        foreach (var group in buckets.Where(b => b.Rows.Length > 0).GroupBy(b => (b.Exchange, b.Part)))
        {
            var width = group.First().Rows[0].Count;
            var types = new SqlType?[width];
            var ok = true;
            foreach (var b in group)
            {
                foreach (var row in b.Rows)
                {
                    if (row.Count != width)
                    {
                        ok = false;
                        break;
                    }

                    for (var c = 0; c < width && ok; c++)
                    {
                        if (row[c] is not { } cell)
                        {
                            continue;
                        }

                        SqlType? t = cell switch
                        {
                            int => new SqlIntegerType(true),
                            long => new SqlBigintType(true),
                            float => new SqlRealType(true),
                            double => new SqlDoubleType(true),
                            bool => new SqlBooleanType(true),
                            Utf8String => new SqlVarcharType(null, true),
                            Decimal128 => new SqlDecimalType(38, 0, true),
                            Date32 => new SqlDateType(true),
                            Time64 => new SqlTimeType(true),
                            Timestamp => new SqlTimestampType(true),
                            _ => null,
                        };
                        if (t is null || (types[c] is { } seen && seen != t))
                        {
                            ok = false;
                        }

                        types[c] ??= t;
                    }
                }
            }

            var label = $"{group.Key.Exchange}:{group.First().Label}";
            if (!ok)
            {
                skipped.Add(label);
                continue;
            }

            // A column that is null throughout: any type; VARCHAR costs only its offsets.
            var schema = new Schema([.. types.Select((t, c) => new SchemaColumn($"c{c}", t ?? new SqlVarcharType(null, true)))]);
            var block = BlockSchema.TryCreate(schema, Schema.Empty);
            if (block is null)
            {
                skipped.Add(label);
                continue;
            }

            var arrow = CodecInterning.RowCodec(schema);
            using var ms = new MemoryStream();
            using (var w = new ArrowStreamWriter(ms, arrow.RunSchema, leaveOpen: true))
            {
                w.WriteStart();
            }

            var shape = new Shape
            {
                Schema = schema,
                Block = block,
                Arrow = arrow,
                ArrowSchemaMessage = ms.ToArray(),
                EmptyValues = [],
            };
            foreach (var b in group)
            {
                b.Shape = shape;
            }
        }

        return skipped;
    }

    // ---- Codecs -----------------------------------------------------------------------------

    private static readonly StructuralRow EmptyRow = new();

    [ThreadStatic]
    private static MemoryStream? t_arrowBuffer;

    /// <summary>A bucket encoded and compressed as it would go on the wire (an exact array), and its
    /// uncompressed message length.</summary>
    private static (byte[] Stored, int Raw) Encode(Variant variant, Bucket b)
    {
        var shape = b.Shape!;
        var n = b.Rows.Length;
        ReadOnlyMemory<byte> message;
        if (variant.Family == Family.Block)
        {
            if (shape.EmptyValues.Length < n)
            {
                shape.EmptyValues = Enumerable.Repeat(EmptyRow, Math.Max(n, shape.EmptyValues.Length * 2)).ToArray();
            }

            message = shape.Block.Encode(b.Rows, shape.EmptyValues, b.Weights, b.Hashes, n).Message;
        }
        else
        {
            using var batch = shape.Arrow.EncodeBlock(b.Rows, b.Weights, b.Hashes, n);
            var ms = t_arrowBuffer ??= new MemoryStream();
            ms.SetLength(0);
            using (var w = new ArrowStreamWriter(ms, shape.Arrow.RunSchema, leaveOpen: true))
            {
                w.WriteRecordBatch(batch);
                message = ms.GetBuffer().AsMemory(shape.ArrowSchemaMessage.Length, (int)ms.Position - shape.ArrowSchemaMessage.Length);
            }
        }

        var stored = BlockCompression.Compress(message, variant.Codec);
        try
        {
            // The wire's codec byte would say which; a block a codec cannot shrink goes raw.
            return (stored.Data.ToArray(), stored.Codec == BlockCodec.None ? -message.Length : message.Length);
        }
        finally
        {
            stored.Release();
        }
    }

    /// <summary>Decode a stored bucket (raw &lt; 0: stored uncompressed, -raw bytes).</summary>
    private static (StructuralRow[] Rows, long[] Weights) Decode(Variant variant, Shape shape, byte[] stored, int raw)
    {
        byte[] message;
        if (raw < 0)
        {
            message = stored;
        }
        else
        {
            message = new byte[raw];
            BlockCompression.Decompress(variant.Codec, stored, message);
        }

        if (variant.Family == Family.Block)
        {
            var block = TraceBlock.TryParseHeader(shape.Block, message) ?? shape.Block.Adopt(message);
            var n = block.Count;
            var rows = new StructuralRow[n];
            var weights = new long[n];
            for (var i = 0; i < n; i++)
            {
                rows[i] = block.Key(i);
                weights[i] = block.Weight(i);
            }

            return (rows, weights);
        }
        else
        {
            var stream = new byte[shape.ArrowSchemaMessage.Length + message.Length];
            shape.ArrowSchemaMessage.CopyTo(stream, 0);
            message.CopyTo(stream, shape.ArrowSchemaMessage.Length);
            using var reader = new ArrowStreamReader(new ReadOnlyMemory<byte>(stream));
            using var batch = reader.ReadNextRecordBatch();
            var entries = shape.Arrow.DecodeEntries(batch);
            var rows = new StructuralRow[entries.Length];
            var weights = new long[entries.Length];
            for (var i = 0; i < entries.Length; i++)
            {
                rows[i] = entries[i].Row;
                weights[i] = entries[i].Weight;
            }

            return (rows, weights);
        }
    }

    private static void Check(Variant variant, Bucket b, StructuralRow[] rows, long[] weights)
    {
        if (rows.Length != b.Rows.Length)
        {
            throw new InvalidOperationException($"{variant.Name}: exchange {b.Exchange} decoded {rows.Length} rows, sent {b.Rows.Length}");
        }

        for (var i = 0; i < rows.Length; i++)
        {
            if (!rows[i].Equals(b.Rows[i]) || weights[i] != b.Weights[i])
            {
                throw new InvalidOperationException($"{variant.Name}: exchange {b.Exchange} row {i} decoded as {rows[i]} x{weights[i]}, sent {b.Rows[i]} x{b.Weights[i]}");
            }
        }
    }

    // ---- Reports ----------------------------------------------------------------------------

    // A raw-only bucket (index -1) has its raw bytes as every codec's size.
    private static long Size(long[][] sizes, int v, (Bucket B, int I) x) => x.I < 0 ? x.B.Raw : sizes[v][x.I];

    private static void WriteSizes(string path, List<Bucket> usable, long[][] sizes, List<Bucket> rawOnly)
    {
        var sb = new StringBuilder("ordinal,tick,exchange,label,buckets,rows,estimate," + string.Join(',', Variants.Select(v => v.Name)) + "\n");
        var all = usable.Select((b, i) => (B: b, I: i)).Concat(rawOnly.Select(b => (B: b, I: -1)));
        foreach (var g in all.GroupBy(x => (x.B.Ordinal, x.B.Tick, x.B.Exchange, x.B.Label)).OrderBy(g => g.Key.Ordinal).ThenBy(g => g.Key.Exchange))
        {
            sb.Append(CultureInfo.InvariantCulture, $"{g.Key.Ordinal},{g.Key.Tick},{g.Key.Exchange},{g.Key.Label},{g.Count()},{g.Sum(x => x.B.Rows.Length)},{g.Sum(x => x.B.Estimate)}");
            for (var v = 0; v < Variants.Length; v++)
            {
                sb.Append(CultureInfo.InvariantCulture, $",{g.Sum(x => Size(sizes, v, x))}");
            }

            sb.Append('\n');
        }

        File.WriteAllText(path, sb.ToString());
    }

    private static void SummarizeSizes(List<Bucket> usable, long[][] sizes, List<Bucket> rawOnly)
    {
        var rows = usable.Sum(b => (long)b.Rows.Length);
        var rawBytes = rawOnly.Sum(b => b.Raw);
        var est = usable.Sum(b => b.Estimate) + rawBytes;
        Console.WriteLine();
        Console.WriteLine($"sizes: {usable.Count:N0} buckets, {rows:N0} rows, estimate {est / 1048576.0:N1} MiB ({(double)est / rows:N1} B/row)");
        Console.WriteLine("variant      MiB      B/row   x estimate");
        for (var v = 0; v < Variants.Length; v++)
        {
            var bytes = sizes[v].Sum() + rawBytes;
            Console.WriteLine($"{Variants[v].Name,-11} {bytes / 1048576.0,8:N1} {(double)bytes / rows,8:N1} {(double)bytes / est,8:N3}");
        }

        Console.WriteLine($"(includes {rawBytes:N0} bytes of buckets with no rows, sent raw)");
    }

    private static void SummarizeTiming(
        List<Bucket> usable, long[][] sizes, Dictionary<(string Variant, string Class), List<(double EncNs, double DecNs, long EncAlloc, long DecAlloc)>> results,
        string[] classNames, Func<Bucket, bool>[] classIn)
    {
        Console.WriteLine();
        Console.WriteLine("timing, one core: median [min-max] over runs; MB/s are 10^6 bytes of WIRE bytes (estimate bytes in parentheses)");
        for (var c = 0; c < classNames.Length; c++)
        {
            var idx = Enumerable.Range(0, usable.Count).Where(i => classIn[c](usable[i])).ToArray();
            if (idx.Length == 0)
            {
                continue;
            }

            long rows = idx.Sum(i => (long)usable[i].Rows.Length);
            long est = idx.Sum(i => usable[i].Estimate);
            Console.WriteLine($"-- {classNames[c]}: {idx.Length:N0} buckets, {rows:N0} rows, estimate {est / 1048576.0:N1} MiB");
            Console.WriteLine("variant      enc ns/row        dec ns/row        enc MB/s wire (est)    dec MB/s wire (est)    enc B/row dec B/row");
            for (var v = 0; v < Variants.Length; v++)
            {
                var wire = idx.Sum(i => sizes[v][i]);
                var list = results[(Variants[v].Name, classNames[c])];
                var enc = list.Select(x => x.EncNs).Order().ToArray();
                var dec = list.Select(x => x.DecNs).Order().ToArray();
                var med = (double[] a) => a[a.Length / 2];
                Console.WriteLine(
                    $"{Variants[v].Name,-11} {med(enc) / rows,6:N1} [{enc[0] / rows:N1}-{enc[^1] / rows:N1}]" +
                    $"  {med(dec) / rows,6:N1} [{dec[0] / rows:N1}-{dec[^1] / rows:N1}]" +
                    $"  {wire * 1e3 / med(enc),8:N0} ({est * 1e3 / med(enc),6:N0})" +
                    $"       {wire * 1e3 / med(dec),8:N0} ({est * 1e3 / med(dec),6:N0})" +
                    $"       {(double)list[0].EncAlloc / rows,6:N1} {(double)list[0].DecAlloc / rows,6:N1}");
            }
        }
    }

    // How much of a decode is the row hash: a decoded row hashes its cells in its constructor, though
    // the block carries every row's hash (__hash), which a receiver could adopt instead.
    private static void HashShare(List<Bucket> usable, int runs)
    {
        var rows = usable.Sum(b => (long)b.Rows.Length);
        var cells = usable.Select(b => b.Rows.Select(r => Enumerable.Range(0, r.Count).Select(c => r[c]).ToArray()).ToArray()).ToArray();
        var hashed = new double[runs];
        var adopted = new double[runs];
        long sink = 0;
        for (var run = 0; run < runs; run++)
        {
            GC.Collect();
            var t0 = Stopwatch.GetTimestamp();
            for (var i = 0; i < usable.Count; i++)
            {
                foreach (var c in cells[i])
                {
                    sink += new StructuralRow(c).GetHashCode();
                }
            }

            var t1 = Stopwatch.GetTimestamp();
            for (var i = 0; i < usable.Count; i++)
            {
                var hashes = usable[i].Hashes;
                for (var j = 0; j < cells[i].Length; j++)
                {
                    sink += new StructuralRow(cells[i][j], hashes[j]).GetHashCode();
                }
            }

            var t2 = Stopwatch.GetTimestamp();
            hashed[run] = (t1 - t0) * 1e9 / Stopwatch.Frequency / rows;
            adopted[run] = (t2 - t1) * 1e9 / Stopwatch.Frequency / rows;
        }

        GC.KeepAlive(sink);
        Array.Sort(hashed);
        Array.Sort(adopted);
        Console.WriteLine();
        Console.WriteLine($"row construction from decoded cells, ns/row median [min-max]: hashing the cells {hashed[runs / 2]:N1} [{hashed[0]:N1}-{hashed[^1]:N1}], " +
            $"adopting the shipped hash {adopted[runs / 2]:N1} [{adopted[0]:N1}-{adopted[^1]:N1}]");
    }

    // ---- I7.1 loopback ----------------------------------------------------------------------

    private static void Loopback(List<Bucket> usable, int runs, string outDir)
    {
        var rows = usable.Sum(b => (long)b.Rows.Length);
        var est = usable.Sum(b => b.Estimate);
        var arms = new List<(string Name, Func<Measured> Run)>
        {
            ("in-memory handover", () => InMemory(usable)),
            ("loopback bytes only (pre-encoded block)", () => Tcp(usable, Variants[0], preEncoded: true)),
        };
        foreach (var v in Variants.Where(v => v.Family == Family.Block || v.Codec == BlockCodec.None))
        {
            arms.Add(($"loopback {v.Name}", () => Tcp(usable, v, preEncoded: false)));
        }

        // I3.2: the same frames over one HTTP/2 stream instead of a bare TCP connection.
        // Default settings, then Kestrel's flow-control windows and frame size raised (Http2Window).
        foreach (var tuned in new[] { false, true })
        {
            var prefix = tuned ? "http2 tuned" : "http2";
            arms.Add(($"{prefix} bytes only (pre-encoded block)", () => Http2(usable, Variants[0], preEncoded: true, tuned)));
            foreach (var v in Variants.Where(v => v.Family == Family.Block))
            {
                arms.Add(($"{prefix} {v.Name}", () => Http2(usable, v, preEncoded: false, tuned)));
            }
        }

        Console.WriteLine();
        Console.WriteLine($"loopback (I7.1, I3.2): one connection on 127.0.0.1 (TCP, or one HTTP/2 stream over h2c), one sender and one receiver, {usable.Count:N0} buckets, {rows:N0} rows, estimate {est / 1048576.0:N1} MiB");
        Console.WriteLine("The receiver reads every row's hash (a gather inserts each row into a hash builder; a decoded row hashes afresh).");
        Console.WriteLine("CPU is the whole process's user+system time while the clock runs (both ends, GC included); allocation is every thread's.");
        Console.WriteLine($"http2 tuned: Kestrel's connection and stream windows {Http2Window / 1048576} MiB, frames up to {Http2Frame / 1024} KiB (defaults: 1 MiB, 768 KiB, 16 KiB).");
        Console.WriteLine("arm                                         s median [min-max]     ns/row   est MB/s  cpu ns/row  alloc B/row");
        var csv = new StringBuilder("run,arm,rows,estimate,seconds,cpu_seconds,allocated_bytes\n");
        foreach (var (name, run) in arms)
        {
            var times = new double[runs];
            var cpu = new double[runs];
            var alloc = new long[runs];
            for (var r = 0; r < runs; r++)
            {
                GC.Collect();
                GC.WaitForPendingFinalizers();
                (times[r], cpu[r], alloc[r]) = run();
                csv.Append(CultureInfo.InvariantCulture, $"{r},{name},{rows},{est},{times[r]:F4},{cpu[r]:F4},{alloc[r]}\n");
            }

            Array.Sort(times);
            Array.Sort(cpu);
            Array.Sort(alloc);
            var med = times[runs / 2];
            Console.WriteLine($"{name,-43} {med,6:N3} [{times[0]:N3}-{times[^1]:N3}]  {med * 1e9 / rows,8:N1} {est / med / 1e6,9:N0}" +
                $"  {cpu[runs / 2] * 1e9 / rows,10:N1}  {(double)alloc[runs / 2] / rows,11:N1}");
        }

        File.WriteAllText(Path.Combine(outDir, "loopback.csv"), csv.ToString());
    }

    /// <summary>Wall seconds, process CPU seconds and bytes allocated (every thread) over one arm's
    /// clock: set-up before the clock starts (pre-encoding, listening, connecting) is left out.</summary>
    private readonly record struct Measured(double Seconds, double Cpu, long Alloc);

    private readonly struct Meter
    {
        private readonly long _start;
        private readonly double _cpu;
        private readonly long _alloc;

        private Meter(long start, double cpu, long alloc)
        {
            _start = start;
            _cpu = cpu;
            _alloc = alloc;
        }

        public static Meter Start()
        {
            var cpu = ProcessCpuSeconds();
            var alloc = GC.GetTotalAllocatedBytes(precise: true);
            return new Meter(Stopwatch.GetTimestamp(), cpu, alloc);
        }

        public Measured Stop()
        {
            var seconds = Stopwatch.GetElapsedTime(_start).TotalSeconds;
            return new Measured(seconds, ProcessCpuSeconds() - _cpu, GC.GetTotalAllocatedBytes(precise: true) - _alloc);
        }

        private static double ProcessCpuSeconds()
        {
            using var p = Process.GetCurrentProcess();
            return p.TotalProcessorTime.TotalSeconds;
        }
    }

    private static Measured InMemory(List<Bucket> usable)
    {
        var channel = System.Threading.Channels.Channel.CreateUnbounded<Bucket?>(new() { SingleReader = true, SingleWriter = true });
        long sink = 0;
        var meter = Meter.Start();
        var receiver = Task.Run(async () =>
        {
            while (await channel.Reader.ReadAsync().ConfigureAwait(false) is { } b)
            {
                foreach (var row in b.Rows)
                {
                    sink += row.GetHashCode();
                }
            }
        });
        foreach (var b in usable)
        {
            channel.Writer.TryWrite(b);
        }

        channel.Writer.TryWrite(null);
        receiver.GetAwaiter().GetResult();
        var measured = meter.Stop();
        GC.KeepAlive(sink);
        return measured;
    }

    private static Measured Tcp(List<Bucket> usable, Variant variant, bool preEncoded)
    {
        // Pre-encoded: the transport alone, every bucket's bytes ready before the clock starts.
        var ready = preEncoded ? usable.Select(b => Encode(variant, b)).ToArray() : null;
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var port = ((IPEndPoint)listener.LocalEndpoint).Port;
        using var client = new TcpClient { NoDelay = true };
        var accept = listener.AcceptTcpClientAsync();
        client.Connect(IPAddress.Loopback, port);
        using var server = accept.GetAwaiter().GetResult();
        server.NoDelay = true;

        long sink = 0;
        var meter = Meter.Start();
        var receiver = new Thread(() =>
        {
            var input = server.GetStream();
            Span<byte> header = stackalloc byte[12];
            while (true)
            {
                input.ReadExactly(header);
                var length = BinaryPrimitives.ReadInt32LittleEndian(header);
                if (length < 0)
                {
                    break;
                }

                var raw = BinaryPrimitives.ReadInt32LittleEndian(header[4..]);
                var b = usable[BinaryPrimitives.ReadInt32LittleEndian(header[8..])];
                var stored = new byte[length];
                input.ReadExactly(stored);
                if (preEncoded)
                {
                    sink += stored.Length;
                    continue;
                }

                var (rows, _) = Decode(variant, b.Shape!, stored, raw);
                foreach (var row in rows)
                {
                    sink += row.GetHashCode();
                }
            }
        });
        receiver.Start();

        var output = new BufferedStream(client.GetStream(), 1 << 16);
        Span<byte> frame = stackalloc byte[12];
        for (var i = 0; i < usable.Count; i++)
        {
            var (stored, raw) = ready?[i] ?? Encode(variant, usable[i]);
            BinaryPrimitives.WriteInt32LittleEndian(frame, stored.Length);
            BinaryPrimitives.WriteInt32LittleEndian(frame[4..], raw);
            BinaryPrimitives.WriteInt32LittleEndian(frame[8..], i);
            output.Write(frame);
            output.Write(stored);
        }

        BinaryPrimitives.WriteInt32LittleEndian(frame, -1);
        output.Write(frame);
        output.Flush();
        receiver.Join();
        var measured = meter.Stop();
        GC.KeepAlive(sink);
        listener.Stop();
        return measured;
    }

    // ---- I3.2 HTTP/2 ------------------------------------------------------------------------

    /// <summary>
    /// The TCP arm's frames, sent as the body of one HTTP/2 request (one long-lived stream, as a
    /// client-streaming call would use): HttpClient sends, Kestrel receives and decodes. Cleartext
    /// h2c with prior knowledge, no TLS (the TCP arm has none either); default window and frame sizes,
    /// or, tuned, Kestrel's receive windows and largest frame raised. The connection is opened before
    /// the clock starts, by a request the server answers at once.
    /// </summary>
    private const int Http2Window = 32 << 20;
    private const int Http2Frame = 1 << 20;

    private static Measured Http2(List<Bucket> usable, Variant variant, bool preEncoded, bool tuned)
    {
        var ready = preEncoded ? usable.Select(b => Encode(variant, b)).ToArray() : null;
        long sink = 0;
        var builder = WebApplication.CreateEmptyBuilder(new WebApplicationOptions());
        builder.WebHost.UseKestrelCore().ConfigureKestrel(o =>
        {
            o.Listen(IPAddress.Loopback, 0, l => l.Protocols = HttpProtocols.Http2);
            o.Limits.MaxRequestBodySize = null;
            o.Limits.MinRequestBodyDataRate = null;
            if (tuned)
            {
                o.Limits.Http2.InitialConnectionWindowSize = Http2Window;
                o.Limits.Http2.InitialStreamWindowSize = Http2Window;
                o.Limits.Http2.MaxFrameSize = Http2Frame;
            }
        });
        using var app = builder.Build();
        app.Run(async ctx =>
        {
            if (ctx.Request.Method != HttpMethods.Post)
            {
                return;
            }

            var input = ctx.Request.Body;
            var header = new byte[12];
            while (true)
            {
                await input.ReadExactlyAsync(header).ConfigureAwait(false);
                var length = BinaryPrimitives.ReadInt32LittleEndian(header);
                if (length < 0)
                {
                    break;
                }

                var raw = BinaryPrimitives.ReadInt32LittleEndian(header.AsSpan(4));
                var b = usable[BinaryPrimitives.ReadInt32LittleEndian(header.AsSpan(8))];
                var stored = new byte[length];
                await input.ReadExactlyAsync(stored).ConfigureAwait(false);
                if (preEncoded)
                {
                    sink += stored.Length;
                    continue;
                }

                var (rows, _) = Decode(variant, b.Shape!, stored, raw);
                foreach (var row in rows)
                {
                    sink += row.GetHashCode();
                }
            }
        });
        app.StartAsync().GetAwaiter().GetResult();
        try
        {
            var address = app.Services.GetRequiredService<IServer>().Features.Get<IServerAddressesFeature>()!.Addresses.Single();
            using var handler = new SocketsHttpHandler();
            using var http = new HttpClient(handler)
            {
                BaseAddress = new Uri(address),
                DefaultRequestVersion = HttpVersion.Version20,
                DefaultVersionPolicy = HttpVersionPolicy.RequestVersionExact,
                Timeout = Timeout.InfiniteTimeSpan,
            };
            using (var warm = http.GetAsync("/").GetAwaiter().GetResult())
            {
                warm.EnsureSuccessStatusCode();
            }

            var meter = Meter.Start();
            using var request = new HttpRequestMessage(HttpMethod.Post, "/")
            {
                Version = HttpVersion.Version20,
                VersionPolicy = HttpVersionPolicy.RequestVersionExact,
                Content = new FramesContent(usable, variant, ready),
            };
            using var response = http.SendAsync(request, HttpCompletionOption.ResponseHeadersRead).GetAwaiter().GetResult();
            response.EnsureSuccessStatusCode();
            var measured = meter.Stop();
            GC.KeepAlive(sink);
            return measured;
        }
        finally
        {
            app.StopAsync().GetAwaiter().GetResult();
        }
    }

    /// <summary>A request body of the TCP arm's frames (a 12-byte header: stored length, raw length,
    /// bucket index; then the stored bytes), through the same 64 KiB buffer, ending with length -1.</summary>
    private sealed class FramesContent(List<Bucket> usable, Variant variant, (byte[] Stored, int Raw)[]? ready) : HttpContent
    {
        protected override async Task SerializeToStreamAsync(Stream stream, TransportContext? context)
        {
            var output = new BufferedStream(stream, 1 << 16);
            var frame = new byte[12];
            for (var i = 0; i < usable.Count; i++)
            {
                var (stored, raw) = ready?[i] ?? Encode(variant, usable[i]);
                BinaryPrimitives.WriteInt32LittleEndian(frame, stored.Length);
                BinaryPrimitives.WriteInt32LittleEndian(frame.AsSpan(4), raw);
                BinaryPrimitives.WriteInt32LittleEndian(frame.AsSpan(8), i);
                await output.WriteAsync(frame).ConfigureAwait(false);
                await output.WriteAsync(stored).ConfigureAwait(false);
            }

            BinaryPrimitives.WriteInt32LittleEndian(frame, -1);
            await output.WriteAsync(frame).ConfigureAwait(false);
            await output.FlushAsync().ConfigureAwait(false);
        }

        protected override bool TryComputeLength(out long length)
        {
            length = -1;
            return false;
        }
    }
}
