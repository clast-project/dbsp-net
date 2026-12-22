// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
// The golden checkpoint corpus (docs/persistence.md, "Format compatibility"; docs/design-robustness.md,
// Phase 2). This file is the RECIPE: the programs, their inputs, and how each entry's store is written.
// A generation in tests/checkpoint-corpus/ was written by this recipe at that generation's formats,
// and CheckpointCorpusTests restores it and continues against an oracle computed from the same
// recipe. So:
//
//   NEVER CHANGE RECIPE 1. An old generation's bytes and the oracle that judges them both come from
//   it; an edit here silently changes what the old bytes are compared against. To cover a new shape,
//   add an entry or a recipe 2 (generation.json records the recipe each generation used).
//
// Inputs come from integer arithmetic only (no System.Random, no floating-point maths beyond exact
// division by a power of two), so the oracle cannot drift with the runtime.
using System.Globalization;
using DbspNet.Connectors.Abstractions;
using DbspNet.Core.Algebra;
using DbspNet.Core.Collections;
using DbspNet.Core.IO;
using DbspNet.Core.Operators.Stateful.Blocks;
using DbspNet.Persistence;
using DbspNet.Persistence.Blocks;
using DbspNet.Persistence.IO;
using DbspNet.Persistence.IO.Local;
using DbspNet.Persistence.Runs;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Plan;
using DbspNet.Sql.TypeSystem;
using DbspNet.Tests.Connectors;
using SqlSchema = DbspNet.Sql.Plan.Schema;

namespace DbspNet.Tests.Persistence.Corpus;

/// <summary>One corpus entry: a store written one way (see <see cref="CheckpointCorpus.Entries"/>).</summary>
/// <param name="Name">Directory name under the generation.</param>
/// <param name="Program">"mixed" or "window" (snapshot kinds), "journal" or "mixed" (wal).</param>
/// <param name="Kind">"snapshot" (one checkpoint), "incremental" (two, the second extending the
/// first's run chains), "journal" (a snapshot plus journaled batches past it), "wal" (a snapshot plus
/// WAL segments past it).</param>
/// <param name="Workers">1 for serial, else a parallel program of this many workers.</param>
/// <param name="Runs">Run layout (true) or stream layout (false).</param>
/// <param name="Codec">Run block codec for serial writes: "zstd", "lz4" or "none".</param>
internal sealed record CorpusEntry(string Name, string Program, string Kind, int Workers = 1, bool Runs = true, string Codec = "zstd")
{
    public override string ToString() => Name;
}

/// <summary>The recipe and the writer of the golden checkpoint corpus.</summary>
internal static class CheckpointCorpus
{
    /// <summary>The recipe this file implements. Recorded in each generation's <c>generation.json</c>.</summary>
    public const int Recipe = 1;

    /// <summary>
    /// The release stamp entries are written and restored under, in place of the build's own
    /// (docs/persistence.md, "Format compatibility"): a generation is written by one commit and read by
    /// every later one, and its bytes must not depend on which. That a real stamp is checked is
    /// StateVersioningTests' concern.
    /// </summary>
    public const string Stamp = "commit corpus";

    /// <summary>Corpus root, relative to the repository root.</summary>
    public const string RootRelative = "tests/checkpoint-corpus";

    public static readonly CorpusEntry[] Entries =
    [
        new("serial-runs", "mixed", "snapshot"),
        new("serial-runs-lz4", "mixed", "snapshot", Codec: "lz4"),
        new("serial-runs-none", "mixed", "snapshot", Codec: "none"),
        new("serial-runs-incremental", "mixed", "incremental"),
        new("serial-stream", "mixed", "snapshot", Runs: false),
        new("parallel-runs", "mixed", "snapshot", Workers: 3),
        new("parallel-stream", "mixed", "snapshot", Workers: 3, Runs: false),
        new("window-blocksets", "window", "snapshot"),
        new("journal", "journal", "journal"),
        new("wal", "mixed", "wal"),
    ];

    /// <summary>The persisted formats this build writes, by the name generation.json uses.</summary>
    public static SortedDictionary<string, int> CurrentFormats() => new(StringComparer.Ordinal)
    {
        ["block_set"] = BlockedTraceCheckpoint.BlockSetVersion,
        ["journal"] = TickJournal.FormatVersion,
        ["parallel_manifest"] = ParallelSnapshotManifest.CurrentSchemaVersion,
        ["run_file"] = RunFile.FormatVersion,
        ["snapshot_manifest"] = SnapshotManifest.CurrentSchemaVersion,
        ["wal_manifest"] = WalManifest.CurrentSchemaVersion,
    };

    /// <summary>
    /// Whether this build reads <paramref name="format"/> at <paramref name="version"/>: what each
    /// format's reader accepts. The policy (docs/persistence.md, "Format compatibility") is a floor on
    /// this: until the first tagged release, the version this build writes; after it, that and the one
    /// before. A version not read must be refused with <see cref="RefusalText"/>, never read as damage.
    /// </summary>
    public static bool Reads(string format, int version) => format switch
    {
        "run_file" => version >= RunFile.OldestReadableVersion && version <= RunFile.FormatVersion,
        _ => version == CurrentFormats()[format],
    };

    /// <summary>
    /// The snapshot pointer (<c>current.txt</c>) has no version of its own: it was first sealed with
    /// snapshot manifest 7, and an unsealed one is refused. Whether a generation's pointers are read.
    /// </summary>
    public static bool ReadsPointer(IReadOnlyDictionary<string, int> formats) => formats["snapshot_manifest"] >= 7;

    /// <summary>What every refusal of a version this build does not read tells the operator.</summary>
    public const string RefusalText = "start the program from empty state";

    /// <summary>A generation's name: each format's version, in a fixed order (see <see cref="Revisions"/>).</summary>
    public static string GenerationName(IReadOnlyDictionary<string, int> formats) => string.Create(
        CultureInfo.InvariantCulture,
        $"m{formats["snapshot_manifest"]}-p{formats["parallel_manifest"]}-r{formats["run_file"]}-b{formats["block_set"]}-j{formats["journal"]}-w{formats["wal_manifest"]}");

    /// <summary>
    /// The directory names under <paramref name="corpusRoot"/> of the generations at <paramref name="formats"/>,
    /// oldest first: the formats' name, then <c>name.2</c>, <c>name.3</c>, … A later one is a revision: the same
    /// formats, written after the engine began to plan or compile a recipe program differently.
    /// </summary>
    public static List<string> Revisions(string corpusRoot, IReadOnlyDictionary<string, int> formats)
    {
        var found = new List<string>();
        for (var name = GenerationName(formats); Directory.Exists(Path.Combine(corpusRoot, name)); name = RevisionName(formats, found.Count + 1))
        {
            found.Add(name);
        }

        return found;
    }

    private static string RevisionName(IReadOnlyDictionary<string, int> formats, int revision) =>
        revision == 1 ? GenerationName(formats) : string.Create(CultureInfo.InvariantCulture, $"{GenerationName(formats)}.{revision}");

    /// <summary>
    /// The snapshot manifests of the entry at <paramref name="entryDir"/> whose plan, operator or schema
    /// fingerprint is not what this build writes for the same entry: a restore may refuse the entry for them.
    /// </summary>
    public static async Task<List<string>> MovedFingerprintsAsync(CorpusEntry entry, string entryDir)
    {
        var onDisk = new LocalTableFileSystem(entryDir);
        var written = await WriteEntryAsync(entry);
        var fresh = new InMemoryTableFileSystem();
        var moved = new List<string>();
        foreach (var (path, bytes) in written)
        {
            if (!path.EndsWith("/" + Snapshot.ManifestFile, StringComparison.Ordinal) || path == WalDir + "/" + Snapshot.ManifestFile)
            {
                continue; // the WAL's own manifest is not a snapshot's
            }

            await fresh.WriteAllBytesAsync(path, bytes);
            var now = await SnapshotManifest.ReadAsync(fresh, path);
            var then = await SnapshotManifest.ReadAsync(onDisk, path);
            if ((now.PlanFingerprint, now.OperatorFingerprint, now.SchemaFingerprint) != (then.PlanFingerprint, then.OperatorFingerprint, then.SchemaFingerprint))
            {
                moved.Add(entry.Name + "/" + path);
            }
        }

        return moved;
    }

    // ---------------------------------------------------------------- programs and inputs (recipe 1)

    private static int H(int a, int b) => (int)(unchecked(((uint)a * 2654435761u) ^ ((uint)b * 40503u) ^ 0x9e3779b9u) % 1_000_003u);

    /// <summary>A program of the recipe: how to compile it and the input of each tick.</summary>
    public sealed class ProgramRecipe
    {
        public required string[] Sql { get; init; }

        public required string[] Views { get; init; }

        /// <summary>Ticks before the checkpoint, and in all.</summary>
        public required int Before { get; init; }

        public required int Total { get; init; }

        public required Func<IDisposable[]> Modes { get; init; }

        public required Action<Func<string, dynamic>, int> Push { get; init; }

        public HashSet<string> ViewSet => new(Views, StringComparer.Ordinal);

        public CompiledProgram Compile()
        {
            var modes = Modes();
            try
            {
                return SqlProgram.Compile(Sql, ViewSet, ArrowSqlSnapshotCodecs.Instance);
            }
            finally
            {
                Array.ForEach(modes, m => m.Dispose());
            }
        }

        public ParallelCompiledProgram CompileParallel(int workers)
        {
            var modes = Modes();
            try
            {
                if (!SqlProgram.TryCompileParallel(Sql, ViewSet, workers, out var p, ArrowSqlSnapshotCodecs.Instance))
                {
                    throw new InvalidOperationException("the corpus program did not compile parallel");
                }

                return p!;
            }
            finally
            {
                Array.ForEach(modes, m => m.Dispose());
            }
        }

        /// <summary>Every output view, rows sorted, after a tick.</summary>
        public string Digest(Func<string, ZSet<StructuralRow, Z64>> view) => string.Join(
            "\n",
            Views.Order(StringComparer.Ordinal).Select(v => v + ": " + string.Join("; ", view(v)
                .Select(e => string.Join("|", Enumerable.Range(0, e.Key.Count).Select(i => Cell(e.Key[i]))) + "#" + e.Value.Value.ToString(CultureInfo.InvariantCulture))
                .Order(StringComparer.Ordinal))));

        /// <summary>The digest after each tick of an uninterrupted serial run: the oracle.</summary>
        public List<string> Oracle()
        {
            var p = Compile();
            var digests = new List<string>();
            for (var t = 0; t < Total; t++)
            {
                Push(n => p.Table(n), t);
                p.Step();
                digests.Add(Digest(v => p.Outputs[v].CurrentView));
            }

            return digests;
        }
    }

    private static string Cell(object? v) => v switch
    {
        null => "<null>",
        double d => d.ToString("R", CultureInfo.InvariantCulture),
        IFormattable f => f.ToString(null, CultureInfo.InvariantCulture),
        _ => v.ToString() ?? "<null>",
    };

    // The mixed program: a block-held join, GROUP BY with exact and DOUBLE aggregates (the DOUBLE ones
    // persist their per-group state), DISTINCT and TOP-K. Key 0 is a giant group in the first ticks (a
    // run of several blocks); later ticks insert and delete around it.
    private static (int K, string? S, long X, double F) MixedRow(int tick, int i)
    {
        var h = H(tick, i);
        return tick < 2
            ? (0, "giant-" + tick.ToString(CultureInfo.InvariantCulture) + "-" + i.ToString(CultureInfo.InvariantCulture), h % 100, (h % 1000) / 8.0)
            : (1 + (h % 11), i % 7 == 0 ? null : "s" + tick.ToString(CultureInfo.InvariantCulture) + "-" + i.ToString(CultureInfo.InvariantCulture), h % 100, (h % 1000) / 8.0);
    }

    private static int MixedRows(int tick) => tick < 2 ? 90 : 16;

    public static readonly ProgramRecipe Mixed = new()
    {
        Sql =
        [
            "CREATE TABLE a (k INT NOT NULL, s VARCHAR, x BIGINT, f DOUBLE)",
            "CREATE TABLE b (k INT NOT NULL, t VARCHAR)",
            "CREATE VIEW j AS SELECT a.k, a.s, a.x, b.t FROM a JOIN b ON a.k = b.k",
            "CREATE VIEW g AS SELECT k, COUNT(*) AS n, SUM(x) AS sx, MAX(s) AS ms, SUM(f) AS sf, AVG(f) AS af FROM a GROUP BY k",
            "CREATE VIEW d AS SELECT DISTINCT t FROM b",
            "CREATE VIEW top AS SELECT k, x FROM a ORDER BY x DESC, k LIMIT 5",
        ],
        Views = ["j", "g", "d", "top"],
        Before = 6,
        Total = 10,
        Modes = () => [TraceBlocksMode.Use(join: true, freezeEntries: 16, blockEntries: 32)],
        Push = (table, tick) =>
        {
            for (var i = 0; i < MixedRows(tick); i++)
            {
                var r = MixedRow(tick, i);
                table("a").Insert(r.K, r.S, r.X, r.F);
            }

            if (tick > 0)
            {
                for (var i = 0; i < 4; i++)
                {
                    var r = MixedRow(tick - 1, i);
                    table("a").Delete(r.K, r.S, r.X, r.F);
                }
            }

            table("b").Insert(H(tick, 99) % 12, "t" + (H(tick, 98) % 3).ToString(CultureInfo.InvariantCulture));
            if (tick == 0)
            {
                table("b").Insert(0, "giant");
            }
        },
    };

    // The window program: window stores with large partitions held as chunks (block sets) and small
    // ones in the store's record. Tick 0 loads; later ticks touch a few partitions each.
    private const int Large = 6;   // partitions 0..5: 16 rows each, chunks of 4
    private const int Small = 24;  // partitions 100..123: 2 rows each

    public static readonly ProgramRecipe Window = new()
    {
        Sql =
        [
            "CREATE TABLE t (a INT NOT NULL, b INT NOT NULL)",
            "CREATE VIEW lg AS SELECT a, b, LAG(b) OVER (PARTITION BY a ORDER BY b) AS p FROM t",
            "CREATE VIEW rk AS SELECT a, b, RANK() OVER (PARTITION BY a ORDER BY b) AS r FROM t",
            "CREATE VIEW ws AS SELECT a, b, SUM(b) OVER (PARTITION BY a ORDER BY b RANGE BETWEEN 5 PRECEDING AND CURRENT ROW) AS s FROM t",
        ],
        Views = ["lg", "rk", "ws"],
        Before = 3,
        Total = 7,
        Modes = () => [TraceBlocksMode.Use(join: true, window: true), TraceBlocksMode.UseChunks(promoteRows: 8, chunkRows: 4)],
        Push = (table, tick) =>
        {
            if (tick == 0)
            {
                for (var a = 0; a < Large; a++)
                {
                    for (var b = 0; b < 16; b++)
                    {
                        table("t").Insert(a, ((a * 11) + (b * 7)) % 60);
                    }
                }

                for (var a = 100; a < 100 + Small; a++)
                {
                    table("t").Insert(a, a % 13);
                    table("t").Insert(a, (a % 17) + 20);
                }

                return;
            }

            // Tick 6 touches every partition.
            var touched = tick == 6 ? [.. Enumerable.Range(0, Large), .. Enumerable.Range(100, Small)] : new[] { tick % Large, 100 + (tick * 5 % Small) };
            foreach (var a in touched)
            {
                table("t").Insert(a, ((tick * 5) + a) % 60);
                if (a < Large)
                {
                    table("t").Delete(a, ((a * 11) + (tick * 7)) % 60); // a row tick 0 inserted (b = tick)
                }
            }
        },
    };

    public static ProgramRecipe ProgramNamed(string name) => name switch
    {
        "mixed" => Mixed,
        "window" => Window,
        _ => throw new ArgumentException("no snapshot program " + name, nameof(name)),
    };

    // The journal program runs through the connector runner: each batch makes source versions visible.
    public static readonly string[] JournalSql =
    [
        "CREATE TABLE t (a INT NOT NULL, b INT NOT NULL)",
        "CREATE TABLE u (a INT NOT NULL, c INT NOT NULL)",
        "CREATE VIEW totals AS SELECT a, SUM(b) AS s, COUNT(*) AS n FROM t GROUP BY a",
        "CREATE VIEW joined AS SELECT t.a, t.b, u.c FROM t JOIN u ON t.a = u.a",
    ];

    public static readonly string[] JournalViews = ["joined", "totals"];

    /// <summary>Batches run before the store is taken (a snapshot after batch 2, batch 3 journaled), and in all.</summary>
    public const int JournalBefore = 3;

    public const int JournalTotal = 6;

    private static List<(object?[] Row, long Weight)> V(params (int A, int X, long W)[] rows) =>
        [.. rows.Select(r => (new object?[] { r.A, r.X }, r.W))];

    // What each batch makes visible: (new t versions, new u versions). Batch 4 is idle.
    private static readonly (List<(object?[] Row, long Weight)>[] T, List<(object?[] Row, long Weight)>[] U)[] Schedule =
    [
        ([V((1, 10, 1), (2, 5, 1)), V((1, 20, 1))], [V((1, 100, 1))]),
        ([V((3, 7, 1))], []),
        ([V((2, 5, -1), (1, 1, 1))], [V((2, 200, 1)), V((3, 300, 1))]),
        ([V((3, 9, 1))], [V((1, 101, 1))]),
        ([], []),
        ([V((1, 10, -1), (4, 4, 1))], [V((4, 400, 1)), V((3, 300, -1))]),
    ];

    public static CheckpointPolicy JournalPolicy => new() { Journal = true, SnapshotEveryBatches = 2 };

    /// <summary>The sources' versions through <paramref name="batches"/> batches; the runner reads them by offset.</summary>
    public sealed class JournalFeed
    {
        private readonly List<IReadOnlyList<(object?[] Row, long Weight)>> _t = [];
        private readonly List<IReadOnlyList<(object?[] Row, long Weight)>> _u = [];

        public JournalFeed(int batches)
        {
            for (var i = 0; i < batches; i++)
            {
                Reveal(i);
            }
        }

        public void Reveal(int batch)
        {
            _t.AddRange(Schedule[batch].T);
            _u.AddRange(Schedule[batch].U);
        }

        private static SqlSchema SchemaOf(string second) =>
            new([new SchemaColumn("a", new SqlIntegerType(false)), new SchemaColumn(second, new SqlIntegerType(false))]);

        public List<IInputConnector> Connectors() =>
            [new FakeInputConnector("t", SchemaOf("b"), _t), new FakeInputConnector("u", SchemaOf("c"), _u)];
    }

    public static List<IOutputConnector> JournalOutputs() =>
        [.. JournalViews.Select(v => (IOutputConnector)new FakeOutputConnector(v, OutputMode.Truncate))];

    public static CompiledProgram CompileJournal() =>
        SqlProgram.Compile(JournalSql, new HashSet<string>(JournalViews, StringComparer.Ordinal), ArrowSqlSnapshotCodecs.Instance);

    public static string JournalDigest(CompiledProgram p) => string.Join(
        "\n",
        JournalViews.Select(v => v + ": " + string.Join("; ", p.Outputs[v].CurrentView
            .Select(e => string.Join("|", Enumerable.Range(0, e.Key.Count).Select(i => Cell(e.Key[i]))) + "#" + e.Value.Value.ToString(CultureInfo.InvariantCulture))
            .Order(StringComparer.Ordinal))));

    /// <summary>The journal program's digest and tick after each batch of an uninterrupted run.</summary>
    public static async Task<List<(string Digest, long Tick)>> JournalOracleAsync()
    {
        var feed = new JournalFeed(0);
        var p = CompileJournal();
        var r = await ProgramRunner.CreateAsync(p, feed.Connectors(), JournalOutputs());
        var after = new List<(string, long)>();
        for (var i = 0; i < JournalTotal; i++)
        {
            feed.Reveal(i);
            await r.RunBatchAsync();
            after.Add((JournalDigest(p), p.Circuit.TickCount));
        }

        return after;
    }

    // ---------------------------------------------------------------- writing an entry

    private static BlockCodec CodecOf(string codec) => codec switch
    {
        "zstd" => BlockCodec.Zstd,
        "lz4" => BlockCodec.Lz4,
        "none" => BlockCodec.None,
        _ => throw new ArgumentException("no codec " + codec, nameof(codec)),
    };

    /// <summary>Write <paramref name="entry"/>'s store, stamped <paramref name="writtenBy"/>; returns every file, by path.</summary>
    public static async Task<SortedDictionary<string, byte[]>> WriteEntryAsync(CorpusEntry entry, string writtenBy = Stamp)
    {
        BlockCache.Clear();
        using var stamp = EngineStamp.Use(writtenBy);
        using var compaction = RunCheckpoint.UseCompaction(false); // chains stay as written: no background merge
        using var layout = StateLayout.Use(entry.Runs);
        var fs = new InMemoryTableFileSystem();
        switch (entry.Kind)
        {
            case "snapshot" or "incremental" when entry.Workers == 1:
            {
                var recipe = ProgramNamed(entry.Program);
                var store = new SnapshotCheckpointStore(fs);
                var p = recipe.Compile();
                for (var t = 0; t < recipe.Before; t++)
                {
                    recipe.Push(n => p.Table(n), t);
                    p.Step();
                    if (entry.Kind == "incremental" && t == recipe.Before - 2) // one tick before the last: the base runs survive
                    {
                        await SaveSerialAsync(store, p, entry.Codec);
                        await CheckpointCleanup.WaitAsync(fs);
                    }
                }

                await SaveSerialAsync(store, p, entry.Codec);
                break;
            }

            case "snapshot":
            {
                var recipe = ProgramNamed(entry.Program);
                var store = new SnapshotCheckpointStore(fs);
                using var p = recipe.CompileParallel(entry.Workers);
                for (var t = 0; t < recipe.Before; t++)
                {
                    recipe.Push(n => p.Table(n), t);
                    p.Step();
                }

                await store.SaveAsync(p.Circuit, [], default);
                break;
            }

            case "journal":
            {
                var store = new SnapshotCheckpointStore(fs);
                var feed = new JournalFeed(0);
                var p = CompileJournal();
                var r = await ProgramRunner.CreateAsync(p, feed.Connectors(), JournalOutputs(), store, JournalPolicy);
                for (var i = 0; i < JournalBefore; i++)
                {
                    feed.Reveal(i);
                    await r.RunBatchAsync();
                }

                break;
            }

            case "wal":
            {
                var recipe = ProgramNamed(entry.Program);
                var p = recipe.Compile();
                await using (var wal = await WalRecorder.CreateAsync(p, new PrefixedTableFileSystem(fs, WalDir), new PrefixedTableFileSystem(fs, WalSnapshotDir)))
                {
                    for (var t = 0; t < recipe.Before; t++)
                    {
                        recipe.Push(n => p.Table(n), t);
                        await wal.StepAsync();
                        if (t == (recipe.Before / 2) - 1)
                        {
                            await wal.WriteSnapshotAsync();
                        }
                    }
                }

                break;
            }

            default:
                throw new ArgumentException("no entry kind " + entry.Kind, nameof(entry));
        }

        await CheckpointCleanup.WaitAsync(fs);
        var files = new SortedDictionary<string, byte[]>(StringComparer.Ordinal);
        await foreach (var e in fs.ListAsync(string.Empty))
        {
            files[e.Path] = await fs.ReadAllBytesAsync(e.Path);
        }

        return files;
    }

    /// <summary>The WAL entry's WAL store and snapshot store, under its directory.</summary>
    public const string WalDir = "wal";

    public const string WalSnapshotDir = "snapshots";

    private static async Task SaveSerialAsync(SnapshotCheckpointStore store, CompiledProgram p, string codec)
    {
        using var c = BlockCompression.Use(CodecOf(codec)); // per thread: serial writes only
        await store.SaveAsync(p.Circuit, [], default);
    }

    // ---------------------------------------------------------------- writing a generation

    /// <summary>
    /// Write the current generation under <paramref name="corpusRoot"/>: the first at these formats, or a
    /// revision when the fingerprints of the last one have moved. Refuses when neither is needed, unless
    /// <paramref name="force"/>, which rewrites the last one: a committed generation is frozen, since its
    /// bytes are what later builds must keep reading. Refuses with any <c>DBSPNET_*</c> variable set, which could change what is written.
    /// </summary>
    public static async Task<string> WriteGenerationAsync(string corpusRoot, bool force, TextWriter log)
    {
        var env = Environment.GetEnvironmentVariables().Keys.Cast<string>().Where(k => k.StartsWith("DBSPNET_", StringComparison.Ordinal)).Order(StringComparer.Ordinal).ToList();
        if (env.Count > 0)
        {
            throw new InvalidOperationException("unset these before writing the corpus (they can change what is written): " + string.Join(", ", env));
        }

        return await WriteRevisionAsync(corpusRoot, force, log);
    }

    /// <summary><see cref="WriteGenerationAsync"/> after its check of the environment.</summary>
    internal static async Task<string> WriteRevisionAsync(string corpusRoot, bool force, TextWriter log)
    {
        var formats = CurrentFormats();
        var revisions = Revisions(corpusRoot, formats);
        var name = RevisionName(formats, revisions.Count + 1);
        if (revisions is [.., var last])
        {
            if (force)
            {
                name = last;
                Directory.Delete(Path.Combine(corpusRoot, last), recursive: true);
            }
            else
            {
                var moved = new List<string>();
                foreach (var entry in Entries)
                {
                    moved.AddRange(await MovedFingerprintsAsync(entry, Path.Combine(corpusRoot, last, entry.Name)));
                }

                if (moved.Count == 0)
                {
                    throw new InvalidOperationException($"generation {last} exists, and its fingerprints are what this build writes; a committed generation is frozen (pass --force to rewrite it)");
                }

                log.WriteLine($"{last}: other fingerprints than this build's in {string.Join(", ", moved)}; writing {name} beside it");
            }
        }

        var dir = Path.Combine(corpusRoot, name);

        long total = 0;
        foreach (var entry in Entries)
        {
            var files = await WriteEntryAsync(entry);
            foreach (var (path, bytes) in files)
            {
                var file = Path.Combine(dir, entry.Name, path.Replace('/', Path.DirectorySeparatorChar));
                Directory.CreateDirectory(Path.GetDirectoryName(file)!);
                await File.WriteAllBytesAsync(file, bytes);
            }

            var size = files.Values.Sum(b => (long)b.Length);
            total += size;
            log.WriteLine(string.Create(CultureInfo.InvariantCulture, $"{name}/{entry.Name}: {files.Count} files, {size:N0} bytes"));
        }

        await File.WriteAllTextAsync(Path.Combine(dir, GenerationFile.FileName), GenerationFile.Describe(name, formats, Recipe));
        log.WriteLine(string.Create(CultureInfo.InvariantCulture, $"{name}: {Entries.Length} entries, {total:N0} bytes"));
        return dir;
    }
}
