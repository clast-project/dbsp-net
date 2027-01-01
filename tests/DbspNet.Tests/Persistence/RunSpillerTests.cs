// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
// Mid-batch spilling, S1a (docs/design-bounded-memory.md §5.9): once a freeze or merge leaves a run of
// at least the threshold without a file, the run is written to a scratch file and its blocks become
// file blocks the cache can evict. Required, on a join with a giant group (spanning blocks in memory):
//   1. every tick's output equals a twin that never spills, with nearly every body evicted;
//   2. spilled runs are file-backed; a checkpoint still writes its own copy and restores exactly;
//   3. a file is deleted once its run is gone, and nothing is left once the program is;
//   4. runs below the threshold are not spilled;
//   5. (§5.20) a file is deleted the moment its run is merged away, with no collection: on disk are
//      exactly the files the circuit's traces list; a lazy reader captured before the merge still
//      reads the merged-away files, and they go once the reader is collected;
//   6. a lease deletes on its last release, waits for live readers, and refuses a hold after delete;
//   7. the startup sweep removes the spill roots of dead processes only;
//   8. (§5.23) a freeze or merge whose output passes the threshold writes it to its file as it is built:
//      the run comes out file-backed (no rewrite after), reads, probes and merges on exactly as in
//      memory, retractions included, and its file is held and released like a spilled one;
//   9. (§5.24) a giant group's chain is written in pieces as it is built, never held whole: the group
//      becomes several file blocks, and every output is unchanged; and a streamed run's written
//      blocks are released to the cache as they are written, not held until its finish.
//  10. (§5.30) a checkpoint that rewrites spilled runs leaves the bodies it read to the cache.
using DbspNet.Core.Algebra;
using DbspNet.Core.Collections;
using DbspNet.Core.Operators.Stateful.Blocks;
using DbspNet.Persistence;
using DbspNet.Persistence.Blocks;
using DbspNet.Persistence.IO;
using DbspNet.Persistence.Runs;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Plan;
using DbspNet.Sql.TypeSystem;
using Xunit;

namespace DbspNet.Tests.Persistence;

[Collection(nameof(BlockedCheckpointTests))] // sets the process-wide cache budget and spiller
public class RunSpillerTests
{
    private static readonly string[] Sql =
    [
        "CREATE TABLE a (k INT NOT NULL, s VARCHAR, x BIGINT)",
        "CREATE TABLE b (k INT NOT NULL, t VARCHAR)",
        "CREATE VIEW j AS SELECT a.k, a.s, a.x, b.t FROM a JOIN b ON a.k = b.k",
    ];

    private static readonly HashSet<string> Views = new(["j"], StringComparer.Ordinal);

    private static CompiledProgram Compile()
    {
        using var mode = TraceBlocksMode.Use(join: true, freezeEntries: 16, blockEntries: 64);
        return SqlProgram.Compile(Sql, Views, ArrowSqlSnapshotCodecs.Instance);
    }

    // Key 0 is a giant group in the first ticks; later ticks insert and delete around it.
    private static void Tick(CompiledProgram p, int tick)
    {
        var rng = new Random(tick);
        for (var i = 0; i < (tick < 3 ? 400 : 40); i++)
        {
            var giant = tick < 3;
            p.Table("a").Insert(giant ? 0 : rng.Next(1, 12), (giant ? new string('g', 100) : "s") + tick + "-" + i, (long)rng.Next(100));
        }

        if (tick > 0)
        {
            var old = new Random(tick - 1);
            for (var i = 0; i < 6; i++)
            {
                var giant = tick - 1 < 3;
                p.Table("a").Delete(giant ? 0 : old.Next(1, 12), (giant ? new string('g', 100) : "s") + (tick - 1) + "-" + i, (long)old.Next(100));
            }
        }

        p.Table("b").Insert(rng.Next(0, 12), "t" + rng.Next(3));
        if (tick == 0)
        {
            p.Table("b").Insert(0, "giant");
        }

        p.Step();
    }

    private static string Digest(CompiledProgram p) =>
        string.Join("; ", p.Outputs["j"].CurrentView
            .Select(e => string.Join("|", Enumerable.Range(0, 4).Select(i => FormattableString.Invariant($"{e.Key[i]}"))) + "#" + e.Value.Value)
            .Order(StringComparer.Ordinal));

    private static BlockedIndexedTrace Left(CompiledProgram p) =>
        p.Circuit.Operators.OfType<BlockedJoinOp>().Single().LeftTrace;

    private static int FilesIn(string dir) => Directory.GetFiles(dir, "*.run").Length;

    // Twin digests per tick, computed with nothing installed.
    private static List<string> TwinDigests(int ticks)
    {
        var twin = Compile();
        var digests = new List<string>();
        for (var tick = 0; tick < ticks; tick++)
        {
            Tick(twin, tick);
            digests.Add(Digest(twin));
        }

        return digests;
    }

    private static async Task WithSpillerAsync(long minBytes, Func<RunSpiller, string, Task> body)
    {
        using var layout = StateLayout.Use(true);
        var savedBudget = BlockCache.Budget;
        var savedSpiller = BlockAccess.Spiller;
        var dir = Path.Combine(Path.GetTempPath(), "dbspnet-runspiller-test-" + Guid.NewGuid().ToString("N"));
        var spiller = new RunSpiller(dir, minBytes);
        BlockCache.Budget = 1; // every admitted body is evicted at once
        BlockAccess.Spiller = spiller;
        try
        {
            await body(spiller, dir);
        }
        finally
        {
            BlockAccess.Spiller = savedSpiller;
            BlockCache.Budget = savedBudget;
            BlockCache.Clear();
            TestDirectory.Delete(dir);
        }
    }

    [Fact]
    public async Task Spilled_runs_are_file_backed_and_change_no_output()
    {
        const int Ticks = 24;
        var expected = TwinDigests(Ticks);
        await WithSpillerAsync(0, async (spiller, dir) =>
        {
            var runs0 = Interlocked.Read(ref RunSpiller.Runs);
            var p = Compile();
            for (var tick = 0; tick < Ticks; tick++)
            {
                Tick(p, tick);
                Assert.Equal(expected[tick], Digest(p));

                // Every run the trace holds has a file, and its blocks are file blocks.
                Assert.All(Left(p).Runs, r =>
                {
                    Assert.NotNull(r.Persisted);
                    Assert.All(r.Blocks, b => Assert.IsType<LazyTraceBlock>(b));
                });
            }

            Assert.True(Interlocked.Read(ref RunSpiller.Runs) > runs0);

            // Files of runs merged away go once their runs are collected; the live ones stay.
            GC.Collect();
            GC.WaitForPendingFinalizers();
            spiller.Sweep();
            Assert.Equal(spiller.Files, FilesIn(dir));
            Assert.True(spiller.Files >= Left(p).Runs.Count);

            // A checkpoint writes its own copy of every run; the restore matches and goes on matching.
            var fs = new InMemoryTableFileSystem();
            await Snapshot.WriteAsync(p.Circuit, fs, retainCount: 1);
            var restored = Compile();
            await Snapshot.ReadAsync(restored.Circuit, fs);
            Assert.Equal(Digest(p), Digest(restored));
            Tick(p, Ticks);
            Tick(restored, Ticks);
            Assert.Equal(Digest(p), Digest(restored));

            // Once the programs are gone, so are their files.
            p = null!;
            restored = null!;
            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();
            spiller.Sweep();
            Assert.Equal(0, spiller.Files);
            Assert.Equal(0, FilesIn(dir));
        });
    }

    [Fact]
    public async Task A_checkpoint_of_spilled_runs_holds_none_of_their_bodies()
    {
        // §5.30: a checkpoint rewrites a spilled run into its own store by reading each block from the spill
        // file. Those bodies must stay the cache's: before, each was handed back to be bound to the
        // checkpoint's copy at commit, so a whole circuit's spilled state was in memory at once (xt83-save
        // ran out of memory at tick 17, rewriting ~67 GB). With a budget nothing evicts, no rebound block
        // may hold a body; and the restore still matches.
        const int Ticks = 12;
        await WithSpillerAsync(0, async (_, _) =>
        {
            var p = Compile();
            for (var tick = 0; tick < Ticks; tick++)
            {
                Tick(p, tick);
            }

            BlockCache.Clear();
            Assert.All(Left(p).Runs, r => Assert.All(r.Blocks, b => Assert.Null(Assert.IsType<LazyTraceBlock>(b).Resident)));

            BlockCache.Budget = 1L << 40;
            var fs = new InMemoryTableFileSystem();
            await Snapshot.WriteAsync(p.Circuit, fs, retainCount: 1);
            Assert.All(Left(p).Runs, r =>
            {
                Assert.Same(fs, r.Persisted!.Value.Store);
                Assert.All(r.Blocks, b => Assert.Null(Assert.IsType<LazyTraceBlock>(b).Resident));
            });

            var restored = Compile();
            await Snapshot.ReadAsync(restored.Circuit, fs);
            Assert.Equal(Digest(p), Digest(restored));
            Tick(p, Ticks);
            Tick(restored, Ticks);
            Assert.Equal(Digest(p), Digest(restored));
        });
    }

    [Fact]
    public async Task Counting_a_spilled_trace_faults_none_of_it_in()
    {
        // A join's RetainedRows counts its traces' keys by reading every block. A profiler reads it
        // (CollectStats), so the read must leave residency as it found it: a spilled, evicted body is
        // read for the count only, not admitted to the cache (ITraceBlock.ScanBody). Before, with a
        // budget nothing evicts, the count faulted the whole trace back in.
        const int Ticks = 12;
        var twin = Compile();
        for (var tick = 0; tick < Ticks; tick++)
        {
            Tick(twin, tick);
        }

        await WithSpillerAsync(0, (_, _) =>
        {
            var p = Compile();
            for (var tick = 0; tick < Ticks; tick++)
            {
                Tick(p, tick);
            }

            BlockCache.Clear();
            var blocks = Left(p).Runs.SelectMany(r => r.Blocks).Select(b => Assert.IsType<LazyTraceBlock>(b)).ToList();
            Assert.NotEmpty(blocks);
            Assert.All(blocks, b => Assert.Null(b.Resident));

            BlockCache.Budget = 1L << 40;
            Assert.Equal(Left(twin).GroupCount, Left(p).GroupCount);
            Assert.All(blocks, b => Assert.Null(b.Resident));

            // A probe still faults a body in, so the next tick reads them and matches its twin.
            Tick(p, Ticks);
            Tick(twin, Ticks);
            Assert.Equal(Digest(twin), Digest(p));
            return Task.CompletedTask;
        });
    }

    [Fact]
    public async Task Runs_below_the_threshold_stay_in_memory()
    {
        using var pressure = MemoryPressure.Use(PressureLevel.Low); // asserts the Low thresholds (§5.28)
        await WithSpillerAsync(1L << 40, (spiller, dir) =>
        {
            var p = Compile();
            for (var tick = 0; tick < 12; tick++)
            {
                Tick(p, tick);
            }

            Assert.All(Left(p).Runs, r => Assert.Null(r.Persisted));
            Assert.Equal(0, spiller.Files);
            Assert.Equal(0, FilesIn(dir));
            return Task.CompletedTask;
        });
    }

    // Every blocked trace an operator holds (one level of fields, through a Z-set trace's wrapper).
    private static List<BlockedIndexedTrace> Traces(CompiledProgram p)
    {
        var traces = new List<BlockedIndexedTrace>();
        foreach (var op in p.Circuit.Operators)
        {
            for (var t = op.GetType(); t is not null; t = t.BaseType)
            {
                foreach (var f in t.GetFields(System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Public | System.Reflection.BindingFlags.DeclaredOnly))
                {
                    switch (f.GetValue(op))
                    {
                        case BlockedIndexedTrace trace:
                            traces.Add(trace);
                            break;
                        case BlockedZSetTrace z:
                            traces.Add(z.Trace);
                            break;
                    }
                }
            }
        }

        return traces;
    }

    [Fact]
    public async Task A_merged_away_run_file_is_deleted_at_once_without_a_collection()
    {
        const int Ticks = 24;
        var expected = TwinDigests(Ticks);
        await WithSpillerAsync(0, (spiller, dir) =>
        {
            // State traces only: a block-backed delta's files live as long as the delta object (§5.20).
            using var noDeltas = SpillSettings.UseStepSpill(null);
            var released0 = Interlocked.Read(ref RunSpiller.DeletedOnRelease);
            var p = Compile();
            Assert.NotEmpty(Traces(p));
            for (var tick = 0; tick < Ticks; tick++)
            {
                Tick(p, tick);

                // On disk: exactly the files the traces list now — no merged-away file waits for a GC.
                var listed = Traces(p).SelectMany(t => t.Runs).Select(r => r.Lease).OfType<RunFileLease>().Distinct().ToList();
                Assert.All(listed, l => Assert.False(l.Deleted));
                Assert.Equal(listed.Count, FilesIn(dir));
                Assert.Equal(listed.Count, spiller.Files);

                // The census sees them all as state files: no delta, reader or dead bytes.
                var mix = spiller.Census();
                Assert.Equal(listed.Count, mix.Files);
                Assert.Equal(listed.Sum(l => l.Bytes), mix.State);
                Assert.Equal(0, mix.Delta + mix.Reader + mix.Dead);
            }

            Assert.True(Interlocked.Read(ref RunSpiller.DeletedOnRelease) > released0, "no file was deleted on release");
            Assert.Equal(expected[^1], Digest(p));
            return Task.CompletedTask;
        });
    }

    private static readonly Schema RowSchema = new(
    [
        new SchemaColumn("k", new SqlIntegerType(false)),
        new SchemaColumn("s", new SqlVarcharType(null, true)),
    ]);

    private static ZSet<StructuralRow, Z64> Rows(int from, int count)
    {
        var b = new ZSetBuilder<StructuralRow, Z64>();
        for (var i = from; i < from + count; i++)
        {
            b.Add(new StructuralRow(i, Utf8String.Of(new string('r', 40) + i)), Z64.One);
        }

        return b.Build();
    }

    [Fact]
    public async Task A_lazy_reader_keeps_merged_away_files_until_it_is_collected()
    {
        await WithSpillerAsync(0, (spiller, dir) =>
        {
            using var mode = TraceBlocksMode.Use(join: true, freezeEntries: 16, blockEntries: 8);
            var format = TraceBlockFormats.Create(RowSchema, Schema.Empty)!;
            var trace = new BlockedZSetTrace(format);
            for (var d = 0; d < 6; d++)
            {
                trace.Integrate(Rows(d * 20, 20));
            }

            trace.Idle();
            var before = trace.Trace.Runs.Select(r => r.Lease).OfType<RunFileLease>().ToList();
            Assert.NotEmpty(before);

            // A reader captured now, then merges that retire every run it captured; it still reads them.
            var weak = ReadAfterMerges(trace, before);

            // Once the reader is gone, so are its files — and only those.
            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();
            Assert.False(weak.TryGetTarget(out _));
            spiller.Sweep();
            Assert.All(before, l => Assert.True(l.Deleted));
            var listed = trace.Trace.Runs.Select(r => r.Lease).OfType<RunFileLease>().Distinct().Count();
            Assert.Equal(listed, FilesIn(dir));
            Assert.Equal(Rows(0, 800).OrderBy(e => (int)e.Key[0]!), trace.EnumerateWhole().OrderBy(e => (int)e.Key[0]!));
            GC.KeepAlive(trace);
            return Task.CompletedTask;
        });
    }

    [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.NoInlining)]
    private static WeakReference<object> ReadAfterMerges(BlockedZSetTrace trace, List<RunFileLease> before)
    {
        var reader = trace.Trace.StreamRows()!;
        for (var d = 6; d < 40; d++)
        {
            trace.Integrate(Rows(d * 20, 20));
        }

        trace.Idle();
        Assert.DoesNotContain(trace.Trace.Runs, r => r.Lease is { } l && before.Contains(l));
        Assert.All(before, l => Assert.False(l.Deleted)); // the reader still holds them

        // Every body was evicted (budget 1): the reader reads the files back, and sees the old state.
        Assert.Equal(Rows(0, 120).OrderBy(e => (int)e.Key[0]!), reader.OrderBy(e => (int)e.Key[0]!));
        return new WeakReference<object>(reader);
    }

    [Fact]
    public async Task A_run_past_the_threshold_is_written_as_it_is_built()
    {
        await WithSpillerAsync(4096, (spiller, dir) =>
        {
            using var noDeltas = SpillSettings.UseStepSpill(null);
            using var mode = TraceBlocksMode.Use(join: true, freezeEntries: 64, blockEntries: 8);
            var format = TraceBlockFormats.Create(RowSchema, Schema.Empty)!;
            var trace = new BlockedZSetTrace(format);
            var streamed0 = Interlocked.Read(ref BlockedIndexedTrace.StreamedRuns);
            var expected = new Dictionary<int, long>();
            var rng = new Random(7);
            for (var d = 0; d < 40; d++)
            {
                var b = new ZSetBuilder<StructuralRow, Z64>();
                for (var i = 0; i < 60; i++)
                {
                    // Inserts, and retractions of earlier rows (some cancelling whole rows).
                    var k = rng.Next(0, 1500);
                    var w = expected.TryGetValue(k, out var have) && have > 0 && rng.Next(3) == 0 ? -1L : 1L;
                    b.Add(new StructuralRow(k, Utf8String.Of(new string('r', 40) + k)), new Z64(w));
                    expected[k] = have + w;
                }

                trace.Integrate(b.Build());
                trace.Idle();

                // Every run past the threshold is file-backed; each file is held by the trace, and the
                // files on disk are exactly the ones its runs list.
                var listed = trace.Trace.Runs.Select(r => r.Lease).OfType<RunFileLease>().Distinct().ToList();
                Assert.All(listed, l => Assert.False(l.Deleted));
                Assert.Equal(listed.Count, FilesIn(dir));
            }

            Assert.True(Interlocked.Read(ref BlockedIndexedTrace.StreamedRuns) > streamed0, "no run was streamed");
            Assert.Contains(trace.Trace.Runs, r => r.Persisted is not null && r.Blocks.All(b => b is LazyTraceBlock));
            var want = expected.Where(e => e.Value != 0).OrderBy(e => e.Key).Select(e => (e.Key, e.Value)).ToList();
            var got = trace.EnumerateWhole().Select(e => ((int)e.Key[0]!, e.Value.Value)).OrderBy(e => e.Item1).ToList();
            Assert.Equal(want, got);
            foreach (var k in new[] { 0, 1, 77, 500, 1499 })
            {
                var row = new StructuralRow(k, Utf8String.Of(new string('r', 40) + k));
                Assert.Equal(expected.GetValueOrDefault(k), trace.WeightOf(row).Value);
            }

            return Task.CompletedTask;
        });
    }

    [Fact]
    public async Task A_giant_groups_chain_is_written_in_pieces()
    {
        const int Ticks = 12;
        var expected = TwinDigests(Ticks);
        var saved = BlockedTraceCheckpoint.StreamedRunFile.ChainBytes;
        BlockedTraceCheckpoint.StreamedRunFile.ChainBytes = 512;
        try
        {
            await WithSpillerAsync(0, (spiller, dir) =>
            {
                var p = Compile();
                var pieces = 0;
                for (var tick = 0; tick < Ticks; tick++)
                {
                    Tick(p, tick);
                    Assert.Equal(expected[tick], Digest(p));
                    foreach (var run in Left(p).Runs)
                    {
                        // File blocks that hold one hash only and continue it from the block before.
                        for (var b = 1; b < run.Blocks.Length; b++)
                        {
                            if (run.Blocks[b].FirstHash == run.Blocks[b - 1].LastHash && run.Blocks[b].FirstHash == run.Blocks[b].LastHash)
                            {
                                pieces++;
                            }
                        }
                    }
                }

                Assert.True(pieces > 0, "the giant group was never written as several file blocks");
                return Task.CompletedTask;
            });
        }
        finally
        {
            BlockedTraceCheckpoint.StreamedRunFile.ChainBytes = saved;
        }
    }

    // §5.59: at the default span cap no file block is a large-object allocation to load (85,000 bytes or
    // more): the giant group (1,200 rows of ~100-byte strings, ~160 KB) is written as several file blocks,
    // whether spilled at a freeze, written by a merge, or written by a checkpoint and restored. Under the
    // old 16 MiB default it was one file block of ~160 KB.
    [Fact]
    public async Task At_the_default_span_cap_no_file_block_is_a_large_object()
    {
        const int Ticks = 12;
        const int LargeObject = 85_000;
        var expected = TwinDigests(Ticks);
        await WithSpillerAsync(0, async (spiller, dir) =>
        {
            var giant = (uint)new StructuralRow([0]).GetHashCode();
            var p = Compile();
            var spans = 0;
            void Check(CompiledProgram q, string where)
            {
                foreach (var run in Left(q).Runs)
                {
                    var lazy = run.Blocks.OfType<LazyTraceBlock>().ToList();
                    Assert.All(lazy, b => Assert.True(b.Location.Index.MessageLength < LargeObject,
                        $"{where}: a {b.Location.Index.MessageLength}-byte file block ({b.Count} entries, {b.Groups} groups)"));
                    spans += lazy.Count(b => b.FirstHash == giant && b.LastHash == giant) > 1 ? 1 : 0;
                }
            }

            for (var tick = 0; tick < Ticks; tick++)
            {
                Tick(p, tick);
                Assert.Equal(expected[tick], Digest(p));
                Check(p, $"tick {tick}");
            }

            Assert.True(spans > 0, "the giant group should span several file blocks");

            var fs = new InMemoryTableFileSystem();
            await Snapshot.WriteAsync(p.Circuit, fs, retainCount: 1);
            var restored = Compile();
            await Snapshot.ReadAsync(restored.Circuit, fs);
            Assert.Equal(Digest(p), Digest(restored));
            spans = 0;
            Check(restored, "restored");
            Assert.True(spans > 0, "the restored giant group should span several file blocks");
        });
    }

    [Fact]
    public async Task A_streamed_runs_written_blocks_are_not_held_until_its_finish()
    {
        await WithSpillerAsync(0, (spiller, dir) =>
        {
            var format = (BlockSchema)TraceBlockFormats.Create(RowSchema, Schema.Empty)!;
            var fs = new DbspNet.Persistence.IO.Local.LocalTableFileSystem(dir);
            RunFileLease? lease = null;
            var sink = BlockedTraceCheckpoint.StreamedRunFile.Open(fs, "streamed.run", format.Codec, length => lease = new RunFileLease(() => { }) { Bytes = length });
            var written = AppendBlocks(sink, format, blocks: 200, perBlock: 50);

            // Budget 1: the cache evicts every admitted body at once, so only the pending chain (the
            // last block, which the next could still continue) and the blocks still compressing (at
            // most RunStreamWriter.MaxInFlight, §5.26) may hold one.
            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();
            Assert.All(written[..^(1 + RunStreamWriter.MaxInFlight)], w => Assert.False(w.TryGetTarget(out _), "a written block's body is still held"));

            var (blocks, _, _) = sink.Finish();
            Assert.NotNull(lease);
            var rows = blocks.SelectMany(b => Enumerable.Range(0, b.Count).Select(i => (int)b.Key(i)[0]!)).ToList();
            Assert.Equal(Enumerable.Range(0, 200 * 50).OrderBy(k => (uint)Rows(k, 1).Single().Key.GetHashCode()).ThenBy(k => k), rows.OrderBy(k => (uint)Rows(k, 1).Single().Key.GetHashCode()).ThenBy(k => k));
            return Task.CompletedTask;
        });
    }

    // Blocks of consecutive rows in hash order appended to sink; weak references to them.
    [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.NoInlining)]
    private static List<WeakReference<object>> AppendBlocks(BlockedTraceCheckpoint.StreamedRunFile sink, BlockSchema format, int blocks, int perBlock)
    {
        var all = Rows(0, blocks * perBlock).Select(e => e.Key).OrderBy(r => (uint)r.GetHashCode()).ToArray();
        var written = new List<WeakReference<object>>();
        for (var b = 0; b < blocks; b++)
        {
            var keys = all[(b * perBlock)..((b + 1) * perBlock)];
            var block = format.Encode(keys, [.. keys.Select(_ => BlockedIndexedTrace.NoValue)], [.. keys.Select(_ => 1L)], [.. keys.Select(k => k.GetHashCode())], perBlock);
            sink.Append(block);
            written.Add(new WeakReference<object>(block));
        }

        return written;
    }

    [Fact]
    public async Task An_adopted_deltas_files_outlive_the_delta()
    {
        await WithSpillerAsync(0, (spiller, dir) =>
        {
            using var mode = TraceBlocksMode.Use(join: true, freezeEntries: 1000, blockEntries: 8);
            var format = TraceBlockFormats.Create(RowSchema, Schema.Empty)!;
            var view = new BlockedZSetTrace(format);
            var weak = AdoptSpilledDelta(view, format);

            // The delta is gone and swept; the view's runs read its files, every body evicted.
            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();
            Assert.False(weak.TryGetTarget(out _));
            spiller.Sweep();
            Assert.All(view.Trace.Runs, r => Assert.False(r.Lease is { Deleted: true }));
            Assert.Equal(Rows(0, 40).OrderBy(e => (int)e.Key[0]!), view.Trace.StreamRows()!.OrderBy(e => (int)e.Key[0]!));
            for (var k = 0; k < 40; k++)
            {
                Assert.Equal(1L, view.WeightOf(Rows(k, 1).Single().Key).Value);
            }

            GC.KeepAlive(view);
            return Task.CompletedTask;
        });
    }

    // §5.27: an enumerator of a block-backed delta holds the delta's files on its own. An exchange
    // takes a bucket out of the mailbox and enumerates it, so nothing else may reference the set; a
    // sweep then must not delete its files mid-read. One run (a cursor) and several (a merge).
    [Theory]
    [InlineData(64)]
    [InlineData(8)]
    public async Task A_deltas_enumerator_alone_keeps_its_files(int chunk)
    {
        await WithSpillerAsync(0, (spiller, dir) =>
        {
            using var mode = TraceBlocksMode.Use(join: true, freezeEntries: 1000, blockEntries: 8);
            var format = TraceBlockFormats.Create(RowSchema, Schema.Empty)!;
            ReadAfterSweep(spiller, format, chunk);

            // Once the enumerator is gone too, the files go.
            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();
            spiller.Sweep();
            Assert.Equal(0, spiller.Files);
            return Task.CompletedTask;
        });
    }

    // #230: the set must stay reachable until its enumerator holds the files. Its trace is their only holder
    // and the enumerator takes the runs out of it first, so in optimized code a set nobody else references
    // (a slice a rank enumerates straight from its builder) was collectable in between, and a sweep on
    // another thread then deleted the files. Here the enumerating thread is parked on the first file's lease,
    // in between, while a collection and a sweep run. Only optimized code can fail this: unoptimized code
    // keeps every local to the end of its method, hence the warm-up, and a Debug build always passes.
    [Fact]
    public async Task A_delta_is_kept_until_its_enumerator_holds_its_files()
    {
        await WithSpillerAsync(0, (spiller, dir) =>
        {
            using var mode = TraceBlocksMode.Use(join: true, freezeEntries: 1000, blockEntries: 8);
            using var spill = SpillSettings.UseStepSpill(0, 8);
            var format = TraceBlockFormats.Create(RowSchema, Schema.Empty)!;
            var warm = SpilledDelta(format);
            for (var round = 0; round < 8; round++)
            {
                for (var i = 0; i < 200; i++)
                {
                    Assert.Equal(40, Drain(EnumeratorOf(() => warm)));
                }

                Thread.Sleep(150); // the tiered JIT promotes in the background, by way of an instrumented tier
            }

            GC.KeepAlive(warm);

            using var built = new ManualResetEventSlim();
            using var parked = new ManualResetEventSlim();
            RunFileLease[] leases = [];
            var read = 0;
            var returning = false;
            Exception? failure = null;
            var reader = new Thread(() =>
            {
                try
                {
                    read = Drain(EnumeratorOf(() =>
                    {
                        var delta = SpilledDelta(format);
                        leases = LeasesOf(delta);
                        built.Set();
                        parked.Wait();
                        Volatile.Write(ref returning, true); // from here on, the lease is all it can wait for
                        return delta;
                    }));
                }
                catch (Exception e)
                {
                    failure = e;
                    built.Set();
                }
            })
            { IsBackground = true };

            reader.Start();
            built.Wait();
            Assert.Null(failure);
            Assert.Equal(5, leases.Length);
            lock (LockOf(leases[0]))
            {
                parked.Set();
                Assert.True(
                    SpinWait.SpinUntil(() => Volatile.Read(ref returning) && (reader.ThreadState & ThreadState.WaitSleepJoin) != 0, TimeSpan.FromSeconds(30)),
                    "the reader never reached the lease");
                GC.Collect();
                GC.WaitForPendingFinalizers();
                GC.Collect();
                spiller.Sweep();
            }

            Assert.True(reader.Join(TimeSpan.FromSeconds(30)), "the reader hung");
            Assert.Null(failure);
            Assert.Equal(40, read);
            return Task.CompletedTask;
        });
    }

    // What the lease locks: held, it parks whoever takes a hold.
    private static object LockOf(RunFileLease lease) =>
        typeof(RunFileLease).GetField("_holders", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!.GetValue(lease)!;

    [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.NoInlining)]
    private static RunFileLease[] LeasesOf(BlockedRows delta)
    {
        var parts = (BlockedRows.Part[])typeof(BlockedRows)
            .GetField("_parts", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!.GetValue(delta)!;
        return [.. parts.SelectMany(p => p.Trace.Runs).Select(r => r.Lease!)];
    }

    [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.NoInlining)]
    private static BlockedRows SpilledDelta(ITraceBlockFormat format)
    {
        var b = DeltaSpill.Rows(format, 40);
        foreach (var (row, w) in Rows(0, 40))
        {
            b.Add(row, w);
        }

        return (BlockedRows)b.Build().External!;
    }

    // Optimized from the first call, so the set is referenced by nothing here once its GetEnumerator runs.
    [System.Runtime.CompilerServices.MethodImpl(
        System.Runtime.CompilerServices.MethodImplOptions.NoInlining | System.Runtime.CompilerServices.MethodImplOptions.AggressiveOptimization)]
    private static IEnumerator<KeyValuePair<StructuralRow, Z64>> EnumeratorOf(Func<BlockedRows> delta) => delta().GetEnumerator();

    private static int Drain(IEnumerator<KeyValuePair<StructuralRow, Z64>> rows)
    {
        var n = 0;
        while (rows.MoveNext())
        {
            n++;
        }

        return n;
    }

    // §5.41: a delta builder that is one of N filled side by side (an exchange split) freezes runs at 1/N of
    // the step chunk, so it spills at 1/N of the usual floor; otherwise none of its runs would reach it and a
    // gather's union of them stayed in memory whole. Under a 1 TiB floor, a lone builder's run stays in
    // memory and one of 2^30 builders' (a 1 KiB floor) is spilled.
    [Theory]
    [InlineData(1, false)]
    [InlineData(1 << 30, true)]
    public async Task A_split_builders_runs_spill_at_their_share_of_the_floor(int parts, bool spills)
    {
        using var pressure = MemoryPressure.Use(PressureLevel.Low);
        await WithSpillerAsync(1L << 40, (spiller, dir) =>
        {
            using var mode = TraceBlocksMode.Use(join: true, freezeEntries: 1000, blockEntries: 8);
            var format = TraceBlockFormats.Create(RowSchema, Schema.Empty)!;
            var rows = new ZSetBuilder<StructuralRow, Z64>(new SpillingRows(format, 1000, alwaysBlocked: true, 400, parts: parts));
            foreach (var (row, w) in Rows(0, 400))
            {
                rows.Add(row, w);
            }

            var delta = rows.Build();
            Assert.Equal(spills, spiller.Files > 0);
            Assert.Equal(Rows(0, 400).OrderBy(e => (int)e.Key[0]!), delta.OrderBy(e => (int)e.Key[0]!));
            GC.KeepAlive(delta);
            return Task.CompletedTask;
        });
    }

    // The delta collected and its files swept while only its enumerator is left, then read to the end.
    [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.NoInlining)]
    private static void ReadAfterSweep(RunSpiller spiller, ITraceBlockFormat format, int chunk)
    {
        var (rows, weak) = EnumeratorOfSpilledDelta(format, chunk);
        GC.Collect();
        GC.WaitForPendingFinalizers();
        GC.Collect();
        Assert.False(weak.TryGetTarget(out _), "only the enumerator is left");
        spiller.Sweep();
        Assert.True(spiller.Files > 0);
        var read = new List<KeyValuePair<StructuralRow, Z64>>();
        while (rows.MoveNext())
        {
            read.Add(rows.Current);
        }

        Assert.Equal(Rows(0, 40).OrderBy(e => (int)e.Key[0]!), read.OrderBy(e => (int)e.Key[0]!));
    }

    [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.NoInlining)]
    private static (IEnumerator<KeyValuePair<StructuralRow, Z64>> Rows, WeakReference<object> Set) EnumeratorOfSpilledDelta(ITraceBlockFormat format, int chunk)
    {
        ZSet<StructuralRow, Z64> delta;
        using (SpillSettings.UseStepSpill(0, chunk))
        {
            var b = DeltaSpill.Rows(format, 40);
            foreach (var (row, w) in Rows(0, 40))
            {
                b.Add(row, w);
            }

            delta = b.Build();
        }

        var blocked = Assert.IsType<BlockedRows>(delta.External);
        Assert.Equal(chunk >= 40 ? 1 : 5, blocked.RunCount);
        return (delta.GetEnumerator(), new WeakReference<object>(delta));
    }

    // A delta built as one spilled run (adopted as it is, not merged), integrated into the view and
    // dropped. Returns a weak reference to it.
    [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.NoInlining)]
    private static WeakReference<object> AdoptSpilledDelta(BlockedZSetTrace view, ITraceBlockFormat format)
    {
        ZSet<StructuralRow, Z64> delta;
        using (SpillSettings.UseStepSpill(0, 64))
        {
            var b = DeltaSpill.Rows(format, 40);
            foreach (var (row, w) in Rows(0, 40))
            {
                b.Add(row, w);
            }

            delta = b.Build();
        }

        var blocked = Assert.IsType<BlockedRows>(delta.External);
        Assert.Equal(1, blocked.RunCount);
        var adopted0 = Interlocked.Read(ref DeltaSpill.Adopted);
        view.Integrate(delta);
        Assert.Equal(adopted0 + 1, Interlocked.Read(ref DeltaSpill.Adopted));
        Assert.Single(view.Trace.Runs);
        Assert.All(view.Trace.Runs, r => Assert.NotNull(r.Lease));
        return new WeakReference<object>(blocked);
    }

    // §5.35: a block-backed delta's spilled runs keep their value hashes when the cache drops their bodies. A
    // trace adopting the delta merges a giant group by value hash; a reloaded body without them decoded every
    // value to hash it again (extended TPC-DS tick 18: ~1.7 KB a row of a left join's integrate). Every body
    // here is evicted as soon as it is admitted, so the merge reloads each one.
    [Fact]
    public async Task A_spilled_deltas_blocks_keep_their_value_hashes_when_evicted()
    {
        await WithSpillerAsync(0, (spiller, dir) =>
        {
            var keySchema = new Schema([new SchemaColumn("g", new SqlIntegerType(false))]);
            var format = TraceBlockFormats.Create(keySchema, RowSchema)!;
            var key = new StructuralRow(7);
            var saved = BlockedIndexedTrace.GiantGroupEntries;
            BlockedIndexedTrace.GiantGroupEntries = 50;
            try
            {
                IndexedZSet<StructuralRow, StructuralRow, Z64> delta;
                using (SpillSettings.UseStepSpill(0, 64))
                {
                    var b = DeltaSpillGroups.For<StructuralRow, StructuralRow, Z64>(format);
                    foreach (var (row, w) in Rows(0, 400))
                    {
                        b.Add(key, row, w);
                    }

                    delta = b.Build();
                }

                Assert.IsType<BlockedGroups>(delta.External);
                var computes0 = TraceBlock.ThreadValueHashComputes;
                var giant0 = Interlocked.Read(ref BlockedIndexedTrace.GiantMerges);
                var trace = new BlockedIndexedTrace(format);
                trace.Integrate(delta);

                Assert.True(Interlocked.Read(ref BlockedIndexedTrace.GiantMerges) > giant0, "the giant group was not merged streaming");
                Assert.Equal(computes0, TraceBlock.ThreadValueHashComputes);
                var merged = trace.Materialize();
                Assert.Equal(Rows(0, 400).OrderBy(e => (int)e.Key[0]!), merged.GroupFor(key).OrderBy(e => (int)e.Key[0]!));
                trace.CheckValueOrder();
                GC.KeepAlive(delta);
            }
            finally
            {
                BlockedIndexedTrace.GiantGroupEntries = saved;
            }

            return Task.CompletedTask;
        });
    }

    [Fact]
    public void A_lease_deletes_on_its_last_release_and_waits_for_live_readers()
    {
        var deleted = 0;
        var a = new object();
        var b = new object();
        var lease = new RunFileLease(() => deleted++);
        lease.Hold(a);
        lease.Hold(b);
        lease.Release(a);
        Assert.Equal(0, deleted);
        lease.Release(b);
        Assert.Equal(1, deleted);
        Assert.True(lease.Deleted);
        Assert.Throws<InvalidOperationException>(() => lease.Hold(a));
        Assert.False(lease.TryDelete()); // once only

        // A reader that never releases holds it until collected; a release of a non-holder is a no-op.
        var second = new RunFileLease(() => deleted++);
        HoldByGarbage(second);
        second.Hold(a);
        second.Release(b);
        second.Release(a);
        GC.Collect();
        GC.WaitForPendingFinalizers();
        Assert.True(second.TryDelete());
        Assert.Equal(2, deleted);
    }

    [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.NoInlining)]
    private static void HoldByGarbage(RunFileLease lease) => lease.Hold(new object());

    [Fact]
    public void The_startup_sweep_removes_dead_processes_spill_roots_only()
    {
        var parent = Path.Combine(Path.GetTempPath(), "dbspnet-sweep-test-" + Guid.NewGuid().ToString("N"));
        try
        {
            var dead = Path.Combine(parent, "dbspnet-spill-" + (int.MaxValue - 7));
            var self = Path.Combine(parent, "dbspnet-spill-" + Environment.ProcessId);
            // Always running: launchd or init (pid 1) on Unix, System (pid 4) on Windows, which has no pid 1.
            var running = Path.Combine(parent, "dbspnet-spill-" + (OperatingSystem.IsWindows() ? 4 : 1));
            var foreign = Path.Combine(parent, "dbspnet-spill-abc");
            var other = Path.Combine(parent, "something-" + (int.MaxValue - 7));
            foreach (var d in new[] { dead, self, running, foreign, other })
            {
                Directory.CreateDirectory(Path.Combine(d, "runs"));
                File.WriteAllText(Path.Combine(d, "runs", "x.run"), "x");
            }

            Assert.Equal(1, Core.IO.SpillDirectory.SweepStale(parent));
            Assert.False(Directory.Exists(dead));
            Assert.True(Directory.Exists(self));
            Assert.True(Directory.Exists(running));
            Assert.True(Directory.Exists(foreign));
            Assert.True(Directory.Exists(other));
            Assert.Equal(0, Core.IO.SpillDirectory.SweepStale(Path.Combine(parent, "missing")));
        }
        finally
        {
            TestDirectory.Delete(parent);
        }
    }
}
