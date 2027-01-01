// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Core.IO;
using DbspNet.Persistence;
using DbspNet.Persistence.IO;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Parser;
using DbspNet.Sql.Plan;

namespace DbspNet.Tests.Persistence;

/// <summary>
/// End-to-end snapshot + WAL hybrid: <c>WalRecorder.WriteSnapshotAsync</c>
/// captures end-of-tick operator state and prunes the WAL prefix; reopen
/// loads the snapshot then replays only the WAL tail. Together these are
/// approach (C) from <c>docs/persistence.md</c>.
/// </summary>
public class HybridSnapshotWalTests : IDisposable
{
    private readonly string _walDir;
    private readonly string _snapshotDir;

    public HybridSnapshotWalTests()
    {
        var stem = Guid.NewGuid().ToString("N");
        _walDir = Path.Combine(Path.GetTempPath(), "dbspnet-hybrid-wal-" + stem);
        _snapshotDir = Path.Combine(Path.GetTempPath(), "dbspnet-hybrid-snap-" + stem);
    }

    public void Dispose()
    {
        if (Directory.Exists(_walDir))
        {
            Directory.Delete(_walDir, recursive: true);
        }

        if (Directory.Exists(_snapshotDir))
        {
            Directory.Delete(_snapshotDir, recursive: true);
        }

        GC.SuppressFinalize(this);
    }

    private static CompiledQuery Compile()
    {
        var catalog = new Catalog();
        var resolver = new Resolver(catalog);
        resolver.Resolve(Parser.ParseStatement(
            "CREATE TABLE sales (cat VARCHAR(8) NOT NULL, amt BIGINT NOT NULL)"));
        var plan = ((SelectPlan)resolver.Resolve(Parser.ParseStatement(
            "SELECT cat, SUM(amt) FROM sales GROUP BY cat"))).Query;
        return PlanToCircuit.Compile(plan, ArrowSqlSnapshotCodecs.Instance);
    }

    [Fact]
    public async Task Reopen_WithSnapshotAndPostSnapshotWal_RestoresFullState()
    {
        // Producer: record some ticks, snapshot, record more.
        long producerTick;
        {
            var producer = Compile();
            await using var wal = await WalRecorder.CreateAsync(producer, _walDir, _snapshotDir);
            producer.Table("sales").Insert("a", 10L);
            producer.Table("sales").Insert("b", 20L);
            await wal.StepAsync();   // tick 1: a=10, b=20

            producer.Table("sales").Insert("a", 5L);
            await wal.StepAsync();   // tick 2: a=15, b=20

            await wal.WriteSnapshotAsync();   // snapshot at tick 2

            producer.Table("sales").Insert("b", 7L);
            await wal.StepAsync();   // tick 3: a=15, b=27

            producerTick = producer.Circuit.TickCount;
        }

        // Consumer: fresh circuit, reopen the same dirs. Snapshot brings
        // state to tick 2 quickly; WAL replays only tick 3.
        var consumer = Compile();
        await using (var wal = await WalRecorder.CreateAsync(consumer, _walDir, _snapshotDir))
        {
            // Verify consumer reached the same absolute tick as producer.
            Assert.Equal(producerTick, consumer.Circuit.TickCount);

            // After replay, push a delta that exercises restored state:
            // adding to 'a' should retract the prior sum and emit a new one.
            consumer.Table("sales").Insert("a", 100L);
            await wal.StepAsync();
        }

        // The most recent delta retracts a=15, emits a=115.
        Assert.Equal(2, consumer.Current.Count);
        Assert.Equal(-1, consumer.WeightOf("a", 15L).Value);
        Assert.Equal(1, consumer.WeightOf("a", 115L).Value);
    }

    [Fact]
    public async Task WriteSnapshot_PrunesPreSnapshotSegmentFiles()
    {
        var producer = Compile();
        await using (var wal = await WalRecorder.CreateAsync(producer, _walDir, _snapshotDir))
        {
            producer.Table("sales").Insert("a", 10L);
            await wal.StepAsync();
            await wal.WriteSnapshotAsync();
        }

        // The pre-snapshot segment file should have been deleted; only
        // the post-snapshot segment file (segment 1) survives.
        Assert.False(File.Exists(Path.Combine(_walDir, "sales.0.arrows")));
        Assert.True(File.Exists(Path.Combine(_walDir, "sales.1.arrows")));

        // Snapshot directory exists with current.txt + the latest snap-T.
        Assert.True(File.Exists(Path.Combine(_snapshotDir, "current.txt")));
        Assert.True(await Snapshot.ExistsAsync(_snapshotDir));
    }

    [Fact]
    public async Task WriteSnapshot_TwoConsecutiveSnapshots_PruneEachOther()
    {
        var producer = Compile();
        await using var wal = await WalRecorder.CreateAsync(producer, _walDir, _snapshotDir);

        producer.Table("sales").Insert("a", 10L);
        await wal.StepAsync();
        await wal.WriteSnapshotAsync();   // snapshot 1: tick 1, prunes segment 0

        producer.Table("sales").Insert("a", 5L);
        await wal.StepAsync();
        await wal.WriteSnapshotAsync();   // snapshot 2: tick 2, prunes segment 1

        // Only segment 2 (still in flight, no ticks yet) and segment ids
        // pre-snapshot-2 should be gone.
        Assert.False(File.Exists(Path.Combine(_walDir, "sales.0.arrows")));
        Assert.False(File.Exists(Path.Combine(_walDir, "sales.1.arrows")));
    }

    [Fact]
    public async Task Reopen_SnapshotOnly_NoWalEntries_LoadsSnapshot()
    {
        // Producer: snapshot but no post-snapshot ticks.
        {
            var producer = Compile();
            await using var wal = await WalRecorder.CreateAsync(producer, _walDir, _snapshotDir);
            producer.Table("sales").Insert("a", 10L);
            await wal.StepAsync();
            await wal.WriteSnapshotAsync();
            // Dispose without further ticks.
        }

        // Consumer: reopen, push a new delta, verify state was restored.
        var consumer = Compile();
        await using (var wal = await WalRecorder.CreateAsync(consumer, _walDir, _snapshotDir))
        {
            consumer.Table("sales").Insert("a", 5L);
            await wal.StepAsync();
        }

        Assert.Equal(2, consumer.Current.Count);
        Assert.Equal(-1, consumer.WeightOf("a", 10L).Value);
        Assert.Equal(1, consumer.WeightOf("a", 15L).Value);
    }

    [Fact]
    public async Task Reopen_NoSnapshotDir_BackwardCompatWithWalOnly()
    {
        // Snapshot dir omitted entirely — pure WAL replay path.
        {
            var producer = Compile();
            await using var wal = await WalRecorder.CreateAsync(producer, _walDir);
            producer.Table("sales").Insert("a", 10L);
            await wal.StepAsync();
        }

        var consumer = Compile();
        await using (var wal = await WalRecorder.CreateAsync(consumer, _walDir))
        {
            consumer.Table("sales").Insert("a", 5L);
            await wal.StepAsync();
        }

        Assert.Equal(2, consumer.Current.Count);
        Assert.Equal(-1, consumer.WeightOf("a", 10L).Value);
        Assert.Equal(1, consumer.WeightOf("a", 15L).Value);
    }

    [Fact]
    public async Task WriteSnapshot_WithoutSnapshotDir_Throws()
    {
        var query = Compile();
        await using var wal = await WalRecorder.CreateAsync(query, _walDir);   // no snapshotDir

        query.Table("sales").Insert("a", 10L);
        await wal.StepAsync();

        await Assert.ThrowsAsync<InvalidOperationException>(async () => await wal.WriteSnapshotAsync());
    }

    [Fact]
    public async Task WriteSnapshot_WithPendingInput_Throws()
    {
        // Pushing without a Step leaves the per-tick buffer non-empty;
        // WriteSnapshot must reject that to keep WAL/snapshot in sync.
        var query = Compile();
        await using var wal = await WalRecorder.CreateAsync(query, _walDir, _snapshotDir);

        query.Table("sales").Insert("a", 10L);
        // Note: no Step.

        await Assert.ThrowsAsync<InvalidOperationException>(async () => await wal.WriteSnapshotAsync());
    }

    [Fact]
    public async Task TickCount_RestoredAcrossSnapshotReopen()
    {
        // The hybrid path needs absolute tick numbers to align — verify
        // the consumer's circuit.TickCount jumps to the snapshot's tick.
        long producerTick;
        {
            var producer = Compile();
            await using var wal = await WalRecorder.CreateAsync(producer, _walDir, _snapshotDir);
            producer.Table("sales").Insert("a", 10L);
            await wal.StepAsync();
            producer.Table("sales").Insert("a", 5L);
            await wal.StepAsync();
            await wal.WriteSnapshotAsync();
            producerTick = producer.Circuit.TickCount;
        }

        var consumer = Compile();
        await using var consumerWal = await WalRecorder.CreateAsync(consumer, _walDir, _snapshotDir);
        Assert.Equal(producerTick, consumer.Circuit.TickCount);
    }

    public enum Lost
    {
        Nothing,
        PointerFile,
        CommittedManifest,
        WholeStore,
        StoreNotGiven,
        ReplacedByAnOlderOne,
    }

    /// <summary>A WAL cut up to a snapshot that is gone is refused, and nothing is written: what it still holds,
    /// replayed alone, would lose the snapshot's state (#235).</summary>
    [Theory]
    [InlineData(Lost.Nothing, 2)]
    [InlineData(Lost.Nothing, 0)]
    [InlineData(Lost.PointerFile, 2)]
    [InlineData(Lost.PointerFile, 0)]
    [InlineData(Lost.CommittedManifest, 2)]
    [InlineData(Lost.CommittedManifest, 0)]
    [InlineData(Lost.WholeStore, 2)]
    [InlineData(Lost.WholeStore, 0)]
    [InlineData(Lost.StoreNotGiven, 2)]
    [InlineData(Lost.StoreNotGiven, 0)]
    [InlineData(Lost.ReplacedByAnOlderOne, 2)]
    [InlineData(Lost.ReplacedByAnOlderOne, 0)]
    public async Task Reopen_WithoutTheSnapshotTheWalWasCutTo_IsRefused(Lost lost, int ticksAfter)
    {
        var (wal, snapshots, older) = (new InMemoryTableFileSystem(), new InMemoryTableFileSystem(), new InMemoryTableFileSystem());
        var producer = Compile();
        await using (var recorder = await WalRecorder.CreateAsync(producer, wal, snapshots))
        {
            for (var i = 1; i <= 3 + ticksAfter; i++)
            {
                producer.Table("sales").Insert("a", (long)i);
                await recorder.StepAsync();
                if (i == 1)
                {
                    await Snapshot.WriteAsync(producer.Circuit, older);
                }
                else if (i == 3)
                {
                    await recorder.WriteSnapshotAsync();
                }
            }
        }

        ITableFileSystem? reopened = snapshots;
        switch (lost)
        {
            case Lost.PointerFile:
                await snapshots.DeleteAsync("current.txt");
                break;
            case Lost.CommittedManifest:
                await snapshots.DeleteAsync("snap-3/manifest.json");
                break;
            case Lost.WholeStore:
                reopened = new InMemoryTableFileSystem();
                break;
            case Lost.StoreNotGiven:
                reopened = null;
                break;
            case Lost.ReplacedByAnOlderOne:
                reopened = older;
                break;
        }

        var before = await ContentsAsync(wal);
        var consumer = Compile();
        if (lost == Lost.Nothing)
        {
            await using var recorder = await WalRecorder.CreateAsync(consumer, wal, reopened);
            Assert.Equal(3 + ticksAfter, consumer.Circuit.TickCount);
            consumer.Table("sales").Insert("a", 100L);
            await recorder.StepAsync();
            Assert.Equal(1, consumer.WeightOf("a", 100L + Enumerable.Range(1, 3 + ticksAfter).Sum()).Value);
            return;
        }

        var refused = await Record.ExceptionAsync(async () => await WalRecorder.CreateAsync(consumer, wal, reopened));
        if (lost == Lost.CommittedManifest)
        {
            // The snapshot's own damage, not a store with no snapshot.
            Assert.IsType<FileNotFoundException>(refused);
            Assert.Contains("snapshot 'snap-3' is missing its manifest", refused.Message, StringComparison.Ordinal);
        }
        else
        {
            Assert.IsType<InvalidDataException>(refused);
            Assert.Contains("the WAL starts at tick 3", refused.Message, StringComparison.Ordinal);
            Assert.Contains(lost == Lost.ReplacedByAnOlderOne ? "the snapshot is at tick 1" : "(tick 0)", refused.Message, StringComparison.Ordinal);
        }

        Assert.Equal(before, await ContentsAsync(wal));
    }

    /// <summary>A pointer to a damaged snapshot fails the open even where the WAL still goes back to tick 0.</summary>
    [Fact]
    public async Task Reopen_WithADamagedSnapshot_AndAWholeWal_IsRefused()
    {
        var (wal, snapshots) = (new InMemoryTableFileSystem(), new InMemoryTableFileSystem());
        var producer = Compile();
        await using (var recorder = await WalRecorder.CreateAsync(producer, wal, snapshots))
        {
            producer.Table("sales").Insert("a", 1L);
            await recorder.StepAsync();

            // As a kill between the snapshot's commit and the WAL's cut leaves them.
            await Snapshot.WriteAsync(producer.Circuit, snapshots);
        }

        var whole = Compile();
        await using (await WalRecorder.CreateAsync(whole, wal, snapshots))
        {
            Assert.Equal(1, whole.Circuit.TickCount);
        }

        await snapshots.DeleteAsync("snap-1/manifest.json");
        await Assert.ThrowsAsync<FileNotFoundException>(async () => await WalRecorder.CreateAsync(Compile(), wal, snapshots));
    }

    /// <summary>Where no snapshot ever committed (each process ended in its first, #185), the WAL goes back to tick 0
    /// and still opens, as often as that happens.</summary>
    [Fact]
    public async Task Reopen_WhereNoSnapshotEverCommitted_ReplaysTheWholeWal()
    {
        var (wal, snapshots) = (new InMemoryTableFileSystem(), new InMemoryTableFileSystem());
        for (var i = 1; i <= 3; i++)
        {
            var query = Compile();
            var recorder = await WalRecorder.CreateAsync(query, wal, snapshots);
            Assert.Equal(i - 1, query.Circuit.TickCount);
            query.Table("sales").Insert("a", (long)i);
            await recorder.StepAsync();
            Assert.Equal(1, query.WeightOf("a", (long)Enumerable.Range(1, i).Sum()).Value);
            await recorder.DisposeAsync();

            // What the kill left: a snapshot directory, no manifest, no pointer.
            await snapshots.WriteAllBytesAsync($"snap-{i}/op-0/x", new byte[] { 1 });
        }
    }

    private static async Task<List<(string Path, string Bytes)>> ContentsAsync(InMemoryTableFileSystem fs)
    {
        var files = new List<(string, string)>();
        await foreach (var f in fs.ListAsync(string.Empty))
        {
            files.Add((f.Path, Convert.ToHexString(await fs.ReadAllBytesAsync(f.Path))));
        }

        return files;
    }

    [Fact]
    public async Task SnapshotInPath_DoesNotExist_TreatedAsAbsent()
    {
        // Pass a snapshotDir path that has never been written to. The
        // recorder should fall back to the pure-WAL path (no snapshot,
        // no replay-skip).
        {
            var producer = Compile();
            await using var wal = await WalRecorder.CreateAsync(producer, _walDir);
            producer.Table("sales").Insert("a", 10L);
            await wal.StepAsync();
        }

        var consumer = Compile();
        var nonexistentSnapshotDir = Path.Combine(Path.GetTempPath(), "dbspnet-hybrid-missing-" + Guid.NewGuid().ToString("N"));
        try
        {
            await using var wal = await WalRecorder.CreateAsync(consumer, _walDir, nonexistentSnapshotDir);
            Assert.Equal(1L, consumer.Circuit.TickCount);   // pure replay; one tick from WAL
        }
        finally
        {
            if (Directory.Exists(nonexistentSnapshotDir))
            {
                Directory.Delete(nonexistentSnapshotDir, recursive: true);
            }
        }
    }
}
