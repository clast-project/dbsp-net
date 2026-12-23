// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Diagnostics;
using DbspNet.Core.IO;
using DbspNet.Persistence;
using DbspNet.Persistence.IO.Local;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Parser;
using DbspNet.Sql.Plan;

namespace DbspNet.Tests.Persistence;

/// <summary>Faults are injected process-wide (<see cref="LocalFileFaults"/>), so nothing runs beside these.</summary>
[CollectionDefinition(nameof(WalRecorderFaultTests), DisableParallelization = true)]
public class WalRecorderFaultCollection
{
}

/// <summary>
/// #136: a <see cref="WalRecorder"/> whose file operations fail, one at a time or from one on, with a caller that
/// catches the error and goes on. Whatever it does next, every tick a step accepted must be there after a dispose
/// that succeeded, and the store must verify.
/// </summary>
[Collection(nameof(WalRecorderFaultTests))]
public sealed class WalRecorderFaultTests : IDisposable
{
    private readonly string _root = Path.Combine(Path.GetTempPath(), "dbspnet-wal-faults-" + Guid.NewGuid().ToString("N"));

    private string Wal => Path.Combine(_root, "wal");

    private string Snap => Path.Combine(_root, "snap");

    // The sync checks need fsync on, whatever DBSPNET_SNAPSHOT_FSYNC says; the tests that turn it off turn it on again.
    private readonly bool _durable = Snapshot.Durable;

    public WalRecorderFaultTests() => Snapshot.Durable = true;

    public void Dispose()
    {
        LocalFileFaults.Mutating = null;
        Snapshot.Durable = _durable;
        Clear();
    }

    private void Clear()
    {
        if (Directory.Exists(_root))
        {
            Directory.Delete(_root, recursive: true);
        }
    }

    // Tick k pushes row k into both tables, so the counts say how many ticks' input each table has.
    private static CompiledQuery Compile()
    {
        var resolver = new Resolver(new Catalog());
        resolver.Resolve(Parser.ParseStatement("CREATE TABLE a (k BIGINT NOT NULL)"));
        resolver.Resolve(Parser.ParseStatement("CREATE TABLE b (k BIGINT NOT NULL)"));
        var plan = ((SelectPlan)resolver.Resolve(Parser.ParseStatement(
            "SELECT 'a' AS t, SUM(k) AS s, COUNT(*) AS n FROM a UNION ALL SELECT 'b' AS t, SUM(k) AS s, COUNT(*) AS n FROM b"))).Query;
        return PlanToCircuit.Compile(plan, ArrowSqlSnapshotCodecs.Instance);
    }

    private static void Push(CompiledQuery q, long k)
    {
        q.Table("a").Insert(k);
        q.Table("b").Insert(k);
    }

    private static async Task TickAsync(CompiledQuery q, WalRecorder wal)
    {
        Push(q, q.Circuit.TickCount + 1);
        await wal.StepAsync();
    }

    // The store opens at `ticks`, each table with the input of exactly those ticks, and takes more.
    private async Task AssertHoldsAsync(long ticks, string context, string? wal = null, string? snap = null, bool snapshots = true)
    {
        wal ??= Wal;
        snap ??= Snap;
        try
        {
            var report = await CheckpointVerifier.VerifyAsync(wal);
            Assert.True(report.Ok, string.Join("; ", report.Problems));
            var q = Compile();
            await using var recorder = await WalRecorder.CreateAsync(q, wal, snapshots ? snap : null);
            Assert.Equal(ticks, q.Circuit.TickCount);
            await TickAsync(q, recorder);
            var n = ticks + 1;
            foreach (var t in new[] { "a", "b" })
            {
                Assert.Equal(1, q.WeightOf(t, n * (n + 1) / 2, n).Value);
            }
        }
        catch (Exception e)
        {
            throw new Xunit.Sdk.XunitException($"{context}: {e.Message}\n{e}");
        }
    }

    // The log holds one segment's files and no older one's (null: whichever segment that is).
    private void AssertOnlySegment(int? id, string context)
    {
        var ids = Directory.GetFiles(Wal, "*.arrows").Select(f => Path.GetFileName(f).Split('.')[1]).ToArray();
        Assert.True(ids.Length == 2 && ids[0] == ids[1] && (id is null || ids[0] == $"{id}"), $"{context}: segments {string.Join(",", ids)}");
    }

    // Fail the k-th mutation under the root (only it, or it and every later one); null: none was reached.
    private async Task<string?> FaultedAsync(int k, bool andLater, Func<Task> action, string? under = null)
    {
        var n = 0;
        string? hit = null;
        LocalFileFaults.Mutating = (op, path) =>
        {
            if (!path.StartsWith(under ?? _root, StringComparison.Ordinal))
            {
                return;
            }

            var i = n++;
            if (i == k || (andLater && i > k))
            {
                hit ??= $"{op} {Path.GetRelativePath(_root, path)}";
                throw new IOException("disk full (injected)");
            }
        };
        try
        {
            await action();
        }
        catch (IOException)
        {
        }
        finally
        {
            LocalFileFaults.Mutating = null;
        }

        return hit;
    }

    // Run `body` for each k until the faulted action has no k-th mutation.
    private async Task SweepAsync(int atLeast, Func<int, Task<bool>> body)
    {
        var k = 0;
        while (await body(k))
        {
            Clear();
            Assert.True(++k < 500, "the sweep does not end");
        }

        Assert.True(k >= atLeast, $"only {k} fault points");
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task ASnapshotThatFailsAnywhere_LosesNoAcceptedTick(bool andLater, bool retry) =>
        await SweepAsync(30, async k =>
        {
            var q = Compile();
            var wal = await WalRecorder.CreateAsync(q, Wal, Snap);
            await TickAsync(q, wal);
            await TickAsync(q, wal);
            var failed = true;
            var hit = await FaultedAsync(k, andLater, async () =>
            {
                await wal.WriteSnapshotAsync();
                failed = false;
            });

            // The caller pushes its next input before it learns whether the recorder takes it.
            Push(q, 3);
            if (retry && failed)
            {
                await wal.WriteSnapshotAsync(); // which takes pending input only if the call before did not rotate
            }

            try
            {
                await wal.StepAsync();
                await TickAsync(q, wal);
            }
            catch (InvalidOperationException) when (!retry && failed)
            {
                Assert.Equal(2, q.Circuit.TickCount);
            }

            if (retry)
            {
                await wal.WriteSnapshotAsync();
                AssertOnlySegment(failed ? null : 2, $"k={k} [{hit}]");
            }

            await wal.DisposeAsync();
            await AssertHoldsAsync(q.Circuit.TickCount, $"k={k} [{hit}]");
            Assert.True(!retry || q.Circuit.TickCount == 4);
            return hit is not null;
        });

    [Theory]
    [InlineData(false, true)]
    [InlineData(true, true)]
    [InlineData(false, false)]
    [InlineData(true, false)]
    public async Task AStepWhoseWriteFails_IsRefusedUntilASnapshot_AndKeepsTheTicksBefore(bool andLater, bool snapshots) =>
        await SweepAsync(4, async k =>
        {
            var q = Compile();
            var wal = await WalRecorder.CreateAsync(q, Wal, snapshots ? Snap : null);
            await TickAsync(q, wal);
            await TickAsync(q, wal);
            Push(q, 3);
            var hit = await FaultedAsync(k, andLater, async () => await wal.StepAsync());
            if (hit is null)
            {
                await wal.DisposeAsync();
                return false;
            }

            Assert.Equal(2, q.Circuit.TickCount);
            await Assert.ThrowsAsync<InvalidOperationException>(async () => await wal.StepAsync());
            Assert.Equal(2, q.Circuit.TickCount);
            if (snapshots && k % 2 == 0)
            {
                // The failed tick's input is still queued: not pushed again, and in the log once.
                await wal.WriteSnapshotAsync();
                await wal.StepAsync();
                await TickAsync(q, wal);
                Assert.Equal(4, q.Circuit.TickCount);
            }

            await wal.DisposeAsync();
            await AssertHoldsAsync(q.Circuit.TickCount, $"k={k} [{hit}]", snapshots: snapshots);
            return true;
        });

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ADisposeThatFailsAnywhere_AndIsRetried_LosesNothing(bool andLater) =>
        await SweepAsync(6, async k =>
        {
            var q = Compile();
            var wal = await WalRecorder.CreateAsync(q, Wal, Snap);
            await TickAsync(q, wal);
            await TickAsync(q, wal);
            var hit = await FaultedAsync(k, andLater, async () => await wal.DisposeAsync());
            await wal.DisposeAsync();
            await AssertHoldsAsync(2, $"k={k} [{hit}]");
            return hit is not null;
        });

    /// <summary>A failed dispose leaves a recorder that a snapshot puts back to work: it must still see the input pushed.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ADisposeThatFailsAnywhere_ThenASnapshot_StillRecordsWhatIsPushed(bool andLater) =>
        await SweepAsync(6, async k =>
        {
            var q = Compile();
            var wal = await WalRecorder.CreateAsync(q, Wal, Snap);
            await TickAsync(q, wal);
            var failed = true;
            var hit = await FaultedAsync(k, andLater, async () =>
            {
                await wal.DisposeAsync();
                failed = false;
            });
            if (failed)
            {
                await wal.WriteSnapshotAsync();
                AssertOnlySegment(1, $"k={k} [{hit}]");
                await TickAsync(q, wal);
                await TickAsync(q, wal);
                Assert.Equal(3, q.Circuit.TickCount);
                await wal.DisposeAsync();
            }

            await AssertHoldsAsync(q.Circuit.TickCount, $"k={k} [{hit}]");
            return hit is not null;
        });

    [Fact]
    public async Task AnOpenThatFailsAnywhere_LeavesNoFileOpen_AndCanBeRetried() =>
        await SweepAsync(3, async k =>
        {
            Directory.CreateDirectory(Wal); // verify wants a directory, even when the first create fails
            WalRecorder? opened = null;
            var hit = await FaultedAsync(k, andLater: false, async () => opened = await WalRecorder.CreateAsync(Compile(), Wal, Snap));
            Assert.Equal(hit is null, opened is not null);
            if (opened is not null)
            {
                await opened.DisposeAsync();
            }

            await AssertHoldsAsync(0, $"k={k} [{hit}]");
            return hit is not null;
        });

    /// <summary>The documented guarantee: input is durable from a snapshot or a dispose, not from a step.</summary>
    [Theory]
    [InlineData(3)]
    [InlineData(2000)] // more than the segment file's buffer: some of it is on disk, and still not replayed
    public async Task ACrash_ReopensAtTheLastSnapshot(int stepsAfter)
    {
        if (OperatingSystem.IsWindows())
        {
            return; // the open segment is locked: no copy can be taken (see Copy)
        }

        var q = Compile();
        await using var wal = await WalRecorder.CreateAsync(q, Wal, Snap);
        await TickAsync(q, wal);
        await wal.WriteSnapshotAsync();
        for (var i = 0; i < stepsAfter; i++)
        {
            await TickAsync(q, wal);
        }

        var crashed = Path.Combine(_root, "crashed");
        Copy(_root, crashed);
        await AssertHoldsAsync(1, "crash", Path.Combine(crashed, "wal"), Path.Combine(crashed, "snap"));

        // A power loss may also lose the open segment's files, which are not synced: nothing was recorded there.
        var powerLoss = Path.Combine(_root, "power-loss");
        Copy(_root, powerLoss);
        File.Delete(Path.Combine(powerLoss, "wal", "a.1.arrows"));
        await AssertHoldsAsync(1, "power loss", Path.Combine(powerLoss, "wal"), Path.Combine(powerLoss, "snap"));
    }

    /// <summary>A snapshot that survives a power loss must find the log's record of its ticks, or the store is refused.</summary>
    [Fact]
    public async Task ASnapshotSyncsTheLogBeforeItCommits_AndADisposeDoesToo()
    {
        var q = Compile();
        var wal = await WalRecorder.CreateAsync(q, Wal, Snap);
        await TickAsync(q, wal);
        var ops = new List<string>();
        void Record() => LocalFileFaults.Mutating = (op, path) =>
        {
            lock (ops)
            {
                ops.Add($"{op} {Path.GetRelativePath(_root, path).Replace('\\', '/')}");
            }
        };

        Record();
        await wal.WriteSnapshotAsync();
        LocalFileFaults.Mutating = null;
        var synced = ops.FindIndex(o => o.StartsWith("Sync wal/", StringComparison.Ordinal));
        var manifest = ops.IndexOf("WriteFileDurable wal/manifest.json");
        var snapshot = ops.FindIndex(o => o.Contains(" snap/", StringComparison.Ordinal));
        Assert.True(synced >= 0 && synced < manifest && manifest < snapshot, string.Join("\n", ops));
        var rotated = ops.LastIndexOf("WriteFileDurable wal/manifest.json");
        Assert.InRange(rotated, snapshot, ops.FindIndex(o => o.StartsWith("Delete wal/", StringComparison.Ordinal)));

        await TickAsync(q, wal);
        ops.Clear();
        Record();
        await wal.DisposeAsync();
        LocalFileFaults.Mutating = null;
        Assert.StartsWith("Sync wal/", ops[^2], StringComparison.Ordinal);
        Assert.Equal("WriteFileDurable wal/manifest.json", ops[^1]);

        // DBSPNET_SNAPSHOT_FSYNC=off covers the log as it does the snapshots.
        Clear();
        ops.Clear();
        Snapshot.Durable = false;
        try
        {
            q = Compile();
            Record();
            wal = await WalRecorder.CreateAsync(q, Wal, Snap);
            await TickAsync(q, wal);
            await wal.WriteSnapshotAsync();
            await TickAsync(q, wal);
            await wal.DisposeAsync();
        }
        finally
        {
            LocalFileFaults.Mutating = null;
            Snapshot.Durable = true;
        }

        Assert.NotEmpty(ops);
        Assert.DoesNotContain(ops, o => o.StartsWith("Sync ", StringComparison.Ordinal) || o.StartsWith("WriteFileDurable ", StringComparison.Ordinal));
    }

    /// <summary>A file whose close fails and leaves nothing behind (an upload that did not complete).</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ASegmentThatCannotBeReadBack_IsReported_UnlessASnapshotCoversIt(bool snapshot)
    {
        if (OperatingSystem.IsWindows())
        {
            return; // the fault deletes a file that is still open, which Windows refuses
        }

        var q = Compile();
        var wal = await WalRecorder.CreateAsync(q, Wal, Snap);
        await TickAsync(q, wal);
        LocalFileFaults.Mutating = (op, path) =>
        {
            if (op == LocalFileOp.Close && Path.GetFileName(path) == "b.0.arrows")
            {
                File.Delete(path);
                throw new IOException("upload failed");
            }
        };
        if (snapshot)
        {
            await wal.WriteSnapshotAsync();
            await TickAsync(q, wal);
            await wal.DisposeAsync();
            await AssertHoldsAsync(2, "covered");
            return;
        }

        // Not only the first time: a dispose that returns says the ticks are recorded.
        for (var i = 0; i < 2; i++)
        {
            var e = await Assert.ThrowsAsync<IOException>(async () => await wal.DisposeAsync());
            Assert.Contains("may not be recorded", e.Message, StringComparison.Ordinal);
        }

        LocalFileFaults.Mutating = null;
        Assert.False((await CheckpointVerifier.VerifyAsync(Wal)).Ok);
        await Assert.ThrowsAsync<FileNotFoundException>(async () => await WalRecorder.CreateAsync(Compile(), Wal, Snap));

        // The circuit still has them.
        await wal.WriteSnapshotAsync();
        await wal.DisposeAsync();
        await AssertHoldsAsync(1, "covered later");
    }

    /// <summary>Pruned files whose delete failed are found by a later process, which touches no other file.</summary>
    [Fact]
    public async Task PrunedFilesThatWereNotDeleted_AreDeletedByALaterSnapshot_AfterAReopen()
    {
        var q = Compile();
        var wal = await WalRecorder.CreateAsync(q, Wal, Snap);
        await TickAsync(q, wal);
        LocalFileFaults.Mutating = (op, path) =>
        {
            if (op == LocalFileOp.Delete && path.StartsWith(Wal, StringComparison.Ordinal))
            {
                throw new IOException("cannot delete (injected)");
            }
        };
        await wal.WriteSnapshotAsync();
        LocalFileFaults.Mutating = null;
        await TickAsync(q, wal);
        await wal.DisposeAsync();
        string[] others = ["other.0.arrows", "a.x.arrows", "a.00.arrows", "notes.txt"];
        foreach (var name in others)
        {
            await File.WriteAllTextAsync(Path.Combine(Wal, name), "");
        }

        q = Compile();
        wal = await WalRecorder.CreateAsync(q, Wal, Snap);
        Assert.Equal(2, q.Circuit.TickCount);
        Assert.True(File.Exists(Path.Combine(Wal, "a.0.arrows")));
        await wal.WriteSnapshotAsync();
        await wal.DisposeAsync();
        Assert.Equal(
            others.Concat(["a.3.arrows", "b.3.arrows", "manifest.json"]).Order(StringComparer.Ordinal),
            Directory.GetFiles(Wal).Select(f => Path.GetFileName(f)!).Order(StringComparer.Ordinal));
    }

    /// <summary>A segment that could not be read back for a while is read again by the next dispose.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task AReadBackThatFailsForAWhile_IsRetried(bool snapshots)
    {
        var q = Compile();
        var store = new UnreadableStore(new LocalTableFileSystem(Wal));
        var wal = await WalRecorder.CreateAsync(q, store, snapshots ? new LocalTableFileSystem(Snap) : null);
        await TickAsync(q, wal);
        Push(q, 2);
        Assert.NotNull(await FaultedAsync(0, andLater: false, async () => await wal.StepAsync()));
        store.Unreadable = true;
        for (var i = 0; i < 2; i++)
        {
            var e = await Assert.ThrowsAsync<IOException>(async () => await wal.DisposeAsync());
            Assert.Equal("cannot be read (injected)", e.InnerException?.Message);
        }

        store.Unreadable = false;
        await wal.DisposeAsync();
        await AssertHoldsAsync(1, "read again", snapshots: snapshots);
    }

    /// <summary>
    /// After a failed step a file may hold more than the accepted ticks. It is recorded as it is, so that a build
    /// that knows nothing of failed writes reads the log too (WAL manifest 3), and any later change is still found.
    /// </summary>
    [Fact]
    public async Task ASegmentWithAPartOfAFailedTick_IsRecordedAsItIs()
    {
        var q = Compile();
        var wal = await WalRecorder.CreateAsync(q, Wal);
        await TickAsync(q, wal);
        Push(q, 2);
        LocalFileFaults.Mutating = (_, path) =>
        {
            if (Path.GetFileName(path) == "b.0.arrows")
            {
                throw new IOException("disk full (injected)");
            }
        };
        await Assert.ThrowsAsync<IOException>(async () => await wal.StepAsync());
        LocalFileFaults.Mutating = null;
        await wal.DisposeAsync();
        var file = Path.Combine(Wal, "a.0.arrows");
        var clean = await File.ReadAllBytesAsync(file);
        Assert.True(clean.Length > new FileInfo(Path.Combine(Wal, "b.0.arrows")).Length, "table a should have the failed tick too");
        var segment = Assert.Single((await WalManifest.ReadAsync(Path.Combine(Wal, "manifest.json"))).Segments);
        Assert.Equal((1, clean.LongLength), (segment.Ticks, segment.Files!["a"].Length));

        var last = clean.ToArray();
        last[^1] ^= 1;
        foreach (var damaged in new[] { [.. clean, 1, 2, 3], clean[..^1], last })
        {
            await File.WriteAllBytesAsync(file, damaged);
            Assert.False((await CheckpointVerifier.VerifyAsync(Wal)).Ok);
            await Assert.ThrowsAsync<CorruptStateException>(async () => await WalRecorder.CreateAsync(Compile(), Wal));
        }

        await File.WriteAllBytesAsync(file, clean);
        await AssertHoldsAsync(1, "clean", snapshots: false);
    }

    /// <summary>
    /// A process that ends with a segment not read back yet, in a snapshot at any point or after a dispose that
    /// threw: once the file can be read, the store opens with every accepted tick.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task AProcessThatEndsBeforeASegmentIsReadBack_LosesNothing_OnceItCanBeRead(bool snapshot) =>
        await SweepAsync(snapshot ? 5 : 0, async k =>
        {
            var q = Compile();
            var store = new UnreadableStore(new LocalTableFileSystem(Wal));
            var wal = await WalRecorder.CreateAsync(q, store, new LocalTableFileSystem(Snap));
            await TickAsync(q, wal);
            Push(q, 2);
            var writes = 0;
            LocalFileFaults.Mutating = (_, path) =>
            {
                if (Path.GetFileName(path) == "b.0.arrows" && writes++ > 0)
                {
                    throw new IOException("disk full (injected)");
                }
            };
            await Assert.ThrowsAsync<IOException>(async () => await wal.StepAsync());
            LocalFileFaults.Mutating = null;
            store.Unreadable = true;
            string? hit = null;
            if (snapshot)
            {
                var failed = true;
                hit = await FaultedAsync(k, andLater: true, async () =>
                {
                    await wal.WriteSnapshotAsync();
                    failed = false;
                }, under: Snap);
                if (!failed)
                {
                    await wal.DisposeAsync(); // the snapshot covers the segment
                }
            }
            else
            {
                await Assert.ThrowsAsync<IOException>(async () => await wal.DisposeAsync());
            }

            // Table b's file goes on past the accepted tick, with a part of the failed one.
            var segment = (await WalManifest.ReadAsync(Path.Combine(Wal, "manifest.json"))).Segments[0];
            if (segment.Id == 0)
            {
                Assert.True(segment.Unverified);
                Assert.True(new FileInfo(Path.Combine(Wal, "b.0.arrows")).Length > segment.Files!["b"].Length);
                Assert.True((await CheckpointVerifier.VerifyAsync(Wal, quick: true)).Ok);
            }

            Assert.True(snapshot || segment.Id == 0);
            await AssertHoldsAsync(1, $"k={k} [{hit}]");
            return hit is not null;
        });

    /// <summary>What an unverified segment's files must start with is still checked.</summary>
    [Fact]
    public async Task AnUnverifiedSegmentThatIsDamaged_IsRefused()
    {
        var q = Compile();
        var store = new UnreadableStore(new LocalTableFileSystem(Wal));
        var wal = await WalRecorder.CreateAsync(q, store);
        await TickAsync(q, wal);
        Push(q, 2);
        Assert.NotNull(await FaultedAsync(0, andLater: false, async () => await wal.StepAsync()));
        store.Unreadable = true;
        await Assert.ThrowsAsync<IOException>(async () => await wal.DisposeAsync());
        var file = Path.Combine(Wal, "a.0.arrows");
        var clean = await File.ReadAllBytesAsync(file);
        var accepted = (int)(await WalManifest.ReadAsync(Path.Combine(Wal, "manifest.json"))).Segments[0].Files!["a"].Length;
        var damaged = clean.ToArray();
        damaged[accepted - 1] ^= 1;
        foreach (var bytes in new[] { damaged, clean[..(accepted - 1)] })
        {
            await File.WriteAllBytesAsync(file, bytes);
            Assert.False((await CheckpointVerifier.VerifyAsync(Wal)).Ok);
            await Assert.ThrowsAsync<CorruptStateException>(async () => await WalRecorder.CreateAsync(Compile(), Wal));
        }

        Assert.False((await CheckpointVerifier.VerifyAsync(Wal, quick: true)).Ok); // too short

        // A length no file can have, with the file whole: it must not pass as a prefix nobody checks.
        await File.WriteAllBytesAsync(file, clean);
        var manifest = await WalManifest.ReadAsync(Path.Combine(Wal, "manifest.json"));
        var files = manifest.Segments[0].Files!.ToDictionary(f => f.Key, f => f.Value, StringComparer.Ordinal);
        files["a"] = files["a"] with { Length = -1 };
        await (manifest with { Segments = [manifest.Segments[0] with { Files = files }] })
            .WriteAsync(new LocalTableFileSystem(Wal), "manifest.json", default);
        Assert.False((await CheckpointVerifier.VerifyAsync(Wal)).Ok);
        Assert.False((await CheckpointVerifier.VerifyAsync(Wal, quick: true)).Ok);
        await Assert.ThrowsAsync<CorruptStateException>(async () => await WalRecorder.CreateAsync(Compile(), Wal));
    }

    /// <summary>A dispose retried with fsync turned on since syncs what the failed one did not.</summary>
    [Fact]
    public async Task FilesClosedWithFsyncOff_AreSynced_IfItIsOnWhenTheManifestIsWritten()
    {
        var q = Compile();
        var wal = await WalRecorder.CreateAsync(q, Wal, Snap);
        await TickAsync(q, wal);
        var ops = new List<string>();
        Snapshot.Durable = false;
        try
        {
            LocalFileFaults.Mutating = (_, path) =>
            {
                if (Path.GetFileName(path).StartsWith("manifest.json", StringComparison.Ordinal))
                {
                    throw new IOException("disk full (injected)");
                }
            };
            await Assert.ThrowsAsync<IOException>(async () => await wal.DisposeAsync());
            Snapshot.Durable = true;
            LocalFileFaults.Mutating = (op, path) =>
            {
                lock (ops)
                {
                    ops.Add($"{op} {Path.GetFileName(path)}");
                }
            };
            await wal.DisposeAsync();
        }
        finally
        {
            LocalFileFaults.Mutating = null;
            Snapshot.Durable = true;
        }

        Assert.True(ops.Count >= 2 && ops[0].StartsWith("Sync ", StringComparison.Ordinal), string.Join("\n", ops));
        await AssertHoldsAsync(1, "synced");
    }

    /// <summary>
    /// The files of a segment that cannot be read back are synced before a manifest names them, and a process
    /// that replays a segment syncs its files before its own manifest: the one that wrote them may not have.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task AnUnverifiedSegment_IsSyncedBeforeAManifestNamesIt_AndAfterAReplay(bool snapshot)
    {
        var q = Compile();
        var store = new UnreadableStore(new LocalTableFileSystem(Wal));
        var wal = await WalRecorder.CreateAsync(q, store, new LocalTableFileSystem(Snap));
        await TickAsync(q, wal);
        Push(q, 2);
        Assert.NotNull(await FaultedAsync(0, andLater: false, async () => await wal.StepAsync()));
        store.Unreadable = true;
        void AssertSyncedFirst()
        {
            var manifest = store.Durable.IndexOf("manifest.json");
            foreach (var table in new[] { "a", "b" })
            {
                Assert.True(store.Durable.IndexOf($"{table}.0.arrows") is var i && i >= 0 && i < manifest, string.Join("\n", store.Durable));
            }

            store.Durable.Clear();
        }

        store.Durable.Clear();
        LocalFileFaults.Mutating = (_, path) =>
        {
            if (path.StartsWith(Snap, StringComparison.Ordinal))
            {
                throw new IOException("disk full (injected)");
            }
        };
        try
        {
            await Assert.ThrowsAsync<IOException>(async () =>
            {
                if (snapshot)
                {
                    await wal.WriteSnapshotAsync();
                }
                else
                {
                    await wal.DisposeAsync();
                }
            });
        }
        finally
        {
            LocalFileFaults.Mutating = null;
        }

        Assert.True((await WalManifest.ReadAsync(Path.Combine(Wal, "manifest.json"))).Segments[0].Unverified);
        AssertSyncedFirst();

        store.Unreadable = false;
        await using (await WalRecorder.CreateAsync(Compile(), store, new LocalTableFileSystem(Snap)))
        {
            AssertSyncedFirst();
        }

        await AssertHoldsAsync(1, "synced");
    }

    // A store that can write but, for a while, not read.
    private sealed class UnreadableStore(LocalTableFileSystem inner) : IDurableTableFileSystem
    {
        public bool Unreadable { get; set; }

        /// <summary>What was made durable, in order.</summary>
        public List<string> Durable { get; } = [];

        public ValueTask<IRandomAccessFile> OpenReadAsync(string path, CancellationToken cancellationToken = default) =>
            Unreadable ? throw new IOException("cannot be read (injected)") : inner.OpenReadAsync(path, cancellationToken);

        public IAsyncEnumerable<TableFileInfo> ListAsync(string prefix, CancellationToken cancellationToken = default) =>
            inner.ListAsync(prefix, cancellationToken);

        public ValueTask<ISequentialFile> CreateAsync(string path, bool overwrite = false, CancellationToken cancellationToken = default) =>
            inner.CreateAsync(path, overwrite, cancellationToken);

        public ValueTask<bool> RenameAsync(string sourcePath, string targetPath, CancellationToken cancellationToken = default) =>
            inner.RenameAsync(sourcePath, targetPath, cancellationToken);

        public ValueTask DeleteAsync(string path, CancellationToken cancellationToken = default) => inner.DeleteAsync(path, cancellationToken);

        public ValueTask<bool> ExistsAsync(string path, CancellationToken cancellationToken = default) => inner.ExistsAsync(path, cancellationToken);

        public ValueTask<byte[]> ReadAllBytesAsync(string path, CancellationToken cancellationToken = default) =>
            inner.ReadAllBytesAsync(path, cancellationToken);

        public ValueTask WriteAllBytesAsync(string path, ReadOnlyMemory<byte> data, CancellationToken cancellationToken = default) =>
            inner.WriteAllBytesAsync(path, data, cancellationToken);

        public ValueTask SyncAsync(IReadOnlyCollection<string> paths, CancellationToken cancellationToken = default)
        {
            Durable.AddRange(paths);
            return inner.SyncAsync(paths, cancellationToken);
        }

        public ValueTask WriteAllBytesDurableAsync(string path, ReadOnlyMemory<byte> data, CancellationToken cancellationToken = default)
        {
            Durable.Add(path);
            return inner.WriteAllBytesDurableAsync(path, data, cancellationToken);
        }
    }

    // As a crash leaves it: what has reached the OS. An open segment is locked against another FileStream, so on
    // Unix this is cp's work; on Windows the lock is mandatory and there is no copy to take.
    private void Copy(string from, string to)
    {
        foreach (var dir in new[] { "wal", "snap" })
        {
            Directory.CreateDirectory(to);
            using var cp = Process.Start("cp", ["-R", Path.Combine(from, dir), to]);
            cp.WaitForExit();
            Assert.Equal(0, cp.ExitCode);
        }
    }
}
