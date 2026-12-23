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

    public void Dispose()
    {
        LocalFileFaults.Mutating = null;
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

    // Fail the k-th mutation under the root (only it, or it and every later one); null: none was reached.
    private async Task<string?> FaultedAsync(int k, bool andLater, Func<Task> action)
    {
        var n = 0;
        string? hit = null;
        LocalFileFaults.Mutating = (op, path) =>
        {
            if (!path.StartsWith(_root, StringComparison.Ordinal))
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
            var hit = await FaultedAsync(k, andLater, async () => await wal.WriteSnapshotAsync());

            // The caller pushes its next input before it learns whether the recorder takes it.
            Push(q, 3);
            if (retry)
            {
                // Unless the failed call had already rotated (its last deletes): then the push is an ordinary one.
                try
                {
                    await wal.WriteSnapshotAsync();
                }
                catch (InvalidOperationException e) when (e.Message.Contains("pending input", StringComparison.Ordinal))
                {
                }
            }

            try
            {
                await wal.StepAsync();
                await TickAsync(q, wal);
            }
            catch (InvalidOperationException) when (!retry)
            {
                Assert.Equal(2, q.Circuit.TickCount);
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

        var e = await Assert.ThrowsAsync<IOException>(async () => await wal.DisposeAsync());
        Assert.Contains("are lost", e.Message, StringComparison.Ordinal);
        LocalFileFaults.Mutating = null;
        Assert.False((await CheckpointVerifier.VerifyAsync(Wal)).Ok);
        await Assert.ThrowsAsync<CorruptStateException>(async () => await WalRecorder.CreateAsync(Compile(), Wal, Snap));
    }

    /// <summary>Only a segment cut at a failed write may be longer than recorded, and its recorded part is still checked.</summary>
    [Fact]
    public async Task OnlyACutSegmentMayBeLongerThanRecorded()
    {
        var file = Path.Combine(Wal, "a.0.arrows");
        foreach (var cut in new[] { false, true })
        {
            Clear();
            var q = Compile();
            var wal = await WalRecorder.CreateAsync(q, Wal);
            await TickAsync(q, wal);
            if (cut)
            {
                Push(q, 2);
                Assert.NotNull(await FaultedAsync(2, andLater: false, async () => await wal.StepAsync()));
            }

            await wal.DisposeAsync();
            var manifest = await File.ReadAllTextAsync(Path.Combine(Wal, "manifest.json"));
            Assert.Equal(cut, manifest.Contains("\"cut\"", StringComparison.Ordinal));
            var clean = await File.ReadAllBytesAsync(file);
            await File.WriteAllBytesAsync(file, [.. clean, 1, 2, 3]);
            foreach (var quick in new[] { false, true })
            {
                Assert.Equal(cut, (await CheckpointVerifier.VerifyAsync(Wal, quick)).Ok);
            }

            if (!cut)
            {
                await Assert.ThrowsAsync<CorruptStateException>(async () => await WalRecorder.CreateAsync(Compile(), Wal));
                continue;
            }

            var damaged = clean.ToArray();
            damaged[40] ^= 1;
            await File.WriteAllBytesAsync(file, damaged);
            Assert.False((await CheckpointVerifier.VerifyAsync(Wal)).Ok);
            await Assert.ThrowsAsync<CorruptStateException>(async () => await WalRecorder.CreateAsync(Compile(), Wal));
            await File.WriteAllBytesAsync(file, clean[..100]);
            Assert.False((await CheckpointVerifier.VerifyAsync(Wal, quick: true)).Ok);
            await Assert.ThrowsAsync<CorruptStateException>(async () => await WalRecorder.CreateAsync(Compile(), Wal));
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
