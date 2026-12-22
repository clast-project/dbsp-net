// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Core.Collections;
using DbspNet.Persistence;
using DbspNet.Persistence.Blocks;
using DbspNet.Persistence.IO.Local;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Parser;
using DbspNet.Sql.Plan;

namespace DbspNet.Tests.Persistence;

/// <summary>The kept read handles are process-wide and other tests' reads evict them: these tests,
/// which look at which handles are kept, must not run beside any other test.</summary>
[CollectionDefinition(nameof(LocalReadHandlesSharingTests), DisableParallelization = true)]
public sealed class LocalReadHandlesSharingCollection
{
}

/// <summary>
/// A kept read handle does not hold its file in place (docs/persistence.md, "Open read handles"): the file
/// can be synced and deleted, its name reused and its directory deleted, while the handle is kept, as on Unix;
/// dropping the handles under a directory closes them, so a file system that deletes a file only when its
/// last handle closes can delete the directory too; invalidation ignores case, and a handle serves only
/// the spelling of the path it was opened under.
/// </summary>
[Collection(nameof(LocalReadHandlesSharingTests))]
public sealed class LocalReadHandlesSharingTests : IDisposable
{
    private readonly string _root = Path.Combine(Path.GetTempPath(), "dbspnet-handles-" + Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        LocalReadHandles.InvalidateUnder(_root);
        if (Directory.Exists(_root))
        {
            Directory.Delete(_root, recursive: true);
        }
    }

    private static byte Read(string fullPath)
    {
        using var lease = LocalReadHandles.Rent(fullPath);
        var b = new byte[1];
        lease.File.ReadExactly(0, b);
        return b[0];
    }

    /// <summary>Whether <paramref name="path"/> opens with no other handle on it, ours or another process's;
    /// tried for a few seconds, since a virus scanner may hold a new file open for a moment.</summary>
    private static bool OpensAlone(string path)
    {
        for (var attempt = 0; ; attempt++)
        {
            try
            {
                using var alone = new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.None);
                return true;
            }
            catch (IOException) when (attempt < 60)
            {
                Thread.Sleep(50);
            }
            catch (IOException)
            {
                return false;
            }
        }
    }

    /// <summary>Behind the store's back, so nothing drops the kept handles first: a file deleted, and a new
    /// one written under its name; then the whole directory deleted.</summary>
    [Fact]
    public async Task AKeptHandle_LetsItsFileBeDeletedAndItsNameReused_AndItsDirectoryDeleted()
    {
        var fs = new LocalTableFileSystem(_root);
        await fs.WriteAllBytesAsync("gone", new byte[] { 1 });
        await fs.WriteAllBytesAsync("sub/kept", new byte[] { 2 });
        Assert.Equal(1, Read(fs.FullPath("gone")));
        Assert.Equal(2, Read(fs.FullPath("sub/kept")));
        Assert.True(LocalReadHandles.HoldsUnder(_root));

        File.Delete(fs.FullPath("gone"));
        Assert.False(File.Exists(fs.FullPath("gone")));
        File.WriteAllBytes(fs.FullPath("gone"), [3]);
        Assert.Equal(3, File.ReadAllBytes(fs.FullPath("gone"))[0]);

        Assert.True(LocalReadHandles.HoldsUnder(Path.Combine(_root, "sub")));
        Directory.Delete(_root, recursive: true);
        Assert.False(Directory.Exists(_root));
    }

    /// <summary>A sync opens the file for writing on Windows (<c>LocalDurability.SyncFile</c>): a kept
    /// handle must share it for writing.</summary>
    [Fact]
    public async Task ASync_OfAFileWithAKeptHandle_Succeeds()
    {
        var fs = new LocalTableFileSystem(_root);
        await fs.WriteAllBytesAsync("a", new byte[] { 1 });
        Assert.Equal(1, Read(fs.FullPath("a")));
        Assert.True(LocalReadHandles.HoldsUnder(_root));

        await fs.SyncAsync(["a"]);
        Assert.Equal(1, Read(fs.FullPath("a")));
    }

    [Fact]
    public async Task InvalidateUnder_ClosesTheHandlesBelowTheDirectory_AndNoOthers()
    {
        var fs = new LocalTableFileSystem(_root);
        string[] below = ["sub/a", "sub/deeper/b"];
        string[] beside = ["sub2/c", "other/d"]; // sub2 shares sub's name as a prefix
        foreach (var f in below.Concat(beside))
        {
            await fs.WriteAllBytesAsync(f, new byte[] { 7 });
            Assert.Equal(7, Read(fs.FullPath(f)));
        }

        LocalReadHandles.InvalidateUnder(Path.Combine(_root, "sub"));

        Assert.False(LocalReadHandles.HoldsUnder(Path.Combine(_root, "sub")));
        Assert.All(below, f => Assert.True(OpensAlone(fs.FullPath(f)), f + " is still open"));
        Assert.True(LocalReadHandles.HoldsUnder(Path.Combine(_root, "sub2")));
        Assert.True(LocalReadHandles.HoldsUnder(Path.Combine(_root, "other")));

        // A trailing separator names the same directory.
        LocalReadHandles.InvalidateUnder(Path.Combine(_root, "other") + Path.DirectorySeparatorChar);
        Assert.False(LocalReadHandles.HoldsUnder(Path.Combine(_root, "other")));
        Assert.True(OpensAlone(fs.FullPath("other/d")));
        Assert.True(LocalReadHandles.HoldsUnder(Path.Combine(_root, "sub2")));
    }

    /// <summary>
    /// Invalidation ignores case, so a store under a differently cased root (one directory, on a file system
    /// that ignores case) drops the other's handles. A handle serves only the spelling it was opened under:
    /// on a case-sensitive file system "a" and "A" are two files, and each read gets its own.
    /// </summary>
    [Fact]
    public async Task Invalidation_IgnoresCase_AndAHandleServesOnlyItsOwnSpelling()
    {
        var fs = new LocalTableFileSystem(_root);
        await fs.WriteAllBytesAsync("a", new byte[] { 1 });
        var lower = fs.FullPath("a");
        var upper = fs.FullPath("A");
        if (!File.Exists(upper))
        {
            await fs.WriteAllBytesAsync("A", new byte[] { 2 }); // a case-sensitive file system
        }

        LocalRandomAccessFile Kept(string path)
        {
            using var lease = LocalReadHandles.Rent(path);
            return lease.File;
        }

        var first = Kept(lower);
        Assert.Same(first, Kept(lower));

        var other = Kept(upper);
        Assert.NotSame(first, other);
        Assert.Equal(File.ReadAllBytes(upper)[0], Read(upper));

        var again = Kept(lower);
        Assert.NotSame(other, again);
        Assert.Equal(1, Read(lower));

        LocalReadHandles.Invalidate(upper);
        Assert.NotSame(again, Kept(lower));

        LocalReadHandles.InvalidateUnder(_root.ToUpperInvariant());
        Assert.False(LocalReadHandles.HoldsUnder(_root));
    }

    /// <summary>Another spelling of a path replaces the handle kept under the first; when the new spelling cannot
    /// be opened, the replaced handle is closed all the same, since the cache no longer tracks it.</summary>
    [Fact]
    public async Task ARespellingThatCannotBeOpened_StillClosesTheHandleItReplaced()
    {
        var fs = new LocalTableFileSystem(_root);
        await fs.WriteAllBytesAsync("a", new byte[] { 1 });
        LocalRandomAccessFile kept;
        using (var lease = LocalReadHandles.Rent(fs.FullPath("a")))
        {
            kept = lease.File;
        }

        // The kept handle follows the file; neither spelling of "a" names a file now.
        File.Move(fs.FullPath("a"), fs.FullPath("b"));
        Assert.ThrowsAny<IOException>(() => LocalReadHandles.Rent(fs.FullPath("A")));

        Assert.Throws<ObjectDisposedException>(() => kept.ReadExactly(0, new byte[1]));
        Assert.False(LocalReadHandles.HoldsUnder(_root));
    }

    /// <summary>A file or directory that is not there fails its open at once. It is not a shortage of descriptors,
    /// so the idle handles stay open (they used to be closed, as on "too many open files").</summary>
    [Fact]
    public async Task OpeningAFileThatIsNotThere_KeepsTheIdleHandles()
    {
        var fs = new LocalTableFileSystem(_root);
        await fs.WriteAllBytesAsync("a", new byte[] { 1 });
        LocalRandomAccessFile Kept()
        {
            using var lease = LocalReadHandles.Rent(fs.FullPath("a"));
            return lease.File;
        }

        var kept = Kept();
        Assert.Throws<FileNotFoundException>(() => LocalReadHandles.Rent(fs.FullPath("missing")));
        Assert.Same(kept, Kept());

        // A missing directory.
        Assert.ThrowsAny<IOException>(() => LocalReadHandles.Rent(fs.FullPath("gone/missing")));
        Assert.Same(kept, Kept());
    }

    /// <summary>The spill root's exit cleanup drops the kept handles on its files before it deletes it.</summary>
    [Fact]
    public async Task TheSpillRootsExitCleanup_DropsItsHandles_AndDeletesIt()
    {
        var fs = new LocalTableFileSystem(Path.Combine(_root, "runs"));
        await fs.WriteAllBytesAsync("x.run", new byte[] { 5 });
        Assert.Equal(5, Read(fs.FullPath("x.run")));
        Assert.True(LocalReadHandles.HoldsUnder(_root));

        BlockSpill.DeleteRoot(_root);

        Assert.False(LocalReadHandles.HoldsUnder(_root));
        Assert.False(Directory.Exists(_root));
    }

    /// <summary>
    /// A circuit restored from a checkpoint reads its run files lazily through kept handles. The checkpoint's
    /// directory can still be deleted while the circuit lives (it then cannot read what it has not read yet:
    /// docs/persistence.md, "Keep the snapshot directory in place while the process runs").
    /// </summary>
    [Fact]
    public async Task ACheckpointARestoredCircuitReads_CanBeDeletedWhileTheCircuitLives()
    {
        var dir = Path.Combine(_root, "checkpoint");
        var producer = Compile();
        for (var i = 1; i <= 50; i++)
        {
            producer.Table("t").Insert(i, i * 10);
        }

        producer.Step();
        await Snapshot.WriteAsync(producer.Circuit, dir);

        var consumer = Compile();
        await Snapshot.ReadAsync(consumer.Circuit, dir);
        consumer.Table("t").Delete(2, 20);
        consumer.Step();
        Assert.Equal(49, consumer.CurrentView.Count);
        Assert.Equal(0, consumer.CurrentView.WeightOf(new StructuralRow(new object?[] { 2, 20 })).Value);
        Assert.True(LocalReadHandles.HoldsUnder(dir), "the restored circuit read no file through a kept handle");

        Directory.Delete(dir, recursive: true);
        Assert.False(Directory.Exists(dir));
        GC.KeepAlive(consumer);
    }

    /// <summary>
    /// A checkpoint directory replaced behind the store in the same process, as a restore from a backup does: a
    /// restore drops the kept handles under the store's root first (docs/persistence.md, "Open read handles"),
    /// so it reads the files as they are now. Before, the handles kept from the replaced directory's files went
    /// on reading those, and the checksums reported the new checkpoint corrupt.
    /// </summary>
    [Fact]
    public async Task ACheckpointReplacedBehindTheStore_IsRestoredAsItIsNow()
    {
        var dir = Path.Combine(_root, "checkpoint");
        var backup = Path.Combine(_root, "backup");

        // Two runs, each checkpointed at its first tick: the same file names, other rows.
        await Checkpoint(dir, Enumerable.Range(1, 50));
        await Checkpoint(backup, Enumerable.Range(101, 40));

        var first = Compile();
        await Snapshot.ReadAsync(first.Circuit, dir);
        first.Table("t").Delete(2, 20);
        first.Step();
        Assert.Equal(49, first.CurrentView.Count);
        Assert.True(LocalReadHandles.HoldsUnder(dir), "the restored circuit read no file through a kept handle");

        Directory.Delete(dir, recursive: true);
        CopyDirectory(backup, dir);

        var second = Compile();
        await Snapshot.ReadAsync(second.Circuit, dir);
        second.Table("t").Delete(102, 1020);
        second.Step();
        Assert.Equal(39, second.CurrentView.Count);
        Assert.Equal(1, second.CurrentView.WeightOf(new StructuralRow(new object?[] { 140, 1400 })).Value);
        GC.KeepAlive(first);

        // The parallel restore drops them too.
        Assert.True(LocalReadHandles.HoldsUnder(dir));
        Assert.True(SqlProgram.TryCompileParallel(
            ["CREATE TABLE t (a INT NOT NULL, b INT NOT NULL)", "CREATE VIEW v AS SELECT a, b FROM t WHERE b > 0"],
            new HashSet<string>(["v"]), 2, out var parallel, ArrowSqlSnapshotCodecs.Instance));
        using (parallel)
        {
            await Assert.ThrowsAsync<InvalidDataException>(async () => await ParallelSnapshot.ReadAsync(parallel!.Circuit, dir));
        }

        Assert.False(LocalReadHandles.HoldsUnder(dir));
    }

    /// <summary>
    /// A re-shard reads the committed checkpoint itself (<see cref="ParallelReshard.RewriteAsync"/>, which runs before
    /// the restore when the worker count changes), a window operator's store through the kept handles: it drops the
    /// handles under the store's root first too. A plain GROUP BY's files are read through fresh handles, so the test
    /// needs the window.
    /// </summary>
    [Fact]
    public async Task ACheckpointReplacedBehindTheStore_IsReshardedAsItIsNow()
    {
        var dir = Path.Combine(_root, "checkpoint");
        var backup = Path.Combine(_root, "backup");
        await WindowCheckpoint(dir, Enumerable.Range(1, 50));
        await WindowCheckpoint(backup, Enumerable.Range(101, 40));

        using var first = CompileWindow(2);
        await ParallelSnapshot.ReadAsync(first.Circuit, dir);
        foreach (var i in Enumerable.Range(1, 10))
        {
            first.Table("t").Delete(i, i * 10);
        }

        first.Step();
        Assert.Equal(40, first.Outputs["v"].CurrentView.Count);
        Assert.True(LocalReadHandles.HoldsUnder(dir), "the restored circuit read no file through a kept handle");

        Directory.Delete(dir, recursive: true);
        CopyDirectory(backup, dir);

        using var resharded = CompileWindow(3);
        var fs = new LocalTableFileSystem(dir);
        Assert.Equal(2, await ParallelReshard.RewriteAsync(fs, resharded));
        await ParallelSnapshot.ReadAsync(resharded.Circuit, fs);
        resharded.Table("t").Delete(102, 1020);
        resharded.Step();
        Assert.Equal(39, resharded.Outputs["v"].CurrentView.Count);
        Assert.Equal(1, resharded.Outputs["v"].CurrentView.WeightOf(new StructuralRow(new object?[] { 140, 1400, 1400L })).Value);
    }

    private static async Task WindowCheckpoint(string dir, IEnumerable<int> rows)
    {
        using var producer = CompileWindow(2);
        foreach (var i in rows)
        {
            producer.Table("t").Insert(i, i * 10);
        }

        producer.Step();
        await ParallelSnapshot.WriteAsync(producer.Circuit, dir);
    }

    private static ParallelCompiledProgram CompileWindow(int workers)
    {
        Assert.True(SqlProgram.TryCompileParallel(
            ["CREATE TABLE t (a INT NOT NULL, b INT NOT NULL)", "CREATE VIEW v AS SELECT a, b, SUM(b) OVER (PARTITION BY a ORDER BY b) AS s FROM t"],
            new HashSet<string>(["v"]), workers, out var program, ArrowSqlSnapshotCodecs.Instance));
        return program!;
    }

    private static async Task Checkpoint(string dir, IEnumerable<int> rows)
    {
        var producer = Compile();
        foreach (var i in rows)
        {
            producer.Table("t").Insert(i, i * 10);
        }

        producer.Step();
        await Snapshot.WriteAsync(producer.Circuit, dir);
    }

    private static void CopyDirectory(string from, string to)
    {
        foreach (var file in Directory.EnumerateFiles(from, "*", SearchOption.AllDirectories))
        {
            var target = Path.Combine(to, Path.GetRelativePath(from, file));
            Directory.CreateDirectory(Path.GetDirectoryName(target)!);
            File.Copy(file, target);
        }
    }

    private static CompiledQuery Compile()
    {
        var catalog = new Catalog();
        var resolver = new Resolver(catalog);
        resolver.Resolve(Parser.ParseStatement("CREATE TABLE t (a INT NOT NULL, b INT NOT NULL)"));
        var plan = ((SelectPlan)resolver.Resolve(Parser.ParseStatement("SELECT a, b FROM t WHERE b > 0"))).Query;
        return PlanToCircuit.Compile(plan, ArrowSqlSnapshotCodecs.Instance, new CompileOptions { StoredOutput = true });
    }
}
