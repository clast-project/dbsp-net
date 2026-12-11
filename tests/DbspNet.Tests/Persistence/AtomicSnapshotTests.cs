// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Buffers;
using System.Globalization;
using System.Text;
using DbspNet.Core.Circuit;
using DbspNet.Core.IO;
using DbspNet.Persistence;

namespace DbspNet.Tests.Persistence;

/// <summary>
/// Atomic-commit semantics for <see cref="Snapshot.WriteAsync(RootCircuit, string, int, CancellationToken)"/>
/// under the versioned layout: each new snapshot is staged at
/// <c>{snapshotDir}/snap-T.tmp/</c>, atomically renamed to
/// <c>snap-T/</c>, and committed by an atomic update of
/// <c>{snapshotDir}/current.txt</c>. Crashes anywhere in the sequence
/// leave either the prior snapshot or the new one fully readable
/// (whichever <c>current.txt</c> names) — never a half-mixed state.
/// </summary>
public class AtomicSnapshotTests : IDisposable
{
    private readonly string _snapshotDir;

    public AtomicSnapshotTests()
    {
        _snapshotDir = Path.Combine(
            Path.GetTempPath(), "dbspnet-atomic-" + Guid.NewGuid().ToString("N"));
    }

    public void Dispose()
    {
        if (Directory.Exists(_snapshotDir))
        {
            Directory.Delete(_snapshotDir, recursive: true);
        }

        GC.SuppressFinalize(this);
    }

    /// <summary>
    /// Test op: writes <see cref="Value"/> as a string. Optionally throws
    /// on Save (simulating a crash mid-write).
    /// </summary>
    private sealed class FaultableCounterOp : IOperator, ISnapshotable
    {
        public int Value { get; set; }

        public bool ThrowOnSave { get; set; }

        public void Step() => Value++;

        public async ValueTask SaveAsync(ISnapshotWriter writer, CancellationToken cancellationToken = default)
        {
            if (ThrowOnSave)
            {
                throw new InvalidOperationException("simulated crash mid-Save");
            }

            await using var file = await writer.CreateAsync("value.txt", cancellationToken).ConfigureAwait(false);
            var bytes = Encoding.UTF8.GetBytes(Value.ToString(CultureInfo.InvariantCulture));
            await file.WriteAsync(bytes, cancellationToken).ConfigureAwait(false);
        }

        public async ValueTask LoadAsync(ISnapshotReader reader, CancellationToken cancellationToken = default)
        {
            await using var file = await reader.OpenReadAsync("value.txt", cancellationToken).ConfigureAwait(false);
            var length = await file.GetLengthAsync(cancellationToken).ConfigureAwait(false);
            using var owner = await file.ReadAsync(new FileRange(0, length), cancellationToken).ConfigureAwait(false);
            var text = Encoding.UTF8.GetString(owner.Memory.Span[..(int)length]);
            Value = int.Parse(text, CultureInfo.InvariantCulture);
        }

        public string SchemaFingerprint => "faultable-counter";
    }

    private static RootCircuit Build(params IOperator[] ops)
    {
        return RootCircuit.Build(builder =>
        {
            foreach (var op in ops)
            {
                builder.AddRawOperator(op);
            }
        });
    }

    [Fact]
    public async Task Write_OverwritingAtSameTick_PointsToLatest()
    {
        // Two writes at the same tick (Value mutates between them, but
        // circuit.TickCount stays 0 since we never Step). Both target
        // the same snap-{0}/ — second one overwrites the per-op blobs
        // and current.txt names it.
        var op = new FaultableCounterOp { Value = 1 };
        var circuit = Build(op);
        await Snapshot.WriteAsync(circuit, _snapshotDir);

        op.Value = 2;
        await Snapshot.WriteAsync(circuit, _snapshotDir);

        Assert.True(await Snapshot.ExistsAsync(_snapshotDir));

        var consumerOp = new FaultableCounterOp();
        var consumer = Build(consumerOp);
        await Snapshot.ReadAsync(consumer, _snapshotDir);
        Assert.Equal(2, consumerOp.Value);
    }

    [Fact]
    public async Task Write_ThrowsMidSave_PriorSnapshotUntouched()
    {
        // Establish a "good" snapshot at tick 0.
        var op = new FaultableCounterOp { Value = 7 };
        var circuit = Build(op);
        await Snapshot.WriteAsync(circuit, _snapshotDir);

        // Step so the next write would target snap-1 (different from
        // the existing snap-0). Then make Save throw.
        circuit.Step();
        op.ThrowOnSave = true;
        await Assert.ThrowsAsync<InvalidOperationException>(async () => await Snapshot.WriteAsync(circuit, _snapshotDir));

        // The prior good snapshot (snap-0) is still loadable: its
        // current.txt still names it.
        op.ThrowOnSave = false;
        var consumerOp = new FaultableCounterOp();
        var consumer = Build(consumerOp);
        await Snapshot.ReadAsync(consumer, _snapshotDir);
        // CounterOp.Value was 8 (incremented by Step) when we tried to
        // write the second snapshot. That write failed, so the loaded
        // value comes from the original snap-0 where Value was 7.
        Assert.Equal(7, consumerOp.Value);
    }

    [Fact]
    public async Task Write_FailedMidSave_LeavesNoVisibleSnapshot()
    {
        // Mid-Save throw with no prior snapshot: current.txt is never
        // committed, so the partial state on disk is invisible to
        // readers. (Per-blob orphans may exist as orphan keys but
        // Snapshot.Exists / Read only consult current.txt.)
        var op = new FaultableCounterOp { Value = 1, ThrowOnSave = true };
        var circuit = Build(op);
        await Assert.ThrowsAsync<InvalidOperationException>(async () => await Snapshot.WriteAsync(circuit, _snapshotDir));

        Assert.False(await Snapshot.ExistsAsync(_snapshotDir));

        // Next successful write commits cleanly.
        op.ThrowOnSave = false;
        await Snapshot.WriteAsync(circuit, _snapshotDir);
        Assert.True(await Snapshot.ExistsAsync(_snapshotDir));

        var consumerOp = new FaultableCounterOp();
        var consumer = Build(consumerOp);
        await Snapshot.ReadAsync(consumer, _snapshotDir);
        Assert.Equal(1, consumerOp.Value);
    }

    [Fact]
    public async Task Read_StaleCurrentPointer_ThrowsFileNotFound()
    {
        // Manually point current.txt at a snap-T that doesn't exist —
        // simulates a corrupt or hand-edited pointer. Read should
        // surface a clear "missing manifest" error rather than silently
        // proceeding.
        Directory.CreateDirectory(_snapshotDir);
        await Snapshot.WriteCurrentPointerAsync(
            new DbspNet.Persistence.IO.Local.LocalTableFileSystem(_snapshotDir), null, "snap-999", 0, default);

        var consumer = Build(new FaultableCounterOp());
        await Assert.ThrowsAsync<FileNotFoundException>(async () => await Snapshot.ReadAsync(consumer, _snapshotDir));
    }

    [Fact]
    public async Task Exists_ReturnsTrue_AfterSuccessfulWrite()
    {
        var op = new FaultableCounterOp { Value = 1 };
        var circuit = Build(op);
        await Snapshot.WriteAsync(circuit, _snapshotDir);
        Assert.True(await Snapshot.ExistsAsync(_snapshotDir));
    }

    [Fact]
    public async Task Exists_ReturnsFalse_WhenDirectoryDoesNotExist()
    {
        Assert.False(await Snapshot.ExistsAsync(_snapshotDir));
    }

    [Fact]
    public async Task Exists_ReturnsFalse_WhenCurrentTxtMissing()
    {
        // Simulate orphan snap-T from a crash before current.txt was
        // committed. Without current.txt, no snapshot exists from the
        // reader's perspective.
        Directory.CreateDirectory(Path.Combine(_snapshotDir, "snap-0"));
        File.WriteAllText(
            Path.Combine(_snapshotDir, "snap-0", "manifest.json"),
            "{}");

        Assert.False(await Snapshot.ExistsAsync(_snapshotDir));
    }

    [Fact]
    public async Task Write_OrphanSnapDir_DoesNotAffectCurrentSnapshot()
    {
        // Establish a real snapshot at snap-0.
        var op = new FaultableCounterOp { Value = 5 };
        var circuit = Build(op);
        await Snapshot.WriteAsync(circuit, _snapshotDir);

        // Drop a fake orphan snap-99 alongside (simulating a crash
        // between snap-T rename and current.txt commit). Read should
        // ignore it because current.txt names snap-0.
        Directory.CreateDirectory(Path.Combine(_snapshotDir, "snap-99"));

        var consumerOp = new FaultableCounterOp();
        var consumer = Build(consumerOp);
        await Snapshot.ReadAsync(consumer, _snapshotDir);
        Assert.Equal(5, consumerOp.Value);
    }
}
