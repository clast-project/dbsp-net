// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Diagnostics.CodeAnalysis;
using DbspNet.Core.Algebra;
using DbspNet.Core.Circuit;
using DbspNet.Core.Collections;
using DbspNet.Core.Operators.Stateful;

namespace DbspNet.Tests.Operators.Stateful;

/// <summary>
/// The temporal filter's index (#255) against a model that recomputes the valid rows from every row it was ever given, and
/// what the index saves: a step evaluates time keys for its input only.
/// </summary>
public class TemporalFilterOpTests
{
    private sealed record Row(int Id, long? Time);

    private sealed record Window(long? Appear, bool AppearInclusive, long? Disappear, bool DisappearInclusive)
    {
        // Int128, so that only the operator saturates: a sum past a long's range compares as the saturated one does, except
        // with a clock at that extreme, which the tests don't use.
        public bool Expired(long now, long key) =>
            Disappear is { } d && (DisappearInclusive ? now > (Int128)key + d : now >= (Int128)key + d);

        public bool Valid(long now, long key) =>
            !Expired(now, key) && (Appear is not { } a || (AppearInclusive ? now >= (Int128)key + a : now > (Int128)key + a));
    }

    /// <summary>Keeps the saved trace itself: these tests are about what the operator rebuilds from it.</summary>
    private sealed class MemoryCodec : IZSetTraceCodec<Row, Z64>
    {
        public ZSet<Row, Z64> Saved { get; set; } = ZSet<Row, Z64>.Empty;

        public string SchemaFingerprint => "row";

        public ValueTask SaveAsync(ISnapshotWriter writer, string fileName, ZSet<Row, Z64> trace, CancellationToken cancellationToken = default)
        {
            Saved = trace;
            return ValueTask.CompletedTask;
        }

        public ValueTask<ZSet<Row, Z64>> LoadAsync(ISnapshotReader reader, string fileName, CancellationToken cancellationToken = default) =>
            ValueTask.FromResult(Saved);
    }

    /// <summary>The operator beside the model; every step checks the output, the held rows and the work.</summary>
    private sealed class Rig
    {
        private readonly Window _window;
        private readonly MutableFrontier _clock = new();
        private readonly MemoryCodec _codec = new();
        private readonly Dictionary<Row, long> _model = [];
        private Dictionary<Row, long> _valid = [];
        private Stream<ZSet<Row, Z64>> _input;
        private Stream<ZSet<Row, Z64>> _output;
        private int _keysRead;

        public Rig(Window window)
        {
            _window = window;
            Build();
        }

        public TemporalFilterOp<Row> Op { get; private set; }

        [MemberNotNull(nameof(Op), nameof(_input), nameof(_output))]
        private void Build()
        {
            _input = new(ZSet<Row, Z64>.Empty);
            _output = new(ZSet<Row, Z64>.Empty);
            Op = new TemporalFilterOp<Row>(
                _input,
                _output,
                r =>
                {
                    _keysRead++;
                    return r.Time;
                },
                _window.Appear,
                _window.AppearInclusive,
                _window.Disappear,
                _window.DisappearInclusive,
                _clock,
                _codec);
        }

        public Dictionary<Row, long> Step(long now, params (Row Row, long Weight)[] changes)
        {
            _clock.AdvanceTo(now);
            _input.SetCurrent(ZSet.FromEntries(changes.Select(c => (c.Row, new Z64(c.Weight)))));
            _keysRead = 0;
            Op.Step();
            Assert.True(_keysRead <= _input.Current.Count, $"{_keysRead} time keys read for {_input.Current.Count} changes");

            foreach (var (row, weight) in changes)
            {
                _model[row] = _model.GetValueOrDefault(row) + weight;
            }

            foreach (var row in _model.Keys.ToList())
            {
                if (_model[row] == 0 || row.Time is not { } key || _window.Expired(now, key))
                {
                    _model.Remove(row);
                }
            }

            var valid = _model.Where(e => e.Value > 0 && _window.Valid(now, e.Key.Time!.Value)).ToDictionary();
            var expected = valid.Keys.Union(_valid.Keys)
                .Select(r => (Row: r, Change: valid.GetValueOrDefault(r) - _valid.GetValueOrDefault(r)))
                .Where(e => e.Change != 0).ToDictionary(e => e.Row, e => e.Change);
            _valid = valid;

            var actual = new Dictionary<Row, long>();
            foreach (var (row, weight) in _output.Current)
            {
                actual.Add(row, weight.Value);
            }

            Assert.Equal(expected, actual);
            Assert.Equal(_model.Count, Op.RetainedRows);
            return actual;
        }

        public async Task Restore()
        {
            await Op.SaveAsync(null!);
            Assert.Equal(_model, _codec.Saved.ToDictionary(e => e.Key, e => e.Value.Value));
            Build();
            await Op.LoadAsync(null!);
            Assert.Equal(_model.Count, Op.RetainedRows);
        }
    }

    private static readonly Window Both = new(0, true, 10, false);

    public static TheoryData<long?, bool, long?, bool> Windows()
    {
        var data = new TheoryData<long?, bool, long?, bool>();
        foreach (var inclusive in new[] { false, true })
        {
            data.Add(0, inclusive, null, false);
            data.Add(-3, inclusive, null, false);
            data.Add(null, false, 5, inclusive);
            foreach (var other in new[] { false, true })
            {
                data.Add(0, inclusive, 5, other);
                data.Add(2, inclusive, 2, other); // one instant, or none
                data.Add(6, inclusive, 1, other); // closes before it opens
            }
        }

        data.Add(null, false, null, false);
        return data;
    }

    [Theory]
    [MemberData(nameof(Windows))]
    public async Task RandomChanges_EqualTheModel(long? appear, bool appearInclusive, long? disappear, bool disappearInclusive)
    {
        for (var seed = 0; seed < 150; seed++)
        {
            var random = new Random(seed);
            var rig = new Rig(new Window(appear, appearInclusive, disappear, disappearInclusive));
            long now = 0;
            for (var step = 0; step < 40; step++)
            {
                // Mostly small moves or none, sometimes a jump past whole windows.
                now += random.Next(10) switch { < 4 => 0, < 9 => random.Next(1, 4), _ => random.Next(10, 30) };
                var changes = new (Row, long)[random.Next(3) == 0 ? 0 : random.Next(1, 12)];
                for (var i = 0; i < changes.Length; i++)
                {
                    // Few ids and times, so that rows share times and weights cancel, go negative and recover.
                    long? time = random.Next(20) == 0 ? null : now + random.Next(-8, 9);
                    changes[i] = (new Row(random.Next(3), time), random.Next(-2, 3));
                }

                rig.Step(now, changes);
                if (random.Next(8) == 0)
                {
                    await rig.Restore();
                }
            }

            rig.Step(now + 100);
        }
    }

    [Fact]
    public void Delete_BeforeDuringAndAfterTheWindow()
    {
        var rig = new Rig(Both);
        Row before = new(1, 5), during = new(2, 5), after = new(3, 5);
        Assert.Empty(rig.Step(0, (before, 1), (during, 1), (after, 1)));
        Assert.Empty(rig.Step(1, (before, -1)));
        Assert.Equal(2, rig.Step(5).Count);
        Assert.Equal(-1, Assert.Single(rig.Step(6, (during, -1))).Value);
        Assert.Equal(after, Assert.Single(rig.Step(15)).Key);
        Assert.Empty(rig.Step(16, (after, -1)));
        Assert.Equal(0, rig.Op.RetainedRows);
        Assert.Equal(0, rig.Op.Memory.Entries);
    }

    [Fact]
    public void ARowDeletedAndInsertedAgainWhileItWaits_IsEmittedOnce()
    {
        var rig = new Rig(Both);
        Row row = new(1, 5), other = new(2, 5), third = new(3, 5);
        rig.Step(0, (row, 1), (other, 1), (third, 1));
        for (var i = 0; i < 4; i++)
        {
            rig.Step(1, (row, -1));
            rig.Step(1, (row, 1));
        }

        Assert.Equal(1, rig.Step(5)[row]);
        Assert.Equal(-1, rig.Step(6, (row, -1))[row]);
        Assert.Equal(1, rig.Step(7, (row, 1))[row]);
        Assert.Equal(-1, rig.Step(15)[row]);
    }

    [Fact]
    public void AWeightThatGoesNegative_EmitsOnlyItsPositivePart()
    {
        var rig = new Rig(Both);
        Row row = new(1, 5);
        rig.Step(0, (row, -2));
        Assert.Empty(rig.Step(5));
        Assert.Equal(1, rig.Step(6, (row, 3))[row]);
        Assert.Equal(2, rig.Step(7, (row, 2))[row]);
        Assert.Equal(-3, rig.Step(8, (row, -4))[row]);
        Assert.Empty(rig.Step(15));
        Assert.Equal(0, rig.Op.RetainedRows);
    }

    [Fact]
    public void AStepThatCrossesABoundAndChangesTheRow_EmitsTheNetChange()
    {
        var rig = new Rig(Both);
        Row row = new(1, 5), gone = new(2, 5);
        rig.Step(0, (row, 1), (gone, 1));
        Assert.Equal(3, Assert.Single(rig.Step(5, (row, 2), (gone, -1))).Value);
        Assert.Equal(-3, Assert.Single(rig.Step(15, (row, 4))).Value);
    }

    [Fact]
    public void AJumpPastBothBounds_EmitsNothing()
    {
        var rig = new Rig(Both);
        rig.Step(0, [.. Enumerable.Range(0, 100).Select(i => (new Row(i, 5 + (i % 7)), 1L))]);
        Assert.Empty(rig.Step(1000));
        Assert.Equal(0, rig.Op.Memory.Entries);
    }

    [Theory]
    [InlineData(20)] // dequeued one by one
    [InlineData(900)] // swept in one pass
    public void ManyRowsAtOnce_CrossEachBoundOnce(int crossing)
    {
        var rig = new Rig(new Window(0, true, 5_000, false));
        var times = Enumerable.Range(1, 1_000).ToArray();
        new Random(1).Shuffle(times);
        rig.Step(0, [.. times.Select(t => (new Row(t, t), 1L))]);
        Assert.Equal(crossing, rig.Step(crossing).Count);
        Assert.Equal(1_000 - crossing, rig.Step(1_000).Count);
        Assert.Equal(crossing, rig.Step(5_000 + crossing).Count);
        Assert.Equal(1_000 - crossing, rig.Step(6_000).Count);
        Assert.Equal(0, rig.Op.Memory.Entries);
    }

    [Theory]
    [InlineData(long.MaxValue, 10L, 20L)]
    [InlineData(long.MinValue, -20L, -10L)]
    [InlineData(long.MaxValue, -10L, 10L)]
    [InlineData(long.MinValue, -10L, 10L)]
    public async Task BoundsPastTheRangeOfLong_Saturate(long extreme, long appear, long disappear)
    {
        var rig = new Rig(new Window(appear, true, disappear, false));
        var inward = extreme > 0 ? -1 : 1;
        var rows = Enumerable.Range(0, 40).Select(i => (new Row(i, extreme + (inward * i)), 1L)).ToArray();
        rig.Step(extreme > 0 ? 0 : long.MinValue + 1, rows);
        await rig.Restore();
        for (var back = 45L; back > 0; back--)
        {
            rig.Step(extreme > 0 ? long.MaxValue - back : long.MinValue + 50 - back);
        }
    }

    [Fact]
    public void DeletedRows_DoNotPileUpUntilTheirBound()
    {
        var rig = new Rig(new Window(1_000_000, true, 2_000_000, false));
        rig.Step(0, [.. Enumerable.Range(0, 10).Select(i => (new Row(-1 - i, i), 1L))]);
        for (var i = 0; i < 2_000; i++)
        {
            rig.Step(i, (new Row(i, i), 1));
            rig.Step(i, (new Row(i, i), -1));
            Assert.InRange(rig.Op.Memory.Entries, 10, 21);
        }
    }

    /// <summary>The live rows can leave by the clock alone, with no input, and the deleted rows then outnumber them.</summary>
    [Fact]
    public void DeletedRows_AreDroppedWhenTheClockRetiresTheOthers()
    {
        var rig = new Rig(Both);
        var far = Enumerable.Range(0, 10).Select(i => new Row(i, 1_000_000)).ToArray();
        rig.Step(0, [.. far.Select(r => (r, 1L)), .. far.Select(r => (r with { Time = 0 }, 1L))]);
        rig.Step(0, [.. far.Select(r => (r, -1L))]);
        Assert.Equal(20, rig.Op.Memory.Entries); // as many deleted as live: kept
        Assert.Equal(10, rig.Step(10).Count);
        Assert.Equal(0, rig.Op.Memory.Entries);
    }

    /// <summary>A delete in an appear-only filter leaves nothing at all once the row has appeared.</summary>
    [Fact]
    public void AnAppearedRowWithNoUpperBound_IsDroppedWhenDeleted()
    {
        var rig = new Rig(new Window(0, true, null, false));
        rig.Step(5, (new Row(1, 1), 1), (new Row(2, 1), 1), (new Row(3, 1), 1));
        rig.Step(5, (new Row(1, 1), -1));
        Assert.Equal(2, rig.Op.Memory.Entries);
    }
}
