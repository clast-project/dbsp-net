// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Core.Circuit;
using Xunit;

namespace DbspNet.Tests.Circuit;

/// <summary>Releasing a tick's stream values after their last reader (docs/design-bounded-memory.md §3b).</summary>
public class StreamReleaseTests
{
    private sealed class Producer : IOperator
    {
        public readonly Stream<object> Out = new();
        private int _tick;

        public void Step() => Out.SetCurrent(++_tick);
    }

    // Reads its input through a field the scan walks.
    private sealed class FieldReader(Stream<object> input) : IOperator
    {
        public readonly List<object?> Seen = [];

        public void Step() => Seen.Add(input.Current);
    }

    // Reads its input through a dictionary.
    private sealed class DictionaryReader(Stream<object> input) : IOperator
    {
        private readonly Dictionary<string, Stream<object>> _inputs = new() { ["in"] = input };
        public readonly List<object?> Seen = [];

        public void Step() => Seen.Add(_inputs["in"].Current);
    }

    // Reads its input through a lazy sequence: found through the iterator's fields.
    private sealed class LazyReader(Stream<object> input) : IOperator
    {
        private readonly IEnumerable<Stream<object>> _inputs = Yield(input);
        public readonly List<object?> Seen = [];

        public void Step() => Seen.Add(_inputs.First().Current);

        private static IEnumerable<Stream<object>> Yield(Stream<object> s)
        {
            yield return s;
        }
    }

    // Reads its input from the end of a collection too large to walk.
    private sealed class HugeListReader(Stream<object> input) : IOperator
    {
        private readonly List<object> _inputs = [.. Enumerable.Repeat<object>("filler", 70_000), input];
        public readonly List<object?> Seen = [];

        public void Step() => Seen.Add(((Stream<object>)_inputs[^1]).Current);
    }

    // Holds a query plan's columns, as compiled closures do (issue #8): more than the scan walks, but
    // of a namespace its assembly declares stream-free.
    private sealed class PlanHolder(Stream<object> input) : IOperator
    {
        private readonly object _columns = Enumerable.Range(0, 70_000)
            .Select(i => new DbspNet.Sql.Plan.SchemaColumn("c" + i, new DbspNet.Sql.TypeSystem.SqlIntegerType(false))).ToList();
        public readonly List<object?> Seen = [];

        public void Step() => Seen.Add(input.Current);
    }

    // Holds more trace blocks than the scan walks, as a restored trace does (issue #8).
    private sealed class BlockHolder(Stream<object> input) : IOperator
    {
        private readonly object _blocks = new List<DbspNet.Core.Operators.Stateful.Blocks.ITraceBlock?>(new DbspNet.Core.Operators.Stateful.Blocks.ITraceBlock?[70_000]);
        public readonly List<object?> Seen = [];

        public void Step() => Seen.Add(input.Current);
    }

    private static RootCircuit Build(params IOperator[] ops) =>
        RootCircuit.Build(builder =>
        {
            foreach (var op in ops)
            {
                builder.AddRawOperator(op);
            }
        });

    [Fact]
    public void A_value_is_released_after_its_last_reader()
    {
        if (!StreamRelease.Enabled)
        {
            return; // DBSPNET_STREAM_RELEASE=0
        }

        var p = new Producer();
        var r = new FieldReader(p.Out);
        var circuit = Build(p, r);
        for (var i = 0; i < 3; i++)
        {
            circuit.Step();
        }

        Assert.Equal([1, 2, 3], r.Seen.Cast<int>());
        Assert.Null(p.Out.Current); // released once r had read it
    }

    [Fact]
    public void A_reader_through_a_collection_is_found()
    {
        if (!StreamRelease.Enabled)
        {
            return; // DBSPNET_STREAM_RELEASE=0
        }

        var p = new Producer();
        var r = new FieldReader(p.Out);
        var d = new DictionaryReader(p.Out);
        var circuit = Build(p, r, d);
        for (var i = 0; i < 3; i++)
        {
            circuit.Step();
        }

        Assert.Equal([1, 2, 3], d.Seen.Cast<int>());
        Assert.Null(p.Out.Current); // released, after d
    }

    [Fact]
    public void A_reader_through_a_lazy_sequence_is_found()
    {
        if (!StreamRelease.Enabled)
        {
            return; // DBSPNET_STREAM_RELEASE=0
        }

        var p = new Producer();
        var r = new FieldReader(p.Out);
        var lazy = new LazyReader(p.Out);
        var circuit = Build(p, r, lazy);
        for (var i = 0; i < 3; i++)
        {
            circuit.Step();
        }

        Assert.Equal([1, 2, 3], lazy.Seen.Cast<int>());
        Assert.Null(p.Out.Current);
    }

    [Fact]
    public void An_operator_the_scan_cannot_see_into_keeps_every_later_value_alive()
    {
        if (!StreamRelease.Enabled)
        {
            return; // DBSPNET_STREAM_RELEASE=0
        }

        var p = new Producer();
        var r = new FieldReader(p.Out);
        var huge = new HugeListReader(p.Out);
        var circuit = Build(p, r, huge);
        for (var i = 0; i < 3; i++)
        {
            circuit.Step();
        }

        // Without the opaque rule the value is released after r, and the huge list's reader reads null.
        Assert.Equal([1, 2, 3], huge.Seen.Cast<int>());
        Assert.Null(p.Out.Current); // still released, after it
    }

    [Fact]
    public void A_query_plan_or_trace_blocks_are_not_walked()
    {
        // Each holder's state is past the scan's element limit, so walking it would mark the holder
        // opaque; the stream-free rules skip it, and its reader is still found through its field.
        var p = new Producer();
        var plan = new PlanHolder(p.Out);
        var blocks = new BlockHolder(p.Out);
        var readers = StreamRelease.ScanReaders([p, plan, blocks]);

        Assert.Empty(readers.Opaque);
        Assert.Equal([1, 2], readers.ByStream[p.Out].Where(i => i != 0)); // 0: the producer's own field
    }

    // Emits a list of tick-many items: a value with a Count.
    private sealed class ListProducer : IOperator
    {
        public readonly Stream<List<int>> Out = new();
        private int _tick;

        public void Step() => Out.SetCurrent([.. Enumerable.Range(0, ++_tick)]);
    }

    private sealed class ListReader(Stream<List<int>> input) : IOperator
    {
        public readonly List<int> Counts = [];

        public void Step() => Counts.Add(input.Current.Count);
    }

    [Fact]
    public void The_first_tick_releases_too()
    {
        if (!StreamRelease.Enabled)
        {
            return; // DBSPNET_STREAM_RELEASE=0
        }

        // §5.6 (R0): a batch that is one tick held every value to its end.
        var p = new Producer();
        var r = new FieldReader(p.Out);
        var circuit = Build(p, r);
        circuit.Step();

        Assert.Equal([1], r.Seen.Cast<int>());
        Assert.Null(p.Out.Current);
    }

    [Fact]
    public void A_reader_before_its_producer_keeps_the_value_in_every_tick()
    {
        if (!StreamRelease.Enabled)
        {
            return; // DBSPNET_STREAM_RELEASE=0
        }

        // Feedback: before reads the previous tick's value, so releasing after the reader that
        // follows the producer would hand it null next tick. The value is never released — in the
        // first tick either, where the producer is only known once it writes.
        var p = new Producer();
        var before = new FieldReader(p.Out);
        var after = new FieldReader(p.Out);
        var circuit = Build(before, p, after);
        for (var i = 0; i < 3; i++)
        {
            circuit.Step();
        }

        Assert.Equal([null, 1, 2], before.Seen);
        Assert.Equal([1, 2, 3], after.Seen.Cast<int>());
        Assert.Equal(3, p.Out.Current);
    }

    [Fact]
    public void A_released_value_keeps_its_count()
    {
        if (!StreamRelease.Enabled)
        {
            return; // DBSPNET_STREAM_RELEASE=0
        }

        // Introspection (LastOutputRows) reads the count after the step, when release has dropped
        // the value: it read 0 from the second tick on (and, with R0, from the first).
        var p = new ListProducer();
        var r = new ListReader(p.Out);
        var circuit = Build(p, r);
        for (var i = 1; i <= 3; i++)
        {
            circuit.Step();
            Assert.Null(p.Out.Current);
            Assert.Equal(i, p.Out.LastCount);
        }

        Assert.Equal([1, 2, 3], r.Counts);
    }

    [Fact]
    public void An_input_is_released_after_its_last_reader_and_reads_zero_on_a_quiet_tick()
    {
        if (!StreamRelease.Enabled)
        {
            return; // DBSPNET_STREAM_RELEASE=0
        }

        // §5.10: an input is written by its handle's commit before every step (its zero when nothing
        // was pushed), so it can go once its last reader has run — in the first tick too, where a
        // bulk load's whole input otherwise lived to the next tick.
        InputHandle<object> handle = null!;
        Stream<object> input = null!;
        FieldReader first = null!, last = null!;
        var circuit = RootCircuit.Build(b =>
        {
            (handle, input) = b.Input<object>(0, (_, y) => y);
            first = new FieldReader(input);
            last = new FieldReader(input);
            b.AddRawOperator(first);
            b.AddRawOperator(last);
        });

        handle.Push(1);
        circuit.Step();
        Assert.Null(input.Current);
        circuit.Step(); // nothing pushed: the readers see the zero, not a released null
        Assert.Null(input.Current);
        handle.Push(3);
        circuit.Step();
        Assert.Null(input.Current);

        Assert.Equal([1, 0, 3], first.Seen.Cast<int>());
        Assert.Equal([1, 0, 3], last.Seen.Cast<int>());
    }

    [Fact]
    public void A_stream_written_outside_the_step_but_not_every_tick_is_kept()
    {
        if (!StreamRelease.Enabled)
        {
            return; // DBSPNET_STREAM_RELEASE=0
        }

        // Written once, before any step, and read every tick (a value set from outside, like a
        // clock advanced only now and then): unlike an input it is not written again, so releasing
        // it would hand later ticks null.
        var external = new Stream<object>();
        external.SetCurrent(5);
        var reader = new FieldReader(external);
        var circuit = Build(reader);
        for (var i = 0; i < 3; i++)
        {
            circuit.Step();
        }

        Assert.Equal([5, 5, 5], reader.Seen.Cast<int>());
    }

    // Issue #77: a profiled step ran its own loop, which never released a stream, never learned the
    // release plan, and never ran high pressure's push.
    // Which streams hold a value after each operator of each tick, with each tick stepped profiled
    // (true) or not; the readers' sightings ride along, so a release too early would show too.
    private static List<string> ReleaseTimeline(bool[] profiled)
    {
        InputHandle<object> handle = null!;
        Stream<object> input = null!;
        var p1 = new Producer();
        var p2 = new Producer();
        var readers = new List<FieldReader>();
        var circuit = RootCircuit.Build(b =>
        {
            (handle, input) = b.Input<object>(0, (_, y) => y);
            b.AddRawOperator(p1);
            foreach (var r in new[] { new FieldReader(input), new FieldReader(p1.Out), new FieldReader(p1.Out) })
            {
                readers.Add(r);
                b.AddRawOperator(r);
            }

            b.AddRawOperator(p2);
            readers.Add(new FieldReader(p2.Out));
            b.AddRawOperator(readers[^1]);
        });

        var timeline = new List<string>();
        var outer = RootCircuit.AfterOperatorStep;
        RootCircuit.AfterOperatorStep = (c, i) =>
        {
            outer?.Invoke(c, i);
            if (ReferenceEquals(c, circuit))
            {
                timeline.Add($"{i}: in={input.Current is not null} p1={p1.Out.Current is not null} p2={p2.Out.Current is not null}");
            }
        };

        try
        {
            for (var t = 0; t < profiled.Length; t++)
            {
                circuit.ProfileOperators = profiled[t];
                handle.Push(10 + t);
                circuit.Step();
                timeline.Add($"tick {t}: in={input.Current is not null} p1={p1.Out.Current is not null} p2={p2.Out.Current is not null}");
            }
        }
        finally
        {
            RootCircuit.AfterOperatorStep = outer;
        }

        foreach (var r in readers)
        {
            timeline.Add(string.Join(",", r.Seen));
        }

        return timeline;
    }

    [Theory]
    [InlineData(true, true, true)]
    [InlineData(true, false, false)]
    [InlineData(false, true, true)]
    [InlineData(false, true, false)]
    public void A_profiled_step_releases_what_an_unprofiled_one_does(bool t0, bool t1, bool t2)
    {
        if (!StreamRelease.Enabled)
        {
            return; // DBSPNET_STREAM_RELEASE=0
        }

        var expected = ReleaseTimeline([false, false, false]);
        Assert.Contains("tick 0: in=False p1=False p2=False", expected); // the first tick releases too
        Assert.Equal(expected, ReleaseTimeline([t0, t1, t2]));
    }

    // Records the pressure relief in place while it steps.
    private sealed class ReliefWatcher : IOperator
    {
        public readonly List<object?> Seen = [];

        public void Step() => Seen.Add(DbspNet.Core.Operators.Stateful.Blocks.PressureRelief.Current);
    }

    [Fact]
    public void A_profiled_step_runs_with_its_pressure_relief_and_still_profiles()
    {
        var watcher = new ReliefWatcher();
        var circuit = Build(new Producer(), watcher);
        circuit.Step();
        circuit.ProfileOperators = true;
        circuit.Step();
        circuit.Step();

        // Traces list themselves only with a relief in place, and high pressure pushes only through it.
        Assert.Equal([circuit.Relief, circuit.Relief, circuit.Relief], watcher.Seen);
        Assert.Null(DbspNet.Core.Operators.Stateful.Blocks.PressureRelief.Current);
        var profile = circuit.CollectOperatorProfile();
        Assert.Equal(2, profile.Count);
    }
}
