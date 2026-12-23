// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using CsCheck;
using DbspNet.Core.Algebra;
using DbspNet.Core.Circuit;
using DbspNet.Core.Collections;
using DbspNet.Core.Operators.Linear;
using DbspNet.Core.Operators.Nested;

namespace DbspNet.Tests.Operators.Nested;

/// <summary>
/// The semi-naive fixpoint through the Core API, on bodies that read one source
/// more than once: the self-reference twice (<c>R ⋈ R</c>) and one import twice
/// (<c>E ⋈ E</c>). Every read is an occurrence of its own; the driver binds the
/// change to one occurrence at a time. And on inputs that are multisets, of which
/// only the support counts. Checked against a batch oracle after every tick of
/// random insert/delete sequences.
/// </summary>
public class SemiNaiveFixpointOperatorTests
{
    private delegate (Stream<ZSet<(int, int), Z64>> Base, Stream<ZSet<(int, int), Z64>> Step) Body(
        NestedScopeBuilder<(int, int)> scope, Stream<ZSet<(int, int), Z64>> edges, Stream<ZSet<(int, int), Z64>> self);

    // closure(a, c) :- edges(a, c).  closure(a, c) :- closure(a, b), closure(b, c).
    private static (Stream<ZSet<(int, int), Z64>>, Stream<ZSet<(int, int), Z64>>) NonLinearClosure(
        NestedScopeBuilder<(int, int)> scope, Stream<ZSet<(int, int), Z64>> edges, Stream<ZSet<(int, int), Z64>> self)
    {
        var e = scope.Import(edges);
        var step = scope.Join(self, self, l => l.Item2, r => r.Item1, (l, r) => (l.Item1, r.Item2));
        return (e, step);
    }

    // long(a, c) :- edges(a, b), edges(b, c).  long(a, c) :- long(a, b), edges(b, c).
    // The paths of two edges or more; the base reads edges twice.
    private static (Stream<ZSet<(int, int), Z64>>, Stream<ZSet<(int, int), Z64>>) LongPaths(
        NestedScopeBuilder<(int, int)> scope, Stream<ZSet<(int, int), Z64>> edges, Stream<ZSet<(int, int), Z64>> self)
    {
        var e = scope.Import(edges);
        var twoEdges = scope.Join(e, e, l => l.Item2, r => r.Item1, (l, r) => (l.Item1, r.Item2));
        var step = scope.Join(self, e, l => l.Item2, r => r.Item1, (l, r) => (l.Item1, r.Item2));
        return (twoEdges, step);
    }

    private static (RootCircuit Circuit,
                    InputHandle<ZSet<(int, int), Z64>> Input,
                    OutputHandle<ZSet<(int, int), Z64>> Output) Build(Body body)
    {
        InputHandle<ZSet<(int, int), Z64>>? ih = null;
        OutputHandle<ZSet<(int, int), Z64>>? oh = null;
        var circuit = RootCircuit.Build(b =>
        {
            var (handle, edges) = b.ZSetInput<(int, int), Z64>();
            ih = handle;
            oh = b.Output(b.SemiNaiveFixpoint<(int, int)>((scope, self) => body(scope, edges, self)));
        });

        return (circuit, ih!, oh!);
    }

    private static HashSet<(int, int)> Closure(IEnumerable<(int, int)> edges)
    {
        var e = edges.ToHashSet();
        var tc = new HashSet<(int, int)>(e);
        var changed = true;
        while (changed)
        {
            changed = false;
            foreach (var (a, b) in tc.ToList())
            {
                foreach (var (c, d) in e)
                {
                    if (b == c && tc.Add((a, d)))
                    {
                        changed = true;
                    }
                }
            }
        }

        return tc;
    }

    private static HashSet<(int, int)> LongPathsOracle(IEnumerable<(int, int)> edges)
    {
        var e = edges.ToHashSet();
        var tc = Closure(e);
        return [.. e.SelectMany(l => tc.Where(r => r.Item1 == l.Item2).Select(r => (l.Item1, r.Item2)))];
    }

    [Fact]
    public void NonLinearClosure_ChainInOneTick_IsComplete()
    {
        var (circuit, input, output) = Build(NonLinearClosure);

        input.Push(ZSet.FromEntries(new[] { (1, 2), (2, 3), (3, 4) }.Select(e => (e, Z64.One))));
        circuit.Step();

        // (1, 4) needs closure ⋈ closure over rows derived in the same round:
        // the frontier (1, 3) or (2, 4) against R, not against the frontier alone.
        Assert.Equal(Closure([(1, 2), (2, 3), (3, 4)]), output.Current.Select(kv => kv.Key).ToHashSet());
        Assert.All(output.Current, kv => Assert.Equal(1, kv.Value.Value));
    }

    [Fact]
    public void NonLinearClosure_RandomInsertDeleteTicks_EqualsBatchEachTick() =>
        RunInsertDeleteProperty(NonLinearClosure, Closure);

    [Fact]
    public void ImportReadTwice_RandomInsertDeleteTicks_EqualsBatchEachTick() =>
        RunInsertDeleteProperty(LongPaths, LongPathsOracle);

    [Fact]
    public void InnerStreamReadTwice_IsRejected()
    {
        var ex = Assert.Throws<NotSupportedException>(() => Build((scope, edges, self) =>
        {
            var e = scope.Import(edges);
            var step = scope.Join(self, e, l => l.Item2, r => r.Item1, (l, r) => (l.Item1, r.Item2));
            return (e, scope.Union(step, step));
        }));
        Assert.Contains("more than once", ex.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void StreamOfTheOuterCircuit_IsRejected()
    {
        var ex = Assert.Throws<ArgumentException>(() => Build((scope, edges, self) =>
            (scope.Filter(edges, _ => true), self)));
        Assert.Contains("Import", ex.Message, StringComparison.Ordinal);
    }

    // reach(a, c) :- edges(a, c).  reach(a, c) :- reach(a, b), hops(b, c).
    // Both inputs are multisets (a view with duplicate rows); only their support counts.
    private static (RootCircuit Circuit,
                    InputHandle<ZSet<(int, int), Z64>> Edges,
                    InputHandle<ZSet<(int, int), Z64>> Hops,
                    OutputHandle<ZSet<(int, int), Z64>> Output) BuildReach()
    {
        InputHandle<ZSet<(int, int), Z64>>? eh = null;
        InputHandle<ZSet<(int, int), Z64>>? hh = null;
        OutputHandle<ZSet<(int, int), Z64>>? oh = null;
        var circuit = RootCircuit.Build(b =>
        {
            var (edgesHandle, edges) = b.ZSetInput<(int, int), Z64>();
            var (hopsHandle, hops) = b.ZSetInput<(int, int), Z64>();
            eh = edgesHandle;
            hh = hopsHandle;
            oh = b.Output(b.SemiNaiveFixpoint<(int, int)>((scope, self) =>
            {
                var e = scope.Import(edges);
                var h = scope.Import(hops);
                return (e, scope.Join(self, h, l => l.Item2, r => r.Item1, (l, r) => (l.Item1, r.Item2)));
            }));
        });

        return (circuit, eh!, hh!, oh!);
    }

    private static HashSet<(int, int)> ReachOracle(IEnumerable<(int, int)> edges, IEnumerable<(int, int)> hops)
    {
        var h = hops.ToHashSet();
        var r = edges.ToHashSet();
        var changed = true;
        while (changed)
        {
            changed = false;
            foreach (var (a, b) in r.ToList())
            {
                foreach (var (c, d) in h)
                {
                    if (b == c && r.Add((a, d)))
                    {
                        changed = true;
                    }
                }
            }
        }

        return r;
    }

    private static ZSet<(int, int), Z64> One((int, int) row, long weight) =>
        ZSet.FromEntries(new[] { (row, new Z64(weight)) });

    private static void Accumulate(Dictionary<(int, int), long> accumulated, ZSet<(int, int), Z64> delta)
    {
        foreach (var (row, w) in delta)
        {
            accumulated[row] = accumulated.GetValueOrDefault(row) + w.Value;
        }
    }

    [Fact]
    public void AnInputRowWhoseWeightRises_IsNoInsertion_AndDredPropagatesThroughIt()
    {
        var (circuit, edges, hops, output) = BuildReach();
        var accumulated = new Dictionary<(int, int), long>();
        edges.Push(One((0, 1), 1));
        hops.Push(One((1, 2), 1));
        circuit.Step();
        Accumulate(accumulated, output.Current);
        Assert.Equal(new HashSet<(int, int)> { (0, 1), (0, 2) }, accumulated.Where(kv => kv.Value == 1).Select(kv => kv.Key).ToHashSet());

        // Edge (0, 1) goes and hop (1, 2) rises from weight 1 to 2. Taken as an
        // insertion, the hop would be missing from the inputs before the tick, the
        // over-deletion would not reach (0, 2) from (0, 1) through it, and (0, 2)
        // would stay.
        edges.Push(One((0, 1), -1));
        hops.Push(One((1, 2), 1));
        circuit.Step();
        Accumulate(accumulated, output.Current);
        Assert.All(accumulated.Values, w => Assert.Equal(0, w));
    }

    [Fact]
    public void AnInputRow_IsPresentWhileItsSummedWeightIsPositive()
    {
        // The hop's weight after each tick: -1, 0, 1, -1, 1, 0. (0, 2) needs it.
        var (circuit, edges, hops, output) = BuildReach();
        var accumulated = new Dictionary<(int, int), long>();
        edges.Push(One((0, 1), 1));
        foreach (var (change, present) in new[] { (-1, false), (1, false), (1, true), (-2, false), (2, true), (-1, false) })
        {
            hops.Push(One((1, 2), change));
            circuit.Step();
            Accumulate(accumulated, output.Current);
            Assert.Equal(1, accumulated[(0, 1)]);
            Assert.Equal(present ? 1 : 0, accumulated.GetValueOrDefault((0, 2)));
        }
    }

    [Fact]
    public void MultisetInputs_RandomWeightChanges_EqualsBatchEachTick()
    {
        // Each op changes a row's count in one input by -2, -1, +1 or +2, below 0 too (a
        // delete before its insert): a tick may raise or lower a weight without changing the
        // support, and deltas of weight 2 are as common as deltas of weight 1. A row is
        // present while its count is positive.
        var genOp = Gen.Select(Gen.Int[0, 1], Gen.Int[0, 3], Gen.Int[0, 3], Gen.OneOfConst(-2, -1, 1, 2));
        var genPlan = genOp.Array[0, 8].Array[1, 8];

        genPlan.Sample(plan =>
        {
            var (circuit, edgesInput, hopsInput, output) = BuildReach();
            var counts = new[] { new Dictionary<(int, int), long>(), new Dictionary<(int, int), long>() };
            var accumulated = new Dictionary<(int, int), long>();
            foreach (var tick in plan)
            {
                var deltas = new[] { new Dictionary<(int, int), long>(), new Dictionary<(int, int), long>() };
                foreach (var (input, src, dst, change) in tick)
                {
                    counts[input][(src, dst)] = counts[input].GetValueOrDefault((src, dst)) + change;
                    deltas[input][(src, dst)] = deltas[input].GetValueOrDefault((src, dst)) + change;
                }

                edgesInput.Push(ZSet.FromEntries(deltas[0].Where(kv => kv.Value != 0).Select(kv => (kv.Key, new Z64(kv.Value)))));
                hopsInput.Push(ZSet.FromEntries(deltas[1].Where(kv => kv.Value != 0).Select(kv => (kv.Key, new Z64(kv.Value)))));
                circuit.Step();
                Accumulate(accumulated, output.Current);

                if (!accumulated.Values.All(v => v is 0 or 1))
                {
                    return false;
                }

                var live = accumulated.Where(kv => kv.Value == 1).Select(kv => kv.Key).ToHashSet();
                var expected = ReachOracle(
                    counts[0].Where(kv => kv.Value > 0).Select(kv => kv.Key),
                    counts[1].Where(kv => kv.Value > 0).Select(kv => kv.Key));
                if (!live.SetEquals(expected))
                {
                    return false;
                }
            }

            return true;
        }, iter: 1000);
    }

    private static void RunInsertDeleteProperty(Body body, Func<IEnumerable<(int, int)>, HashSet<(int, int)>> oracle)
    {
        var genNode = Gen.Int[0, 4];
        var genIsInsert = Gen.Int[0, 4].Select(n => n < 3); // ~3/5 inserts, 2/5 deletes
        var genPlan = Gen.Select(genNode, genNode, genIsInsert).Array[0, 6].Array[1, 8];

        genPlan.Sample(plan =>
        {
            var (circuit, input, output) = Build(body);
            var edges = new HashSet<(int, int)>();
            var accumulated = new Dictionary<(int, int), long>();
            foreach (var tick in plan)
            {
                var delta = new List<((int, int), Z64)>();
                foreach (var (src, dst, insert) in tick)
                {
                    if (insert ? edges.Add((src, dst)) : edges.Remove((src, dst)))
                    {
                        delta.Add(((src, dst), insert ? Z64.One : new Z64(-1)));
                    }
                }

                input.Push(ZSet.FromEntries(delta));
                circuit.Step();
                foreach (var (row, w) in output.Current)
                {
                    accumulated[row] = accumulated.GetValueOrDefault(row) + w.Value;
                }

                if (!accumulated.Values.All(v => v is 0 or 1))
                {
                    return false;
                }

                var live = accumulated.Where(kv => kv.Value == 1).Select(kv => kv.Key).ToHashSet();
                if (!live.SetEquals(oracle(edges)))
                {
                    return false;
                }
            }

            return true;
        }, iter: 1000);
    }
}
