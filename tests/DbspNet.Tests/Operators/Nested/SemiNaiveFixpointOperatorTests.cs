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
/// change to one occurrence at a time. Checked against a batch oracle after every
/// tick of random insert/delete sequences.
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
