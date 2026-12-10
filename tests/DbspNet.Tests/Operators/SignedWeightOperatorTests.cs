// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Core.Algebra;
using DbspNet.Core.Circuit;
using DbspNet.Core.Collections;
using DbspNet.Core.Operators.Linear;
using DbspNet.Core.Operators.Stateful;

namespace DbspNet.Tests.Operators;

/// <summary>
/// Weights other than +1 through the stateful operators: a join's output weight is the product of its
/// pair's weights (a right-side multiplicity or retraction included), and DISTINCT holds a row exactly
/// while its integrated weight is positive, so a negative weight is absent, not present.
/// </summary>
public class SignedWeightOperatorTests
{
    private sealed record Person(int Id, string Name);

    private sealed record Role(int PersonId, string RoleName);

    private static (RootCircuit Circuit, InputHandle<ZSet<Person, Z64>> Left, InputHandle<ZSet<Role, Z64>> Right, OutputHandle<ZSet<(string Name, string RoleName), Z64>> Output)
        BuildJoin(bool sharedRight, Func<(string Name, string RoleName), bool>? residual = null)
    {
        InputHandle<ZSet<Person, Z64>>? li = null;
        InputHandle<ZSet<Role, Z64>>? ri = null;
        OutputHandle<ZSet<(string, string), Z64>>? oh = null;
        var c = RootCircuit.Build(b =>
        {
            var (lh, ls) = b.ZSetInput<Person, Z64>();
            var (rh, rs) = b.ZSetInput<Role, Z64>();
            li = lh;
            ri = rh;
            var lIdx = b.IndexBy(ls, p => p.Id);
            var rIdx = b.IndexBy(rs, r => r.PersonId);
            oh = b.Output(sharedRight
                ? b.IncrementalInnerJoinSharedRight(lIdx, rIdx, b.Arrange(rIdx), (_, p, r) => (p.Name, r.RoleName), residual)
                : b.IncrementalInnerJoin(lIdx, rIdx, (_, p, r) => (p.Name, r.RoleName), residual: residual));
        });
        return (c, li!, ri!, oh!);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void Join_OutputWeight_IsTheProductOfThePairsWeights(bool sharedRight)
    {
        var (c, left, right, oh) = BuildJoin(sharedRight);
        left.Push(ZSet.Singleton(new Person(1, "alice"), Z64.One));
        c.Step();

        // A right row twice over joins twice.
        right.Push(ZSet.Singleton(new Role(1, "admin"), new Z64(2)));
        c.Step();
        Assert.Equal(new Z64(2), oh.Current.WeightOf(("alice", "admin")));

        // Retracting one copy on the right retracts one joined row.
        right.Push(ZSet.Singleton(new Role(1, "admin"), new Z64(-1)));
        c.Step();
        Assert.Equal(new Z64(-1), oh.Current.WeightOf(("alice", "admin")));

        // A left row three times over, against the remaining right copy.
        left.Push(ZSet.Singleton(new Person(1, "alice"), new Z64(2)));
        c.Step();
        Assert.Equal(new Z64(2), oh.Current.WeightOf(("alice", "admin")));
    }

    [Fact]
    public void SharedRightJoin_ResidualErrorOnARealPair_FailsTheStep()
    {
        var (c, left, right, _) = BuildJoin(sharedRight: true, residual: o => o.RoleName == "boom" ? throw new OverflowException() : true);
        left.Push(ZSet.Singleton(new Person(1, "alice"), Z64.One));
        c.Step();

        right.Push(ZSet.Singleton(new Role(1, "boom"), Z64.One));
        Assert.Throws<OverflowException>(() => c.Step());
    }

    [Fact]
    public void SharedRightJoin_ResidualErrorOnAPairThatNeverExists_DoesNotFailTheStep()
    {
        // The tick deletes alice and inserts "boom": the pair forms at +1 and -1, in neither state.
        var (c, left, right, oh) = BuildJoin(sharedRight: true, residual: o => o.RoleName == "boom" ? throw new OverflowException() : true);
        left.Push(ZSet.Singleton(new Person(1, "alice"), Z64.One));
        c.Step();

        left.Push(ZSet.Singleton(new Person(1, "alice"), new Z64(-1)));
        right.Push(ZSet.Singleton(new Role(1, "boom"), Z64.One));
        c.Step();
        Assert.True(oh.Current.IsEmpty);
    }

    [Fact]
    public void Distinct_NegativeWeight_IsAbsent()
    {
        InputHandle<ZSet<string, Z64>>? ih = null;
        OutputHandle<ZSet<string, Z64>>? oh = null;
        var c = RootCircuit.Build(b =>
        {
            var (h, s) = b.ZSetInput<string, Z64>();
            ih = h;
            oh = b.Output(b.Distinct(s));
        });

        // A delete that arrives before its insert: the integrated weight is -1, the row absent.
        ih!.Push(ZSet.Singleton("a", new Z64(-1)));
        c.Step();
        Assert.True(oh!.Current.IsEmpty);

        // The insert brings it to 0: still absent, so nothing to retract.
        ih.Push(ZSet.Singleton("a", Z64.One));
        c.Step();
        Assert.True(oh.Current.IsEmpty);

        // And from 0 to +1 it appears.
        ih.Push(ZSet.Singleton("a", Z64.One));
        c.Step();
        Assert.Equal(Z64.One, oh.Current.WeightOf("a"));
    }
}
