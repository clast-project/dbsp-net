// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Core.Collections;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Optimizer;
using DbspNet.Sql.Parser;
using DbspNet.Sql.Plan;
using DbspNet.Sql.TypeSystem;
using Xunit;

namespace DbspNet.Tests.Sql;

/// <summary>
/// A DOUBLE NaN equals itself as a row cell (docs/input-contract.md row K), as
/// <see cref="double.Equals(double)"/> and Feldera's <c>F64</c> have it. The typed and emitted row
/// types used IEEE <c>==</c>, so a NaN row was unequal to itself and its delete never cancelled its
/// insert. Equal cells must also hash alike, whatever the NaN's payload.
/// </summary>
public class NaNEqualityTests
{
    private const string Ddl = "CREATE TABLE f (k INT NOT NULL, x DOUBLE NOT NULL)";

    private static LogicalPlan Plan(string sql)
    {
        var resolver = new Resolver(new Catalog());
        resolver.Resolve(Parser.ParseStatement(Ddl));
        return PlanOptimizer.Optimize(((SelectPlan)resolver.Resolve(Parser.ParseStatement(sql))).Query);
    }

    /// <summary>A NaN whose payload differs from <see cref="double.NaN"/>'s.</summary>
    private static readonly double OtherNaN = BitConverter.Int64BitsToDouble(0x7FF8_0000_0000_1234);

    public static IEnumerable<object[]> Queries() =>
    [
        ["SELECT k, x FROM f"],
        ["SELECT DISTINCT k, x FROM f"],
        ["SELECT k, x, COUNT(*) AS c FROM f GROUP BY k, x"],
    ];

    [Theory]
    [MemberData(nameof(Queries))]
    public void NaNRow_Retracts_OnTheDefaultCompile(string sql)
    {
        var q = PlanToCircuit.Compile(Plan(sql));
        q.Table("f").Push([([1, double.NaN], 1)]);
        q.Step();
        Assert.NotEmpty(q.Current);

        // Deleted under another NaN payload: still the same value.
        q.Table("f").Push([([1, OtherNaN], -1)]);
        q.Step();
        var net = new Dictionary<string, long>();
        foreach (var (row, w) in q.Current)
        {
            net[row.ToString()!] = net.GetValueOrDefault(row.ToString()!) + w.Value;
        }

        // The second tick retracts exactly what the first emitted: nothing is left over.
        Assert.All(net.Values, w => Assert.True(w < 0));
        Assert.Single(net);
    }

    [Theory]
    [MemberData(nameof(Queries))]
    public void NaNRow_Retracts_OnTheTypedCompile(string sql)
    {
        Assert.True(TypedPlanCompiler.TryCompile(Plan(sql), out var q));
        q!.Table("f").Push([([1, double.NaN], 1)]);
        q.Step();
        var inserted = q.Current.ToList();
        Assert.Single(inserted);
        q.Table("f").Push([([1, OtherNaN], -1)]);
        q.Step();
        var retracted = Assert.Single(q.Current);
        Assert.Equal(-inserted[0].Weight, retracted.Weight);
    }

    [Theory]
    [MemberData(nameof(Queries))]
    public void NaNRow_Retracts_InParallel(string sql)
    {
        Assert.True(TypedPlanCompiler.TryCompileParallel(Plan(sql), 3, out var q));
        using var workers = q;
        q!.Table("f").Push([([1, double.NaN], 1), ([2, 1.0], 1)]);
        q.Step();
        q.Table("f").Push([([1, OtherNaN], -1)]);
        q.Step();
        var retracted = Assert.Single(q.Current);
        Assert.True(retracted.Weight < 0);
    }

    [Theory]
    [MemberData(nameof(Queries))]
    public void NaNRow_Retracts_WithEmittedRows(string sql)
    {
        var q = PlanToCircuit.Compile(Plan(sql), EmittedEqualityCodec.Instance);
        q.Table("f").Push([([1, double.NaN], 1)]);
        q.Step();
        var inserted = q.Current.ToList();
        Assert.Single(inserted);
        q.Table("f").Push([([1, OtherNaN], -1)]);
        q.Step();
        var retracted = Assert.Single(q.Current);
        Assert.Equal(-inserted[0].Value.Value, retracted.Value.Value);
    }

    [Fact]
    public void EmittedRows_WithDifferentNaNPayloads_AreEqual_AndHashAlike()
    {
        var schema = new Schema([new SchemaColumn("k", new SqlIntegerType(false)), new SchemaColumn("x", new SqlDoubleType(false))]);
        var a = EmittedEqualityCodec.Instance.BuildRow(schema, new object?[] { 1, double.NaN });
        var b = EmittedEqualityCodec.Instance.BuildRow(schema, new object?[] { 1, OtherNaN });
        var c = EmittedEqualityCodec.Instance.BuildRow(schema, new object?[] { 1, 1.0 });
        Assert.NotEqual(typeof(StructuralRow), a.GetType());
        Assert.True(a.Equals(b));
        Assert.Equal(a.GetHashCode(), b.GetHashCode());
        Assert.False(a.Equals(c));
    }

    [Fact]
    public void EqualDoubleCells_HashAlike()
    {
        Assert.True(StructuralRowHash.CellEquals(double.NaN, OtherNaN));
        Assert.True(StructuralRowHash.CellEquals(0.0, -0.0));
        Assert.False(StructuralRowHash.CellEquals(double.NaN, 1.0));
        Assert.Equal(StructuralRowHash.Cell(double.NaN), StructuralRowHash.Cell(OtherNaN));
        Assert.Equal(StructuralRowHash.Cell(0.0), StructuralRowHash.Cell(-0.0));
        Assert.Equal(StablePartitionHash.Of(double.NaN), StablePartitionHash.Of(OtherNaN));
        Assert.Equal(StablePartitionHash.Of(0.0), StablePartitionHash.Of(-0.0));

        // APPROX_COUNT_DISTINCT counts equal values once, so its sketch hash agrees too.
        Assert.Equal(HllHashing.Hash(double.NaN), HllHashing.Hash(OtherNaN));
        Assert.Equal(HllHashing.Hash(0.0), HllHashing.Hash(-0.0));
        Assert.NotEqual(HllHashing.Hash(double.NaN), HllHashing.Hash(1.0));
    }
}
