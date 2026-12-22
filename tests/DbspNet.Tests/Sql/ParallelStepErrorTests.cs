// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Core.Circuit;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.TypeSystem;

namespace DbspNet.Tests.Sql;

/// <summary>
/// A data error fails a parallel step as it fails the serial one: the step raises the exception
/// itself, of the same type and with the same message, not the <see cref="AggregateException"/> the
/// parallel circuit gathers its workers' failures in (docs/design-data-errors.md, "Parallel steps").
/// Every case has its bad rows on several workers, and on one.
/// </summary>
public class ParallelStepErrorTests
{
    private const string Table = "CREATE TABLE t (k INT NOT NULL, x BIGINT NOT NULL, s VARCHAR NOT NULL)";

    public static TheoryData<string, SqlDialect> Cases => new()
    {
        // An overflow, a division by zero (in two dialects), a bad cast, a SUM past BIGINT.
        { "SELECT k, x * 4 AS y FROM t", SqlDialect.Default },
        { "SELECT k, 10 / (x - 7) AS y FROM t", SqlDialect.Default },
        { "SELECT k, 10 / (x - 7) AS y FROM t", SqlDialect.Feldera },
        { "SELECT k, CAST(s AS INT) AS y FROM t", SqlDialect.Default },
        { "SELECT k, SUM(x) AS y FROM t GROUP BY k", SqlDialect.Default },
    };

    private static Exception? Error(Action step)
    {
        try
        {
            step();
            return null;
        }
        catch (Exception e)
        {
            return e;
        }
    }

    [Theory]
    [MemberData(nameof(Cases))]
    public void AParallelProgram_RaisesTheSerialError(string query, SqlDialect dialect)
    {
        string[] sql = [Table, "CREATE VIEW v AS " + query];
        var outputs = new HashSet<string>(StringComparer.Ordinal) { "v" };
        foreach (var many in new[] { false, true })
        {
            var rows = Data(query, many);
            var serial = SqlProgram.Compile(sql, outputs, dialect: dialect);
            serial.Inputs["t"].Push(rows);
            var expected = Error(serial.Step);
            Assert.NotNull(expected);
            Assert.IsNotType<AggregateException>(expected);

            foreach (var workers in new[] { 2, 4 })
            {
                Assert.True(SqlProgram.TryCompileParallel(sql, outputs, workers, out var parallel, dialect: dialect));
                using (parallel)
                {
                    parallel!.Table("t").Push(rows);
                    var actual = Error(parallel.Step);
                    Assert.NotNull(actual);
                    Assert.Equal(expected.GetType(), actual.GetType());
                    Assert.Equal(expected.Message, actual.Message);

                    // The circuit stays poisoned, as the serial one does.
                    Assert.Throws<DbspNet.Core.Circuit.DbspPoisonedException>(parallel.Step);
                }
            }
        }
    }

    [Theory]
    [MemberData(nameof(Cases))]
    public void AParallelQuery_RaisesTheSerialError(string query, SqlDialect dialect)
    {
        var plan = SqlProgram.Resolve([Table, "CREATE VIEW v AS " + query], new HashSet<string>(["v"]), dialect: dialect)
            .Views.Single(v => v.ViewName == "v").Query;
        foreach (var many in new[] { false, true })
        {
            var rows = Data(query, many);
            var serial = PlanToCircuit.Compile(plan);
            serial.Table("t").Push(rows);
            var expected = Error(serial.Step);
            Assert.NotNull(expected);

            Assert.True(PlanToCircuit.TryCompileParallel(plan, 3, out var structural));
            using (structural)
            {
                structural!.Table("t").Push(rows);
                var actual = Error(structural.Step);
                Assert.Equal(expected.GetType(), actual?.GetType());
                Assert.Equal(expected.Message, actual!.Message);
            }

            if (TypedPlanCompiler.TryCompileParallel(plan, 3, out var typed))
            {
                using (typed)
                {
                    typed!.Table("t").Push(rows);
                    var actual = Error(typed.Step);
                    Assert.Equal(expected.GetType(), actual?.GetType());
                    Assert.Equal(expected.Message, actual!.Message);
                }
            }
        }
    }

    /// <summary>
    /// An <see cref="AggregateException"/> an operator raises itself (a failed background read it waited
    /// on) is the step's failure as it stands, as the serial step raises it: at W = 1, where the circuit
    /// steps inline and adds no aggregate, it is not unwrapped into its first inner exception; at W = 2 it
    /// is the first worker's failure.
    /// </summary>
    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    public void AnOperatorsOwnAggregate_KeepsItsShape(int workers)
    {
        static AggregateException Failure() => new("a background read failed", new IOException("block 1"), new IOException("block 2"));

        static void Configure(CircuitBuilder b)
        {
            var (_, s) = b.Input<int>(0, (x, y) => x + y, name: "in");
            b.Output(b.Apply(s, v => v == 0 ? v : throw Failure()), name: "out");
        }

        InputHandle<int>? input = null;
        var serial = RootCircuit.Build(b =>
        {
            var (h, s) = b.Input<int>(0, (x, y) => x + y, name: "in");
            input = h;
            b.Output(b.Apply(s, v => v == 0 ? v : throw Failure()), name: "out");
        });
        input!.Push(1);
        var expected = Assert.Throws<AggregateException>(serial.Step);

        using var parallel = ParallelCircuit.Build(workers, Configure);
        for (var w = 0; w < workers; w++)
        {
            parallel.WorkerInput<int>("in", w).Push(1);
        }

        var actual = Assert.Throws<AggregateException>(() => ParallelStepErrors.Step(parallel));
        Assert.Equal(expected.Message, actual.Message);
        Assert.Equal(expected.InnerExceptions.Select(e => e.Message), actual.InnerExceptions.Select(e => e.Message));
        Assert.All(actual.InnerExceptions, e => Assert.IsType<IOException>(e));
    }

    // The rows for a case: the overflow and the SUM need a huge x, the divisions x = 7, the cast the text.
    private static List<(object?[] Values, long Weight)> Data(string query, bool many)
    {
        var huge = query.Contains("SUM", StringComparison.Ordinal) ? long.MaxValue : long.MaxValue / 3;
        var rows = new List<(object?[], long)>();
        for (var i = 0; i < 200; i++)
        {
            var bad = many ? i % 3 == 0 : i == 17;
            long x = !bad ? i % 7 == 0 ? 8 : i % 7
                : query.Contains("x - 7", StringComparison.Ordinal) ? 7 : query.Contains("CAST", StringComparison.Ordinal) ? 1 : huge;
            rows.Add(([i % 5, x, bad && query.Contains("CAST", StringComparison.Ordinal) ? "bad" : (i % 100).ToString(System.Globalization.CultureInfo.InvariantCulture)], 1));
        }

        return rows;
    }
}
