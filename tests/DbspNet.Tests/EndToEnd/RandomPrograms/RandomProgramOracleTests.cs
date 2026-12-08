// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using Apache.Arrow;
using DbspNet.Arrow;
using DbspNet.Sql.Compiler;

namespace DbspNet.Tests.EndToEnd.RandomPrograms;

/// <summary>
/// The oracles' own rules: what counts as an error every run agrees on, that the runner oracle
/// steps as the runner does, and that the in-memory sink checks what it decodes. A lax oracle
/// passes while the engine is wrong, so each rule has a test that fails with the rule undone.
/// </summary>
public sealed class RandomProgramOracleTests
{
    [Fact]
    public void AgreedError_IsOneRecognizedDataError_WithOneMessage()
    {
        var overflow = new OverflowException("The result does not fit NUMERIC(9,2).");
        Assert.Equal("OverflowException: The result does not fit NUMERIC(9,2).",
            ProgramOracle.AgreedError([overflow, new OverflowException(overflow.Message), new AggregateException(new OverflowException(overflow.Message))]));
        Assert.Equal("InputContractException: a scalar subquery returned more than one row (2)",
            ProgramOracle.AgreedError([new InputContractException("a scalar subquery returned more than one row (2)"), new InputContractException("a scalar subquery returned more than one row (2)")]));

        // A parallel step where two workers threw the same error (found by seed 48117826128, W=2).
        Assert.Equal("ArithmeticException: Function does not accept floating point Not-a-Number values.",
            ProgramOracle.AgreedError([
                new ArithmeticException("Function does not accept floating point Not-a-Number values."),
                new AggregateException(
                    new ArithmeticException("Function does not accept floating point Not-a-Number values."),
                    new ArithmeticException("Function does not accept floating point Not-a-Number values.")),
            ]));
        Assert.Null(ProgramOracle.AgreedError([overflow, new AggregateException(new OverflowException(overflow.Message), new InvalidCastException("x"))]));

        // An unrelated failure beside the expected one, two different errors, or a bug-class error
        // everywhere is not agreement.
        Assert.Null(ProgramOracle.AgreedError([overflow, CaughtNullReference()]));
        Assert.Null(ProgramOracle.AgreedError([overflow, new OverflowException("Arithmetic operation resulted in an overflow.")]));
        Assert.Null(ProgramOracle.AgreedError([overflow, new DivideByZeroException(overflow.Message)]));
        Assert.Null(ProgramOracle.AgreedError([new InvalidCastException("x"), new InvalidCastException("x")]));
    }

    private static Exception CaughtNullReference()
    {
        try
        {
            string? s = Environment.ProcessorCount < 0 ? "" : null;
            return new InvalidOperationException(s!.Length.ToString(System.Globalization.CultureInfo.InvariantCulture));
        }
        catch (NullReferenceException ex)
        {
            return ex;
        }
    }

    /// <summary>
    /// A version that makes a view fail and a later version in the same runner batch that removes
    /// the offending row: the runners fail on the first one's step, so the oracle must step version
    /// by version too, not evaluate the batch's final snapshot (which is fine).
    /// </summary>
    [Fact]
    public async Task RunnerOracle_StepsVersionByVersion_SoATransientErrorIsAgreed()
    {
        // The first runner batch takes ticks 0 and 1 together (the grouping is the seed's).
        var seed = Enumerable.Range(0, 100).First(s => new Random(s ^ 0x5bd1e995).Next(1, 4) >= 2);
        var family = TypeFamily.ByName("int");
        var sql = "SELECT k, CAST(y AS DECIMAL(9,2)) AS e FROM a";
        object?[] big = [1, 1, 1099511627776L, 0];
        var program = new RandomProgram(
            family,
            seed,
            Signed: false,
            [new ProgramView("v1", sql, sql)],
            [[new Push("a", [(big, 1)])], [new Push("a", [(big, -1)])]]);

        var outcome = await RunnerOracle.RunAsync(program, workers: 2);
        Assert.Null(outcome.Divergence);
        Assert.StartsWith("OverflowException:", outcome.AgreedError);
    }

    [Fact]
    public async Task MemorySink_RejectsACopyThatDecodesAsADifferentRow()
    {
        var schema = SqlProgram.Compile(["CREATE TABLE t (k INT)", "CREATE VIEW v AS SELECT k FROM t"], new HashSet<string> { "v" })
            .Outputs["v"].Schema;
        RecordBatch Batch(params object?[] cells) =>
            new(ArrowSchemaBridge.ToArrow(schema), [ArrowColumns.Build(schema[0].Type, cells)], cells.Length);

        var sink = new RunnerOracle.MemorySink("v");
        await sink.BindSchemaAsync(schema, default);
        await sink.ApplyChangesAsync(Batch(1, 1), ["key", "key"], [], 0, default);
        Assert.Equal(2, sink.Contents["(n1)"]);

        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await sink.ApplyChangesAsync(Batch(2), ["key"], [], 1, default));
    }
}
