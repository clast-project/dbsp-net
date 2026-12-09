// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Globalization;
using System.Text;

namespace DbspNet.Tests.EndToEnd.SqlLogicTest;

/// <summary>The sqllogictest harness itself: reading files, classifying, and refusing runaway joins.</summary>
public sealed class SltHarnessTests
{
    /// <summary>select5's values hold spaces (<c>table t29 row 6</c>): four lines of a four-column row are
    /// four values, not four rows.</summary>
    [Fact]
    public void ValuesWithSpaces_AreOneValuePerLine()
    {
        var file = SltFile.Parse("t.test", """
            query TT valuesort
            SELECT x, y FROM t
            ----
            table t1 row 1
            table t2 row 2

            query II rowsort
            SELECT a, b FROM t
            ----
            1 2
            3 4
            5 6
            """);
        var queries = file.Records.OfType<SltQuery>().ToList();
        Assert.Equal(["table t1 row 1", "table t2 row 2"], queries[0].Values!);

        // Three lines cannot be one value each of two columns: they are rows.
        Assert.Equal(["1", "2", "3", "4", "5", "6"], queries[1].Values!);
    }

    /// <summary>A refusal with a class is a skip of that class; a view refused so makes its readers skip too.</summary>
    [Fact]
    public void ARefusal_IsSkippedWithItsClass_AndSoAreItsReaders()
    {
        var result = SltRunner.Run(SltFile.Parse("t.test", """
            statement ok
            CREATE TABLE t(a INTEGER)

            statement ok
            INSERT INTO t VALUES(1),(1),(2)

            query I nosort
            SELECT SUM(DISTINCT a) FROM t
            ----
            3

            statement ok
            CREATE VIEW v AS SELECT AVG(DISTINCT a) AS m FROM t

            query I nosort
            SELECT m FROM v
            ----
            1

            query I nosort
            SELECT COUNT(DISTINCT a) FROM t
            ----
            2
            """));
        Assert.Equal(["aggregate-distinct"], result.Statements.Select(s => s.Class));
        Assert.Equal([SltStatus.Skip, SltStatus.Skip, SltStatus.Pass], result.Queries.Select(q => q.Status));
        Assert.Equal(["aggregate-distinct", "aggregate-distinct", null], result.Queries.Select(q => q.Class));
    }

    /// <summary>An error the batch evaluator raises too is classified by its kind (SQLite answers where
    /// PostgreSQL and Feldera raise); one the batch evaluator does not raise is a failure.</summary>
    [Fact]
    public void AnAgreedError_IsClassifiedByItsKind()
    {
        var result = SltRunner.Run(SltFile.Parse("t.test", """
            statement ok
            CREATE TABLE t(a INTEGER)

            statement ok
            INSERT INTO t VALUES(0),(2000000)

            query I nosort
            SELECT 1 / a FROM t WHERE a = 0
            ----
            NULL

            query I nosort
            SELECT a * a FROM t WHERE a > 0
            ----
            4000000000000
            """));
        Assert.Equal([SltClasses.DivisionByZero, SltClasses.IntegerOverflow], result.Queries.Select(q => q.Class));
        Assert.All(result.Queries, q => Assert.Equal(SltStatus.Skip, q.Status));
    }

    /// <summary>Review of #29: only an integer overflow is the integer-overflow class. A DECIMAL's or a
    /// REAL's overflow, agreed or not, is not SQLite's 64-bit arithmetic: it fails.</summary>
    [Fact]
    public void AnAgreedOverflow_ThatIsNotAnInteger_Fails()
    {
        var result = SltRunner.Run(SltFile.Parse("t.test", """
            statement ok
            CREATE TABLE t(a INTEGER)

            statement ok
            INSERT INTO t VALUES(5)

            query I nosort
            SELECT CAST(a AS DECIMAL(38,0)) * CAST(99999999999999999999999999999999999999 AS DECIMAL(38,0)) FROM t
            ----
            0

            query R nosort
            SELECT CAST(a * 1e300 AS REAL) FROM t
            ----
            0
            """));
        Assert.Equal([(SltStatus.Fail, (string?)null), (SltStatus.Fail, null)], result.Queries.Select(q => (q.Status, q.Class)));
    }

    /// <summary>The integer-overflow test reads the stack, not the SQL alone: a DECIMAL overflow is
    /// refused even where the SQL never says DECIMAL.</summary>
    [Fact]
    public void IsIntegerOverflow_ReadsWhereTheOverflowWasRaised()
    {
        static OverflowException Raise(string sql)
        {
            var p = DbspNet.Sql.Compiler.SqlProgram.Compile(["CREATE TABLE t (a INTEGER)", "CREATE VIEW v AS " + sql], new HashSet<string> { "v" });
            p.Table("t").Push([([5], 1L)]);
            var ex = Assert.ThrowsAny<Exception>(() => p.Step());
            return Assert.IsType<OverflowException>(RandomPrograms.ProgramOracle.Root(ex));
        }

        Assert.True(SltClasses.IsIntegerOverflow(Raise("SELECT a + 2147483647 AS x FROM t"), ""));
        Assert.True(SltClasses.IsIntegerOverflow(Raise("SELECT CAST(a * 1e20 AS INTEGER) AS x FROM t"), ""));
        Assert.False(SltClasses.IsIntegerOverflow(
            Raise("SELECT CAST(a AS DECIMAL(38,0)) * CAST(99999999999999999999999999999999999999 AS DECIMAL(38,0)) AS x FROM t"), ""));

        // The two guards behind the stack: a program that uses DECIMAL at all (should a DECIMAL kernel be
        // inlined into the expression's method, the stack could not tell), and an overflow with a message
        // of its own thrown straight from a compiled expression.
        var integer = Raise("SELECT a + 2147483647 AS x FROM t");
        Assert.False(SltClasses.IsIntegerOverflow(integer, "CREATE TABLE u (d decimal(10, 2))"));
        var own = System.Linq.Expressions.Expression.Lambda<Action>(
            System.Linq.Expressions.Expression.Throw(System.Linq.Expressions.Expression.Constant(new OverflowException("out of range for TIMESTAMP")))).Compile();
        Assert.False(SltClasses.IsIntegerOverflow(Assert.Throws<OverflowException>(own), ""));
    }

    /// <summary>A wrong answer that AVG typed as Calcite types it corrects is the AVG class; any other
    /// wrong answer beside an AVG still fails.</summary>
    [Fact]
    public void AWrongAnswer_ThatCalcitesAvgTypingCorrects_IsTheAvgClass()
    {
        var result = SltRunner.Run(SltFile.Parse("t.test", """
            query I nosort
            SELECT 74 / + + COALESCE ( - 40, - AVG ( + - 63 ), COALESCE ( + - 12, + 33 ) ) + 4
            ----
            3

            query I nosort
            SELECT 74 / + + COALESCE ( - 40, - AVG ( + - 63 ), COALESCE ( + - 12, + 33 ) ) + 4
            ----
            99
            """));
        Assert.Equal([SltClasses.AvgType, null], result.Queries.Select(q => q.Class));
        Assert.Equal([SltStatus.Skip, SltStatus.Fail], result.Queries.Select(q => q.Status));

        // ALL is dropped; AVG(DISTINCT …) is left alone (it is refused as aggregate-distinct).
        var rewritten = SltDialect.AvgAsCalcite("SELECT AVG ( ALL x ), avg(y + (1)), AVG ( DISTINCT z ) FROM t");
        Assert.Equal("SELECT(SUM(x)/COUNT(x)),(SUM(y+(1))/COUNT(y+(1))),AVG(DISTINCTz)FROMt",
            string.Concat(rewritten!.Where(c => !char.IsWhiteSpace(c))));
        Assert.Null(SltDialect.AvgAsCalcite("SELECT a FROM t"));
    }

    /// <summary>A wrong answer is never classified, whatever its text.</summary>
    [Fact]
    public void AWrongAnswer_IsAFailure()
    {
        var result = SltRunner.Run(SltFile.Parse("t.test", """
            statement ok
            CREATE TABLE t(a INTEGER)

            statement ok
            INSERT INTO t VALUES(1)

            query I nosort
            SELECT a FROM t
            ----
            2
            """));
        Assert.Equal(SltStatus.Fail, Assert.Single(result.Queries).Status);
    }

    /// <summary>A comma join the engine would build as a cross product past the limit is skipped before it
    /// runs (select5); the same tables linked by keys run.</summary>
    [Fact]
    public void ACrossProductPastTheLimit_IsSkippedBeforeItRuns()
    {
        var sb = new StringBuilder();
        foreach (var t in new[] { "x", "y", "z" })
        {
            sb.Append(CultureInfo.InvariantCulture, $"statement ok\nCREATE TABLE {t}(k INTEGER)\n\n");
            sb.Append(CultureInfo.InvariantCulture, $"statement ok\nINSERT INTO {t} VALUES").AppendJoin(",", Enumerable.Range(1, 60).Select(i => $"({i})")).Append("\n\n");
        }

        sb.Append("query I nosort\nSELECT COUNT(*) FROM x, y, z WHERE x.k + y.k + z.k = 3\n----\n1\n\n");
        sb.Append("query I nosort\nSELECT COUNT(*) FROM x, y, z WHERE x.k = y.k AND y.k = z.k\n----\n60\n");
        var result = SltRunner.Run(SltFile.Parse("t.test", sb.ToString()));
        Assert.Equal([SltClasses.JoinReordering, null], result.Queries.Select(q => q.Class));
        Assert.Equal([SltStatus.Skip, SltStatus.Pass], result.Queries.Select(q => q.Status));
    }

    /// <summary>Review of #29: INSERT … SELECT's source is a query like any other, so a SELECT without FROM
    /// reads the one-row table there too; and a source column without a name (<c>a + 10</c>) is read by
    /// position (its synthesized name was neither spellable nor unique).</summary>
    [Fact]
    public void InsertSelect_WithoutFrom_Inserts()
    {
        var result = SltRunner.Run(SltFile.Parse("t.test", """
            statement ok
            CREATE TABLE t(a INTEGER, b INTEGER)

            statement ok
            INSERT INTO t SELECT 1, 2

            statement ok
            INSERT INTO t SELECT a + 10, b * 2 FROM t

            query II rowsort
            SELECT a, b FROM t
            ----
            1
            2
            11
            4
            """));
        Assert.True(result.Statements.Count == 0, string.Join("; ", result.Statements.Select(s => $"line {s.Line}: {s.Detail}")));
        Assert.Equal([SltStatus.Pass], result.Queries.Select(q => q.Status));
    }

    /// <summary>Review of #29: a join reached through CTEs is counted too, whether the CTEs are its inputs or
    /// the join sits inside one.</summary>
    [Fact]
    public void ACrossProductThroughCtes_IsSkippedBeforeItRuns()
    {
        var sb = new StringBuilder();
        foreach (var t in new[] { "x", "y" })
        {
            sb.Append(CultureInfo.InvariantCulture, $"statement ok\nCREATE TABLE {t}(k INTEGER)\n\n");
            sb.Append(CultureInfo.InvariantCulture, $"statement ok\nINSERT INTO {t} VALUES").AppendJoin(",", Enumerable.Range(1, 400).Select(i => $"({i})")).Append("\n\n");
        }

        sb.Append("query I nosort\nWITH a AS (SELECT * FROM x), b AS (SELECT * FROM y) SELECT COUNT(*) FROM a, b\n----\n160000\n\n");
        sb.Append("query I nosort\nWITH c AS (SELECT x.k FROM x, y) SELECT COUNT(*) FROM c\n----\n160000\n");
        var result = SltRunner.Run(SltFile.Parse("t.test", sb.ToString()));
        Assert.Equal(
            [(SltStatus.Skip, (string?)SltClasses.JoinReordering), (SltStatus.Skip, SltClasses.JoinReordering)],
            result.Queries.Select(q => (q.Status, q.Class)));
    }

    /// <summary>Review of #29: an equi join pairs no NULL keys, so 400 × 400 rows keyed all NULL build no
    /// pairs and run; they are not a cross product past the limit.</summary>
    [Fact]
    public void NullJoinKeys_PairWithNothing_InTheCount()
    {
        var sb = new StringBuilder();
        foreach (var t in new[] { "x", "y" })
        {
            sb.Append(CultureInfo.InvariantCulture, $"statement ok\nCREATE TABLE {t}(k INTEGER, v INTEGER)\n\n");
            sb.Append(CultureInfo.InvariantCulture, $"statement ok\nINSERT INTO {t} VALUES").AppendJoin(",", Enumerable.Range(1, 400).Select(i => $"(NULL, {i})")).Append("\n\n");
        }

        sb.Append("query I nosort\nSELECT COUNT(*) FROM x JOIN y ON x.k = y.k\n----\n0\n");
        var result = SltRunner.Run(SltFile.Parse("t.test", sb.ToString()));
        Assert.Equal([(SltStatus.Pass, (string?)null)], result.Queries.Select(q => (q.Status, q.Class)));
    }

    /// <summary>Review of #29: the replay passes through states the final tables no longer show. 400 rows in
    /// each of x and y, then y deleted: the final cross product is empty, but the tick that inserts y builds
    /// 160,000 pairs. The count covers every row the history ever inserted.</summary>
    [Fact]
    public void ACrossProductOnlyTheHistoryBuilds_IsSkippedBeforeItRuns()
    {
        var sb = new StringBuilder();
        foreach (var t in new[] { "x", "y" })
        {
            sb.Append(CultureInfo.InvariantCulture, $"statement ok\nCREATE TABLE {t}(k INTEGER)\n\n");
            sb.Append(CultureInfo.InvariantCulture, $"statement ok\nINSERT INTO {t} VALUES").AppendJoin(",", Enumerable.Range(1, 400).Select(i => $"({i})")).Append("\n\n");
        }

        sb.Append("statement ok\nDELETE FROM y\n\n");
        sb.Append("query I nosort\nSELECT COUNT(*) FROM x, y\n----\n0\n");
        var result = SltRunner.Run(SltFile.Parse("t.test", sb.ToString()));
        Assert.Equal([(SltStatus.Skip, (string?)SltClasses.JoinReordering)], result.Queries.Select(q => (q.Status, q.Class)));
    }
}
