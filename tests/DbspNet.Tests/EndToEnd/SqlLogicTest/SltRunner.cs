// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Globalization;
using System.Text;
using System.Text.RegularExpressions;
using DbspNet.Core.Algebra;
using DbspNet.Core.Collections;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Parser.Ast;
using DbspNet.Sql.Plan;
using DbspNet.Sql.TypeSystem;
using DbspNet.Tests.EndToEnd.RandomPrograms;

namespace DbspNet.Tests.EndToEnd.SqlLogicTest;

/// <summary>What happened to one query.</summary>
internal enum SltStatus
{
    Pass,
    Fail,
    Skip,
}

/// <summary>One query's outcome. <see cref="Detail"/> is the failure (or skip) text; <see cref="Error"/>
/// is the engine's error, when one was raised.</summary>
internal sealed record SltOutcome(int Line, SltStatus Status, string Detail, Exception? Error = null)
{
    /// <summary>The skip or failure class (<see cref="SltClasses"/>), set when classified.</summary>
    public string? Class { get; init; }
}

/// <summary>Everything one file did: every query's outcome, and the statements the harness could not run.</summary>
internal sealed record SltFileResult(string File, IReadOnlyList<SltOutcome> Queries, IReadOnlyList<SltOutcome> Statements)
{
    public int Count(SltStatus s) => Queries.Count(q => q.Status == s);
}

/// <summary>
/// Runs a sqllogictest file on the engine, incrementally.
/// <para>
/// <b>Statements</b> build the tables' change history, not a database. <c>CREATE TABLE</c> and
/// <c>CREATE VIEW</c> are kept as DDL. An <c>INSERT</c>'s rows, and the rows a <c>DELETE</c> removes, are
/// evaluated by our own batch evaluator (<see cref="BatchPlanEvaluator"/>) over the tables as they stand,
/// and recorded as a delta: inserts at +1, deletions as retractions. <c>CREATE INDEX</c> is ignored, as
/// Feldera's runner ignores it.
/// </para>
/// <para>
/// <b>A query</b> becomes a view in a fresh program (the server's compile settings) over the current
/// tables and views. The history so far goes in as a change stream over several ticks, with some rows
/// retracted and reinserted on the way so that every file exercises retractions. Every intermediate state
/// is a state the tables really passed through, or a sub-bag of one. After each tick the view is compared
/// with the batch evaluator over the same tables (incremental ≡ batch), the last tick included; after the
/// last, with the file's expected result too.
/// </para>
/// </summary>
internal sealed class SltRunner
{
    private const string QueryView = "slt_query";

    /// <summary>The most pairs any join may build (<see cref="SltJoinCost"/>); a step cannot be interrupted.</summary>
    private const double MaxIntermediateRows = 100_000;

    /// <summary>The one-row table a SELECT without FROM reads (<see cref="SltDialect.FromOneRow"/>); the
    /// harness selects an INSERT's literal values from it too.</summary>
    private const string OneRow = SltDialect.OneRow;

    private readonly List<TableState> _tables = [];
    private readonly List<(string Name, string Ddl)> _views = [];
    private readonly List<Change> _history = [];

    public SltRunner(int ticks = 3, bool checkIncremental = true)
    {
        Ticks = ticks;
        CheckIncremental = checkIncremental;
        var ddl = $"CREATE TABLE {OneRow} (x INTEGER)";
        var one = new TableState(OneRow, ddl, SqlProgram.Resolve([ddl], new HashSet<string>()).Tables[0].Schema);
        _tables.Add(one);
        Record(one, [(new object?[] { 1 }, 1L)]);
    }

    public int Ticks { get; }

    public bool CheckIncremental { get; }

    /// <summary>Run every record of <paramref name="file"/> in order.</summary>
    public static SltFileResult Run(SltFile file, int ticks = 3, bool checkIncremental = true)
    {
        var runner = new SltRunner(ticks, checkIncremental);
        var queries = new List<SltOutcome>();
        var statements = new List<SltOutcome>();

        // A view whose CREATE was refused for a classified reason: what reads it fails for that reason.
        var refusedViews = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        foreach (var record in file.Records)
        {
            switch (record)
            {
                case SltStatement s:
                    if (runner.Statement(s) is { } failed)
                    {
                        var cls = Refusal(failed, s.Sql, refusedViews);
                        if (cls is not null && CreateView.Match(SltDialect.Statement(s.Sql)) is { Success: true } cv)
                        {
                            refusedViews[cv.Groups[1].Value] = cls;
                        }

                        statements.Add(cls is null ? failed : failed with { Status = SltStatus.Skip, Class = cls });
                    }

                    break;
                case SltQuery q:
                    var outcome = runner.Query(q);
                    if (outcome.Status == SltStatus.Fail && Refusal(outcome, q.Sql, refusedViews) is { } qc)
                    {
                        outcome = outcome with { Status = SltStatus.Skip, Class = qc };
                    }
                    else if (outcome is { Status: SltStatus.Fail, Error: null } && IsWrongAnswer(outcome)
                        && SltDialect.AvgAsCalcite(q.Sql) is { } calcite
                        && runner.Query(q with { Sql = calcite }).Status == SltStatus.Pass)
                    {
                        // A wrong answer is never classified by its text; this one is right under
                        // Calcite's typing of AVG, and only that.
                        outcome = outcome with { Status = SltStatus.Skip, Class = SltClasses.AvgType };
                    }

                    queries.Add(outcome);
                    break;
                case SltExcluded { IsQuery: true } x:
                    queries.Add(new SltOutcome(x.Line, SltStatus.Skip, x.Condition) { Class = SltClasses.Condition });
                    break;
            }
        }

        return new SltFileResult(file.Name, queries, statements);
    }

    /// <summary>The final view differs from the file's answer (and agreed with the batch evaluator on the
    /// way): not a divergence, an error or a refusal.</summary>
    private static bool IsWrongAnswer(SltOutcome o) =>
        o.Detail.StartsWith("values differ", StringComparison.Ordinal)
        || o.Detail.StartsWith("hash ", StringComparison.Ordinal)
        || o.Detail.StartsWith("expected ", StringComparison.Ordinal);

    private static readonly Regex UnknownObject = new(@"unknown table '(\w+)'|no view (\w+)$", RegexOptions.CultureInvariant);

    /// <summary>
    /// The class of a failure that is the engine refusing the SQL (it does not resolve or parse), or that
    /// reads a view refused for a classified reason; null for anything else, which stays a failure.
    /// </summary>
    private static string? Refusal(SltOutcome failed, string sql, Dictionary<string, string> refusedViews)
    {
        if (failed.Class is not null)
        {
            return failed.Class;
        }

        if (failed.Error is null || ProgramOracle.Root(failed.Error) is not (ResolveException or DbspNet.Sql.Parser.ParseException or InvalidOperationException))
        {
            return null;
        }

        var text = Describe(failed.Error);
        if (UnknownObject.Match(text) is { Success: true } m
            && refusedViews.TryGetValue(m.Groups[1].Success ? m.Groups[1].Value : m.Groups[2].Value, out var inherited))
        {
            return inherited;
        }

        return ProgramOracle.Root(failed.Error) is InvalidOperationException ? null : SltClasses.Classify(text, sql);
    }

    // ---------------------------------------------------------------- statements

    /// <summary>Apply a statement; the outcome when it did not do what the file expects, else null.</summary>
    public SltOutcome? Statement(SltStatement s)
    {
        Exception? error = null;
        try
        {
            Apply(SltDialect.Statement(s.Sql));
        }
        catch (Exception ex)
        {
            error = ex;
        }

        if (s.ExpectError)
        {
            return error is null
                ? new SltOutcome(s.Line, SltStatus.Fail, "statement should have failed: " + s.Sql)
                : null;
        }

        return error is null
            ? null
            : new SltOutcome(s.Line, SltStatus.Fail, $"statement failed: {s.Sql}\n  {Describe(error)}", error);
    }

    private static readonly Regex CreateTable = new(@"^CREATE\s+TABLE\s+(\w+)", RegexOptions.IgnoreCase | RegexOptions.CultureInvariant);
    private static readonly Regex CreateView = new(@"^CREATE\s+VIEW\s+(\w+)", RegexOptions.IgnoreCase | RegexOptions.CultureInvariant);
    private static readonly Regex DropObject = new(@"^DROP\s+(TABLE|VIEW|INDEX)\s+(IF\s+EXISTS\s+)?(\w+)\s*$", RegexOptions.IgnoreCase | RegexOptions.CultureInvariant);
    private static readonly Regex CreateIndex = new(@"^CREATE\s+(UNIQUE\s+)?INDEX\b", RegexOptions.IgnoreCase | RegexOptions.CultureInvariant);
    private static readonly Regex Insert = new(@"^INSERT\s+INTO\s+(\w+)\s*(\(([^)]*)\))?\s*(VALUES\b(.*)|(SELECT\b.*))$", RegexOptions.IgnoreCase | RegexOptions.Singleline | RegexOptions.CultureInvariant);
    private static readonly Regex Delete = new(@"^DELETE\s+FROM\s+(\w+)\s*(WHERE\s+(.*))?$", RegexOptions.IgnoreCase | RegexOptions.Singleline | RegexOptions.CultureInvariant);

    private void Apply(string sql)
    {
        if (CreateIndex.IsMatch(sql))
        {
            return;
        }

        if (CreateTable.Match(sql) is { Success: true } ct)
        {
            var name = ct.Groups[1].Value;
            if (Find(name) is not null || _views.Any(v => Same(v.Name, name)))
            {
                throw new InvalidOperationException($"table {name} already exists");
            }

            var resolved = SqlProgram.Resolve([.. _tables.Select(t => t.Ddl), sql], new HashSet<string>(), true, NullCollation.Low, NumericDialect.Feldera);
            var plan = resolved.Tables[^1];
            _tables.Add(new TableState(name, sql, plan.Schema));
            return;
        }

        if (CreateView.Match(sql) is { Success: true } cv)
        {
            var name = cv.Groups[1].Value;
            if (Find(name) is not null || _views.Any(v => Same(v.Name, name)))
            {
                throw new InvalidOperationException($"view {name} already exists");
            }

            SqlProgram.Resolve([.. Ddl(), sql], new HashSet<string>(), true, NullCollation.Low, NumericDialect.Feldera);
            _views.Add((name, sql));
            return;
        }

        if (DropObject.Match(sql) is { Success: true } drop)
        {
            var kind = drop.Groups[1].Value.ToUpperInvariant();
            var name = drop.Groups[3].Value;
            var ifExists = drop.Groups[2].Success;
            if (kind == "INDEX")
            {
                return;
            }

            if (kind == "VIEW")
            {
                var i = _views.FindIndex(v => Same(v.Name, name));
                if (i < 0)
                {
                    if (ifExists)
                    {
                        return;
                    }

                    throw new InvalidOperationException($"no view {name}");
                }

                _views.RemoveAt(i);
                return;
            }

            var table = Find(name);
            if (table is null)
            {
                if (ifExists)
                {
                    return;
                }

                throw new InvalidOperationException($"no table {name}");
            }

            _tables.Remove(table);
            _history.RemoveAll(c => ReferenceEquals(c.Table, table));
            return;
        }

        if (Insert.Match(sql) is { Success: true } ins)
        {
            var table = Find(ins.Groups[1].Value) ?? throw new InvalidOperationException($"no table {ins.Groups[1].Value}");
            var columns = ins.Groups[3].Success
                ? ins.Groups[3].Value.Split(',').Select(c => c.Trim()).ToList()
                : table.Schema.Columns.Select(c => c.Name).ToList();
            var rows = ins.Groups[5].Success
                ? InsertValues(table, columns, ins.Groups[5].Value)
                : InsertSelect(table, columns, ins.Groups[6].Value);
            Record(table, rows.Select(r => (r, 1L)));
            return;
        }

        if (Delete.Match(sql) is { Success: true } del)
        {
            var table = Find(del.Groups[1].Value) ?? throw new InvalidOperationException($"no table {del.Groups[1].Value}");
            var where = del.Groups[2].Success ? " WHERE " + del.Groups[3].Value : "";
            var removed = Evaluate($"SELECT * FROM {table.Name}{where}");
            Record(table, removed.Select(kv => (Cells(kv.Key), -kv.Value.Value)));
            return;
        }

        throw new NotSupportedException("statement not supported by the harness: " + sql);
    }

    private List<object?[]> InsertValues(TableState table, List<string> columns, string valuesText)
    {
        var rows = new List<object?[]>();
        foreach (var tuple in SltDialect.Tuples(valuesText))
        {
            if (tuple.Count != columns.Count)
            {
                throw new InvalidOperationException($"INSERT has {columns.Count} columns but {tuple.Count} values");
            }

            var select = "SELECT " + string.Join(", ", table.Schema.Columns.Select(c =>
            {
                var at = columns.FindIndex(n => Same(n, c.Name));
                return $"CAST({(at < 0 ? "NULL" : tuple[at])} AS {TypeName(c.Type)})";
            })) + $" FROM {OneRow}";
            rows.AddRange(Evaluate(select).SelectMany(kv => Enumerable.Repeat(Cells(kv.Key), checked((int)kv.Value.Value))));
        }

        return rows;
    }

    private List<object?[]> InsertSelect(TableState table, List<string> columns, string selectSql)
    {
        // The source query as a view, then a projection that casts each of its columns to the target's. It is
        // a query like any other, so it gets the dialect's rewrites (a SELECT without FROM reads OneRow).
        selectSql = SltDialect.Query(selectSql);
        var resolved = SqlProgram.Resolve([.. Ddl(), $"CREATE VIEW slt_insert_source AS {selectSql}"], new HashSet<string>(), true, NullCollation.Low, NumericDialect.Feldera);
        var source = resolved.Views[^1].Query.Schema;
        if (source.Count != columns.Count)
        {
            throw new InvalidOperationException($"INSERT has {columns.Count} columns but its SELECT has {source.Count}");
        }

        // Built as a plan, not SQL: an unnamed source column's synthesized name ($col) is neither
        // spellable nor unique.
        var sourcePlan = resolved.Views[^1].Query;
        var items = table.Schema.Columns.Select(c =>
        {
            var at = columns.FindIndex(n => Same(n, c.Name));
            var type = c.Type.WithNullable(true);
            ResolvedExpression value = at < 0
                ? new ResolvedLiteral(LiteralKind.Null, null, type)
                : source[at].Type == c.Type ? new ResolvedColumn(at, source[at].Type) : new ResolvedCast(new ResolvedColumn(at, source[at].Type), c.Type);
            return new ProjectionItem(value, c.Name);
        }).ToList();
        var cast = new ProjectPlan(sourcePlan, items, new Schema(items.Select(it => new SchemaColumn(it.Name, it.Expression.Type)).ToList()));
        var views = resolved.Views.Take(resolved.Views.Count - 1).Append(resolved.Views[^1] with { Query = cast }).ToList();
        var state = _tables.ToDictionary(t => t.Name, t => t.State, StringComparer.OrdinalIgnoreCase);
        return EvaluateViews(new ResolvedProgram(resolved.Tables, views), state, "slt_insert_source")
            .SelectMany(kv => Enumerable.Repeat(Cells(kv.Key), checked((int)kv.Value.Value)))
            .ToList();
    }

    private void Record(TableState table, IEnumerable<(object?[] Row, long Weight)> changes)
    {
        var list = changes.ToList();
        var b = new ZSetBuilder<StructuralRow, Z64>();
        foreach (var (row, w) in list)
        {
            b.Add(new StructuralRow(row), new Z64(w));
            _history.Add(new Change(table, row, w));
        }

        table.State += b.Build();
    }

    /// <summary>Evaluate <paramref name="select"/> over the current tables with the batch evaluator.</summary>
    private ZSet<StructuralRow, Z64> Evaluate(string select, params (string Name, string Sql)[] extraViews)
    {
        var statements = Ddl().ToList();
        statements.AddRange(extraViews.Select(v => $"CREATE VIEW {v.Name} AS {v.Sql}"));
        statements.Add($"CREATE VIEW slt_eval AS {select}");
        var resolved = SqlProgram.Resolve(statements, new HashSet<string>(), true, NullCollation.Low, NumericDialect.Feldera);
        var state = _tables.ToDictionary(t => t.Name, t => t.State, StringComparer.OrdinalIgnoreCase);
        return EvaluateViews(resolved, state, "slt_eval");
    }

    private static ZSet<StructuralRow, Z64> EvaluateViews(
        ResolvedProgram resolved, Dictionary<string, ZSet<StructuralRow, Z64>> tables, string target)
    {
        var scope = new Dictionary<string, ZSet<StructuralRow, Z64>>(tables, StringComparer.OrdinalIgnoreCase);
        foreach (var v in resolved.Views)
        {
            var ctx = new BatchEvalContext(scope, new Dictionary<CteRef, ZSet<StructuralRow, Z64>>());
            var rows = BatchPlanEvaluator.Evaluate(v.Query, ctx);
            if (Same(v.ViewName, target))
            {
                return rows;
            }

            scope[v.ViewName] = rows;
        }

        throw new InvalidOperationException($"no view {target}");
    }

    // ---------------------------------------------------------------- queries

    /// <summary>Run one query incrementally and compare it with the file's expected result.</summary>
    public SltOutcome Query(SltQuery q)
    {
        var sql = SltDialect.Query(q.Sql);
        var statements = Ddl().Append($"CREATE VIEW {QueryView} AS {sql}").ToList();
        var outputs = new HashSet<string>(StringComparer.OrdinalIgnoreCase) { QueryView };

        ResolvedProgram resolved;
        try
        {
            resolved = SqlProgram.Resolve(statements, outputs, true, NullCollation.Low, NumericDialect.Feldera);
        }
        catch (Exception ex)
        {
            return new SltOutcome(q.Line, SltStatus.Fail, "resolve: " + Describe(ex), ex);
        }

        // The incremental ≡ batch check evaluates the optimized plans: the plan as written can be a cross
        // product of five 100-row tables (select4), and the file's expected result already checks the
        // optimizer's output against SQL's answer.
        resolved = new ResolvedProgram(resolved.Tables, resolved.Views.Select(v => v with { Query = DbspNet.Sql.Optimizer.PlanOptimizer.Optimize(v.Query) }).ToList());
        var schema = resolved.Views[^1].Query.Schema;
        if (schema.Count != q.Types.Length)
        {
            return new SltOutcome(q.Line, SltStatus.Fail, $"the query has {schema.Count} columns, the file expects {q.Types.Length}");
        }

        if (JoinTooLarge(resolved))
        {
            return new SltOutcome(q.Line, SltStatus.Skip, "a join builds a cross product too large to run") { Class = SltClasses.JoinReordering };
        }

        var ticks = Plan();
        ZSet<StructuralRow, Z64> final;
        var incremental = CheckIncremental;
        try
        {
            final = RunTicks(statements, outputs, resolved, ticks, ref incremental);
        }
        catch (SltDivergence d)
        {
            return new SltOutcome(q.Line, SltStatus.Fail, d.Message, d.InnerException);
        }
        catch (Exception ex)
        {
            // The data's error, if the batch evaluator over the final tables raises it too: then the error
            // is SQL's answer here (a dialect class may explain it), not the engine's divergence.
            var state = _tables.ToDictionary(t => t.Name, t => t.State, StringComparer.OrdinalIgnoreCase);
            try
            {
                EvaluateViews(resolved, state, QueryView);
            }
            catch (Exception batch) when (ProgramOracle.AgreedError([ex, batch]) is not null)
            {
                return new SltOutcome(q.Line, SltStatus.Fail, "error (the batch evaluator agrees): " + Describe(ex), ex)
                {
                    Class = SltClasses.ClassifyError(ProgramOracle.Root(ex), string.Join('\n', statements)),
                };
            }
            catch (Exception batch)
            {
                return new SltOutcome(q.Line, SltStatus.Fail, $"error: the engine raised {Describe(ex)}; the batch evaluator raised {Describe(batch)}", ex);
            }

            return new SltOutcome(q.Line, SltStatus.Fail, $"error: the engine raised {Describe(ex)}; the batch evaluator did not", ex);
        }

        return Compare(q, sql, schema, final);
    }

    /// <summary>
    /// Whether a join of some view builds more than <see cref="MaxIntermediateRows"/> pairs
    /// (<see cref="SltJoinCost"/>), over the tables' final state and over every row the history ever
    /// inserts. Each state the replay passes through, and each tick's delta, is a sub-bag of the latter,
    /// so for a monotone view it bounds every tick's join (a join's delta terms are at most three such
    /// products); the final state covers a view whose join input shrinks as its tables grow (NOT IN).
    /// </summary>
    private bool JoinTooLarge(ResolvedProgram resolved)
    {
        if (!resolved.Views.Any(v => SltJoinCost.HasJoin(v.Query)))
        {
            return false;
        }

        var everInserted = _tables.ToDictionary(t => t.Name, _ => new ZSetBuilder<StructuralRow, Z64>(), StringComparer.OrdinalIgnoreCase);
        foreach (var c in _history.Where(c => c.Weight > 0))
        {
            everInserted[c.Table.Name].Add(new StructuralRow(c.Row), new Z64(c.Weight));
        }

        return JoinTooLarge(resolved, _tables.ToDictionary(t => t.Name, t => t.State, StringComparer.OrdinalIgnoreCase))
            || JoinTooLarge(resolved, everInserted.ToDictionary(kv => kv.Key, kv => kv.Value.Build(), StringComparer.OrdinalIgnoreCase));
    }

    private static bool JoinTooLarge(ResolvedProgram resolved, Dictionary<string, ZSet<StructuralRow, Z64>> scope)
    {
        ZSet<StructuralRow, Z64> Evaluate(LogicalPlan plan) =>
            BatchPlanEvaluator.Evaluate(plan, new BatchEvalContext(scope, new Dictionary<CteRef, ZSet<StructuralRow, Z64>>()));

        foreach (var v in resolved.Views)
        {
            if (SltJoinCost.Exceeds(v.Query, Evaluate, MaxIntermediateRows))
            {
                return true;
            }

            if (ReferenceEquals(v, resolved.Views[^1]))
            {
                break;
            }

            try
            {
                scope[v.ViewName] = Evaluate(v.Query);
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                return false;
            }
        }

        return false;
    }

    /// <summary>
    /// Compile the program, push <paramref name="ticks"/>, and return the view after the last. An error at
    /// an intermediate tick that the batch evaluator raises on the same tables too is a real error of a
    /// real intermediate state: the run starts over with the whole history in one tick.
    /// </summary>
    private ZSet<StructuralRow, Z64> RunTicks(
        List<string> statements, HashSet<string> outputs, ResolvedProgram resolved, List<List<Change>> ticks, ref bool incremental)
    {
        var program = SqlProgram.Compile(statements, outputs, null, null, true, NullCollation.Low, NumericDialect.Feldera);
        var state = _tables.ToDictionary(t => t.Name, _ => ZSet<StructuralRow, Z64>.Empty, StringComparer.OrdinalIgnoreCase);
        for (var t = 0; t < ticks.Count; t++)
        {
            foreach (var group in ticks[t].GroupBy(c => c.Table))
            {
                var changes = group.Select(c => (c.Row, c.Weight)).ToList();
                program.Table(group.Key.Name).Push(changes);
                var b = new ZSetBuilder<StructuralRow, Z64>();
                foreach (var (row, w) in changes)
                {
                    b.Add(new StructuralRow(row), new Z64(w));
                }

                state[group.Key.Name] += b.Build();
            }

            var last = t == ticks.Count - 1;
            try
            {
                program.Step();
            }
            catch (Exception ex) when (!last && ticks.Count > 1)
            {
                // Is it the data's error? The batch evaluator over the same tables must raise it too.
                try
                {
                    EvaluateViews(resolved, state, QueryView);
                }
                catch (Exception batch) when (ProgramOracle.AgreedError([ex, batch]) is not null)
                {
                    incremental = false;
                    var whole = new List<List<Change>> { ticks.SelectMany(x => x).ToList() };
                    return RunTicks(statements, outputs, resolved, whole, ref incremental);
                }
                catch (Exception batch)
                {
                    throw new SltDivergence($"tick {t + 1} of {ticks.Count}: the engine raised {Describe(ex)}; the batch evaluator raised {Describe(batch)}", ex);
                }

                throw new SltDivergence($"tick {t + 1} of {ticks.Count}: the engine raised {Describe(ex)}; the batch evaluator did not", ex);
            }

            // After every tick, the last too: the file's answer alone would miss a small divergence,
            // since I values are truncated and R values rounded when rendered. So too in the
            // single-tick rerun after an agreed intermediate error.
            if (CheckIncremental)
            {
                ZSet<StructuralRow, Z64> expected;
                try
                {
                    expected = EvaluateViews(resolved, state, QueryView);
                }
                catch (Exception batch)
                {
                    throw new SltDivergence($"tick {t + 1} of {ticks.Count}: the batch evaluator raised {Describe(batch)}; the engine did not", batch);
                }

                var want = RandomPrograms.Cells.Canonical(expected);
                var got = RandomPrograms.Cells.Canonical(program.Outputs[QueryView].CurrentView);
                if (!RandomPrograms.Cells.Same(want, got))
                {
                    throw new SltDivergence($"tick {t + 1} of {ticks.Count}: incremental ≠ batch\n" + RandomPrograms.Cells.Diff(want, got));
                }
            }
        }

        return program.Outputs[QueryView].CurrentView;
    }

    /// <summary>
    /// The ticks: the history so far in order, cut into <see cref="Ticks"/> runs. Every second row the first
    /// run inserts, and that nothing later removes, is retracted in the second run and reinserted in the
    /// third, so the stream has retractions even where the file has no DELETE. Every state after a tick is
    /// one the tables passed through, or a sub-bag of it.
    /// </summary>
    internal List<List<Change>> Plan()
    {
        var n = _history.Count;
        var k = Math.Max(1, Math.Min(Ticks, n));
        var ticks = new List<List<Change>>();
        for (var t = 0; t < k; t++)
        {
            ticks.Add(_history.Skip(t * n / k).Take(((t + 1) * n / k) - (t * n / k)).ToList());
        }

        if (k >= 3)
        {
            var retracted = new HashSet<(TableState, string)>(
                _history.Where(c => c.Weight < 0).Select(c => (c.Table, RandomPrograms.Cells.RowKey(c.Row))));
            var churn = ticks[0].Where((c, i) => i % 2 == 0 && c.Weight > 0 && !retracted.Contains((c.Table, RandomPrograms.Cells.RowKey(c.Row)))).ToList();
            ticks[1].AddRange(churn.Select(c => c with { Weight = -c.Weight }));
            ticks[2].AddRange(churn);
        }

        return ticks;
    }

    // ---------------------------------------------------------------- comparison

    private static SltOutcome Compare(SltQuery q, string sql, Schema schema, ZSet<StructuralRow, Z64> view)
    {
        var rows = new List<(object?[] Cells, string[] Text)>();
        foreach (var kv in view)
        {
            if (kv.Value.Value < 0)
            {
                return new SltOutcome(q.Line, SltStatus.Fail, $"the view holds a row at weight {kv.Value.Value}: {RandomPrograms.Cells.RowKey(Cells(kv.Key))}");
            }

            var cells = Cells(kv.Key);
            var text = new string[cells.Length];
            for (var i = 0; i < cells.Length; i++)
            {
                text[i] = SltValues.Render(cells[i], q.Types[i], schema[i].Type);
            }

            for (var w = 0; w < kv.Value.Value; w++)
            {
                rows.Add((cells, text));
            }
        }

        List<string> values;
        IReadOnlyList<string>? expected = q.Values;
        if (q.Sort == SltSort.NoSort)
        {
            var keys = OrderKeys(sql, schema.Count);
            if (keys is null && rows.Count > 1)
            {
                return new SltOutcome(q.Line, SltStatus.Fail, "nosort without an ORDER BY over output columns");
            }

            var ordered = keys is null ? rows.Select(r => r.Text).ToList() : Order(rows, keys);
            values = ordered.SelectMany(r => r).ToList();
            if (keys is not null && expected is not null && expected.Count % q.Types.Length == 0)
            {
                // The order among rows whose ORDER BY keys render equally is SQLite's choice, not SQL's:
                // put both sides' tied rows in row order.
                values = Canonical(values, q.Types.Length, keys);
                expected = Canonical(expected.ToList(), q.Types.Length, keys);
            }
        }
        else
        {
            values = SltValues.Sorted(rows.Select(r => r.Text).ToList(), q.Sort);
        }

        if (values.Count != q.ExpectedValueCount)
        {
            return new SltOutcome(q.Line, SltStatus.Fail, $"expected {q.ExpectedValueCount} values, got {values.Count}" + Show(values, expected));
        }

        if (q.Hash is not null)
        {
            var hash = SltValues.Hash(values);
            return hash == q.Hash
                ? new SltOutcome(q.Line, SltStatus.Pass, "")
                : new SltOutcome(q.Line, SltStatus.Fail, $"hash {hash}, expected {q.Hash}" + Show(values, null));
        }

        return values.SequenceEqual(expected!, StringComparer.Ordinal)
            ? new SltOutcome(q.Line, SltStatus.Pass, "")
            : new SltOutcome(q.Line, SltStatus.Fail, "values differ" + Show(values, expected));
    }

    private static string Show(List<string> got, IReadOnlyList<string>? expected)
    {
        var sb = new StringBuilder();
        sb.Append("\n  got:      ").Append(string.Join(" ", got.Take(24))).Append(got.Count > 24 ? " …" : "");
        if (expected is not null)
        {
            sb.Append("\n  expected: ").Append(string.Join(" ", expected.Take(24))).Append(expected.Count > 24 ? " …" : "");
        }

        return sb.ToString();
    }

    private static readonly Regex OrderBy = new(@"\bORDER\s+BY\s+((\d+(\s+(ASC|DESC))?\s*,\s*)*\d+(\s+(ASC|DESC))?)\s*$", RegexOptions.IgnoreCase | RegexOptions.CultureInvariant);

    /// <summary>The query's ORDER BY as (output column, descending), when it orders by output ordinals only.</summary>
    internal static List<(int Column, bool Desc)>? OrderKeys(string sql, int columns)
    {
        var m = OrderBy.Match(sql.TrimEnd().TrimEnd(';'));
        if (!m.Success)
        {
            return null;
        }

        var keys = new List<(int, bool)>();
        foreach (var part in m.Groups[1].Value.Split(','))
        {
            var words = part.Trim().Split(' ', StringSplitOptions.RemoveEmptyEntries);
            var ordinal = int.Parse(words[0], CultureInfo.InvariantCulture);
            if (ordinal < 1 || ordinal > columns)
            {
                return null;
            }

            keys.Add((ordinal - 1, words.Length > 1 && words[1].Equals("DESC", StringComparison.OrdinalIgnoreCase)));
        }

        return keys;
    }

    /// <summary>A view has no order: put its rows in the query's ORDER BY order, as SQLite (the corpus's
    /// reference) does: NULL below every value, numbers by value, text in byte order.</summary>
    private static List<string[]> Order(List<(object?[] Cells, string[] Text)> rows, List<(int Column, bool Desc)> keys)
    {
        var sorted = rows.ToList();
        sorted.Sort((x, y) =>
        {
            foreach (var (col, desc) in keys)
            {
                var c = CompareCells(x.Cells[col], y.Cells[col]);
                if (c != 0)
                {
                    return desc ? -c : c;
                }
            }

            return SltValues.CompareRows(x.Text, y.Text);
        });
        return sorted.Select(r => r.Text).ToList();
    }

    private static int CompareCells(object? x, object? y)
    {
        if (x is null || y is null)
        {
            return (x is null ? 0 : 1) - (y is null ? 0 : 1);
        }

        return (x, y) switch
        {
            (Utf8String a, Utf8String b) => string.CompareOrdinal(a.ToString(), b.ToString()),
            (string a, string b) => string.CompareOrdinal(a, b),
            (double a, double b) => SqlValueOrderCompare(a, b),
            (Clast.DatabaseDecimal.Values.Decimal128 a, Clast.DatabaseDecimal.Values.Decimal128 b) => a.Mantissa.CompareTo(b.Mantissa),
            (bool a, bool b) => a.CompareTo(b),
            _ => Convert.ToDecimal(x, CultureInfo.InvariantCulture).CompareTo(Convert.ToDecimal(y, CultureInfo.InvariantCulture)),
        };
    }

    private static int SqlValueOrderCompare(double a, double b) => a.CompareTo(b);

    /// <summary>Sort each run of rows whose ORDER BY values render equally into row order.</summary>
    private static List<string> Canonical(List<string> values, int width, List<(int Column, bool Desc)> keys)
    {
        var rows = new List<string[]>();
        for (var i = 0; i < values.Count; i += width)
        {
            rows.Add(values.Skip(i).Take(width).ToArray());
        }

        var result = new List<string>();
        var start = 0;
        while (start < rows.Count)
        {
            var end = start + 1;
            while (end < rows.Count && keys.All(k => rows[end][k.Column] == rows[start][k.Column]))
            {
                end++;
            }

            var run = rows.GetRange(start, end - start);
            run.Sort(SltValues.CompareRows);
            result.AddRange(run.SelectMany(r => r));
            start = end;
        }

        return result;
    }

    // ---------------------------------------------------------------- helpers

    private IEnumerable<string> Ddl() => _tables.Select(t => t.Ddl).Concat(_views.Select(v => v.Ddl));

    private TableState? Find(string name) => _tables.FirstOrDefault(t => Same(t.Name, name));

    private static bool Same(string a, string b) => string.Equals(a, b, StringComparison.OrdinalIgnoreCase);

    private static object?[] Cells(StructuralRow row)
    {
        var cells = new object?[row.Count];
        for (var i = 0; i < cells.Length; i++)
        {
            cells[i] = row[i];
        }

        return cells;
    }

    private static string TypeName(SqlType t) => t switch
    {
        SqlDoubleType => "DOUBLE",
        SqlRealType => "REAL",
        _ => t.Name,
    };

    internal static string Describe(Exception ex)
    {
        var root = ProgramOracle.Root(ex);
        return root.GetType().Name + ": " + root.Message;
    }

    internal sealed class TableState(string name, string ddl, Schema schema)
    {
        public string Name { get; } = name;

        public string Ddl { get; } = ddl;

        public Schema Schema { get; } = schema;

        public ZSet<StructuralRow, Z64> State { get; set; } = ZSet<StructuralRow, Z64>.Empty;
    }

    internal sealed record Change(TableState Table, object?[] Row, long Weight);
}

/// <summary>An incremental run that disagreed with the batch evaluator: an engine bug, never a skip.</summary>
internal sealed class SltDivergence(string message, Exception? inner = null) : Exception(message, inner);
