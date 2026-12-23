// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Collections.Generic;
using System.Linq;
using DbspNet.Core.Algebra;
using DbspNet.Core.Circuit;
using DbspNet.Core.Collections;
using DbspNet.Sql.Plan;

namespace DbspNet.Sql.Compiler;

/// <summary>
/// A compiled multi-view <b>program</b>: a whole DAG of <c>CREATE TABLE</c> source
/// tables and <c>CREATE VIEW</c> definitions lowered into a <b>single</b>
/// <see cref="RootCircuit"/> where views are shared circuit streams (a view referenced
/// by several downstream views is computed once), with one input handle per source table
/// and one integrated (materialised) output per designated output view. This is the
/// engine shape an IVM benchmark expects — sources → bronze → silver → gold maintained
/// incrementally as one circuit — as opposed to <see cref="CompiledQuery"/>, which is a
/// single query with one output.
/// </summary>
public sealed class CompiledProgram : ICompiledCircuit
{
    internal CompiledProgram(
        RootCircuit circuit,
        IReadOnlyDictionary<string, TableInput> inputs,
        IReadOnlyDictionary<string, ProgramOutput> outputs)
    {
        Circuit = circuit;
        Inputs = inputs;
        Outputs = outputs;
    }

    public RootCircuit Circuit { get; }

    /// <summary>Compiles this program again, from the same SQL and options, into a new circuit with
    /// fresh state: what <c>ProgramRunner.RecoverAsync</c> restores into after a step failed
    /// (docs/design-robustness.md, Phase 3). Set by <see cref="SqlProgram.Compile"/>; null for a
    /// program compiled from plans directly.</summary>
    internal Func<CompiledProgram>? Rebuild { get; set; }

    /// <summary>The views compiled in and their optimized plans, in dependency order: what the plan
    /// fingerprint covers, and what <c>migrate</c>'s checks read.</summary>
    internal IReadOnlyList<(ProgramView View, LogicalPlan Optimized)> Plans { get; init; } = [];

    /// <summary>Input handle per source (<c>CREATE TABLE</c>) — push INSERT/DELETE deltas.</summary>
    public IReadOnlyDictionary<string, TableInput> Inputs { get; }

    /// <summary>Materialised view per designated output (<c>+stored</c> gold) view.</summary>
    public IReadOnlyDictionary<string, ProgramOutput> Outputs { get; }

    /// <summary>Commit queued input deltas and fire the whole circuit one tick.</summary>
    public void Step()
    {
        Circuit.Step();
        ErrorSink.PublishLate();
    }

    /// <summary>
    /// Advance the logical clock that <c>NOW()</c> reads, before the next <see cref="Step"/>
    /// (microseconds since the epoch). Monotone non-decreasing; see <see cref="RootCircuit.AdvanceTime"/>.
    /// A runner drives it from wall time (docs/design-program-temporal.md).
    /// </summary>
    public void AdvanceClock(long microsSinceEpoch) => Circuit.AdvanceTime(microsSinceEpoch);

    /// <summary>The logical clock (<see cref="long.MinValue"/> until first advanced).</summary>
    public long LogicalTime => Circuit.LogicalTime;

    /// <summary>True when some view reads the clock (a temporal filter), so a driver must
    /// advance it; a program without <c>NOW()</c> never needs to.</summary>
    public bool UsesClock => _usesClock ??= Circuit.Operators.Any(
        o => o is DbspNet.Core.Operators.Stateful.TemporalFilterOp<StructuralRow>);

    private bool? _usesClock;

    public TableInput Table(string name) => Inputs[name];

    /// <summary>The built-in <c>error_view</c>'s input, when something reads it (an output on it, or
    /// a view over it); null otherwise. Not in <see cref="Inputs"/>: only the engine writes it. A WAL
    /// records it, as it does a table.</summary>
    internal TableInput? ErrorInput { get; init; }

    /// <summary>The program's ingest errors: its policy and counters.</summary>
    internal IngestErrorSink ErrorSink { get; init; } = new(IngestErrorPolicy.Reject);

    /// <summary>The policy the program was compiled under (docs/design-data-errors.md).</summary>
    public IngestErrorPolicy IngestErrors => ErrorSink.Policy;

    /// <summary>Each source table's ingest errors and late rows so far.</summary>
    public IReadOnlyList<IngestErrorStat> IngestErrorStats() => ErrorSink.Stats();
}

/// <summary>
/// One resolved view in a program to compile: its name, its resolved query plan (whose
/// scans of prior tables/views resolve by name), and whether it is a materialised output.
/// Views must be listed in dependency order (a view may reference earlier ones).
/// </summary>
public sealed record ProgramView(string ViewName, LogicalPlan Query, bool IsOutput);

/// <summary>
/// One output view of a <see cref="CompiledProgram"/>: its schema and the integrated
/// (full-state) view contents, for a truncate-mode sink.
/// </summary>
public sealed record ProgramOutput(Schema Schema, IntegratedViewHandle<StructuralRow> View)
{
    /// <summary>The full current view contents (valid until the next
    /// <see cref="CompiledProgram.Step"/>).</summary>
    public ZSet<StructuralRow, Z64> CurrentView => View.Current;

    /// <summary>The number of rows in <see cref="CurrentView"/> counting duplicates (its weights
    /// summed, SQL <c>COUNT(*)</c>), without forming it; O(1) after the first read.</summary>
    public long RowCount => View.TotalWeight;
}
