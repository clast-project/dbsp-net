// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Collections.Generic;

namespace DbspNet.Server;

/// <summary>
/// Deploy payload: the SQL program (a DAG of <c>CREATE TABLE</c> sources and
/// <c>CREATE VIEW</c> definitions, in dependency order), the Delta input bindings (one
/// per source table), and the Delta output bindings (one per output view). The analogue
/// of Feldera's pipeline program + <c>+connectors</c> config.
/// <para>
/// <paramref name="SnapshotDir"/> (optional) turns on per-batch state persistence: the
/// program is compiled with snapshot codecs and each batch ends with a durable
/// checkpoint (engine state + source cursors) under that directory, restored on the
/// next deploy. Falls back to the <c>DBSPNET_SNAPSHOT_DIR</c> environment variable when
/// unset; persistence is off when neither is given (the codec-free compile, so the
/// engine is bit-for-bit what it was before this option existed).
/// </para>
/// <para>
/// <paramref name="StoredViews"/> names views the program must <b>compute but not write</b> —
/// dbt's <c>+stored: true</c> with no output connector. ivm-bench declares two
/// (<c>fact_market_history</c>, <c>daily_market_pulse</c>) because their truncate-mode Delta
/// writers cannot drain at SF=100; Feldera still computes them and the benchmark still measures
/// that compute. Without this, a view with no connector is not an output, so the dead-view prune
/// drops it <em>and its whole upstream chain</em> — which made our batch-1 numbers flatter than the
/// workload they claimed to measure (<c>docs/comparison-feldera-decisions.md</c> §6.3).
/// </para>
/// </summary>
public sealed record ProgramSpec(
    IReadOnlyList<string> Program,
    IReadOnlyList<InputSpec> Inputs,
    IReadOnlyList<OutputSpec> Outputs,
    string? SnapshotDir = null,
    IReadOnlyList<string>? StoredViews = null);

/// <summary>An input binding: a program source <paramref name="Table"/> fed from the
/// Delta table at <paramref name="Uri"/>. <paramref name="Mode"/> is accepted for parity
/// with Feldera (snapshot / snapshot_and_follow) but ignored — the connector follows the
/// change-data-feed from version 0, which subsumes both.</summary>
public sealed record InputSpec(string Table, string Uri, string? Mode = null);

/// <summary>An output binding: a program output <paramref name="View"/> written to the
/// Delta table at <paramref name="Uri"/> (truncate mode).</summary>
public sealed record OutputSpec(string View, string Uri, string? Mode = null);

/// <summary>Result of a deploy: the compile time (excluded from measured batch duration,
/// as Feldera excludes its Rust compile), the binding counts, whether per-batch state
/// persistence is on, and the engine tick restored from a pre-existing checkpoint (0 =
/// fresh start, the normal benchmark case). <paramref name="Workers"/> is the replica count
/// the program runs on (1 = the serial program); <paramref name="SerialFallback"/> says why a
/// deploy asked for more workers ran serially, and is null otherwise. <paramref name="BroadcastMaxRows"/>
/// is the broadcast-join threshold the program was compiled with (0: none), and
/// <paramref name="BroadcastInputs"/> the inputs whose recorded size was within it.
/// <paramref name="InputOrder"/> is the order the inputs are read in, one tick per new version.</summary>
public sealed record DeployResult(
    double CompileTimeS,
    int InputCount,
    int OutputCount,
    bool Persistent = false,
    long RestoredTick = 0,
    int Workers = 1,
    string? SerialFallback = null,
    long BroadcastMaxRows = 0,
    IReadOnlyList<string>? BroadcastInputs = null,
    IReadOnlyList<string>? InputOrder = null);

/// <summary>Result of resume: the epoch second the batch timer started.</summary>
public sealed record ResumeResult(long ResumedAtEpochS);

/// <summary>Result of wait: the measured batch duration, the tick count, per-output
/// row counts (all marked success — the benchmark's per-node contract), and what the runtime's GC
/// did during the batch.</summary>
public sealed record WaitResult(double DurationS, long Ticks, IReadOnlyList<OutputStat> Outputs, BatchGcStats? Gc = null);

/// <summary>One output view's materialised row count after a batch.</summary>
public sealed record OutputStat(string View, long Rows, string Status = "success");

/// <summary>Point-in-time engine stats (for polling / drain observation). <paramref name="Poisoned"/>:
/// a step failed and the engine refuses batches until <c>POST /recover</c>; <paramref name="Fault"/>
/// is that failure's message (docs/design-robustness.md, Phase 3). Output row counts are not read
/// from a poisoned program.</summary>
/// <param name="Progress">Where each worker of the deployed program is now: its tick, operator and the
/// rendezvous it waits at (docs/design-robustness.md, Phase 3, "Hang detection").</param>
/// <param name="AbandonedWorkers">Worker threads a detected stall left running in this process.</param>
/// <param name="IngestErrors">Per source table: its ingest errors (row errors plus rejected batches), its
/// LATENESS-dropped rows and its last error message, since deploy or the last recovery
/// (docs/design-data-errors.md, "Counters").</param>
/// <param name="Memory">The largest stateful operators by an estimate of their resident bytes, summed over
/// the workers, with their spilled bytes apart (docs/design-memory-limits.md, D4). Between batches only.</param>
public sealed record EngineStats(
    bool Deployed, bool BatchRunning, long TickCount, IReadOnlyList<OutputStat> Outputs,
    bool Poisoned = false, string? Fault = null,
    IReadOnlyList<DbspNet.Core.Circuit.WorkerPosition>? Progress = null, long AbandonedWorkers = 0,
    IReadOnlyList<TableIngestStat>? IngestErrors = null,
    IReadOnlyList<DbspNet.Core.Circuit.OperatorMemory>? Memory = null,
    string? MemoryLimitWarning = null, long LeftoverMarkers = 0, string? LastLeftoverMarker = null);

/// <summary>One source table's ingest errors in <see cref="EngineStats"/>.</summary>
public sealed record TableIngestStat(string Table, long IngestErrors, long LateRows, string? LastError);

/// <summary>Result of recover: the tick the program was restored to, and how long it took.</summary>
public sealed record RecoverResult(long RestoredTick, double DurationS);

/// <summary>Result of a checkpoint taken on request: the tick it holds, and how long it took.</summary>
public sealed record CheckpointResult(long Tick, double DurationS);

/// <summary>Dry-run compile check: the SQL program (CREATE TABLE + CREATE VIEW, in
/// dependency order) and the output view names. No connectors / no Delta needed.</summary>
public sealed record CompileSpec(IReadOnlyList<string> Program, IReadOnlyList<string> Outputs);

/// <summary>Result of a dry-run compile: whether the whole program compiled into one
/// circuit, the output-view count, and the first error if not.</summary>
public sealed record CompileResult(bool Ok, int OutputViews, string? Error);
