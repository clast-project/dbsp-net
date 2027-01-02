// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Collections;
using System.Globalization;
using System.Text.Json;

namespace DbspNet.Core.Configuration;

/// <summary>How a setting is meant to be used (docs/settings.md).</summary>
public enum SettingClass
{
    /// <summary>Part of the contract: documented, kept, and validated.</summary>
    Supported,

    /// <summary>A knob the test suites (or CI) set; validated, but not part of the contract.</summary>
    Test,

    /// <summary>An instrument; it does nothing unless enabled, and may change shape.</summary>
    Diagnostic,
}

/// <summary>Which pressure level <see cref="DbspNetSettings.Pressure"/> asks for.</summary>
public enum PressureSetting
{
    /// <summary>The memory-pressure monitor runs (the default).</summary>
    On,

    /// <summary>No monitor; pressure is always Low.</summary>
    Off,

    /// <summary>Pinned at Low (test).</summary>
    Low,

    /// <summary>Pinned at Moderate (test).</summary>
    Moderate,

    /// <summary>Pinned at High (test).</summary>
    High,

    /// <summary>Pinned at Critical (test).</summary>
    Critical,
}

/// <summary>The run-file block codec.</summary>
public enum RunCompressionSetting
{
    /// <summary>zstd level 1 (the default).</summary>
    Zstd,

    /// <summary>LZ4: faster, larger.</summary>
    Lz4,

    /// <summary>Uncompressed.</summary>
    None,
}

/// <summary>
/// Every <c>DBSPNET_*</c> setting the engine reads, typed and validated once (docs/settings.md;
/// the settings audit in docs/design-robustness.md, Phase 0). Settings that were removed are listed,
/// with how to find them again, in docs/removed-settings.md.
/// </summary>
/// <remarks>
/// <para>The engine reads <see cref="Current"/>, which is resolved once per process. By default it
/// comes from the environment (<see cref="FromEnvironment()"/>); an embedding host may instead call
/// <see cref="Configure"/> before anything else touches the engine. Validation is all or nothing: an
/// unknown <c>DBSPNET_*</c> name, a value out of range, or a combination that cannot work throws a
/// <see cref="DbspNetSettingsException"/> listing every problem at once.</para>
/// <para>Most operators read these into static fields when their type is first used, so a value
/// cannot change after startup. Tests change behaviour through the per-thread or per-async-context
/// hooks the operators expose, never through the environment.</para>
/// </remarks>
public sealed record DbspNetSettings
{
    /// <summary>The prefix every engine setting carries.</summary>
    public const string Prefix = "DBSPNET_";

    // ---- Server and deployment ------------------------------------------------------------

    /// <summary><c>DBSPNET_WORKERS</c>: worker count W (default 1, the serial program).</summary>
    public int Workers { get; init; } = 1;

    /// <summary><c>DBSPNET_SNAPSHOT_DIR</c>: checkpoint directory; null is not persistent.</summary>
    public string? SnapshotDir { get; init; }

    /// <summary><c>DBSPNET_CHECKPOINT_INTERVAL_SECS</c>: seconds between snapshots, <c>batch</c> or
    /// <c>none</c>; null is the default (60 s). Parsed by the server's CheckpointPolicy.</summary>
    public string? CheckpointInterval { get; init; }

    /// <summary><c>DBSPNET_OUTPUT_MODE=truncate</c>: rewrite every output view each batch instead of
    /// committing its net change.</summary>
    public bool OutputTruncate { get; init; }

    /// <summary><c>DBSPNET_BROADCAST_MAX_ROWS</c>: broadcast dimensions of at most this many rows in
    /// parallel joins (default 1,000; 0 is off).</summary>
    public long BroadcastMaxRows { get; init; } = 1000;

    /// <summary><c>DBSPNET_BROADCAST_VIEWS</c>: views to broadcast as small dimensions too.</summary>
    public IReadOnlyList<string> BroadcastViews { get; init; } = [];

    /// <summary><c>DBSPNET_SUBQUERY_PAIRS=gather</c>: compare the rows of a correlated subquery that no equality links to
    /// the outer query with it on one worker instead of spreading the pairs over all of them (<c>spread</c>, default).</summary>
    public bool GatherSubqueryPairs { get; init; }

    /// <summary><c>DBSPNET_INPUT_ORDER</c>: read inputs smallest first (<c>size</c>, default) or in the
    /// spec's order (<c>spec</c>).</summary>
    public bool InputsBySize { get; init; } = true;

    /// <summary><c>DBSPNET_CLOCK_RESOLUTION_USECS</c>: granularity of the clock <c>NOW()</c> reads.</summary>
    public long ClockResolutionMicros { get; init; } = 1_000_000;

    /// <summary><c>DBSPNET_INGEST_VALIDATE</c>: reject VARCHAR input that is not valid UTF-8 (default
    /// on; docs/input-contract.md row D).</summary>
    public bool IngestValidate { get; init; } = true;

    /// <summary><c>DBSPNET_INGEST_ERRORS</c>: what an ingest row error does (docs/design-data-errors.md).
    /// True (quarantine, the default): the batch's good rows are pushed and each bad row is logged in
    /// <c>error_view</c>. False (reject): the whole batch is rejected, as before.</summary>
    public bool IngestQuarantine { get; init; } = true;

    /// <summary><c>DBSPNET_SIGNED_INPUTS</c>: compile operators that are exact when an input's integrated
    /// row weight goes negative (a delete of a row never inserted), instead of the faster ones that
    /// assume it never does (docs/input-contract.md row A).</summary>
    public bool SignedInputs { get; init; }

    /// <summary><c>DBSPNET_STALL_TIMEOUT_SECS</c>: fail a parallel step when a worker stays in one operator
    /// this long (docs/design-robustness.md, Phase 3, "Hang detection"); null (the default) never does.</summary>
    public long? StallTimeoutSecs { get; init; }

    /// <summary>The largest <see cref="StallTimeoutSecs"/>: a year, well inside a <see cref="TimeSpan"/>
    /// and a stopwatch-tick count.</summary>
    internal const long MaxStallTimeoutSecs = 365L * 24 * 60 * 60;

    // ---- Memory, spilling and residency ---------------------------------------------------

    /// <summary><c>DBSPNET_MEMORY_LIMIT_MIB</c>: the limit memory pressure is measured against;
    /// 0 is the GC's available memory.</summary>
    public long MemoryLimitMib { get; init; }

    /// <summary><c>DBSPNET_PRESSURE</c>: the memory-pressure monitor on or off, or (test) a pinned level.</summary>
    public PressureSetting Pressure { get; init; } = PressureSetting.On;

    /// <summary><c>DBSPNET_SPILL</c>: spill large unpersisted runs to files mid-batch. Needs a block cache.</summary>
    public bool Spill { get; init; }

    /// <summary><c>DBSPNET_SPILL_MIN_MIB</c>: the smallest run that spills, in MiB (default 10).</summary>
    public long SpillMinMib { get; init; } = 10;

    /// <summary><c>DBSPNET_BLOCK_CACHE_MIB</c>: budget of the evicting block cache; 0 is no cache.</summary>
    public long BlockCacheMib { get; init; }

    /// <summary><c>DBSPNET_BLOCK_SPILL_DIR</c>: scratch directory for spill files; null is the temp dir.</summary>
    public string? BlockSpillDir { get; init; }

    /// <summary>For whoever sets it for a process that it starts.</summary>
    internal const string BlockSpillDirVariable = "DBSPNET_BLOCK_SPILL_DIR";

    /// <summary><c>DBSPNET_EXCHANGE_INBOX_MIB</c>: what one group of a cluster holds in memory of the frames it received and has yet to decode;
    /// null is unbounded (default 256).</summary>
    public long? ExchangeInboxMib { get; init; } = 256;

    /// <summary><c>DBSPNET_STEP_SPILL_ROWS</c>: freeze in-step deltas to blocks every this many rows;
    /// null is off, and 0 (test) freezes in tiny forced chunks.</summary>
    public long? StepSpillRows { get; init; }

    /// <summary><c>DBSPNET_WINDOW_WRITEBACK_MIB</c>: window stores' write-back cache budget; null is
    /// unbounded (default 1,024).</summary>
    public long? WindowWriteBackMib { get; init; } = 1024;

    /// <summary><c>DBSPNET_STREAM_RELEASE</c>: release stream values after their last reader (default on).</summary>
    public bool StreamRelease { get; init; } = true;

    /// <summary><c>DBSPNET_TRACE_BLOCKS</c>: hold traces as reference-free blocks (default on).</summary>
    public bool TraceBlocks { get; init; } = true;

    // ---- Persistence ----------------------------------------------------------------------

    /// <summary><c>DBSPNET_STATE_LAYOUT</c>: write traces as run files (default) or one Arrow stream.</summary>
    public bool StateLayoutRuns { get; init; } = true;

    /// <summary><c>DBSPNET_SNAPSHOT_FSYNC</c>: fsync a checkpoint before it commits (default on).</summary>
    public bool SnapshotFsync { get; init; } = true;

    /// <summary><c>DBSPNET_ACCEPT_STAMP</c>: development only. The release stamp of another build whose
    /// snapshot this one may restore; null accepts only its own.</summary>
    public string? AcceptStamp { get; init; }

    /// <summary><c>DBSPNET_CHECKPOINT_GC</c>: batch GC latency mode during checkpoint and restore
    /// (default on; process-wide, so an embedder may turn it off).</summary>
    public bool CheckpointGc { get; init; } = true;

    /// <summary><c>DBSPNET_RESTORE_PARALLEL</c>: operators restored at once; null is
    /// clamp(cores / 2, 1, 8).</summary>
    public int? RestoreParallel { get; init; }

    /// <summary><c>DBSPNET_READ_HANDLES</c>: read file handles kept open.</summary>
    public int ReadHandles { get; init; } = 512;

    /// <summary><c>DBSPNET_RUN_COMPRESSION</c>: the run-file block codec.</summary>
    public RunCompressionSetting RunCompression { get; init; } = RunCompressionSetting.Zstd;

    /// <summary><c>DBSPNET_OUTPUT_NATIVE</c>: a full write from blocks builds its batches in Arrow native
    /// buffers (true) or managed ones (false; null, the default, is managed: issue #71).</summary>
    public bool? OutputNative { get; init; }

    // ---- Test knobs -----------------------------------------------------------------------

    /// <summary><c>DBSPNET_STEP_SPILL_FORCED_CHUNK</c> (test): chunk size when <see cref="StepSpillRows"/> is 0.</summary>
    public int StepSpillForcedChunk { get; init; } = 4096;

    /// <summary><c>DBSPNET_RUN_SPAN_BLOCK_BYTES</c> (test): largest file block of a giant group's span.</summary>
    public long RunSpanBlockBytes { get; init; } = 80_000;

    /// <summary><c>DBSPNET_RUN_SPAN_BLOCK_ENTRIES</c> (test): most entries of one hash in a compacted block.</summary>
    public int RunSpanBlockEntries { get; init; } = 1 << 18;

    /// <summary><c>DBSPNET_STEP_SPILL_STATS</c> (test): file the test assembly writes step-spill counts to.</summary>
    public string? StepSpillStats { get; init; }

    /// <summary><c>DBSPNET_EXCHANGE_CODEC_STATS</c> (test): run every parallel SQL circuit's exchanges through the batch codec,
    /// and append what went through to this file (docs/design-distributed.md, D14).</summary>
    public string? ExchangeCodecStats { get; init; }

    /// <summary><c>DBSPNET_RANDOM_PROGRAMS</c> (test): random programs per type family in the random-program
    /// oracles; null runs the fixed-seed subset.</summary>
    public int? RandomPrograms { get; init; }

    /// <summary><c>DBSPNET_RANDOM_SEED</c> (test): seed of the first random program (program i has seed + i);
    /// null is the fixed-seed subset's seed.</summary>
    public long? RandomSeed { get; init; }

    /// <summary><c>DBSPNET_CRASH_SHARD</c> (test): <c>k/n</c>, the share of the crash loops this process
    /// runs: loop i of each configuration when <c>i mod n = k - 1</c>; null runs every loop.</summary>
    public (int Index, int Count)? CrashShard { get; init; }

    /// <summary><c>DBSPNET_CGROUP_TESTS</c> (test): run the Linux cgroup memory tests, which start children in a
    /// <c>systemd-run</c> scope with passwordless sudo (docs/design-memory-limits.md §6.5); PR CI sets it.</summary>
    public bool CgroupTests { get; init; }

    /// <summary><c>DBSPNET_CORRUPTION_FLIPS</c> (test): byte flips per configuration in the checkpoint
    /// corruption sweep; null runs the PR slice.</summary>
    public int? CorruptionFlips { get; init; }

    /// <summary><c>DBSPNET_SLT_CORPUS</c> (test): the extracted sqllogictest corpus (its <c>test</c> directory)
    /// the nightly gate runs; null runs only the vendored PR slice.</summary>
    public string? SltCorpus { get; init; }

    /// <summary><c>DBSPNET_SLT_FILES</c> (test): corpus files (relative to <see cref="SltCorpus"/>) the
    /// nightly gate runs instead of the day's rotation.</summary>
    public IReadOnlyList<string>? SltFiles { get; init; }

    // ---- Diagnostics ----------------------------------------------------------------------

    /// <summary><c>DBSPNET_PROFILE</c>: per-batch phase and operator profile on stderr.</summary>
    public bool Profile { get; init; }

    /// <summary><c>DBSPNET_PROFILE_FILE</c>: also append the profile to this file.</summary>
    public string? ProfileFile { get; init; }

    /// <summary><c>DBSPNET_PROFILE_TOP</c>: rows in the profile's operator tables.</summary>
    public int ProfileTop { get; init; } = 30;

    /// <summary><c>DBSPNET_PROFILE_VIEW</c>: views whose every operator the profile lists.</summary>
    public IReadOnlyList<string> ProfileViews { get; init; } = [];

    /// <summary><c>DBSPNET_TICK_TIMES</c>: one stderr line per tick (wall, GC).</summary>
    public bool TickTimes { get; init; }

    /// <summary><c>DBSPNET_ALLOC_CENSUS</c>: per-operator allocation intervals.</summary>
    public bool AllocCensus { get; init; }

    /// <summary><c>DBSPNET_GC_SURVIVAL</c>: promotion and death of tracked objects by category.</summary>
    public bool GcSurvival { get; init; }

    /// <summary><c>DBSPNET_STATE_ATTRIBUTION</c>: retained state by view, in the profile.</summary>
    public bool StateAttribution { get; init; }

    /// <summary><c>DBSPNET_TRACE_ACCESS_PROFILE</c>: probes and scans per trace.</summary>
    public bool TraceAccessProfile { get; init; }

    /// <summary><c>DBSPNET_BLOCK_CACHE_PROFILE</c>: where a block fault's time goes.</summary>
    public bool BlockCacheProfile { get; init; }

    /// <summary><c>DBSPNET_RUNS_VERIFY</c>: read each written run chain back and compare.</summary>
    public bool RunsVerify { get; init; }

    /// <summary><c>DBSPNET_BLOCK_ACCESS</c>: stamp block reads with epoch and phase (residency census).</summary>
    public bool BlockAccess { get; init; }

    /// <summary><c>DBSPNET_BLOCK_ACCESS_STACKS</c>: phase bits whose first block reads record the caller.</summary>
    public int BlockAccessStacks { get; init; }

    /// <summary><c>DBSPNET_STEP_SPILL_PROFILE</c>: in-step spill phase times per operator.</summary>
    public bool StepSpillProfile { get; init; }

    /// <summary><c>DBSPNET_OUTPUT_TRACE</c>: append per-view output-write phase times to this file.</summary>
    public string? OutputTrace { get; init; }

    /// <summary><c>DBSPNET_TRACE_BLOCKS_PROFILE</c>: blocked-trace freeze, merge, probe and encode time.</summary>
    public bool TraceBlocksProfile { get; init; }

    /// <summary><c>DBSPNET_EXCHANGE_CENSUS</c>: append per-tick exchange volume to this file.</summary>
    public string? ExchangeCensus { get; init; }

    /// <summary><c>DBSPNET_EXCHANGE_CAPTURE</c>: save worker 0's exchange buckets to this directory (needs the census).</summary>
    public string? ExchangeCapture { get; init; }

    // ---- Resolution -----------------------------------------------------------------------

    private static readonly object Gate = new();
    private static DbspNetSettings? _current;

    /// <summary>The process's settings: those passed to <see cref="Configure"/>, else the environment's,
    /// resolved and validated on first use.</summary>
    /// <exception cref="DbspNetSettingsException">The environment holds an invalid setting.</exception>
    public static DbspNetSettings Current
    {
        get
        {
            if (Volatile.Read(ref _current) is { } current)
            {
                return current;
            }

            lock (Gate)
            {
                return _current ??= FromEnvironment();
            }
        }
    }

    /// <summary>Validate the process's settings now (a host calls this at startup, so a bad setting
    /// fails there and not inside an operator's type initializer).</summary>
    public static DbspNetSettings Validate() => Current;

    /// <summary>
    /// Use <paramref name="settings"/> for this process instead of the environment. Call it before
    /// anything else touches the engine; settings are read once, so a later call would not take
    /// effect and throws instead. The environment is still checked for unknown <c>DBSPNET_*</c> names.
    /// </summary>
    public static void Configure(DbspNetSettings settings)
    {
        ArgumentNullException.ThrowIfNull(settings);
        var problems = new List<string>();
        CheckUnknownNames(Environment.GetEnvironmentVariables(), problems);
        settings.CheckRanges(problems);
        settings.CheckCombinations(problems);
        if (problems.Count > 0)
        {
            throw new DbspNetSettingsException(problems);
        }

        lock (Gate)
        {
            if (_current is not null && _current != settings)
            {
                throw new InvalidOperationException(
                    "DbspNetSettings were already resolved; Configure must run before the engine is used.");
            }

            Configured |= _current is null;
            _current = settings;
        }
    }

    /// <summary>Whether the settings are those of <see cref="Configure"/>, of which a process that this one starts knows nothing.</summary>
    internal static bool Configured { get; private set; }

    /// <summary>The settings in the process environment.</summary>
    public static DbspNetSettings FromEnvironment() => FromVariables(Environment.GetEnvironmentVariables());

    /// <summary>The settings in <paramref name="variables"/> (an environment block: name to value).</summary>
    /// <exception cref="DbspNetSettingsException">A name is unknown, a value is invalid, or a
    /// combination cannot work.</exception>
    public static DbspNetSettings FromVariables(IDictionary variables)
    {
        ArgumentNullException.ThrowIfNull(variables);
        var problems = new List<string>();
        CheckUnknownNames(variables, problems);

        var settings = new DbspNetSettings();
        foreach (var setting in Registry)
        {
            if (variables[setting.Name] is string raw && raw.Trim().Length > 0)
            {
                try
                {
                    settings = setting.Apply(settings, raw.Trim());
                }
                catch (FormatException e)
                {
                    problems.Add($"{setting.Name}={raw}: {e.Message}");
                }
            }
        }

        settings.CheckCombinations(problems);
        return problems.Count > 0 ? throw new DbspNetSettingsException(problems) : settings;
    }

    private static void CheckUnknownNames(IDictionary variables, List<string> problems)
    {
        foreach (DictionaryEntry entry in variables)
        {
            // An empty value is unset, as for a known setting (a CI matrix leaves one empty to omit it).
            if (entry.Key is not string name || !name.StartsWith(Prefix, StringComparison.Ordinal) || Known.ContainsKey(name)
                || entry.Value is not string value || value.Trim().Length == 0)
            {
                continue;
            }

            problems.Add(RemovedSettings.TryGetValue(name, out var why)
                ? $"{name} was removed ({why}); see docs/removed-settings.md"
                : $"{name} is not a DbspNet setting; see docs/settings.md");
        }
    }

    // The bounds the registry's parsers hold an environment value to, for settings built in code
    // (Configure): a typed property can hold any value its type can.
    private void CheckRanges(List<string> problems)
    {
        void AtLeast(string name, long? value, long min)
        {
            if (value < min)
            {
                problems.Add(FormattableString.Invariant($"{Prefix}{name}={value}: expected an integer of at least {min}"));
            }
        }

        void MibRange(string name, long? value, long min)
        {
            if (value < min || value > MaxMib)
            {
                problems.Add(FormattableString.Invariant($"{Prefix}{name}={value}: expected an integer from {min} to {MaxMib} (MiB)"));
            }
        }

        void InRange(string name, long? value, long min, long max)
        {
            if (value < min || value > max)
            {
                problems.Add(FormattableString.Invariant($"{Prefix}{name}={value}: expected an integer from {min} to {max}"));
            }
        }

        void Defined<TEnum>(string name, TEnum value)
            where TEnum : struct, Enum
        {
            if (!Enum.IsDefined(value))
            {
                problems.Add($"{Prefix}{name}={value}: not a defined {typeof(TEnum).Name}");
            }
        }

        void NotEmpty(string name, string? value)
        {
            if (value is { } v && v.Trim().Length == 0)
            {
                problems.Add($"{Prefix}{name} is empty: leave it unset (null) instead");
            }
        }

        AtLeast("WORKERS", Workers, 1);
        AtLeast("BROADCAST_MAX_ROWS", BroadcastMaxRows, 0);
        AtLeast("CLOCK_RESOLUTION_USECS", ClockResolutionMicros, 1);
        MibRange("MEMORY_LIMIT_MIB", MemoryLimitMib, 0); // 0: the GC's available memory
        MibRange("SPILL_MIN_MIB", SpillMinMib, 0);
        MibRange("BLOCK_CACHE_MIB", BlockCacheMib, 0);
        MibRange("EXCHANGE_INBOX_MIB", ExchangeInboxMib, 0);
        AtLeast("STEP_SPILL_ROWS", StepSpillRows, 0);
        MibRange("WINDOW_WRITEBACK_MIB", WindowWriteBackMib, 0);

        Defined("PRESSURE", Pressure);
        Defined("RUN_COMPRESSION", RunCompression);
        AtLeast("RESTORE_PARALLEL", RestoreParallel, 1);
        AtLeast("READ_HANDLES", ReadHandles, 1);
        AtLeast("STEP_SPILL_FORCED_CHUNK", StepSpillForcedChunk, 1);
        AtLeast("RUN_SPAN_BLOCK_BYTES", RunSpanBlockBytes, 1);
        AtLeast("RUN_SPAN_BLOCK_ENTRIES", RunSpanBlockEntries, 1);
        InRange("STALL_TIMEOUT_SECS", StallTimeoutSecs, 1, MaxStallTimeoutSecs);
        AtLeast("PROFILE_TOP", ProfileTop, 1);
        AtLeast("BLOCK_ACCESS_STACKS", BlockAccessStacks, -1);
        NotEmpty("SNAPSHOT_DIR", SnapshotDir);
        NotEmpty("ACCEPT_STAMP", AcceptStamp);
        NotEmpty("BLOCK_SPILL_DIR", BlockSpillDir);
        NotEmpty("PROFILE_FILE", ProfileFile);
        NotEmpty("OUTPUT_TRACE", OutputTrace);
        NotEmpty("EXCHANGE_CENSUS", ExchangeCensus);
        NotEmpty("EXCHANGE_CAPTURE", ExchangeCapture);
        if (CheckpointInterval is { } interval)
        {
            try
            {
                _ = CheckpointIntervalValue(interval.Trim());
            }
            catch (FormatException e)
            {
                problems.Add($"{Prefix}CHECKPOINT_INTERVAL_SECS={interval}: {e.Message}");
            }
        }
    }

    private void CheckCombinations(List<string> problems)
    {
        if (ExchangeCapture is not null && ExchangeCensus is null)
        {
            problems.Add("DBSPNET_EXCHANGE_CAPTURE needs DBSPNET_EXCHANGE_CENSUS: its buckets are named by the census's exchange ids and ticks");
        }

        if (Spill && BlockCacheMib <= 0)
        {
            problems.Add("DBSPNET_SPILL=on needs DBSPNET_BLOCK_CACHE_MIB > 0: spilled runs free memory only through the block cache");
        }

        if (Spill && !TraceBlocks)
        {
            problems.Add("DBSPNET_SPILL=on needs DBSPNET_TRACE_BLOCKS on: only blocked traces spill");
        }

        if (BlockCacheMib > 0 && !TraceBlocks)
        {
            problems.Add("DBSPNET_BLOCK_CACHE_MIB needs DBSPNET_TRACE_BLOCKS on: the cache holds trace blocks");
        }

        if (!Spill && SpillMinMib != 10)
        {
            problems.Add("DBSPNET_SPILL_MIN_MIB has no effect without DBSPNET_SPILL=on");
        }

        if (StepSpillRows != 0 && StepSpillForcedChunk != 4096)
        {
            problems.Add("DBSPNET_STEP_SPILL_FORCED_CHUNK has no effect unless DBSPNET_STEP_SPILL_ROWS=0");
        }

        if (!Profile && (ProfileFile is not null || ProfileTop != 30 || ProfileViews.Count > 0 || StateAttribution))
        {
            problems.Add("DBSPNET_PROFILE_FILE, _TOP, _VIEW and DBSPNET_STATE_ATTRIBUTION report through the profile: set DBSPNET_PROFILE=on");
        }

        if (!BlockAccess && BlockAccessStacks != 0)
        {
            problems.Add("DBSPNET_BLOCK_ACCESS_STACKS has no effect without DBSPNET_BLOCK_ACCESS=on");
        }
    }

    // ---- The registry ---------------------------------------------------------------------

    /// <summary>One setting: its name, class, default, a line of documentation, and how its value applies.</summary>
    public sealed record Setting(string Name, SettingClass Class, string Default, string Description)
    {
        internal Func<DbspNetSettings, string, DbspNetSettings> Apply { get; init; } = (s, _) => s;

        /// <summary>Reads the value, if the processes of a cluster must have the same (docs/design-distributed.md, D13): one that can change a row, the worker that
        /// holds it, or the exchanges that are made.</summary>
        internal Func<DbspNetSettings, object?>? Shared { get; init; }

        /// <summary>Otherwise, why they may differ.</summary>
        internal string? MayDiffer { get; init; }

        internal Setting Same(Func<DbspNetSettings, object?> read) => this with { Shared = read };

        internal Setting Own(string why) => this with { MayDiffer = why };
    }

    private const string OwnMemory = "how a process holds its memory and files, which changes no row";
    private const string NoCheckpoints = "checkpoints, which a group of a cluster refuses";
    private const string OnlyTests = "read by the test assembly only";

    /// <summary>Every setting, in documentation order (docs/settings.md lists the same).</summary>
    public static IReadOnlyList<Setting> Registry { get; } =
    [
        // Server and deployment.
        S("WORKERS", "1", "Worker count W; a program whose views don't all shard runs serially (logged). A W recorded in a checkpoint wins.",
            (s, v) => s with { Workers = Int(v, min: 1) }).Own("the placement says how many workers there are, and is compared"),
        S("SNAPSHOT_DIR", "unset", "Checkpoint directory; unset is not persistent. A deploy's own SnapshotDir wins.",
            (s, v) => s with { SnapshotDir = v }).Own(NoCheckpoints),
        S("CHECKPOINT_INTERVAL_SECS", "60", "Seconds between snapshots (each batch still journals), or batch (a snapshot per batch) or none.",
            (s, v) => s with { CheckpointInterval = CheckpointIntervalValue(v) }).Own(NoCheckpoints),
        S("OUTPUT_MODE", "incremental", "incremental commits each batch's net change; truncate rewrites every output view each batch.",
            (s, v) => s with { OutputTruncate = Choice(v, ("incremental", false), ("truncate", true)) }).Own("how the server writes an output, which no group does"),
        S("BROADCAST_MAX_ROWS", "1000", "Broadcast dimensions of at most this many rows in parallel joins; 0 or off disables.",
            (s, v) => s with { BroadcastMaxRows = IsWord(v, "off") ? 0 : Long(v, min: 0) }).Same(s => s.BroadcastMaxRows),
        S("BROADCAST_VIEWS", "unset", "Comma-separated views to broadcast as small dimensions too.",
            (s, v) => s with { BroadcastViews = List(v) }).Same(s => JsonSerializer.Serialize(s.BroadcastViews.Order(StringComparer.Ordinal))),
        S("SUBQUERY_PAIRS", "spread", "spread compares a correlated subquery without an equality on all workers; gather on one.",
            (s, v) => s with { GatherSubqueryPairs = Choice(v, ("spread", false), ("gather", true)) }).Same(s => s.GatherSubqueryPairs),
        S("INPUT_ORDER", "size", "size reads inputs smallest first; spec keeps the spec's order.",
            (s, v) => s with { InputsBySize = Choice(v, ("size", true), ("spec", false)) }).Same(s => s.InputsBySize),
        S("CLOCK_RESOLUTION_USECS", "1000000", "Granularity of the clock NOW() reads, in microseconds.",
            (s, v) => s with { ClockResolutionMicros = Long(v, min: 1) }).Same(s => s.ClockResolutionMicros),
        S("INGEST_VALIDATE", "on", "Reject VARCHAR input that is not valid UTF-8. off passes the bytes through (garbage in, garbage out).",
            (s, v) => s with { IngestValidate = Bool(v) }).Same(s => s.IngestValidate),
        S("INGEST_ERRORS", "quarantine", "What an ingest row error does: quarantine pushes the batch's good rows and logs each bad row in error_view; reject fails the whole batch. A batch error (a column's Arrow type) always fails the batch.",
            (s, v) => s with { IngestQuarantine = Choice(v, ("quarantine", true), ("reject", false)) }).Same(s => s.IngestQuarantine),
        S("SIGNED_INPUTS", "off", "on compiles operators that stay exact when a delete removes a row never inserted (slower); off assumes it never happens, as Feldera does.",
            (s, v) => s with { SignedInputs = Bool(v) }).Same(s => s.SignedInputs),
        S("STALL_TIMEOUT_SECS", "unset", "Fail a parallel step (W>1) when a worker makes no progress (stays in one operator) for this many seconds (at most 31536000, a year), and abandon its thread; unset never does, as Feldera. A deadlock between workers fails at once either way.",
            (s, v) => s with { StallTimeoutSecs = Long(v, min: 1, max: MaxStallTimeoutSecs) }).Own("when a process gives up, which changes no row"),

        // Memory, spilling and residency.
        S("MEMORY_LIMIT_MIB", "unset", "The limit memory-pressure levels are measured against; unset is the GC's available memory.",
            (s, v) => s with { MemoryLimitMib = Mib(v, min: 1) }).Own(OwnMemory),
        S("PRESSURE", "on", "The memory-pressure monitor: on or off. The test suites also pin a level: low, moderate, high or critical.",
            (s, v) => s with
            {
                Pressure = Choice(v, ("on", PressureSetting.On), ("off", PressureSetting.Off), ("low", PressureSetting.Low),
                    ("moderate", PressureSetting.Moderate), ("high", PressureSetting.High), ("critical", PressureSetting.Critical)),
            }).Own(OwnMemory),
        S("SPILL", "off", "Spill large unpersisted runs to files mid-batch. Needs DBSPNET_BLOCK_CACHE_MIB.",
            (s, v) => s with { Spill = Bool(v) }).Own(OwnMemory),
        S("SPILL_MIN_MIB", "10", "The smallest run that spills, in MiB (Feldera's min_spill_size); 0 spills every run.",
            (s, v) => s with { SpillMinMib = Mib(v, min: 0) }).Own(OwnMemory),
        S("BLOCK_CACHE_MIB", "0", "Budget of the evicting block cache in MiB; 0 is no cache (blocks stay resident).",
            (s, v) => s with { BlockCacheMib = Mib(v, min: 0) }).Own(OwnMemory),
        S("BLOCK_SPILL_DIR", "temp dir", "Scratch directory for spilled runs, output-index runs and spilled exchange frames.",
            (s, v) => s with { BlockSpillDir = v }).Own(OwnMemory),
        S("EXCHANGE_INBOX_MIB", "256", "What one process of a cluster holds in memory of the frames it received and has yet to decode, in MiB; the rest goes to a file. off is unbounded, 0 writes them all. No effect outside a cluster.",
            (s, v) => s with { ExchangeInboxMib = IsWord(v, "off") ? null : Mib(v, min: 0) }).Own(OwnMemory),
        S("STEP_SPILL_ROWS", "off", "Freeze in-step deltas to blocks every this many rows (262144 on TPC-DI); off by default. 0 is the test suites' forced mode.",
            (s, v) => s with { StepSpillRows = IsWord(v, "off") ? null : Long(v, min: 0) }).Same(s => s.StepSpillRows),
        S("WINDOW_WRITEBACK_MIB", "1024", "Budget of window stores' write-back caches in MiB; off is unbounded, 0 drops them every step.",
            (s, v) => s with { WindowWriteBackMib = IsWord(v, "off") ? null : Mib(v, min: 0) }).Own(OwnMemory),
        S("STREAM_RELEASE", "on", "Release stream values after their last reader. off is a kill switch (costs memory).",
            (s, v) => s with { StreamRelease = Bool(v) }).Own(OwnMemory),
        S("TRACE_BLOCKS", "on", "Hold traces as reference-free blocks. off is a kill switch (managed traces; no spilling).",
            (s, v) => s with { TraceBlocks = Bool(v) }).Same(s => s.TraceBlocks),

        // Persistence.
        S("STATE_LAYOUT", "runs", "On-disk trace layout: runs (incremental checkpoints, lazy restore) or stream. Restore reads either.",
            (s, v) => s with { StateLayoutRuns = Choice(v, ("runs", true), ("stream", false)) }).Own(NoCheckpoints),
        S("SNAPSHOT_FSYNC", "on", "fsync a checkpoint before it commits; off survives a process crash but not power loss.",
            (s, v) => s with { SnapshotFsync = Bool(v) }).Own(NoCheckpoints),
        S("ACCEPT_STAMP", "unset", "Development only: restore a snapshot another build wrote, whose release stamp is exactly this (the refusal quotes it). Its state holds that build's results. Logged, and recorded in later snapshots; a release build ignores it.",
            (s, v) => s with { AcceptStamp = v }).Own(NoCheckpoints),
        S("CHECKPOINT_GC", "on", "Use the batch GC latency mode during checkpoint and restore. It is process-wide, so an embedding host may turn it off.",
            (s, v) => s with { CheckpointGc = Bool(v) }).Own(NoCheckpoints),
        S("RESTORE_PARALLEL", "clamp(cores/2, 1, 8)", "Operators restored at once: restore speed against peak memory.",
            (s, v) => s with { RestoreParallel = Int(v, min: 1) }).Own(NoCheckpoints),
        S("READ_HANDLES", "512", "Read file handles kept open (LRU).",
            (s, v) => s with { ReadHandles = Int(v, min: 1) }).Own(NoCheckpoints),
        S("RUN_COMPRESSION", "zstd", "Run-file block codec: zstd, lz4 (faster, larger) or none. Readers decode all three.",
            (s, v) => s with
            {
                RunCompression = Choice(v, ("zstd", RunCompressionSetting.Zstd), ("lz4", RunCompressionSetting.Lz4), ("none", RunCompressionSetting.None)),
            }).Own(NoCheckpoints),
        S("OUTPUT_NATIVE", "auto", "A view's full write from its blocks builds its batches in native Arrow buffers (on) or managed ones (auto, off). A full write streams one batch at a time, so auto is managed (docs/design-memory-limits.md §7).",
            (s, v) => s with { OutputNative = Choice<bool?>(v, ("auto", null), ("on", true), ("off", false)) }).Own("how the server writes an output, which no group does"),

        // Test knobs.
        T("STEP_SPILL_FORCED_CHUNK", "4096", "Chunk size of the forced step-spill mode (DBSPNET_STEP_SPILL_ROWS=0); the nightly suites use 2.",
            (s, v) => s with { StepSpillForcedChunk = Int(v, min: 1) }).Same(s => s.StepSpillForcedChunk),
        T("RUN_SPAN_BLOCK_BYTES", "80000", "Largest file block of a giant group's span; the nightly suites use 8192.",
            (s, v) => s with { RunSpanBlockBytes = Long(v, min: 1) }).Own(OwnMemory),
        T("RUN_SPAN_BLOCK_ENTRIES", "262144", "Most entries of one hash per compacted block; the nightly suites use 16.",
            (s, v) => s with { RunSpanBlockEntries = Int(v, min: 1) }).Own(OwnMemory),
        T("STEP_SPILL_STATS", "unset", "File the test assembly writes step-spill counts to at exit (the nightly's proof that the forced suite spilled).",
            (s, v) => s with { StepSpillStats = v }).Own(OnlyTests),
        T("EXCHANGE_CODEC_STATS", "unset", "Run every parallel SQL circuit the test assembly compiles with its exchanges encoding and decoding each batch, and append the counts to this file at exit (the nightly's exchange-codec suite).",
            (s, v) => s with { ExchangeCodecStats = v }).Own(OnlyTests),
        T("RANDOM_PROGRAMS", "unset", "Random programs per type family in the random-program oracles (the nightly runs thousands); unset runs the fixed-seed PR subset.",
            (s, v) => s with { RandomPrograms = Int(v, min: 1) }).Own(OnlyTests),
        T("RANDOM_SEED", "unset", "Seed of the first random program (program i has seed + i); a failure prints its seed, and this with DBSPNET_RANDOM_PROGRAMS=1 replays it.",
            (s, v) => s with { RandomSeed = Long(v, min: 0) }).Own(OnlyTests),
        T("CRASH_SHARD", "unset", "k/n (1 <= k <= n): run only the crash loops i of each configuration with i mod n = k - 1; the nightly crash-loops job splits its loops across n jobs this way. Unset runs every loop.",
            (s, v) => s with { CrashShard = Shard(v) }).Own(OnlyTests),
        T("CGROUP_TESTS", "off", "on: run the Linux cgroup memory tests (the kernel-kill gate and the deliberate-kill recovery test), which start children in a systemd-run scope with passwordless sudo; PR CI sets it on both arches.",
            (s, v) => s with { CgroupTests = Bool(v) }).Own(OnlyTests),
        T("CORRUPTION_FLIPS", "unset", "Byte flips per configuration in the checkpoint corruption sweep (the nightly runs thousands); unset runs the PR slice. Flip i of a configuration is seeded by i, so a failure names the flip that replays it.",
            (s, v) => s with { CorruptionFlips = Int(v, min: 1) }).Own(OnlyTests),
        T("SLT_CORPUS", "unset", "The extracted sqllogictest corpus's test directory, which the nightly sqllogictest gate runs (scripts/sqllogictest/fetch.sh); unset runs only the vendored PR slice.",
            (s, v) => s with { SltCorpus = v }).Own(OnlyTests),
        T("SLT_FILES", "unset", "Comma-separated corpus files (relative to DBSPNET_SLT_CORPUS) the nightly sqllogictest gate runs instead of the day's rotation; a failure prints the setting that replays it.",
            (s, v) => s with { SltFiles = List(v) }).Own(OnlyTests),

        // Diagnostics.
        D("PROFILE", "Per-batch phase and per-operator profile on stderr.", (s, v) => s with { Profile = Bool(v) }),
        D("PROFILE_FILE", "Also append the profile to this file.", (s, v) => s with { ProfileFile = v }),
        D("PROFILE_TOP", "Rows in the profile's operator tables (default 30).", (s, v) => s with { ProfileTop = Int(v, min: 1) }),
        D("PROFILE_VIEW", "Comma-separated views whose every operator the profile lists.", (s, v) => s with { ProfileViews = List(v) }),
        D("TICK_TIMES", "One stderr line per tick: ingest and step wall time, GC pauses.", (s, v) => s with { TickTimes = Bool(v) }),
        D("ALLOC_CENSUS", "Per-operator allocation intervals and event counters (docs/design-tpcdi-batch1.md §8).", (s, v) => s with { AllocCensus = Bool(v) }),
        D("GC_SURVIVAL", "Promotion and death of tracked objects by category (docs/design-tpcdi-batch1.md §7).", (s, v) => s with { GcSurvival = Bool(v) }),
        D("STATE_ATTRIBUTION", "Retained state by view and role, in the profile.", (s, v) => s with { StateAttribution = Bool(v) }),
        D("TRACE_ACCESS_PROFILE", "Probes, scans and distinct keys per trace.", (s, v) => s with { TraceAccessProfile = Bool(v) }),
        D("BLOCK_CACHE_PROFILE", "Where a block fault's time goes (open, read, adopt, value hash).", (s, v) => s with { BlockCacheProfile = Bool(v) }),
        D("RUNS_VERIFY", "Read each written run chain back and throw on a mismatch.", (s, v) => s with { RunsVerify = Bool(v) }),
        D("BLOCK_ACCESS", "Stamp block reads with epoch and phase (the residency census, docs/design-bounded-memory.md §1).", (s, v) => s with { BlockAccess = Bool(v) }),
        D("BLOCK_ACCESS_STACKS", "Phase bits (-1 all) whose first block reads record the caller; needs DBSPNET_BLOCK_ACCESS.", (s, v) => s with { BlockAccessStacks = Int(v, min: -1) }),
        D("STEP_SPILL_PROFILE", "In-step spill phase times and allocation per operator (docs/design-bounded-memory.md §5.16).", (s, v) => s with { StepSpillProfile = Bool(v) }),
        D("OUTPUT_TRACE", "Append per-view output-write phase times to this file.", (s, v) => s with { OutputTrace = v }),
        D("TRACE_BLOCKS_PROFILE", "Blocked-trace freeze, merge, probe and encode time (a harness prints it).", (s, v) => s with { TraceBlocksProfile = Bool(v) }),
        D("EXCHANGE_CENSUS", "Append each exchange's rows and estimated bytes per tick (with its source-by-destination bytes), whole-run totals and the exchange dependency graph to this file (docs/design-distributed.md, I0.1 and I0.2).", (s, v) => s with { ExchangeCensus = v }),
        D("EXCHANGE_CAPTURE", "Save the rows worker 0 sends through every exchange, bucket by bucket, to files in this directory, for codec and transport benchmarks (needs DBSPNET_EXCHANGE_CENSUS; docs/design-distributed.md, I3.1).", (s, v) => s with { ExchangeCapture = v }),
    ];

    private static readonly Dictionary<string, Setting> Known = Registry.ToDictionary(s => s.Name, StringComparer.Ordinal);

    /// <summary>Settings removed by the settings audit, each with a few words on why; a host that still
    /// sets one is told where to look (docs/removed-settings.md).</summary>
    public static IReadOnlyDictionary<string, string> RemovedSettings { get; } = new Dictionary<string, string>(StringComparer.Ordinal)
    {
        ["DBSPNET_BLOCK_PARSE"] = "settled: blocks are adopted by a direct header read",
        ["DBSPNET_CANONICAL_FREEZE"] = "settled: canonical freezes follow bounded-memory mode",
        ["DBSPNET_CHECKPOINT_CLEANUP"] = "settled: cleanup is deferred",
        ["DBSPNET_CODEC_INTERN"] = "settled: codecs are shared per row shape",
        ["DBSPNET_COLD_PROMOTE_RATIO"] = "settled at 64",
        ["DBSPNET_COLD_TRACE"] = "an undocumented instrument",
        ["DBSPNET_COMMIT"] = "the profile now stamps the build's commit itself",
        ["DBSPNET_COMPACT_DISTINCT"] = "settled: the compact COUNT(DISTINCT) state",
        ["DBSPNET_COMPACTION"] = "settled: background run compaction is on",
        ["DBSPNET_COPY_MERGES"] = "settled: merges copy",
        ["DBSPNET_DECODE_INTERN"] = "measured slower and unused",
        ["DBSPNET_DECODE_INTERN_MIN"] = "measured slower and unused",
        ["DBSPNET_DELTA_SIZE_PROFILE"] = "an instrument of a closed arc",
        ["DBSPNET_EXCHANGE_FUSION"] = "settled: on",
        ["DBSPNET_GROUPED_SPLITS"] = "settled: on",
        ["DBSPNET_HOT_KEY_SPLIT"] = "settled: on",
        ["DBSPNET_INDEX_FUSION"] = "settled: on",
        ["DBSPNET_INGEST_STRINGS"] = "settled: Copy",
        ["DBSPNET_INLINE_SINGLE_USE"] = "settled: on",
        ["DBSPNET_JOIN_PROJECTION_FOLD"] = "settled: on",
        ["DBSPNET_LAZY_VIEWS"] = "settled: views restore lazily",
        ["DBSPNET_LINEAR_AGG"] = "settled: on",
        ["DBSPNET_MINMAX_STATE"] = "settled: the hybrid MIN/MAX state",
        ["DBSPNET_OUTPUT_BATCH_ROWS"] = "settled at 1M rows",
        ["DBSPNET_OUTPUT_BLOCKS"] = "settled: full writes come from blocks",
        ["DBSPNET_OUTPUT_NATIVE_FACTOR"] = "a full write streams one batch at a time (issue #71): no native margin to size",
        ["DBSPNET_OUTPUT_NATIVE_HEADROOM_MIB"] = "a full write streams one batch at a time (issue #71): no native margin to size",
        ["DBSPNET_PLAIN_EXCHANGE_FUSION"] = "settled: on",
        ["DBSPNET_PRESSURE_CRITICAL_STEP_ROWS"] = "a constant (65,536)",
        ["DBSPNET_PRESSURE_HIGH_FREEZE"] = "a constant (0), as Feldera",
        ["DBSPNET_PRESSURE_LEVELS"] = "constants (85/90/95%), as Feldera",
        ["DBSPNET_PROFILE_XPHASE"] = "an instrument of a closed arc",
        ["DBSPNET_RANGE_RANK"] = "settled: on",
        ["DBSPNET_RANGE_RANK_MIN_ROWS"] = "a constant (65,536)",
        ["DBSPNET_RANK_TOPK"] = "settled: on",
        ["DBSPNET_RESTORE"] = "settled: lazy restore",
        ["DBSPNET_RESTORE_GC"] = "settled: automatic",
        ["DBSPNET_RESTORE_STRINGS"] = "settled: arena",
        ["DBSPNET_RUN_PROFILE"] = "an instrument of a closed arc",
        ["DBSPNET_RUN_ZSTD_LEVEL"] = "settled at 1",
        ["DBSPNET_SPAN_ALIGN"] = "settled: follows the block cache",
        ["DBSPNET_SPINE_COMPACTION_PROFILE"] = "an instrument of a closed arc",
        ["DBSPNET_STAR_JOIN"] = "settled: on",
        ["DBSPNET_STEP_RUN"] = "settled: on",
        ["DBSPNET_STEP_SPILL_MIB"] = "settled: no byte cap",
        ["DBSPNET_STREAM_GIANT_GROUPS"] = "settled: on",
        ["DBSPNET_STREAM_RELEASE_FIRST_TICK"] = "settled: on",
        ["DBSPNET_STREAM_RELEASE_WHY"] = "an instrument of a closed arc",
        ["DBSPNET_STRUCT_MINMAX"] = "settled: the hybrid MIN/MAX state",
        ["DBSPNET_TOPK_BULK"] = "settled: on",
        ["DBSPNET_TOPK_STATE"] = "settled: the compact TOP-K state",
        ["DBSPNET_TRACE_BLOCKS_BLOCK"] = "a constant (1,024)",
        ["DBSPNET_TRACE_BLOCKS_CHUNK"] = "a constant (512)",
        ["DBSPNET_TRACE_BLOCKS_FREEZE"] = "settled at 1",
        ["DBSPNET_TRACE_BLOCKS_PROMOTE"] = "a constant (512)",
        ["DBSPNET_VALUE_HASH_MERGES"] = "settled: on",
        ["DBSPNET_ZSET_MAP"] = "settled: ChunkedMap",
    };

    private static Setting S(string name, string @default, string description, Func<DbspNetSettings, string, DbspNetSettings> apply) =>
        new(Prefix + name, SettingClass.Supported, @default, description) { Apply = apply };

    private static Setting T(string name, string @default, string description, Func<DbspNetSettings, string, DbspNetSettings> apply) =>
        new(Prefix + name, SettingClass.Test, @default, description) { Apply = apply };

    private static Setting D(string name, string description, Func<DbspNetSettings, string, DbspNetSettings> apply) =>
        new(Prefix + name, SettingClass.Diagnostic, "off", description) { Apply = apply, MayDiffer = "an instrument: it measures, and changes no row" };

    // ---- Value parsers (each throws FormatException with the accepted forms) --------------

    private static bool IsWord(string value, string word) => string.Equals(value, word, StringComparison.OrdinalIgnoreCase);

    /// <summary>on/off, true/false, 1/0 (case-insensitive).</summary>
    internal static bool Bool(string value) => value.ToLowerInvariant() switch
    {
        "on" or "true" or "1" => true,
        "off" or "false" or "0" => false,
        _ => throw new FormatException("expected on or off (or true/false, 1/0)"),
    };

    private static T Choice<T>(string value, params (string Word, T Value)[] choices)
    {
        foreach (var (word, result) in choices)
        {
            if (IsWord(value, word))
            {
                return result;
            }
        }

        throw new FormatException($"expected one of {string.Join(", ", choices.Select(c => c.Word))}");
    }

    private static long Long(string value, long min) =>
        long.TryParse(value, NumberStyles.Integer, CultureInfo.InvariantCulture, out var n) && n >= min
            ? n
            : throw new FormatException($"expected an integer of at least {min}");

    private static long Long(string value, long min, long max) =>
        long.TryParse(value, NumberStyles.Integer, CultureInfo.InvariantCulture, out var n) && n >= min && n <= max
            ? n
            : throw new FormatException(FormattableString.Invariant($"expected an integer from {min} to {max}"));

    /// <summary>The largest MiB value whose byte count (<c>mib &lt;&lt; 20</c>) a long holds.</summary>
    internal const long MaxMib = long.MaxValue >> 20;

    private static long Mib(string value, long min) =>
        long.TryParse(value, NumberStyles.Integer, CultureInfo.InvariantCulture, out var n) && n >= min && n <= MaxMib
            ? n
            : throw new FormatException(FormattableString.Invariant($"expected an integer from {min} to {MaxMib} (MiB)"));

    private static int Int(string value, int min) =>
        int.TryParse(value, NumberStyles.Integer, CultureInfo.InvariantCulture, out var n) && n >= min
            ? n
            : throw new FormatException($"expected an integer of at least {min}");

    /// <summary>k/n with 1 &lt;= k &lt;= n.</summary>
    private static (int Index, int Count) Shard(string value)
    {
        var parts = value.Split('/');
        return parts.Length == 2
            && int.TryParse(parts[0], NumberStyles.None, CultureInfo.InvariantCulture, out var k)
            && int.TryParse(parts[1], NumberStyles.None, CultureInfo.InvariantCulture, out var n)
            && k >= 1 && k <= n
                ? (k, n)
                : throw new FormatException("expected k/n with 1 <= k <= n");
    }

    private static IReadOnlyList<string> List(string value) =>
        [.. value.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries).Distinct(StringComparer.Ordinal)];

    // The keywords lower-cased: CheckpointPolicy.Parse reads this value.
    private static string CheckpointIntervalValue(string value) =>
        IsWord(value, "batch") || IsWord(value, "none") ? value.ToLowerInvariant()
        : double.TryParse(value, NumberStyles.Float, CultureInfo.InvariantCulture, out var secs) && secs > 0 && double.IsFinite(secs)
            ? value
            : throw new FormatException("expected a positive number of seconds, batch or none");
}

/// <summary>The process's <c>DBSPNET_*</c> settings are invalid; <see cref="Problems"/> lists every one.</summary>
public sealed class DbspNetSettingsException : Exception
{
    /// <summary>A settings failure with no problems listed.</summary>
    public DbspNetSettingsException()
        : this([])
    {
    }

    /// <summary>A settings failure with one problem.</summary>
    public DbspNetSettingsException(string message)
        : this([message])
    {
    }

    /// <summary>A settings failure wrapping another exception.</summary>
    public DbspNetSettingsException(string message, Exception innerException)
        : base(message, innerException)
    {
        Problems = [message];
    }

    /// <summary>A settings failure listing <paramref name="problems"/>.</summary>
    public DbspNetSettingsException(IReadOnlyList<string> problems)
        : base("Invalid DbspNet settings (docs/settings.md):" + string.Concat(problems.Select(p => Environment.NewLine + "  " + p)))
    {
        Problems = problems;
    }

    /// <summary>Each problem, one line apiece.</summary>
    public IReadOnlyList<string> Problems { get; } = [];
}
