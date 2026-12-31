// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
// The DBSPNET_* settings (docs/settings.md; the Phase 0 settings audit in docs/design-robustness.md):
// typed, validated all at once, and documented. The environments CI and ivm-bench set must parse.
using System.Collections;
using System.Text.RegularExpressions;
using DbspNet.Core.Configuration;

namespace DbspNet.Tests.Configuration;

public partial class DbspNetSettingsTests
{
    private static DbspNetSettings Parse(params (string Name, string Value)[] variables)
    {
        var block = new Hashtable();
        foreach (var (name, value) in variables)
        {
            block[name] = value;
        }

        return DbspNetSettings.FromVariables(block);
    }

    private static IReadOnlyList<string> Problems(params (string Name, string Value)[] variables) =>
        Assert.Throws<DbspNetSettingsException>(() => Parse(variables)).Problems;

    [Fact]
    public void AnEmptyEnvironment_IsTheDefaults() =>
        Assert.Equal(new DbspNetSettings(), Parse(("PATH", "/bin"), ("DOTNET_gcServer", "1")));

    [Theory]
    [InlineData(null)]
    [InlineData("critical")]
    public void TheNightlyForcedSuitesEnvironment_Parses(string? pressure)
    {
        // .github/workflows/nightly.yml, forced and forced-critical.
        var variables = new List<(string, string)>
        {
            ("DBSPNET_RUN_SPAN_BLOCK_BYTES", "8192"),
            ("DBSPNET_RUN_SPAN_BLOCK_ENTRIES", "16"),
            ("DBSPNET_SPILL", "on"),
            ("DBSPNET_SPILL_MIN_MIB", "0"),
            ("DBSPNET_BLOCK_CACHE_MIB", "1"),
            ("DBSPNET_STEP_SPILL_FORCED_CHUNK", "2"),
            ("DBSPNET_STEP_SPILL_ROWS", "0"),
            ("DBSPNET_PRESSURE", pressure ?? ""),
            ("DBSPNET_STEP_SPILL_STATS", "/tmp/spill-stats.txt"),
        };
        var s = Parse([.. variables]);
        Assert.Equal(8192, s.RunSpanBlockBytes);
        Assert.Equal(16, s.RunSpanBlockEntries);
        Assert.True(s.Spill);
        Assert.Equal(0, s.SpillMinMib);
        Assert.Equal(1, s.BlockCacheMib);
        Assert.Equal(2, s.StepSpillForcedChunk);
        Assert.Equal(0, s.StepSpillRows);
        Assert.Equal(pressure is null ? PressureSetting.On : PressureSetting.Critical, s.Pressure);
        Assert.Equal("/tmp/spill-stats.txt", s.StepSpillStats);
    }

    [Fact]
    public void TheNightlyExchangeCodecEnvironment_Parses()
    {
        // .github/workflows/nightly.yml, exchange-codec.
        Assert.Equal("/tmp/codec-stats.txt", Parse(("DBSPNET_EXCHANGE_CODEC_STATS", "/tmp/codec-stats.txt")).ExchangeCodecStats);
        Assert.Null(new DbspNetSettings().ExchangeCodecStats); // unset: exchanges hand over objects
    }

    [Fact]
    public void TheNightlyRandomProgramsEnvironment_Parses()
    {
        // .github/workflows/nightly.yml, random-programs: the seed is the run id (an int64).
        var s = Parse(("DBSPNET_RANDOM_PROGRAMS", "4000"), ("DBSPNET_RANDOM_SEED", "12191803456"));
        Assert.Equal(4000, s.RandomPrograms);
        Assert.Equal(12191803456L, s.RandomSeed);
        Assert.Null(new DbspNetSettings().RandomPrograms); // unset: the fixed-seed PR subset
    }

    [Theory]
    [InlineData("DBSPNET_RANDOM_PROGRAMS", "0")]
    [InlineData("DBSPNET_RANDOM_SEED", "-1")]
    [InlineData("DBSPNET_RANDOM_SEED", "tonight")]
    public void ARandomProgramsValueOutOfRange_Fails(string name, string value) =>
        Assert.Contains(name, Assert.Single(Problems((name, value))), StringComparison.Ordinal);

    [Fact]
    public void TheNightlyCrashShard_Parses()
    {
        // .github/workflows/nightly.yml, crash-loops: shard k of n, 1-based.
        Assert.Equal((3, 5), Parse(("DBSPNET_CRASH_SHARD", "3/5")).CrashShard);
        Assert.Equal((1, 1), Parse(("DBSPNET_CRASH_SHARD", "1/1")).CrashShard);
        Assert.Null(new DbspNetSettings().CrashShard); // unset: every loop
    }

    [Theory]
    [InlineData("0/5")]
    [InlineData("6/5")]
    [InlineData("5")]
    [InlineData("1/2/3")]
    [InlineData("-1/5")]
    [InlineData("a/b")]
    public void ACrashShardOutOfRange_Fails(string value) =>
        Assert.Contains("DBSPNET_CRASH_SHARD", Assert.Single(Problems(("DBSPNET_CRASH_SHARD", value))), StringComparison.Ordinal);

    [Fact]
    public void TheStallTimeout_ParsesAndDefaultsToOff()
    {
        // docs/design-robustness.md, Phase 3, "Hang detection": off unless set, as in Feldera.
        Assert.Null(new DbspNetSettings().StallTimeoutSecs);
        Assert.Equal(600, Parse(("DBSPNET_STALL_TIMEOUT_SECS", "600")).StallTimeoutSecs);
        Assert.Equal(31536000, Parse(("DBSPNET_STALL_TIMEOUT_SECS", "31536000")).StallTimeoutSecs);
    }

    [Fact]
    public void TheIvmBenchServerEnvironment_Parses()
    {
        // ivm-bench docker/docker-compose.benchmark.dbspnet.yml: the server container's environment.
        var s = Parse(("DBSPNET_WORKERS", "12"), ("DOTNET_gcServer", "1"), ("DOTNET_gcConcurrent", "0"),
            ("DOTNET_GCDynamicAdaptationMode", "0"), ("DOTNET_TC_CallCountingDelayMs", "0"));
        Assert.Equal(12, s.Workers);
        Assert.Null(s.SnapshotDir); // deliberately unset there: not persistent
    }

    [Fact]
    public void ServerSettings_Parse()
    {
        var s = Parse(
            ("DBSPNET_SNAPSHOT_DIR", "/snap"),
            ("DBSPNET_CHECKPOINT_INTERVAL_SECS", "batch"),
            ("DBSPNET_OUTPUT_MODE", "Truncate"),
            ("DBSPNET_BROADCAST_MAX_ROWS", "off"),
            ("DBSPNET_BROADCAST_VIEWS", " dim_a , dim_b,,dim_a "),
            ("DBSPNET_SUBQUERY_PAIRS", "gather"),
            ("DBSPNET_INPUT_ORDER", "spec"),
            ("DBSPNET_CLOCK_RESOLUTION_USECS", "1000"),
            ("DBSPNET_INGEST_VALIDATE", "true"));
        Assert.Equal("/snap", s.SnapshotDir);
        Assert.Equal("batch", s.CheckpointInterval);
        Assert.True(s.OutputTruncate);
        Assert.Equal(0, s.BroadcastMaxRows);
        Assert.Equal(["dim_a", "dim_b"], s.BroadcastViews);
        Assert.True(s.GatherSubqueryPairs);
        Assert.False(Parse(("DBSPNET_SUBQUERY_PAIRS", "spread")).GatherSubqueryPairs);
        Assert.False(new DbspNetSettings().GatherSubqueryPairs);
        Assert.False(s.InputsBySize);
        Assert.Equal(1000, s.ClockResolutionMicros);
        Assert.True(s.IngestValidate);
    }

    [Fact]
    public void PersistenceAndMemorySettings_Parse()
    {
        var s = Parse(
            ("DBSPNET_STATE_LAYOUT", "STREAM"),
            ("DBSPNET_SNAPSHOT_FSYNC", "0"),
            ("DBSPNET_CHECKPOINT_GC", "off"),
            ("DBSPNET_RESTORE_PARALLEL", "3"),
            ("DBSPNET_RUN_COMPRESSION", "lz4"),
            ("DBSPNET_OUTPUT_NATIVE", "on"),
            ("DBSPNET_WINDOW_WRITEBACK_MIB", "off"),
            ("DBSPNET_EXCHANGE_INBOX_MIB", "off"),
            ("DBSPNET_STEP_SPILL_ROWS", "262144"),
            ("DBSPNET_TRACE_BLOCKS", "off"),
            ("DBSPNET_STREAM_RELEASE", "off"),
            ("DBSPNET_MEMORY_LIMIT_MIB", "49152"));
        Assert.Null(s.ExchangeInboxMib);
        Assert.Equal(0, Parse(("DBSPNET_EXCHANGE_INBOX_MIB", "0")).ExchangeInboxMib);
        Assert.False(s.StateLayoutRuns);
        Assert.False(s.SnapshotFsync);
        Assert.False(s.CheckpointGc);
        Assert.Equal(3, s.RestoreParallel);
        Assert.Equal(RunCompressionSetting.Lz4, s.RunCompression);
        Assert.True(s.OutputNative);
        Assert.Null(s.WindowWriteBackMib);
        Assert.Equal(262144, s.StepSpillRows);
        Assert.False(s.TraceBlocks);
        Assert.False(s.StreamRelease);
        Assert.Equal(49152, s.MemoryLimitMib);
    }

    [Fact]
    public void AnUnknownName_Fails()
    {
        var problem = Assert.Single(Problems(("DBSPNET_SPIL", "on")));
        Assert.Contains("DBSPNET_SPIL is not a DbspNet setting", problem, StringComparison.Ordinal);
    }

    [Fact]
    public void ARemovedName_Fails_AndSaysWhereToLook()
    {
        var problem = Assert.Single(Problems(("DBSPNET_ZSET_MAP", "dictionary")));
        Assert.Contains("was removed", problem, StringComparison.Ordinal);
        Assert.Contains("docs/removed-settings.md", problem, StringComparison.Ordinal);
    }

    [Fact]
    public void AnEmptyValue_IsUnset_EvenForAnUnknownName() =>
        Assert.Equal(new DbspNetSettings(), Parse(("DBSPNET_PRESSURE", ""), ("DBSPNET_CHECKPOINT_CLEANUP", " ")));

    [Theory]
    [InlineData("DBSPNET_WORKERS", "0")]
    [InlineData("DBSPNET_WORKERS", "twelve")]
    [InlineData("DBSPNET_PRESSURE", "true")] // was: silently turned the monitor off
    [InlineData("DBSPNET_TRACE_BLOCKS", "joins")] // was: silently turned every kind of block off
    [InlineData("DBSPNET_SPILL", "yes")]
    [InlineData("DBSPNET_STATE_LAYOUT", "rows")]
    [InlineData("DBSPNET_CHECKPOINT_INTERVAL_SECS", "-5")]
    [InlineData("DBSPNET_BROADCAST_MAX_ROWS", "lots")]
    [InlineData("DBSPNET_INPUT_ORDER", "alphabetical")]
    [InlineData("DBSPNET_RUN_COMPRESSION", "zstd1")]
    [InlineData("DBSPNET_READ_HANDLES", "0")]
    [InlineData("DBSPNET_MEMORY_LIMIT_MIB", "0")]
    [InlineData("DBSPNET_STALL_TIMEOUT_SECS", "0")]
    [InlineData("DBSPNET_STALL_TIMEOUT_SECS", "ten minutes")]
    [InlineData("DBSPNET_STALL_TIMEOUT_SECS", "31536001")]
    [InlineData("DBSPNET_STALL_TIMEOUT_SECS", "9223372036854775807")]
    public void AnOutOfRangeValue_Fails(string name, string value)
    {
        var problem = Assert.Single(Problems((name, value)));
        Assert.StartsWith($"{name}={value}: expected", problem, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("DBSPNET_SPILL=on needs DBSPNET_BLOCK_CACHE_MIB", "DBSPNET_SPILL", "on")]
    [InlineData("DBSPNET_SPILL_MIN_MIB has no effect", "DBSPNET_SPILL_MIN_MIB", "0")]
    [InlineData("DBSPNET_STEP_SPILL_FORCED_CHUNK has no effect", "DBSPNET_STEP_SPILL_FORCED_CHUNK", "2")]
    [InlineData("report through the profile", "DBSPNET_PROFILE_FILE", "/tmp/p.txt")]
    [InlineData("report through the profile", "DBSPNET_STATE_ATTRIBUTION", "on")]
    [InlineData("DBSPNET_BLOCK_ACCESS_STACKS has no effect", "DBSPNET_BLOCK_ACCESS_STACKS", "-1")]
    public void AConflictingCombination_Fails(string expected, string name, string value)
    {
        var problem = Assert.Single(Problems((name, value)));
        Assert.Contains(expected, problem, StringComparison.Ordinal);
    }

    [Fact]
    public void SpillingWithoutBlocks_Fails()
    {
        var problems = Problems(("DBSPNET_SPILL", "on"), ("DBSPNET_BLOCK_CACHE_MIB", "256"), ("DBSPNET_TRACE_BLOCKS", "off"));
        Assert.Contains(problems, p => p.Contains("DBSPNET_SPILL=on needs DBSPNET_TRACE_BLOCKS on", StringComparison.Ordinal));
        Assert.Contains(problems, p => p.Contains("DBSPNET_BLOCK_CACHE_MIB needs DBSPNET_TRACE_BLOCKS on", StringComparison.Ordinal));
    }

    [Fact]
    public void EveryProblem_IsListedAtOnce()
    {
        var e = Assert.Throws<DbspNetSettingsException>(() =>
            Parse(("DBSPNET_WORKERS", "0"), ("DBSPNET_NOPE", "1"), ("DBSPNET_SPILL", "on")));
        Assert.Equal(3, e.Problems.Count);
        Assert.All(e.Problems, p => Assert.Contains(p, e.Message, StringComparison.Ordinal));
    }

    [Fact]
    public void Configure_RefusesToChangeSettingsAlreadyInUse()
    {
        // The test assembly resolved the process's settings at start (TestAssemblyInit).
        DbspNetSettings.Configure(DbspNetSettings.Current);
        Assert.Throws<InvalidOperationException>(() =>
            DbspNetSettings.Configure(DbspNetSettings.Current with { Workers = DbspNetSettings.Current.Workers + 1 }));
    }

    [Fact]
    public void Configure_HoldsTypedValuesToTheEnvironmentsBounds()
    {
        // Checked before the already-resolved check, so this leaves the process's settings alone.
        var e = Assert.Throws<DbspNetSettingsException>(() => DbspNetSettings.Configure(new DbspNetSettings
        {
            ReadHandles = 0,
            Workers = -1,
            CheckpointInterval = "soon",
            Profile = true,
            ProfileFile = "",
        }));
        Assert.Equal(4, e.Problems.Count);
        Assert.Contains(e.Problems, p => p.StartsWith("DBSPNET_READ_HANDLES=0", StringComparison.Ordinal));
        Assert.Contains(e.Problems, p => p.StartsWith("DBSPNET_WORKERS=-1", StringComparison.Ordinal));
        Assert.Contains(e.Problems, p => p.StartsWith("DBSPNET_CHECKPOINT_INTERVAL_SECS=soon", StringComparison.Ordinal));
        Assert.Contains(e.Problems, p => p.StartsWith("DBSPNET_PROFILE_FILE is empty", StringComparison.Ordinal));
    }

    [Fact]
    public void Configure_NamesEachOutOfRangeValue_ByItsRegisteredName()
    {
        var e = Assert.Throws<DbspNetSettingsException>(() => DbspNetSettings.Configure(new DbspNetSettings
        {
            Workers = 0, BroadcastMaxRows = -1, ClockResolutionMicros = 0, MemoryLimitMib = -1,
            SpillMinMib = -1, BlockCacheMib = -1, StepSpillRows = -1, WindowWriteBackMib = -1,
            RestoreParallel = 0, ReadHandles = 0, StepSpillForcedChunk = 0, RunSpanBlockBytes = 0,
            RunSpanBlockEntries = 0, ProfileTop = 0, BlockAccessStacks = -2, SnapshotDir = " ",
            BlockSpillDir = " ", ProfileFile = " ", OutputTrace = " ", CheckpointInterval = "x",
            Pressure = (PressureSetting)99, RunCompression = (RunCompressionSetting)99, StallTimeoutSecs = 0,
        }));
        var registered = DbspNetSettings.Registry.Select(s => s.Name).ToHashSet(StringComparer.Ordinal);
        var named = e.Problems.Select(p => Regex.Match(p, "^DBSPNET_[A-Z_]+").Value).ToList();
        Assert.All(named, n => Assert.Contains(n, registered));
        Assert.Equal(23, named.Distinct(StringComparer.Ordinal).Count());
    }

    /// <summary>A typed stall timeout is held to the environment's range too: above it, the hang watch's
    /// conversion to a <see cref="TimeSpan"/> would overflow.</summary>
    [Theory]
    [InlineData(-5)]
    [InlineData(DbspNetSettings.MaxStallTimeoutSecs + 1)]
    [InlineData(long.MaxValue)]
    public void Configure_HoldsTheStallTimeoutToItsRange(long secs)
    {
        var e = Assert.Throws<DbspNetSettingsException>(() => DbspNetSettings.Configure(new DbspNetSettings { StallTimeoutSecs = secs }));
        Assert.Contains(e.Problems, p => p.StartsWith("DBSPNET_STALL_TIMEOUT_SECS=", StringComparison.Ordinal));
    }

    [Theory]
    [InlineData("DBSPNET_BLOCK_CACHE_MIB")]
    [InlineData("DBSPNET_MEMORY_LIMIT_MIB")]
    [InlineData("DBSPNET_SPILL_MIN_MIB")]
    [InlineData("DBSPNET_WINDOW_WRITEBACK_MIB")]
    [InlineData("DBSPNET_EXCHANGE_INBOX_MIB")]
    public void AMibValue_WhoseByteCountOverflows_IsRejected(string name)
    {
        Assert.Contains(
            Problems((name, (DbspNetSettings.MaxMib + 1).ToString(System.Globalization.CultureInfo.InvariantCulture))),
            p => p.StartsWith(name + "=", StringComparison.Ordinal));
        Assert.Throws<DbspNetSettingsException>(() => DbspNetSettings.Configure(new DbspNetSettings { BlockCacheMib = long.MaxValue }));
    }

    [Theory]
    [InlineData("Infinity")]
    [InlineData("1e400")]
    [InlineData("NaN")]
    public void ANonFiniteCheckpointInterval_IsRejected(string value) =>
        Assert.NotEmpty(Problems(("DBSPNET_CHECKPOINT_INTERVAL_SECS", value)));

    [Theory]
    [InlineData("BATCH", "batch")]
    [InlineData("None", "none")]
    [InlineData("30", "30")]
    public void CheckpointKeywords_AreLowerCased(string value, string expected) =>
        Assert.Equal(expected, Parse(("DBSPNET_CHECKPOINT_INTERVAL_SECS", value)).CheckpointInterval);

    [Fact]
    public void ADiagnosticFileWrite_ToAnInvalidPath_IsDropped()
    {
        DiagnosticFile.Append("", "x");
        DiagnosticFile.Append("bad\0path", "x");
    }

    [Fact]
    public void TheRegistry_NamesAreDistinct_AndNoneIsAlsoRemoved()
    {
        var names = DbspNetSettings.Registry.Select(s => s.Name).ToList();
        Assert.Equal(names.Count, names.Distinct(StringComparer.Ordinal).Count());
        Assert.All(names, n => Assert.StartsWith(DbspNetSettings.Prefix, n, StringComparison.Ordinal));
        Assert.Empty(names.Intersect(DbspNetSettings.RemovedSettings.Keys, StringComparer.Ordinal));
    }

    [Fact]
    public void EverySetting_HasAClassAndALineInTheReferenceDoc()
    {
        // design-robustness.md Phase 0, done when "every setting has a class and a line of documentation".
        var doc = File.ReadAllText(Path.Combine(RepoRoot(), "docs", "settings.md"));
        foreach (var s in DbspNetSettings.Registry)
        {
            Assert.False(string.IsNullOrWhiteSpace(s.Description), s.Name);
            Assert.Matches(new Regex($@"^\| `{s.Name}` \|", RegexOptions.Multiline), doc);
        }

        // ... and the doc lists nothing that is not a setting.
        var listed = DocRowName().Matches(doc).Select(m => m.Groups[1].Value);
        Assert.Empty(listed.Except(DbspNetSettings.Registry.Select(s => s.Name), StringComparer.Ordinal));
    }

    [Fact]
    public void EveryRemovedSetting_HasAGuidepost()
    {
        var doc = File.ReadAllText(Path.Combine(RepoRoot(), "docs", "removed-settings.md"));
        Assert.All(DbspNetSettings.RemovedSettings.Keys, name => Assert.Contains($"`{name}`", doc, StringComparison.Ordinal));
    }

    [Fact]
    public void NoEngineCode_ReadsASettingAroundTheRegistry()
    {
        // A new DBSPNET_* knob goes through DbspNetSettings, so it is validated and documented.
        var src = Path.Combine(RepoRoot(), "src");
        var strays = Directory.EnumerateFiles(src, "*.cs", SearchOption.AllDirectories)
            .Where(f => !f.Contains($"{Path.DirectorySeparatorChar}obj{Path.DirectorySeparatorChar}", StringComparison.Ordinal)
                && !f.EndsWith("DbspNetSettings.cs", StringComparison.Ordinal))
            .SelectMany(f => SettingLiteral().Matches(File.ReadAllText(f)).Select(m => $"{Path.GetRelativePath(src, f)}: {m.Value}"))
            .ToList();
        Assert.Empty(strays);
    }

    private static string RepoRoot()
    {
        for (var dir = new DirectoryInfo(AppContext.BaseDirectory); dir is not null; dir = dir.Parent)
        {
            if (File.Exists(Path.Combine(dir.FullName, "global.json")) && Directory.Exists(Path.Combine(dir.FullName, "docs")))
            {
                return dir.FullName;
            }
        }

        throw new DirectoryNotFoundException("repository root (global.json) not found above " + AppContext.BaseDirectory);
    }

    [GeneratedRegex(@"^\| `(DBSPNET_[A-Z0-9_]+)` \|", RegexOptions.Multiline)]
    private static partial Regex DocRowName();

    // A quoted name (not the bare prefix TpcdiGate enumerates).
    [GeneratedRegex(@"""DBSPNET_[A-Z0-9_]+""")]
    private static partial Regex SettingLiteral();
}
