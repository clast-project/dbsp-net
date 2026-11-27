// Local (Docker-free) reproduction of the ivm-bench SF=3 batch-1 run, for the
// optimization inner loop. Reads the copied-out Delta input tables and the deploy
// spec, compiles the exact program the DbspNet server deploys, and runs one batch
// with DBSPNET_PROFILE on — the same phase/operator profile you get in Docker, but
// rebuild-and-rerun in seconds instead of a full image rebuild + harness cycle.
//
// Gated on env vars so it is a no-op in CI / normal runs:
//   IVM_DATA_ROOT  local dir mirroring /data/raw/delta (copy mount/raw/3/delta here)
//   IVM_SPEC       path to the deploy spec JSON (dbt_to_program.py output)
//   IVM_OUT_ROOT   (optional) local dir for the 16 output Delta tables; default = temp
//
// Run just this test, e.g.:
//   IVM_DATA_ROOT=D:/ivm/raw/3/delta IVM_SPEC=D:/ivm/ivm_spec.json \
//     dotnet test --filter FullyQualifiedName~IvmBatchProfile
using System.Text.Json;
using DbspNet.Connectors.Abstractions;
using DbspNet.Connectors.EngineeredWood;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.TypeSystem;
using Xunit;
using Xunit.Abstractions;

namespace DbspNet.Tests.Scratch;

public class IvmBatchProfile
{
    private static readonly JsonSerializerOptions JsonOpts = new() { PropertyNameCaseInsensitive = true };

    private readonly ITestOutputHelper _out;

    public IvmBatchProfile(ITestOutputHelper output) => _out = output;

    [Fact]
    public async Task RunBatch1_Local()
    {
        var dataRoot = Environment.GetEnvironmentVariable("IVM_DATA_ROOT");
        var specPath = Environment.GetEnvironmentVariable("IVM_SPEC");
        if (string.IsNullOrEmpty(dataRoot) || string.IsNullOrEmpty(specPath))
        {
            _out.WriteLine("IVM_DATA_ROOT / IVM_SPEC not set — skipping local batch-1 repro.");
            return; // no-op unless explicitly driven
        }

        var outRoot = Environment.GetEnvironmentVariable("IVM_OUT_ROOT")
                      ?? Path.Combine(Path.GetTempPath(), "ivm-local-out");
        var profileFile = Environment.GetEnvironmentVariable("IVM_PROFILE_FILE")
                          ?? Path.Combine(Path.GetTempPath(), "ivm-local-profile.txt");

        // Turn the batch profiler on before ProgramRunner is first touched (its
        // enable flag is read once at type init).
        Environment.SetEnvironmentVariable("DBSPNET_PROFILE", "1");
        Environment.SetEnvironmentVariable("DBSPNET_PROFILE_FILE", profileFile);
        if (File.Exists(profileFile))
        {
            File.Delete(profileFile);
        }

        var spec = JsonSerializer.Deserialize<Spec>(File.ReadAllText(specPath), JsonOpts)!;

        // Remap container URIs to the local copies.
        string InUri(string uri) => Path.Combine(dataRoot, StripPrefix(uri, "/data/raw/delta/"));
        string OutUri(string view) => Path.Combine(outRoot, view);

        var outputViews = IvmSpecViews.ToCompile(spec.Outputs, spec.Output_Bindings.Select(o => o.View));

        // Measurement gate: IVM_TYPE_VIEWS=1 flips the program path to try the typed
        // fast path per view (structural fallback elsewhere). Off = the shipping
        // 100%-structural program. Everything else matches DbspNetEngine.DeployAsync.
        var typeViews = Environment.GetEnvironmentVariable("IVM_TYPE_VIEWS") is "1" or "true" or "TRUE";
        var deadCols = Environment.GetEnvironmentVariable("IVM_DEAD_COLS") is "1" or "true" or "TRUE";
        // IVM_SHARE_ARRANGEMENTS=1: the opt-in intra-view shared right arrangement
        // (docs/design-row-representation.md §9), for the Phase 0 memory question.
        var share = Environment.GetEnvironmentVariable("IVM_SHARE_ARRANGEMENTS") is "1" or "true" or "TRUE";
        var options = new CompileOptions
        {
            TypeEligibleProgramViews = typeViews,
            EliminateDeadColumns = deadCols,
            ShareArrangements = share,
        };
        // IVM_SNAPSHOT_DIR: checkpoint as DbspNetEngine does with DBSPNET_SNAPSHOT_DIR (snapshot
        // codecs, a SnapshotCheckpointStore, DBSPNET_CHECKPOINT_INTERVAL_SECS policy; "batch" =
        // a snapshot at the end of the batch). The directory is wiped first: always a fresh start.
        var snapshotDir = Environment.GetEnvironmentVariable("IVM_SNAPSHOT_DIR");
        var persistent = !string.IsNullOrEmpty(snapshotDir);
        if (persistent && Directory.Exists(snapshotDir))
        {
            Directory.Delete(snapshotDir!, recursive: true);
        }

        var program = SqlProgram.Compile(
            spec.Program, outputViews, options: options,
            snapshotCodecs: persistent ? DbspNet.Persistence.ArrowSqlSnapshotCodecs.Instance : null,
            numericStringCoercion: true, nullCollation: NullCollation.Low, numericDialect: NumericDialect.Feldera);

        if (typeViews)
        {
            var (typed, fellBack) = PlanToCircuit.LastProgramTypedTally;
            _out.WriteLine($"TYPED program views: {typed.Count} typed, {fellBack.Count} fell back");
            _out.WriteLine("  typed:    " + string.Join(", ", typed));
            _out.WriteLine("  fellBack: " + string.Join(", ", fellBack));
        }

        var inputs = spec.Inputs
            .Select(i => (IInputConnector)new DeltaInputConnector(i.Table, InUri(i.Uri)))
            .ToList();
        var outputs = spec.Output_Bindings
            .Select(o => (IOutputConnector)new DeltaOutputConnector(o.View, OutUri(o.View), OutputMode.Truncate))
            .ToList();

        var runner = persistent
            ? await ProgramRunner.CreateAsync(
                program, inputs, outputs,
                new SnapshotCheckpointStore(new DbspNet.Persistence.IO.Local.LocalTableFileSystem(snapshotDir!)),
                CheckpointPolicy.Parse(Environment.GetEnvironmentVariable("DBSPNET_CHECKPOINT_INTERVAL_SECS")))
            : await ProgramRunner.CreateAsync(program, inputs, outputs);
        var ticks = await runner.RunBatchAsync();

        _out.WriteLine($"batch-1 done: {ticks} ticks. Profile → {profileFile}");

        // Sanity gate for any harness or engine change: an order-independent digest of each output
        // view (distinct rows, total weight, weighted sum of a stable whole-row hash). Diff the file
        // between two runs; identical digests ⇔ (with overwhelming probability) identical outputs.
        var digest = new System.Text.StringBuilder();
        foreach (var (name, output) in program.Outputs.OrderBy(o => o.Key, StringComparer.Ordinal))
        {
            long rows = 0, weight = 0, sum = 0;
            foreach (var (row, w) in output.CurrentView.Entries())
            {
                rows++;
                weight += w.Value;
                sum = unchecked(sum + ((long)StablePartitionHash.OfWholeRow(row, output.Schema) * w.Value));
            }

            digest.AppendLine(FormattableString.Invariant($"{name} rows={rows} weight={weight} hash={sum:x16}"));
        }

        var digestFile = Environment.GetEnvironmentVariable("IVM_DIGEST_FILE") ?? profileFile + ".digest";
        File.WriteAllText(digestFile, digest.ToString());

        // Peak RSS of this (testhost) process: getrusage's ru_maxrss is bytes on macOS, KiB on Linux.
        if (OperatingSystem.IsMacOS() || OperatingSystem.IsLinux())
        {
            var usage = new RUsage();
            if (GetRUsage(0, ref usage) == 0)
            {
                var bytes = OperatingSystem.IsMacOS() ? usage.MaxRss : usage.MaxRss * 1024;
                var line = FormattableString.Invariant($"peak RSS (testhost, getrusage) {bytes / (1024.0 * 1024 * 1024):F2} GiB");
                _out.WriteLine(line);
                File.AppendAllText(profileFile, line + Environment.NewLine);
            }
        }
        if (File.Exists(profileFile))
        {
            _out.WriteLine(File.ReadAllText(profileFile));
        }

        Assert.True(ticks > 0);
    }

    [System.Runtime.InteropServices.StructLayout(System.Runtime.InteropServices.LayoutKind.Sequential)]
    private struct RUsage
    {
        public long UTimeSec;
        public long UTimeUsec;
        public long STimeSec;
        public long STimeUsec;
        public long MaxRss;
        public long IxRss;
        public long IdRss;
        public long IsRss;
        public long MinFlt;
        public long MajFlt;
        public long NSwap;
        public long InBlock;
        public long OuBlock;
        public long MsgSnd;
        public long MsgRcv;
        public long NSignals;
        public long NvCsw;
        public long NivCsw;
    }

    [System.Runtime.InteropServices.DllImport("libc", EntryPoint = "getrusage")]
    private static extern int GetRUsage(int who, ref RUsage usage);

    private static string StripPrefix(string s, string prefix) =>
        s.StartsWith(prefix, StringComparison.Ordinal) ? s[prefix.Length..] : s.TrimStart('/');

    private sealed record Spec(
        List<string> Program,
        List<string>? Outputs,
        List<InputBinding> Inputs,
        List<OutputBinding> Output_Bindings);

    private sealed record InputBinding(string Table, string Uri, string Mode);

    private sealed record OutputBinding(string View, string Uri, string Mode);
}
