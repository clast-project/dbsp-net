// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Globalization;
using System.Text.Json;
using DbspNet.Connectors.Abstractions;
using DbspNet.Core.Configuration;
using DbspNet.Persistence.Migration;
using DbspNet.Sql.Compiler;

namespace DbspNet.Server;

/// <summary>
/// <c>migrate &lt;program.json&gt; &lt;old-dir&gt; &lt;new-dir&gt; [--check]</c>: write the previous release's
/// checkpoint in <c>old-dir</c> as one of this build's in <c>new-dir</c> (docs/persistence.md, "Migrating to
/// the next release"; <see cref="StateMigration"/>). The program is the body it was deployed with. Exit
/// code 0: migrated (or, with <c>--check</c>, it could be); 1: refused or failed, each reason printed and
/// nothing written (but for <see cref="MigrationLeftFilesException"/>, which says so); 2: usage.
/// </summary>
internal static class MigrateCommand
{
    public static async Task<int> RunAsync(string[] args, TextWriter output)
    {
        var check = args.Contains("--check");
        var paths = args.Where(a => !a.StartsWith("--", StringComparison.Ordinal)).ToArray();
        if (paths.Length != 3 || args.Any(a => a.StartsWith("--", StringComparison.Ordinal) && a != "--check"))
        {
            await output.WriteLineAsync("usage: DbspNet.Server migrate <program.json> <old-dir> <new-dir> [--check]").ConfigureAwait(false);
            await output.WriteLineAsync("  Writes the previous release's checkpoint in <old-dir> as this release's in <new-dir>, which must not exist.").ConfigureAwait(false);
            await output.WriteLineAsync("  <program.json> is the body the program was deployed with. Run it with that deploy's DBSPNET_* settings.").ConfigureAwait(false);
            await output.WriteLineAsync("  <old-dir> is only read. Stop its server first, after a POST /checkpoint.").ConfigureAwait(false);
            await output.WriteLineAsync("  --check: do everything but write.").ConfigureAwait(false);
            return 2;
        }

        ProgramSpec spec;
        try
        {
            // A setting can select other operators, so a bad one matters here as it does to a deploy.
            DbspNetSettings.Validate();
            spec = JsonSerializer.Deserialize<ProgramSpec>(await File.ReadAllTextAsync(paths[0]).ConfigureAwait(false), JsonSerializerOptions.Web)
                ?? throw new JsonException("it is null");
            if (spec.Program is null || spec.Outputs is null)
            {
                throw new JsonException("it has no program or no outputs");
            }

            if (spec.Program.Contains(null!) || spec.Outputs.Any(o => o?.View is null) || spec.StoredViews?.Contains(null!) == true)
            {
                throw new JsonException("a statement, an output, its view or a stored view is null or missing");
            }
        }
        catch (Exception e) when (e is IOException or UnauthorizedAccessException or JsonException or DbspNetSettingsException)
        {
            await output.WriteLineAsync(e is DbspNetSettingsException ? e.Message : $"cannot read the program in '{paths[0]}': {e.Message}").ConfigureAwait(false);
            return 2;
        }

        try
        {
            var r = await StateMigration.RunAsync(ProgramOf(spec), paths[1], paths[2], check).ConfigureAwait(false);
            await output.WriteLineAsync(string.Create(
                CultureInfo.InvariantCulture,
                $"{(r.Written ? "migrated" : "OK, can be migrated")}: tick {r.Tick}, {r.Workers} worker(s), {r.Operators} operator state(s), from {r.From} to {r.To}")).ConfigureAwait(false);
            if (r.Replanned)
            {
                await output.WriteLineAsync("note: this release plans the program differently; its state is the same").ConfigureAwait(false);
            }

            if (r.Written)
            {
                await output.WriteLineAsync($"Deploy with snapshotDir '{Path.GetFullPath(paths[2])}'. Keep '{Path.GetFullPath(paths[1])}' until you are sure: the old release can go back to it").ConfigureAwait(false);
                await output.WriteLineAsync("only while this one has written nothing to an external sink.").ConfigureAwait(false);
            }

            return 0;
        }
        catch (MigrationRefusedException e)
        {
            foreach (var reason in e.Reasons)
            {
                await output.WriteLineAsync("REFUSED " + reason).ConfigureAwait(false);
            }
        }
        catch (MigrationLeftFilesException e)
        {
            await output.WriteLineAsync("FAILED " + e.Message).ConfigureAwait(false);
            return 1;
        }
        catch (Exception e) when (e is IOException or UnauthorizedAccessException)
        {
            await output.WriteLineAsync("FAILED " + e.Message).ConfigureAwait(false);
        }

        await output.WriteLineAsync("Nothing was written.").ConfigureAwait(false);
        return 1;
    }

    /// <summary><paramref name="spec"/> as a deploy of it compiles.</summary>
    internal static MigrationProgram ProgramOf(ProgramSpec spec) => new(
        spec.Program, DbspNetEngine.ComputedViews(spec), OptionsFor,
        DbspNetEngine.NumericStringCoercion, DbspNetEngine.Nulls, DbspNetEngine.Dialect);

    // The choices the checkpoint recorded: its broadcast joins, where it compares the pairs of a subquery, and its
    // ingest-error policy.
    internal static CompileOptions OptionsFor(IReadOnlyDictionary<string, string> metadata)
    {
        var options = new CompileOptions { GatherSubqueryPairs = SubqueryPairs.Gathered(metadata) };
        if (metadata.TryGetValue(BroadcastJoins.MetadataKey, out var json))
        {
            var broadcast = BroadcastJoins.Parse(json);
            options = options with { BroadcastMaxRows = broadcast.MaxRows, RelationRowCounts = broadcast.RowCounts };
        }

        return options with { IngestErrors = SnapshotCheckpointStore.RecordedIngestErrors(metadata) };
    }
}
