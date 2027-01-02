// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
// The test assembly's own entry point (GenerateProgramFile is off): the test host does not call it, so
// it serves only the test-only tools run with `dotnet run --project tests/DbspNet.Tests -- <tool>`.
using DbspNet.Tests.Persistence.Corpus;

namespace DbspNet.Tests;

internal static class Program
{
    public static async Task<int> Main(string[] args)
    {
        // One process of a cluster (Circuit/ClusterProcessTests.cs).
        if (DbspNet.Cluster.ClusterProgram.TryRun(args, Circuit.ProcessWorkloads.Make, out var exitCode))
        {
            return exitCode;
        }

        if (args is [Circuit.LauncherProcess.Verb, var plan])
        {
            return Circuit.LauncherProcess.Run(plan);
        }

        if (args is [Circuit.ClusterProcessTests.LauncherWait, ..])
        {
            await Task.Delay(TimeSpan.FromMinutes(5)); // whoever started it ends it
            return 0;
        }

        // Rewrites the golden checkpoint corpus's current generation (scripts/regen-checkpoint-corpus.sh).
        if (args is ["write-checkpoint-corpus", var root, .. var rest] && rest.All(a => a == "--force"))
        {
            try
            {
                await CheckpointCorpus.WriteGenerationAsync(root, force: rest.Length > 0, Console.Out);
                return 0;
            }
            catch (InvalidOperationException e)
            {
                await Console.Error.WriteLineAsync(e.Message);
                return 1;
            }
        }

        // One process of a real-process crash loop (Persistence/CrashLoops/CrashHarness.cs).
        if (args is ["crash-child", var spec])
        {
            return await DbspNet.Tests.Persistence.CrashLoops.CrashChild.MainAsync(spec);
        }

        // Restores a snapshot another process wrote (Persistence/StateVersioningTests.cs).
        if (args is ["restore-child", var dir, var workers])
        {
            return await DbspNet.Tests.Persistence.StateVersioningTests.RestoreChildAsync(
                dir, int.Parse(workers, System.Globalization.CultureInfo.InvariantCulture));
        }

        // The programs of scripts/migration-history.sh.
        if (args is ["migration-history-cases", var cases, var seeds])
        {
            await DbspNet.Tests.Persistence.MigrationHistoryCases.WriteAsync(cases, int.Parse(seeds, System.Globalization.CultureInfo.InvariantCulture));
            return 0;
        }

        // The real pressure sentinel with a failing re-arm (#92, MemoryPressureTests).
        if (args is ["sentinel-oom-child"])
        {
            return DbspNet.Tests.Persistence.SentinelOomChild.Run();
        }

        await Console.Error.WriteLineAsync("usage: write-checkpoint-corpus <corpus root> [--force]");
        return 2;
    }
}
