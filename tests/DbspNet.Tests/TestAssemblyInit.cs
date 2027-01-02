// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Runtime.CompilerServices;

namespace DbspNet.Tests;

/// <summary>Runs before any test: loads DbspNet.Persistence so its module initializer installs the
/// trace block format (docs/design-flat-trace-state.md §3) before a test compiles a circuit — with
/// DBSPNET_TRACE_BLOCKS=join, every test that compiles an inner join should get the blocked one,
/// not only those that happen to touch a Persistence type first.</summary>
internal static class TestAssemblyInit
{
#pragma warning disable CA2255
    [ModuleInitializer]
#pragma warning restore CA2255
    internal static void Init()
    {
        // It reads the settings, and one test is about a program in which nothing has before its workload runs.
        if (Environment.GetEnvironmentVariable(Circuit.ProcessWorkloads.Configures) is null)
        {
            SetUp();
        }
    }

    // Apart, since compiling this already runs the initializers of the modules it names.
    [MethodImpl(MethodImplOptions.NoInlining)]
    private static void SetUp()
    {
        RuntimeHelpers.RunModuleConstructor(typeof(DbspNet.Persistence.Blocks.BlockSchema).Module.ModuleHandle);

        // Every parallel SQL circuit's exchanges through the batch codec (docs/design-distributed.md, D14). A process a test
        // starts does the same. CodecExchangeTests fails if the switch did not reach a compile.
        if (DbspNet.Core.Configuration.DbspNetSettings.Validate().ExchangeCodecStats is { } codecStats)
        {
            DbspNet.Core.Circuit.ExecutionShape.DefaultExchanges = static () => new Circuit.CodecExchanges(Circuit.CodecStats.Suite);
            AppDomain.CurrentDomain.ProcessExit += (_, _) => Circuit.CodecStats.Suite.Append(codecStats);
        }

        // A forced in-step spill run (DBSPNET_STEP_SPILL_ROWS=0) writes how many deltas it built as
        // blocks, so a green suite is known not to be vacuous (docs/design-bounded-memory.md §5.14).
        // Validating first: a bad DBSPNET_* setting fails the run here, naming every problem.
        if (DbspNet.Core.Configuration.DbspNetSettings.Validate().StepSpillStats is { } path)
        {
            // Only this process's count is the proof. The nightly tolerates a missing line (on CI the test host
            // often ends before its exit handler runs) but not a zero, so a process a test starts, or a second
            // copy of this assembly in its own AssemblyLoadContext, must not write one of its own.
            Environment.SetEnvironmentVariable("DBSPNET_STEP_SPILL_STATS", null);
            AppDomain.CurrentDomain.ProcessExit += (_, _) => File.AppendAllText(
                path,
                FormattableString.Invariant(
                    $"blocked deltas {DbspNet.Core.Operators.Stateful.Blocks.DeltaSpill.BlockedBuilds}, rows {DbspNet.Core.Operators.Stateful.Blocks.DeltaSpill.BlockedRows}, indexed {DbspNet.Core.Operators.Stateful.Blocks.DeltaSpill.BlockedGroupBuilds} ({DbspNet.Core.Operators.Stateful.Blocks.DeltaSpill.BlockedGroupEntries} entries), adopted {DbspNet.Core.Operators.Stateful.Blocks.DeltaSpill.Adopted}\n"));
        }
    }
}
