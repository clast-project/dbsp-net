// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Runtime.InteropServices;
using System.Text;
using DbspNet.Core.IO;

namespace DbspNet.Cluster;

/// <summary>
/// A process that the launcher starts before the groups, and that outlives it: if the launcher ends without a word, it waits for the groups to end by themselves, kills those that do not, and deletes the
/// spill files. A group that is stopped, or hangs in the system, can only be ended from outside.
/// </summary>
internal static class ClusterGuard
{
    internal const string Verb = "cluster-guard";

    /// <summary>What it says once it listens.</summary>
    internal const string Ready = "ready";

    private static readonly TimeSpan Look = TimeSpan.FromMilliseconds(50);

    internal static int Run()
    {
        // A terminal sends both to all its processes; the launcher goes, and this stays.
        using var interrupted = PosixSignalRegistration.Create(PosixSignal.SIGINT, static s => s.Cancel = true);
        using var hungUp = PosixSignalRegistration.Create(PosixSignal.SIGHUP, static s => s.Cancel = true);
        using var input = new StreamReader(Console.OpenStandardInput(), new UTF8Encoding(false));
        ClusterProgram.Say(Console.Out, Ready);
        var grace = ClusterTimes.Shipped.Guard;
        (ProcessIdentity Process, string Spill)? launcher = null;
        var processes = new List<(ProcessIdentity Process, string Spill)>();
        while (Next(input) is { } line)
        {
            switch (line.Kind)
            {
                case LauncherWord.Guard:
                    grace = line.Grace ?? grace;
                    launcher = line is { Process: { } itself, Spill: { } own } ? (itself, own) : null;
                    break;
                case LauncherWord.Started when line is { Process: { } process, Spill: { } spill }:
                    processes.Add((process, spill));
                    break;
                case LauncherWord.Done:
                    return 0;
                default:
                    ClusterProgram.Say(Console.Error, $"the launcher does not say {line.Kind} to its guard");
                    break;
            }
        }

        // It is gone.
        if (!Gone(processes, grace))
        {
            processes.ForEach(p => p.Process.Kill());
            Gone(processes, TimeSpan.FromSeconds(10));
        }

        // Never killed: it lives if it has only given up a process that the system does not end.
        if (launcher is { } gone && Gone([gone], TimeSpan.FromSeconds(1)))
        {
            processes.Add(gone);
        }

        foreach (var (process, spill) in processes)
        {
            // Another that has the number by now may have a directory of that name.
            if (ProcessIdentity.Of(process.Pid) is null && Directory.Exists(spill))
            {
                SpillDirectory.Delete(spill);
            }
        }

        return 0;
    }

    // Null once the launcher is gone. It may have gone in the middle of a line, and those that it told of before are to be ended all the same: what cannot be read is passed over.
    private static LauncherLine? Next(StreamReader input)
    {
        while (true)
        {
            try
            {
                return input.ReadLine() is { } text ? LauncherLine.Parse(text) : null;
            }
            catch (Exception e) when (e is System.Text.Json.JsonException or InvalidDataException)
            {
                ClusterProgram.Say(Console.Error, "the guard was told something that it cannot read");
            }
            catch (IOException)
            {
                return null;
            }
        }
    }

    private static bool Gone(List<(ProcessIdentity Process, string Spill)> processes, TimeSpan patience)
    {
        var limit = new DbspNet.Core.Circuit.Deadline(patience);
        while (processes.Exists(p => p.Process.Runs))
        {
            if (limit.Over)
            {
                return false;
            }

            Thread.Sleep(Look);
        }

        return true;
    }
}
