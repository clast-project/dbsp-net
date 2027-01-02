// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Diagnostics;
using System.Reflection;
using DbspNet.Core.Configuration;

namespace DbspNet.Cluster;

/// <summary>What a host calls first in its <c>Main</c>, so that it can be started again as a process of a cluster. The settings of a cluster come from the environment.</summary>
internal static class ClusterProgram
{
    /// <summary>Whether the process was started as one of a cluster. If so, it has been one, and <paramref name="exitCode"/> is for <c>Main</c> to return.</summary>
    internal static bool TryRun(string[] args, ClusterWorkloads workloads, out int exitCode)
    {
        switch (args)
        {
            case [GroupProcess.Verb]:
                exitCode = GroupProcess.Run(workloads);
                return true;
            case [ClusterGuard.Verb]:
                exitCode = ClusterGuard.Run();
                return true;
            default:
                exitCode = 0;
                return false;
        }
    }

    /// <summary>
    /// The launcher gives a group its settings in its environment, and deletes the group's files where that says they are. So neither can have settings that only its own code knows:
    /// not by now, and not later, since <see cref="DbspNetSettings.Configure"/> throws once the settings have been read.
    /// </summary>
    internal static void SettleSettings()
    {
        DbspNetSettings.Validate();
        RequireSettingsOfTheEnvironment(DbspNetSettings.Configured);
    }

    internal static void RequireSettingsOfTheEnvironment(bool configured)
    {
        if (configured)
        {
            throw new InvalidOperationException(
                "the settings of this process come from DbspNetSettings.Configure, and not from its environment, so the other processes of the cluster cannot have them too: set the DBSPNET_ variables, for one group in its options");
        }
    }

    // Whoever read it may be gone.
    internal static void Say(TextWriter to, string line)
    {
        try
        {
            to.WriteLine(line);
            to.Flush();
        }
        catch (Exception e) when (e is IOException or ObjectDisposedException)
        {
        }
    }
}

/// <summary>How a process is started: a file, and what comes before the one word that says what it is to be.</summary>
internal sealed record ClusterCommand(string File, IReadOnlyList<string> Arguments)
{
    /// <summary>The running program again: its own executable, or <c>dotnet</c> with its assembly.</summary>
    internal static ClusterCommand Own
    {
        get
        {
            var file = Environment.ProcessPath ?? throw new InvalidOperationException("this process has no executable to start again");
            return Path.GetFileNameWithoutExtension(file).Equals("dotnet", StringComparison.OrdinalIgnoreCase) && Assembly.GetEntryAssembly() is { Location.Length: > 0 } program
                ? new(file, [program.Location])
                : new(file, []);
        }
    }

    internal ProcessStartInfo StartInfo(string verb)
    {
        var start = new ProcessStartInfo(File) { UseShellExecute = false };
        foreach (var argument in Arguments)
        {
            start.ArgumentList.Add(argument);
        }

        start.ArgumentList.Add(verb);
        return start;
    }
}
