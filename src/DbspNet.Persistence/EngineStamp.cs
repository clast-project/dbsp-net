// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Globalization;
using System.IO.Hashing;
using System.Reflection;
using DbspNet.Core.Configuration;

namespace DbspNet.Persistence;

/// <summary>
/// The release stamp: which engine's results a snapshot's state holds (docs/persistence.md, "Format
/// compatibility"). A format version says how to parse the bytes; the stamp says who computed them. A
/// snapshot records the stamp of the build that wrote it, and a restore refuses any other.
/// </summary>
/// <remarks>
/// <para>What a build is stamped with (DbspNet.Persistence.csproj records the source's state at build):</para>
/// <list type="bullet">
/// <item><c>release 1.2.0</c>: built with <c>-p:DbspNetRelease=1.2.0</c> from a clean checkout;</item>
/// <item><c>commit 1dcd292…</c>: a clean checkout of a commit;</item>
/// <item><c>commit 1dcd292…+dirty.3f9a…</c>: that commit with uncommitted changes to what the engine is
/// built from (or none could be ruled out), so a hash of the engine's assemblies tells two such builds apart;</item>
/// <item><c>build 3f9a…</c>: no commit is known (a source archive, a Docker context without <c>.git</c>),
/// so that hash alone.</item>
/// </list>
/// <para>Builds are deterministic, so building the same source at the same path again gives the same hash.</para>
/// </remarks>
internal static class EngineStamp
{
    private const string ReleasePrefix = "release ";

    // The assemblies whose code decides what the state holds, by name: this one and those under it, the
    // connectors, which decode the input, and the server, which routes it. A host need not have the last three.
    internal static readonly string[] EngineAssemblies =
    [
        "DbspNet.Core", "DbspNet.Sql", "DbspNet.Arrow", "DbspNet.Persistence",
        "DbspNet.Connectors.Abstractions", "DbspNet.Connectors.EngineeredWood", "DbspNet.Server",
    ];

    private static readonly Lazy<string> Built = new(static () => Describe(
        Metadata("DbspNet.Release"), Metadata("DbspNet.Commit"), Metadata("DbspNet.SourceState"), HashOfAssemblies));

    private static readonly AsyncLocal<(string Stamp, string? Accept)?> Override = new();

    /// <summary>The stamp of release <paramref name="version"/>.</summary>
    internal static string OfRelease(string version) => ReleasePrefix + version;

    /// <summary>The stamp of this build.</summary>
    public static string Current => Override.Value?.Stamp ?? Built.Value;

    /// <summary>The stamp <c>DBSPNET_ACCEPT_STAMP</c> names, or null.</summary>
    private static string? Accepted => Override.Value is { } o ? o.Accept : DbspNetSettings.Current.AcceptStamp;

    /// <summary>
    /// Run as a build stamped <paramref name="stamp"/> (and with <c>DBSPNET_ACCEPT_STAMP</c> set to
    /// <paramref name="accept"/>) in the current async context until the result is disposed: tests, and
    /// the checkpoint corpus, whose bytes must not depend on the commit that wrote them.
    /// </summary>
    internal static IDisposable Use(string stamp, string? accept = null)
    {
        var previous = Override.Value;
        Override.Value = (stamp, accept);
        return new Scope(previous);
    }

    /// <summary>The stamp for a build's recorded metadata; <paramref name="hash"/> is taken only when
    /// the commit does not say what was built.</summary>
    internal static string Describe(string? release, string? commit, string? sourceState, Func<string> hash)
    {
        var clean = sourceState == "clean";
        if (string.IsNullOrEmpty(commit))
        {
            return "build " + hash();
        }

        return !clean ? $"commit {commit}+dirty.{hash()}"
            : string.IsNullOrEmpty(release) ? "commit " + commit
            : ReleasePrefix + release;
    }

    /// <summary>
    /// Throws unless this build may restore state stamped <paramref name="recorded"/>, which
    /// may be only by the development override (<see cref="LogIfAccepted"/>).
    /// </summary>
    internal static void EnsureAccepted(string? recorded, string snapshot)
    {
        var current = Current;
        if (recorded == current)
        {
            return;
        }

        var release = current.StartsWith(ReleasePrefix, StringComparison.Ordinal);
        var accepted = Accepted;
        if (recorded is not null && !release && accepted == recorded)
        {
            return;
        }

        throw new InvalidDataException(
            $"release stamp mismatch: snapshot '{snapshot}' was written by another build of the engine, whose results " +
            $"may differ from this one's. Recorded: {recorded ?? "none"}; this build: {current}. " +
            (recorded is not null && recorded == Migration.ThisRelease.From?.Stamp
                ? "Move it to this build with `DbspNet.Server migrate` (docs/persistence.md), run the build that " +
                  "wrote it, or start the program from empty state."
                : "Run the build that wrote it, or start the program from empty state.") +
            (release
                ? accepted is null ? string.Empty : $" ({DbspNetSettings.Prefix}ACCEPT_STAMP is ignored by a release build.)"
                : recorded is null ? string.Empty
                : $" For development only, {DbspNetSettings.Prefix}ACCEPT_STAMP='{recorded}' restores it anyway."));
    }

    /// <summary>Log it if <paramref name="snapshot"/>'s state is another build's, accepted by the override. Call it
    /// once every check has passed: the line says the snapshot is being restored.</summary>
    internal static void LogIfAccepted(string? recorded, string snapshot)
    {
        if (recorded is not null && recorded != Current && Migration.MigrationRead.Current is null)
        {
            OperationMarkers.Log(
                $"dbspnet: {DbspNetSettings.Prefix}ACCEPT_STAMP: restoring snapshot '{snapshot}', written by '{recorded}', into " +
                $"'{Current}'. Its state holds that build's results, which this build may contradict; later snapshots record this.");
        }
    }

    private static string? Metadata(string key) => typeof(EngineStamp).Assembly
        .GetCustomAttributes<AssemblyMetadataAttribute>()
        .FirstOrDefault(a => a.Key == key)?.Value;

    // The module version ids: with deterministic builds, each is a hash of everything compiled in.
    private static string HashOfAssemblies()
    {
        var hash = new XxHash3();
        foreach (var name in EngineAssemblies)
        {
            Assembly assembly;
            try
            {
                assembly = Assembly.Load(name);
            }
            catch (FileNotFoundException)
            {
                continue;
            }

            hash.Append(System.Text.Encoding.UTF8.GetBytes(name));
            hash.Append(assembly.ManifestModule.ModuleVersionId.ToByteArray());
        }

        return hash.GetCurrentHashAsUInt64().ToString("x16", CultureInfo.InvariantCulture);
    }

    private sealed class Scope((string, string?)? previous) : IDisposable
    {
        public void Dispose() => Override.Value = previous;
    }
}
