// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Text.Json;
using System.Text.Json.Nodes;

namespace DbspNet.Persistence.Migration;

/// <summary>
/// Reading the previous release's store. While one is in use, and only then, the manifest readers take
/// that release's versions, and a restore expects its stamp and its plan fingerprint in place of this
/// build's. The operator and schema fingerprints are checked as ever. Nothing but <c>migrate</c> uses one.
/// </summary>
internal sealed class MigrationRead(PreviousRelease release)
{
    private static readonly AsyncLocal<MigrationRead?> Scope = new();

    /// <summary>The migration reading in this async context, or null.</summary>
    public static MigrationRead? Current => Scope.Value;

    /// <summary>The plan fingerprint recorded for the program being migrated, once it is checked.</summary>
    public string? AcceptedPlan { get; set; }

    public IDisposable Use()
    {
        var previous = Scope.Value;
        Scope.Value = this;
        return new Restore(previous);
    }

    /// <summary>Throws unless the previous release wrote <paramref name="snapshot"/>, and all the state in
    /// it. Each worker's manifest answers for its own.</summary>
    public void EnsureStamp(SnapshotManifest manifest, string snapshot)
    {
        var recorded = manifest.Stamp;
        if (recorded != release.Stamp)
        {
            throw new InvalidDataException(
                $"snapshot '{snapshot}' was written by {recorded ?? "an unknown build"}; this build migrates only from {release.Stamp}");
        }

        if (manifest.AcceptedStamps is { Count: > 0 } mixed)
        {
            throw new InvalidDataException(
                $"snapshot '{snapshot}' holds state of other builds too, accepted by a development override: {string.Join(", ", mixed)}");
        }
    }

    /// <summary><paramref name="json"/> as this build's version of <paramref name="format"/>: unchanged,
    /// unless a migration is reading and its release wrote this older version.</summary>
    public static ReadOnlyMemory<byte> Upgrade(ManifestFormat format, int current, ReadOnlyMemory<byte> json)
    {
        if (Current is not { } read || read.OldManifests(format).Count == 0
            || JsonNode.Parse(json.Span) is not JsonObject manifest
            || manifest["schema_version"]?.GetValue<int>() is not { } version
            || read.OldManifests(format).FirstOrDefault(m => m.Version == version) is not { } old)
        {
            return json;
        }

        old.Upgrade(manifest);
        manifest["schema_version"] = current;
        return JsonSerializer.SerializeToUtf8Bytes(manifest);
    }

    private List<OldManifest> OldManifests(ManifestFormat format) => [.. release.OldManifests.Where(m => m.Format == format)];

    private sealed class Restore(MigrationRead? previous) : IDisposable
    {
        public void Dispose() => Scope.Value = previous;
    }
}
