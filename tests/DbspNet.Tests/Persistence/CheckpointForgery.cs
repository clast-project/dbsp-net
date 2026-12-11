// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Text.Json.Nodes;
using DbspNet.Core.IO;
using DbspNet.Persistence;

namespace DbspNet.Tests.Persistence;

/// <summary>
/// Test-only: change a committed checkpoint's file and re-forge every checksum above it (its
/// manifest's file digest, the manifest's seal, <c>parallel.json</c>'s record of a worker manifest,
/// the pointer), so the checkpoint is self-consistent and only the check a test is after can refuse
/// it. Content checksums (docs/design-robustness.md, Phase 2) would otherwise catch every edit first.
/// </summary>
internal static class CheckpointForgery
{
    /// <summary>Replace op file <paramref name="path"/> with <paramref name="bytes"/>, re-forging its digest upward.</summary>
    public static async Task ReplaceFileAsync(ITableFileSystem fs, string path, byte[] bytes)
    {
        await fs.WriteAllBytesAsync(path, bytes);
        var snap = (await Snapshot.TryReadCurrentPointerAsync(fs, default))!;
        var at = path.IndexOf("/worker-", StringComparison.Ordinal);
        var dir = at < 0 ? snap : path[..path.IndexOf('/', at + 1)];
        await EditManifestAsync(fs, dir, json =>
            json["files"]![path[(dir.Length + 1)..]] = new JsonObject
            {
                ["length"] = bytes.Length,
                ["xxh3"] = ContentChecksum.Format(ContentChecksum.Of(bytes)),
            });
    }

    /// <summary>Edit the manifest of <paramref name="dir"/> (a snapshot, or a worker's directory) as
    /// JSON, re-seal it, and re-forge its parent's record of it.</summary>
    public static async Task EditManifestAsync(ITableFileSystem fs, string dir, Action<JsonNode> edit)
    {
        var key = dir + "/" + Snapshot.ManifestFile;
        var checksum = await EditSealedJsonAsync(fs, key, edit);
        var snap = (await Snapshot.TryReadCurrentPointerAsync(fs, default))!;
        if (dir.Contains("/worker-", StringComparison.Ordinal))
        {
            var w = int.Parse(dir[(dir.LastIndexOf('-') + 1)..], System.Globalization.CultureInfo.InvariantCulture);
            var parallel = await EditSealedJsonAsync(fs, snap + "/" + ParallelSnapshot.ParallelManifestFile, json =>
                json["worker_manifests"]![w] = ContentChecksum.Format(checksum));
            await Snapshot.WriteCurrentPointerAsync(fs, null, snap, parallel, default);
        }
        else
        {
            await Snapshot.WriteCurrentPointerAsync(fs, null, snap, checksum, default);
        }
    }

    /// <summary>Edit sealed JSON file <paramref name="key"/> and re-seal it; returns its new checksum.</summary>
    public static async Task<ulong> EditSealedJsonAsync(ITableFileSystem fs, string key, Action<JsonNode> edit)
    {
        var json = JsonNode.Parse(SealedFile.Open(key, await fs.ReadAllBytesAsync(key)).Span)!;
        edit(json);
        var bytes = SealedFile.Seal(System.Text.Encoding.UTF8.GetBytes(json.ToJsonString()), out var checksum);
        await fs.WriteAllBytesAsync(key, bytes);
        return checksum;
    }

    /// <summary>Point the pointer at the committed snapshot again, recording <paramref name="markerChecksum"/>
    /// (a rewritten manifest's or <c>parallel.json</c>'s).</summary>
    public static async Task RepointAsync(ITableFileSystem fs, ulong markerChecksum) =>
        await Snapshot.WriteCurrentPointerAsync(fs, null, (await Snapshot.TryReadCurrentPointerAsync(fs, default))!, markerChecksum, default);
}
