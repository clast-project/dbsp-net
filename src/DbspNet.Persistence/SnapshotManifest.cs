// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.IO.Hashing;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using DbspNet.Core.Circuit;
using DbspNet.Core.IO;
using DbspNet.Persistence.IO.Local;

namespace DbspNet.Persistence;

/// <summary>
/// Top-level snapshot manifest. One per snapshot directory. Written via
/// the small-file <see cref="ITableFileSystem.WriteAllBytesAsync"/>
/// helper. The plan fingerprint is hashed over the circuit's operator
/// types in order — adding, removing, or reordering operators changes
/// the fingerprint and makes the snapshot refuse to load.
/// </summary>
public sealed record SnapshotManifest(
    [property: JsonPropertyName("schema_version")] int SchemaVersion,
    [property: JsonPropertyName("plan_fingerprint")] string PlanFingerprint,
    [property: JsonPropertyName("schema_fingerprint")] string SchemaFingerprint,
    [property: JsonPropertyName("tick")] long Tick,
    [property: JsonPropertyName("operator_count")] int OperatorCount,
    [property: JsonPropertyName("snapshotted_indices")] IReadOnlyList<int> SnapshottedIndices,
    [property: JsonPropertyName("logical_time")] long LogicalTime = long.MinValue,
    [property: JsonPropertyName("metadata")] IReadOnlyDictionary<string, string>? Metadata = null)
{
    /// <summary>
    /// v1 → v2: added <see cref="SchemaFingerprint"/>. v1 caught operator-
    /// type drift only; v2 also catches schema drift (VARCHAR length,
    /// DECIMAL precision/scale, intermediate column reorders) that the
    /// operator-type fingerprint misses.
    /// <para>
    /// v2 → v3: added <see cref="LogicalTime"/>, the temporal-filter logical
    /// clock (<c>NOW()</c>) as of end-of-tick, so a restore reproduces the same
    /// "now" rather than restarting unset. Snapshots with no temporal filters
    /// carry <see cref="long.MinValue"/> and are unaffected.
    /// </para>
    /// <para>
    /// <see cref="Metadata"/> is an <b>additive, optional</b> free-form section
    /// (e.g. connector source offsets) written into the manifest so it commits
    /// atomically with the snapshot — no schema-version bump, since a manifest
    /// without it reads back as "no metadata" and old readers ignore it.
    /// </para>
    /// <para>
    /// v3 → v4: <c>IncrementalAggregateOp</c> now persists each group's aggregator
    /// state (<c>aggstate.arrows</c>) instead of re-deriving it by folding the
    /// restored trace, which was lossy for floating-point accumulators and let a
    /// restored circuit emit retractions that did not cancel — see
    /// <c>docs/design-incremental-persistence.md</c> §7.2. The bump is deliberate
    /// even though the format is technically additive: a v3 snapshot has no state
    /// file, so a v4 reader would silently fall back to the very reconstruction
    /// that was wrong. Rejecting it makes the engine rebuild from scratch rather
    /// than resume from state it cannot vouch for.
    /// </para>
    /// <para>
    /// v4 → v5: every NaN equals and hashes alike (docs/input-contract.md row K). State written
    /// before that may hold NaN rows that are now equal, or a hash of a NaN's payload (an
    /// <c>APPROX_COUNT_DISTINCT</c> sketch, whose materialized output a restore keeps). A run file's
    /// row-hash fingerprint catches the runs layout but not the stream layout, so the version is
    /// bumped and a v4 snapshot of either layout is refused.
    /// </para>
    /// <para>
    /// v5 → v6: SQL results that operator state holds changed (docs/design-robustness.md, Phase 1,
    /// the DuckDB reference oracle): BOOLEAN text is TRUE / FALSE, DOUBLE and REAL text is ryu's,
    /// NaN equals itself and orders above every value, and a RANGE window orders a NULL key where it
    /// sorts. A v5 snapshot can hold rows and orders under the old rules that the new build would
    /// retract or place differently, without any change to the operator graph, so it is refused in
    /// either layout, serial or parallel (each worker's manifest is a serial one).
    /// </para>
    /// </summary>
    public const int CurrentSchemaVersion = 6;

    private static readonly JsonSerializerOptions JsonOptions = new()
    {
        WriteIndented = true,
    };

    public static async ValueTask<SnapshotManifest> ReadAsync(
        ITableFileSystem fs, string key, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(fs);
        ArgumentNullException.ThrowIfNull(key);
        var bytes = await fs.ReadAllBytesAsync(key, cancellationToken).ConfigureAwait(false);
        return JsonSerializer.Deserialize<SnapshotManifest>(bytes, JsonOptions)
            ?? throw new InvalidDataException($"snapshot manifest at '{key}' is empty");
    }

    /// <summary>
    /// Convenience overload for tests / debugging that operate on local
    /// filesystem paths. Resolves the path's parent as the filesystem
    /// root and the filename as the key.
    /// </summary>
    public static ValueTask<SnapshotManifest> ReadAsync(string path)
    {
        ArgumentNullException.ThrowIfNull(path);
        var dir = Path.GetDirectoryName(path) ?? ".";
        var name = Path.GetFileName(path);
        return ReadAsync(new LocalTableFileSystem(dir), name);
    }

    public ValueTask WriteAsync(ITableFileSystem fs, string key, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(fs);
        ArgumentNullException.ThrowIfNull(key);
        var bytes = JsonSerializer.SerializeToUtf8Bytes(this, JsonOptions);
        return fs.WriteAllBytesAsync(key, bytes, cancellationToken);
    }

    /// <summary>
    /// Hash the operator list's runtime types. Captures structural
    /// position drift: same plan → same operator order → same
    /// fingerprint. Generic operators include their type arguments in
    /// <see cref="Type.FullName"/>, so e.g. an aggregate over
    /// <c>(int, decimal, decimal)</c> hashes differently from one over
    /// <c>(long, decimal, decimal)</c>. With <paramref name="useAliases"/>, operators
    /// implementing <see cref="IFingerprintAlias"/> hash as the type they replaced — the
    /// fingerprint a snapshot written before that replacement carries.
    /// </summary>
    internal static string ComputeCircuitFingerprint(RootCircuit circuit, bool useAliases = false)
    {
        var sb = new StringBuilder();
        for (var i = 0; i < circuit.Operators.Count; i++)
        {
            var op = circuit.Operators[i];
            var type = op is IFingerprintIdentity identity ? identity.FingerprintType
                : useAliases && op is IFingerprintAlias alias ? alias.FingerprintAliasType
                : op.GetType();
            sb.Append(i).Append(':').Append(type.FullName).Append(';');
        }

        var bytes = Encoding.UTF8.GetBytes(sb.ToString());
        var hash = XxHash3.HashToUInt64(bytes);
        return hash.ToString("x16", System.Globalization.CultureInfo.InvariantCulture);
    }

    /// <summary>
    /// Hash every snapshottable operator's <see cref="ISnapshotable.SchemaFingerprint"/>
    /// in positional order. Catches schema drift the operator-type
    /// fingerprint misses — e.g. a VARCHAR(8) column widened to
    /// VARCHAR(16) leaves operator types and Arrow types unchanged but
    /// changes the codec's <c>SqlType.Display</c>-based fingerprint.
    /// </summary>
    internal static string ComputeSchemaFingerprint(RootCircuit circuit)
    {
        var sb = new StringBuilder();
        for (var i = 0; i < circuit.Operators.Count; i++)
        {
            if (circuit.Operators[i] is not ISnapshotable s)
            {
                continue;
            }

            sb.Append(i).Append(':').Append(s.SchemaFingerprint).Append(';');
        }

        var bytes = Encoding.UTF8.GetBytes(sb.ToString());
        var hash = XxHash3.HashToUInt64(bytes);
        return hash.ToString("x16", System.Globalization.CultureInfo.InvariantCulture);
    }
}
