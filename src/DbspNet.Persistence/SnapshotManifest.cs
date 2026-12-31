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
/// helper. It says who computed the state (<see cref="Stamp"/>), from which
/// plan (<see cref="PlanFingerprint"/>), and how it is laid out: the
/// operator types in order (<see cref="OperatorFingerprint"/>) and their
/// row schemas (<see cref="SchemaFingerprint"/>). A restore checks each.
/// </summary>
public sealed record SnapshotManifest(
    [property: JsonPropertyName("schema_version")] int SchemaVersion,
    [property: JsonPropertyName("stamp")] string? Stamp,
    [property: JsonPropertyName("plan_fingerprint")] string? PlanFingerprint,
    [property: JsonPropertyName("operator_fingerprint")] string OperatorFingerprint,
    [property: JsonPropertyName("schema_fingerprint")] string SchemaFingerprint,
    [property: JsonPropertyName("tick")] long Tick,
    [property: JsonPropertyName("operator_count")] int OperatorCount,
    [property: JsonPropertyName("snapshotted_indices")] IReadOnlyList<int> SnapshottedIndices,
    [property: JsonPropertyName("logical_time")] long LogicalTime = long.MinValue,
    [property: JsonPropertyName("metadata")] IReadOnlyDictionary<string, string>? Metadata = null,
    [property: JsonPropertyName("files")] IReadOnlyDictionary<string, FileDigest>? Files = null,
    [property: JsonPropertyName("accepted_stamps")] IReadOnlyList<string>? AcceptedStamps = null)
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
    /// <para>
    /// v6 → v7: content checksums (docs/design-robustness.md, Phase 2). The manifest lists every file
    /// of its directory with its length and checksum (<see cref="Files"/>) and ends in its own checksum
    /// line; run files carry per-block checksums (run format 6). A v6 snapshot has none of them, and a
    /// reader that accepted it could be talked out of checking by one flipped version byte, so it is
    /// refused in either layout, serial or parallel.
    /// </para>
    /// <para>
    /// v7 → v8: AVG of an integer typed DOUBLE keeps its sum exactly (docs/design-data-errors.md): the
    /// linear aggregate's cell for it was a double running total (16 bytes) and is now an Int128 sum
    /// (24 bytes), which a v7 cell would be misread as. Refused in either layout, serial or parallel.
    /// </para>
    /// <para>
    /// v8 → v9: the release stamp (<see cref="Stamp"/>, <see cref="EngineStamp"/>) and the fingerprint of the
    /// whole plan (<see cref="PlanFingerprint"/>). What v8 called its plan fingerprint covered the operator
    /// types only, and is now <see cref="OperatorFingerprint"/>: a v8 snapshot of <c>WHERE g = 1</c> restored
    /// into <c>WHERE g = 2</c>, and state computed before #99 (SELECT * beside a NOT IN), #97 (filters over a FULL JOIN) and #98 (correlated
    /// scalar subqueries with no matching row) restored into builds that compute it differently. With
    /// neither recorded, a v8 snapshot cannot be told right from wrong, so it is refused in either
    /// layout, serial or parallel. A later change to results needs no bump of its own: the stamp covers it.
    /// </para>
    /// <para>
    /// v9 → v10: the DOUBLE sums of SUM, AVG, VAR and STDDEV (#209). A group's running total was 8 bytes and
    /// is now a <c>DoubleSum</c>: the total, then the NaNs, infinities and huge values held beside it, if any.
    /// A v9 total would be misread, and one that is NaN no longer says which rows made it so. Refused in
    /// either layout, serial or parallel.
    /// </para>
    /// </summary>
    public const int CurrentSchemaVersion = 10;

    private static readonly JsonSerializerOptions JsonOptions = new()
    {
        WriteIndented = true,
    };

    /// <summary>Throws unless the manifest is this build's schema version, saying why an older one is
    /// not read. Every restore checks this after reading the manifest, before anything it names.</summary>
    internal void EnsureSchemaVersion()
    {
        if (SchemaVersion != CurrentSchemaVersion)
        {
            throw new InvalidDataException(
                $"snapshot schema version {SchemaVersion} not supported " +
                $"(this build expects {CurrentSchemaVersion})" +
                SchemaVersion switch
                {
                    4 => "; it predates NaN-equal hashing (docs/input-contract.md row K), so start the program from empty state",
                    5 => "; it predates the SQL result changes of the DuckDB reference oracle (BOOLEAN and float text, " +
                         "NaN order, RANGE NULL keys; docs/persistence.md), so start the program from empty state",
                    6 => "; it predates content checksums (docs/design-robustness.md, Phase 2), so start the program from empty state",
                    7 => "; it predates exact AVG over integers (docs/design-data-errors.md), so start the program from empty state",
                    8 => "; it does not record which build or query wrote it, and its rows may be wrong for this one: builds since " +
                         "give other results for filters over a FULL JOIN (#97), for correlated scalar subqueries with no " +
                         "matching row (#98), and for SELECT * beside a NOT IN, IN or EXISTS subquery (#99); a query compiled on its own no longer " +
                         "counts a row on which COUNT's argument fails, as in COUNT(i / z) (#102); and version 8 did not notice a changed predicate, projection or constant " +
                         "(docs/persistence.md, \"Format compatibility\"), so start the program from empty state",
                    9 => "; its running sums of DOUBLEs may be stuck at NaN or an infinity whose row was deleted (#209), so start the program from empty state",
                    _ => FormatAge.Advice(SchemaVersion, CurrentSchemaVersion),
                });
        }
    }

    public static async ValueTask<SnapshotManifest> ReadAsync(
        ITableFileSystem fs, string key, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(fs);
        ArgumentNullException.ThrowIfNull(key);
        return (await ReadCheckedAsync(fs, key, null, cancellationToken).ConfigureAwait(false)).Manifest;
    }

    /// <summary>Read the manifest at <paramref name="key"/>, checking its seal and, when given, that its
    /// checksum is <paramref name="expected"/> (what the pointer or <c>parallel.json</c> recorded).</summary>
    internal static async ValueTask<(SnapshotManifest Manifest, ulong Checksum)> ReadCheckedAsync(
        ITableFileSystem fs, string key, ulong? expected, CancellationToken cancellationToken)
    {
        var bytes = await fs.ReadAllBytesAsync(key, cancellationToken).ConfigureAwait(false);
        ReadOnlyMemory<byte> json;
        ulong checksum;
        try
        {
            json = SealedFile.Open(key, bytes, out checksum);
        }
        catch (CorruptStateException) when (UncheckedVersion(bytes) is { } version && version < CurrentSchemaVersion)
        {
            throw new InvalidDataException(
                $"snapshot schema version {version} not supported (this build expects {CurrentSchemaVersion}); it predates " +
                "content checksums (docs/design-robustness.md, Phase 2), so start the program from empty state");
        }

        json = Migration.MigrationRead.Upgrade(Migration.ManifestFormat.Snapshot, CurrentSchemaVersion, json);
        var manifest = JsonSerializer.Deserialize<SnapshotManifest>(json.Span, JsonOptions)
            ?? throw new InvalidDataException($"snapshot manifest at '{key}' is empty");

        // A sealed manifest of another version is left to the caller's version check, whose message
        // says why it is refused; one of this version must be the one its parent named.
        if (expected is { } e && e != checksum && manifest.SchemaVersion == CurrentSchemaVersion)
        {
            throw CorruptStateException.Mismatch(key, 0, bytes.Length, e, checksum, "manifest named by its parent");
        }

        return (manifest, checksum);
    }

    // The schema version of a manifest written before manifests were sealed, or null if the bytes are
    // not one (then the seal failure stands: damage, not age). A sealed file is never one: its checksum
    // line is not JSON, so a sealed manifest whose damage lowered its version is still damage.
    internal static int? UncheckedVersion(byte[] bytes, string property = "schema_version")
    {
        try
        {
            using var doc = JsonDocument.Parse(bytes);
            return doc.RootElement.ValueKind == JsonValueKind.Object
                && doc.RootElement.TryGetProperty(property, out var v) && v.TryGetInt32(out var n)
                ? n
                : null;
        }
        catch (JsonException)
        {
            return null;
        }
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

    /// <summary>Write the manifest, sealed; returns its checksum (which the pointer or
    /// <c>parallel.json</c> records).</summary>
    public async ValueTask<ulong> WriteAsync(ITableFileSystem fs, string key, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(fs);
        ArgumentNullException.ThrowIfNull(key);
        var bytes = SealedFile.Seal(JsonSerializer.SerializeToUtf8Bytes(this, JsonOptions), out var checksum);
        await fs.WriteAllBytesAsync(key, bytes, cancellationToken).ConfigureAwait(false);
        return checksum;
    }

    /// <summary>
    /// Hash the operator list's runtime types: how the state is laid out. The
    /// same plan can compile to other operators, by a setting or a compiler
    /// change, and an operator's files are found by its position, so this is
    /// checked beside <see cref="PlanFingerprint"/>. Generic operators include their type arguments in
    /// <see cref="StableTypeName"/>, so e.g. an aggregate over
    /// <c>(int, decimal, decimal)</c> hashes differently from one over
    /// <c>(long, decimal, decimal)</c>. With <paramref name="useAliases"/>, operators
    /// implementing <see cref="IFingerprintAlias"/> hash as the type they replaced — the
    /// fingerprint a snapshot written before that replacement carries. An operator that places rows in one of
    /// several ways adds which (<see cref="IFingerprintPlacement"/>).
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
            sb.Append(i).Append(':').Append(StableTypeName.Of(type));
            if (op is IFingerprintPlacement placed)
            {
                sb.Append('@').Append(placed.FingerprintPlacement);
            }

            sb.Append(';');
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
