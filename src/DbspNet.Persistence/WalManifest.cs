// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.IO.Hashing;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using DbspNet.Core.IO;
using DbspNet.Persistence.IO.Local;
using DbspNet.Sql.Compiler;

namespace DbspNet.Persistence;

/// <summary>
/// One segment of the WAL — a single recording session's worth of data
/// across all tables. A WAL accumulates segments over the lifetime of a
/// circuit; replay iterates them in id order.
/// </summary>
/// <remarks>
/// <para><see cref="StartTick"/> is the absolute tick number of the
/// segment's first batch — i.e. the cumulative tick count of all
/// preceding segments. The hybrid snapshot/WAL replay path uses it to
/// fast-skip whole segments whose entire range was already captured by a
/// snapshot. Schema-version 1 manifests didn't carry it; on read it's
/// reconstructed cumulatively.</para>
/// <para><see cref="Files"/> are the files as they were closed. After a failed write, a file may hold
/// more than <see cref="Ticks"/> batches, or a part of one, at its end: replay reads
/// <see cref="Ticks"/> batches and no further.</para>
/// <para><see cref="Unverified"/>: after a failed write, a file could not be read back yet when this was
/// written, so <see cref="Files"/> may say only how it must start; it may be longer. Whoever reads it finds
/// out. Written only when true, and only until a retried dispose has read the file or a snapshot covers the
/// segment. A build that does not know the field refuses such a file if it is longer.</para>
/// </remarks>
public sealed record WalSegment(
    [property: JsonPropertyName("id")] int Id,
    [property: JsonPropertyName("ticks")] int Ticks,
    [property: JsonPropertyName("start_tick")] long StartTick,
    [property: JsonPropertyName("files")] IReadOnlyDictionary<string, FileDigest>? Files = null,
    [property: JsonPropertyName("unverified"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)] bool Unverified = false);

/// <summary>
/// Top-level WAL manifest. Pinned to a schema-version + plan-fingerprint;
/// the recorder verifies these match on reopen. Written via
/// <see cref="IDurableTableFileSystem.WriteAllBytesDurableAsync"/> where the store has it (and
/// <see cref="Snapshot.Durable"/> is on): a snapshot that survives a power loss must not find an older
/// manifest beside it.
/// </summary>
public sealed record WalManifest(
    [property: JsonPropertyName("schema_version")] int SchemaVersion,
    [property: JsonPropertyName("plan_fingerprint")] string PlanFingerprint,
    [property: JsonPropertyName("tables")] IReadOnlyList<string> Tables,
    [property: JsonPropertyName("segments")] IReadOnlyList<WalSegment> Segments)
{
    /// <summary>
    /// v1 → v2 added <see cref="WalSegment.StartTick"/>. v2 manifests are
    /// read by older builds as v1 (with default 0 StartTick), which would
    /// silently break hybrid replay — so the recorder rejects unknown
    /// schema versions on reopen.
    /// v2 → v3: content checksums (docs/design-robustness.md, Phase 2). The manifest is sealed, and a
    /// closed segment lists each table file's length and checksum (<see cref="WalSegment.Files"/>),
    /// checked before replay decodes it. A v1 or v2 WAL has none and is refused.
    /// </summary>
    public const int CurrentSchemaVersion = 3;

    private static readonly JsonSerializerOptions JsonOptions = new()
    {
        WriteIndented = true,
    };

    /// <summary>Throws unless the manifest is this build's schema version, saying why another is not
    /// read. The recorder checks this on reopen, before replaying anything.</summary>
    internal void EnsureSchemaVersion()
    {
        if (SchemaVersion != CurrentSchemaVersion)
        {
            throw new InvalidDataException(
                $"WAL schema version {SchemaVersion} not supported (this build expects {CurrentSchemaVersion})" +
                FormatAge.Advice(SchemaVersion, CurrentSchemaVersion));
        }
    }

    public static async ValueTask<WalManifest> ReadAsync(
        ITableFileSystem fs, string key, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(fs);
        ArgumentNullException.ThrowIfNull(key);
        var bytes = await fs.ReadAllBytesAsync(key, cancellationToken).ConfigureAwait(false);
        ReadOnlyMemory<byte> json;
        try
        {
            json = SealedFile.Open(key, bytes);
        }
        catch (CorruptStateException) when (SnapshotManifest.UncheckedVersion(bytes) is { } old && old < CurrentSchemaVersion)
        {
            throw new InvalidDataException(
                $"WAL schema version {old} not supported (this build expects {CurrentSchemaVersion}); it predates content " +
                "checksums (docs/design-robustness.md, Phase 2), so start the program from empty state");
        }

        return JsonSerializer.Deserialize<WalManifest>(json.Span, JsonOptions)
            ?? throw new InvalidDataException($"WAL manifest at '{key}' is empty");
    }

    public ValueTask WriteAsync(ITableFileSystem fs, string key, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(fs);
        ArgumentNullException.ThrowIfNull(key);
        var bytes = SealedFile.Seal(JsonSerializer.SerializeToUtf8Bytes(this, JsonOptions));
        return Snapshot.DurableStore(fs) is { } durable
            ? durable.WriteAllBytesDurableAsync(key, bytes, cancellationToken)
            : fs.WriteAllBytesAsync(key, bytes, cancellationToken);
    }

    /// <summary>
    /// Convenience overload for tests / debugging that operate on local
    /// filesystem paths.
    /// </summary>
    public static ValueTask<WalManifest> ReadAsync(string path)
    {
        ArgumentNullException.ThrowIfNull(path);
        var dir = Path.GetDirectoryName(path) ?? ".";
        var name = Path.GetFileName(path);
        return ReadAsync(new LocalTableFileSystem(dir), name);
    }

    /// <summary>
    /// Compute a stable fingerprint of a compiled circuit's input table
    /// schemas. The fingerprint changes if any table's column set, types, or
    /// nullabilities change — but is independent of the view/SELECT bodies, so
    /// an (A) input WAL stays valid across query refactors that don't touch
    /// the input schema.
    /// </summary>
    public static string ComputePlanFingerprint(ICompiledCircuit compiled)
    {
        var sb = new StringBuilder();
        var orderedTables = compiled.Inputs.Keys.OrderBy(k => k, StringComparer.Ordinal).ToArray();
        foreach (var name in orderedTables)
        {
            sb.Append(name).Append(":[");
            var schema = compiled.Inputs[name].Schema;
            for (var c = 0; c < schema.Count; c++)
            {
                if (c > 0)
                {
                    sb.Append(',');
                }

                var col = schema[c];
                sb.Append(col.Name).Append(' ').Append(col.Type.Display);
            }

            sb.Append("];");
        }

        var bytes = Encoding.UTF8.GetBytes(sb.ToString());
        var hash = XxHash3.HashToUInt64(bytes);
        return hash.ToString("x16", System.Globalization.CultureInfo.InvariantCulture);
    }
}
