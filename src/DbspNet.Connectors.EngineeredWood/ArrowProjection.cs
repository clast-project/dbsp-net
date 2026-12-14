// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using Apache.Arrow;
using DbspNet.Connectors.Abstractions;
using DbspNet.Sql.Compiler;
using EngineeredWood.DeltaLake.ChangeDataFeed;
using ArrowSchema = Apache.Arrow.Schema;
using SqlSchema = DbspNet.Sql.Plan.Schema;

namespace DbspNet.Connectors.EngineeredWood;

/// <summary>
/// Projects a source Arrow batch (a Delta CDF batch or a plain snapshot/Parquet batch)
/// onto the resolved table schema — selecting the resolved columns by name and dropping
/// any extras (CDF metadata, unused source columns) — and derives signed per-row weights
/// from the <c>_change_type</c> column when present (insert / update-postimage → <c>+1</c>,
/// delete / update-preimage → <c>-1</c>); a batch without that column is all inserts.
/// </summary>
internal static class ArrowProjection
{
    public static VersionBatch Project(RecordBatch raw, SqlSchema schema, ArrowSchema resolvedArrow, string sourceName)
    {
        var byName = new Dictionary<string, int>(StringComparer.Ordinal);
        for (var i = 0; i < raw.Schema.FieldsList.Count; i++)
        {
            byName[raw.Schema.FieldsList[i].Name] = i;
        }

        // Batch errors first (docs/design-data-errors.md): every declared column, and its Arrow
        // shape, before any change-type value.
        var rowCount = raw.Length;
        var dataArrays = new IArrowArray[schema.Count];
        for (var d = 0; d < schema.Count; d++)
        {
            // Resolve each declared column to a top-level source field or a nested-struct
            // path (a lowered ROW leaf), then extract it — flattening the nested source and
            // propagating parent-struct nulls. Flat sources take the single-segment path.
            if (!NestedArrowResolver.TryResolve(raw.Schema, schema[d].Name, out var path, out _))
            {
                // Schema drift: a batch error, so the runner stops on the version without poisoning.
                throw IngestErrors.Batch(
                    IngestErrorCode.MissingColumn, "the source batch has no such column", sourceName, schema[d].Name);
            }

            dataArrays[d] = NestedArrowResolver.Extract(raw, path);
        }

        var projected = new RecordBatch(resolvedArrow, dataArrays, rowCount);
        DbspNet.Arrow.ArrowExtensions.CheckShape(projected, schema, sourceName);

        var weights = new long[rowCount];
        if (byName.TryGetValue(CdfConfig.ChangeTypeColumn, out var changeIdx))
        {
            // Every row must name a change type the weights understand. An unknown, NULL or
            // non-string one used to read as an insert, turning a delete into an insert
            // (docs/input-contract.md row H).
            Func<int, string?> kindOf = raw.Column(changeIdx) switch
            {
                StringArray s => i => s.GetString(i),
                LargeStringArray s => i => s.GetString(i),
                var other => throw IngestErrors.Batch(
                    IngestErrorCode.WeightColumnType,
                    $"change-type column is {other.Data.DataType.Name}, not a string column",
                    sourceName, CdfConfig.ChangeTypeColumn),
            };
            for (var i = 0; i < rowCount; i++)
            {
                weights[i] = kindOf(i) switch
                {
                    CdfConfig.Insert or CdfConfig.UpdatePostimage => 1L,
                    CdfConfig.Delete or CdfConfig.UpdatePreimage => -1L,
                    var kind => throw IngestErrors.Row(
                        IngestErrorCode.MalformedWeight,
                        kind is null ? "NULL change type" : $"unknown change type '{kind}'",
                        sourceName, CdfConfig.ChangeTypeColumn, i),
                };
            }
        }
        else
        {
            System.Array.Fill(weights, 1L);
        }

        return new VersionBatch(projected, weights);
    }
}
