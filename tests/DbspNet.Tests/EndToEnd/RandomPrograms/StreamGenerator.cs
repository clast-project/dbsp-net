// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
namespace DbspNet.Tests.EndToEnd.RandomPrograms;

/// <summary>
/// Random change streams over a family's four tables: inserts (fresh rows and duplicates, so
/// multiplicities exceed 1), deletes, updates (a delete and an insert of a changed row in the
/// same push), weights of ±2, empty ticks, and a few pushes that break the input contract.
/// <para>
/// Well-formed mode (the default build): a delete removes a live row, so no integrated weight
/// goes negative (docs/input-contract.md row A). Signed mode (<c>DBSPNET_SIGNED_INPUTS=on</c>)
/// also deletes rows that were never inserted, half of them a live row with one column changed.
/// In both modes, a push that puts a NULL in table <c>c</c> (NOT NULL, row C) or a negative weight
/// on <c>d</c> (append_only, row B) is marked
/// <see cref="Push.Violates"/>: the engines must reject it, which is correct behaviour.
/// </para>
/// <para>
/// Ingest mode (the gate's ingest family, docs/design-data-errors.md): each push is an Arrow batch or
/// <c>object?[]</c> rows, at random, and about one in four also carries one ingest error
/// (<see cref="IngestFault"/>): a row error (a cell of the wrong CLR type, invalid UTF-8, a DECIMAL
/// past its precision, a date out of range, ...) or, in an Arrow batch, a batch error (a column of the
/// wrong Arrow type or DECIMAL scale). Every violating push names the code every engine must reject it
/// with. Without ingest mode the generator draws exactly what it did before, so existing seeds keep
/// their programs.
/// </para>
/// </summary>
internal sealed class StreamGenerator(Random r, TypeFamily f, bool signed, bool ingest = false, bool quarantine = false)
{
    private readonly Dictionary<string, List<object?[]>> _live = new(StringComparer.Ordinal)
    {
        ["a"] = [], ["b"] = [], ["c"] = [], ["d"] = [],
    };

    public IReadOnlyList<IReadOnlyList<Push>> Ticks()
    {
        var ticks = new List<IReadOnlyList<Push>>();
        for (var t = r.Next(1, 7); t > 0; t--)
        {
            var pushes = new List<Push>();
            for (var p = r.Next(0, 4); p > 0; p--)
            {
                pushes.Add(ingest ? Ingest(NextPush()) : NextPush());
            }

            ticks.Add(pushes);
        }

        return ticks;
    }

    private Push NextPush()
    {
        var table = r.Next(10) switch
        {
            < 4 => "a",
            < 7 => "b",
            < 9 => "c",
            _ => "d",
        };

        // ~5% of the pushes to c and d break the contract; their rows never become live.
        if ((table == "c" || table == "d") && r.Next(20) == 0)
        {
            return table == "c"
                ? new Push("c", [(r.Next(2) == 0 ? [null, Value(f.XValues)] : [r.Next(0, 4), null], 1)]) { Violates = true }
                : new Push("d", [(Fresh("d"), -1)]) { Violates = true };
        }

        var live = _live[table];
        var changes = new List<(object?[] Row, long Weight)>();
        for (var n = r.Next(1, 6); n > 0; n--)
        {
            var kind = r.Next(10);
            if (table == "d")
            {
                kind = kind < 7 ? 0 : 1; // append_only: inserts only
            }

            switch (kind)
            {
                case 0 or 2 or 3:
                    {
                        var row = Fresh(table);
                        changes.Add((row, 1));
                        live.Add(row);
                        break;
                    }

                case 1:
                    {
                        // A duplicate of a live row (or a fresh one), at weight 1 or 2.
                        var row = live.Count > 0 ? live[r.Next(live.Count)] : Fresh(table);
                        var w = r.Next(4) == 0 ? 2 : 1;
                        changes.Add((row, w));
                        for (var i = 0; i < w; i++)
                        {
                            live.Add(row);
                        }

                        break;
                    }

                case 4 or 5 when live.Count > 0:
                    {
                        // Delete a live row, sometimes two copies of it.
                        var idx = r.Next(live.Count);
                        var row = live[idx];
                        var copies = live.Count(l => Cells.RowKey(l) == Cells.RowKey(row));
                        var w = copies >= 2 && r.Next(3) == 0 ? 2 : 1;
                        changes.Add((row, -w));
                        RemoveCopies(live, row, w);
                        break;
                    }

                case 6 or 7 when live.Count > 0:
                    {
                        // Update: delete a live row and insert it with one column changed.
                        var idx = r.Next(live.Count);
                        var row = live[idx];
                        var updated = Mutate(table, row);
                        changes.Add((row, -1));
                        changes.Add((updated, 1));
                        RemoveCopies(live, row, 1);
                        live.Add(updated);
                        break;
                    }

                case 8 when signed:
                    {
                        // A retraction of a row that was (most likely) never inserted. Half the time
                        // it is a live row with one column changed: rows at +1 and -1 that differ in
                        // one column are what tells per-row from per-value presence (#25), and what
                        // an optimizer narrowing that drops the column collapses.
                        var row = live.Count > 0 && r.Next(2) == 0 ? Mutate(table, live[r.Next(live.Count)]) : Fresh(table);
                        var w = r.Next(3) == 0 ? 2 : 1;
                        changes.Add((row, -w));
                        RemoveCopies(live, row, w);
                        break;
                    }

                default:
                    {
                        var row = Fresh(table);
                        changes.Add((row, 1));
                        live.Add(row);
                        break;
                    }
            }
        }

        return new Push(table, changes);
    }

    // The ingest family: the delivery, then (one push in four, when the push is not already a
    // violation) one planted error.
    private Push Ingest(Push push)
    {
        var arrow = r.Next(2) == 0;
        if (push.Violates)
        {
            return push with
            {
                Arrow = arrow,
                Expected = push.Table == "c"
                    ? DbspNet.Sql.Compiler.IngestErrorCode.NullInNotNull
                    : DbspNet.Sql.Compiler.IngestErrorCode.AppendOnlyDelete,
            };
        }

        if (r.Next(4) != 0)
        {
            return push with { Arrow = arrow };
        }

        // The bad row is one whose content the push does not change again: under quarantine the push's
        // other changes are applied, so a delete of the bad row's insert would leave a well-formed
        // stream with a negative weight (and a reinsert after its bad delete, two copies).
        var unique = Enumerable.Range(0, push.Changes.Count)
            .Where(i => push.Changes.Count(c => Cells.RowKey(c.Row) == Cells.RowKey(push.Changes[i].Row)) == 1)
            .ToList();
        if (unique.Count == 0)
        {
            return push with { Arrow = arrow };
        }

        var schema = IngestFaults.Schema(f, push.Table);
        // Every (column, code) the table admits; half the time only the type-specific ones, so a
        // family's one TIMESTAMP column is not drowned out by the wrong-type code every column admits.
        var faults = Enumerable.Range(0, schema.Count)
            .SelectMany(c => IngestFaults.Codes(schema[c].Type, arrow).Select(code => (Column: c, Code: code)))
            .ToList();
        var specific = faults.Where(x => x.Code is not (DbspNet.Sql.Compiler.IngestErrorCode.WrongType or DbspNet.Sql.Compiler.IngestErrorCode.ArrowType)).ToList();
        var (column, code) = specific.Count > 0 && r.Next(2) == 0 ? specific[r.Next(specific.Count)] : faults[r.Next(faults.Count)];
        var index = unique[r.Next(unique.Count)];

        // Undo the bookkeeping the fault cancels. A rejected push changes nothing: each of its rows,
        // last change first (a push may insert a row and then delete it). Under quarantine a row error
        // drops only the bad row, the rest is applied; a batch error still rejects the whole push.
        var live = _live[push.Table];
        var dropsOnlyTheBadRow = quarantine
            && DbspNet.Sql.Compiler.IngestErrors.KindOf(code) == DbspNet.Sql.Compiler.IngestErrorKind.Row;
        var undone = dropsOnlyTheBadRow ? [push.Changes[index]] : push.Changes.AsEnumerable().Reverse();
        foreach (var (row, w) in undone)
        {
            if (w > 0)
            {
                RemoveCopies(live, row, (int)w);
            }
            else
            {
                for (var i = 0; i < -w; i++)
                {
                    live.Add(row);
                }
            }
        }

        var changes = push.Changes.ToList();
        var bad = (object?[])changes[index].Row.Clone();
        if (!arrow)
        {
            bad[column] = IngestFaults.BadCell(r, schema[column].Type, code);
        }

        changes[index] = (bad, changes[index].Weight);
        return push with
        {
            Changes = changes,
            Arrow = arrow,
            Violates = true,
            Expected = code,
            Fault = new IngestFault(bad, column, code),
        };
    }

    private static void RemoveCopies(List<object?[]> live, object?[] row, int count)
    {
        var key = Cells.RowKey(row);
        for (var i = live.Count - 1; i >= 0 && count > 0; i--)
        {
            if (Cells.RowKey(live[i]) == key)
            {
                live.RemoveAt(i);
                count--;
            }
        }
    }

    private object? Value(object[] domain) => domain[r.Next(domain.Length)];

    private object? Nullable(object[] domain) => r.Next(6) == 0 ? null : Value(domain);

    private int? Key() => r.Next(7) == 0 ? null : r.Next(0, 4);

    private object?[] Fresh(string table) => table switch
    {
        "a" => [Key(), Nullable(f.XValues), Nullable(f.YValues), r.Next(6) == 0 ? null : r.Next(-1, 4)],
        "b" => [Key(), Nullable(f.XValues), r.Next(6) == 0 ? null : r.Next(0, 3)],
        "c" => [r.Next(0, 4), Value(f.XValues)],
        _ => [Key(), Nullable(f.XValues)],
    };

    private object?[] Mutate(string table, object?[] row)
    {
        var fresh = Fresh(table);
        var copy = (object?[])row.Clone();
        var col = r.Next(copy.Length);
        copy[col] = fresh[col];
        return copy;
    }
}
