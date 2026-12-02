// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
// Decoded rows that are retained together share storage (docs/design-durable-state.md, "Giant
// groups decoded without sharing"): a giant group's and a cold read's strings come from one arena
// per column. Required: a restored giant group with strings and signed-zero doubles joins exactly
// like its twin.
using System.Globalization;
using DbspNet.Persistence;
using DbspNet.Persistence.IO;
using DbspNet.Persistence.Runs;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.TypeSystem;

namespace DbspNet.Tests.Persistence;

public class RestoreDecodeSharingTests
{
    [Fact]
    public async Task ARestoredGiantGroupWithStrings_JoinsExactlyLikeItsTwin()
    {
        using var layout = StateLayout.Use(true);
        string[] sql =
        [
            "CREATE TABLE t (a INT NOT NULL, s VARCHAR NOT NULL, d DOUBLE NOT NULL)",
            "CREATE TABLE u (a INT NOT NULL, x VARCHAR NOT NULL)",
            "CREATE VIEW j AS SELECT t.a, t.s, t.d, u.x FROM t JOIN u ON t.a = u.a",
        ];
        var views = new HashSet<string>(["j"], StringComparer.Ordinal);
        void Load(CompiledProgram p)
        {
            for (var i = 0; i < RunColdGroups.GiantGroupEntries + 500; i++)
            {
                // Key 0 is the giant group: repeated and distinct strings, signed zeros.
                p.Table("t").Insert(
                    0,
                    i % 3 == 0 ? "same" : "s" + i.ToString(CultureInfo.InvariantCulture),
                    i % 2 == 0 ? 0.0 : i % 5 == 0 ? -0.0 : i * 0.5);
            }

            for (var a = 1; a < 3000; a++)
            {
                p.Table("t").Insert(a, "r" + a.ToString(CultureInfo.InvariantCulture), -0.0);
                p.Table("u").Insert(a, "k");
            }

            p.Step();
        }

        var fs = new InMemoryTableFileSystem();
        var producer = SqlProgram.Compile(sql, views, ArrowSqlSnapshotCodecs.Instance);
        var twin = SqlProgram.Compile(sql, views, ArrowSqlSnapshotCodecs.Instance);
        Load(producer);
        Load(twin);
        await Snapshot.WriteAsync(producer.Circuit, fs);

        var restored = SqlProgram.Compile(sql, views, ArrowSqlSnapshotCodecs.Instance);
        await Snapshot.ReadAsync(restored.Circuit, fs);
        foreach (var p in new[] { restored, twin })
        {
            p.Table("u").Insert(0, "giant"); // reads the giant group
            p.Table("u").Insert(7, "small"); // a cold range read
            p.Table("t").Insert(5, "five", -0.0);
            p.Step();
        }

        static string View(CompiledProgram p) => string.Join(
            ";",
            p.Outputs["j"].CurrentView.Select(e => string.Join(",", e.Key.Select(Repr)) + "#" + e.Value.Value)
                .Order(StringComparer.Ordinal));
        var expected = View(twin);
        Assert.Contains(Repr(-0.0), expected, StringComparison.Ordinal);
        Assert.Contains("Utf8String:same", expected, StringComparison.Ordinal);
        Assert.Equal(expected, View(restored));
    }

    // A cell's exact representation: type, bits for floating point, scale for decimals.
    private static string Repr(object? v) => v switch
    {
        null => "null",
        double d => "d" + BitConverter.DoubleToInt64Bits(d).ToString(CultureInfo.InvariantCulture),
        float f => "f" + BitConverter.SingleToInt32Bits(f).ToString(CultureInfo.InvariantCulture),
        decimal m => "m" + m.ToString(CultureInfo.InvariantCulture),
        _ => v.GetType().Name + ":" + Convert.ToString(v, CultureInfo.InvariantCulture),
    };
}
