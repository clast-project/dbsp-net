// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
// migration-history.sh's driver, built once against each engine.
//   run <cases> <results>                         each case's columns and rows after every tick, or its error
//   compare <cases> <old results> <new results>   exit 1 if a program whose results differ has no flag
using System.Globalization;
using System.Text;
using System.Text.Json;
using DbspNet.Sql.Compiler;

switch (args)
{
    case ["run", var cases, var results]:
        var lines = File.ReadAllLines(cases);
        var output = new string[lines.Length];
        Parallel.For(0, lines.Length, i => output[i] = Run(JsonSerializer.Deserialize<Case>(lines[i])!));
        File.WriteAllLines(results, output);
        return 0;
    case ["compare", var cases, var before, var after]:
        return Compare(File.ReadAllLines(cases), File.ReadAllLines(before), File.ReadAllLines(after));
    default:
        Console.Error.WriteLine("usage: run <cases> <results> | compare <cases> <old results> <new results>");
        return 2;
}

static string Run(Case c)
{
    var text = new StringBuilder();
    try
    {
        var program = SqlProgram.Compile(c.statements, c.outputs.ToHashSet(StringComparer.Ordinal));
        foreach (var name in c.outputs)
        {
            text.Append(CultureInfo.InvariantCulture, $"{name}({string.Join(",", program.Outputs[name].Schema.Columns.Select(x => x.Name))}) ");
        }

        foreach (var tick in c.ticks)
        {
            foreach (var push in tick.Where(p => program.Inputs.ContainsKey(p.table)))
            {
                program.Table(push.table).Push([.. push.rows.Select(r => (r.row.Select(Cell).ToArray(), r.weight))]);
            }

            program.Step();
            foreach (var name in c.outputs)
            {
                text.Append('[').AppendJoin(' ', program.Outputs[name].CurrentView.Select(e => $"{e.Key}#{e.Value.Value}").Order(StringComparer.Ordinal)).Append(']');
            }
        }
    }
    catch (Exception e)
    {
        text.Append(" ERROR ").Append(e.GetType().Name); // messages may be reworded
    }

    return text.ToString().Replace('\n', ' ').Replace('\r', ' ');
}

static object? Cell(string? s) => s?[0] switch
{
    null => null,
    'i' => int.Parse(s.AsSpan(1), CultureInfo.InvariantCulture),
    'l' => long.Parse(s.AsSpan(1), CultureInfo.InvariantCulture),
    'd' => BitConverter.Int64BitsToDouble(long.Parse(s.AsSpan(1), CultureInfo.InvariantCulture)),
    _ => s[1..],
};

static int Compare(string[] cases, string[] before, string[] after)
{
    if (cases.Length == 0 || before.Length != cases.Length || after.Length != cases.Length)
    {
        Console.WriteLine($"{cases.Length} cases, but {before.Length} and {after.Length} results");
        return 1;
    }

    int differ = 0, missed = 0, needless = 0, errors = 0;
    var caught = new SortedDictionary<string, (int Differ, int Same)>(StringComparer.Ordinal);
    for (var i = 0; i < cases.Length; i++)
    {
        var c = JsonSerializer.Deserialize<Case>(cases[i])!;
        var same = before[i] == after[i];
        differ += same ? 0 : 1;
        errors += after[i].Contains(" ERROR ", StringComparison.Ordinal) ? 1 : 0;
        needless += same && c.flags.Length > 0 ? 1 : 0;
        foreach (var flag in c.flags)
        {
            var (d, s) = caught.GetValueOrDefault(flag);
            caught[flag] = same ? (d, s + 1) : (d + 1, s);
        }

        if (!same && c.flags.Length == 0 && ++missed <= 5)
        {
            var views = c.statements.Where(x => x.StartsWith("CREATE VIEW", StringComparison.Ordinal));
            Console.WriteLine($"MISSED {c.name}: {string.Join("; ", views)}\n  before {Head(before[i])}\n  after  {Head(after[i])}");
        }
    }

    Console.WriteLine($"{cases.Length} programs ({errors} end in an error): {differ} differ, {missed} of them not flagged; {needless} flagged though their results here are the same");
    foreach (var (flag, (d, s)) in caught)
    {
        Console.WriteLine($"  {flag}: flags {d} that differ and {s} that do not");
    }

    return missed == 0 && differ > 0 ? 0 : 1;
}

static string Head(string s) => s.Length > 400 ? s[..400] + "…" : s;

internal sealed record Case(string name, string[] statements, string[] outputs, string[] flags, Push[][] ticks);

internal sealed record Push(string table, Change[] rows);

internal sealed record Change(long weight, string?[] row);
