// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Globalization;
using System.Text;
using DbspNet.Core.Algebra;
using DbspNet.Core.Collections;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.TypeSystem;

namespace DbspNet.Cluster;

/// <summary>A tick's deltas and views in files, one for each worker, so that they can be compared with one circuit's worker by worker: a sum over the workers is the same when a row is on the wrong one.</summary>
internal static class ClusterOutput
{
    internal static string DeltaPath(string directory, string version, string view, int worker) => Path(directory, version, view, worker, "delta");

    internal static string ViewPath(string directory, string version, string view, int worker) => Path(directory, version, view, worker, "view");

    private static string Path(string directory, string version, string view, int worker, string what) =>
        System.IO.Path.Combine(directory, Name(version), string.Create(CultureInfo.InvariantCulture, $"{Name(view)}.{worker}.{what}"));

    /// <summary>A file's name for any text: another for each, also where a file system takes upper and lower case for one, and none that means something to a system, such as <c>..</c> or <c>con</c>.</summary>
    internal static string Name(string text)
    {
        var name = new StringBuilder("_");
        foreach (var b in Encoding.UTF8.GetBytes(text))
        {
            if (b is >= (byte)'a' and <= (byte)'z' or >= (byte)'0' and <= (byte)'9' or (byte)'_' or (byte)'-')
            {
                name.Append((char)b);
            }
            else
            {
                name.Append(CultureInfo.InvariantCulture, $"%{b:x2}");
            }
        }

        // No longer than a file's name may be, with what else is in it.
        return name.Length <= 150 ? name.ToString() : "=" + Convert.ToHexStringLower(System.Security.Cryptography.SHA256.HashData(Encoding.UTF8.GetBytes(text)));
    }

    internal static void Write(ParallelCompiledProgram program, TickInput tick, IReadOnlyList<int> workers, string directory)
    {
        foreach (var (name, view) in program.Outputs)
        {
            var (deltas, views, width) = (view.LocalDeltas, view.LocalViews, view.Schema.Count);
            for (var i = 0; i < workers.Count; i++)
            {
                Write(DeltaPath(directory, tick.Version, name, workers[i]), deltas[i], width);
                Write(ViewPath(directory, tick.Version, name, workers[i]), views[i], width);
            }
        }
    }

    private static void Write(string path, IEnumerable<KeyValuePair<StructuralRow, Z64>> rows, int width)
    {
        Directory.CreateDirectory(System.IO.Path.GetDirectoryName(path)!);
        using var file = new StreamWriter(path, append: false, new UTF8Encoding(encoderShouldEmitUTF8Identifier: false)) { NewLine = "\n" };
        foreach (var line in Lines(rows, width))
        {
            file.WriteLine(line);
        }
    }

    /// <summary>One line for each row, in the order they come. Two rows have the same line only if they are equal, and a double only if its bits are.</summary>
    internal static IEnumerable<string> Lines(IEnumerable<KeyValuePair<StructuralRow, Z64>> rows, int width)
    {
        var line = new StringBuilder();
        foreach (var (row, weight) in rows)
        {
            line.Clear();
            for (var i = 0; i < width; i++)
            {
                Append(line, row[i]);
                line.Append('|');
            }

            yield return line.Append('x').Append(weight.Value.ToString(CultureInfo.InvariantCulture)).ToString();
        }
    }

    private static void Append(StringBuilder line, object? cell)
    {
        switch (cell)
        {
            case null:
                line.Append('~');
                break;
            case Utf8String s:
                line.Append('\'');
                foreach (var b in s.Span)
                {
                    if (b is > 0x20 and < 0x7f and not ((byte)'\\' or (byte)'|'))
                    {
                        line.Append((char)b);
                    }
                    else
                    {
                        line.Append('\\').Append(b.ToString("x2", CultureInfo.InvariantCulture));
                    }
                }

                break;
            case double d:
                line.Append('d').Append(BitConverter.DoubleToInt64Bits(d).ToString("x16", CultureInfo.InvariantCulture));
                break;
            case float f:
                line.Append('f').Append(BitConverter.SingleToInt32Bits(f).ToString("x8", CultureInfo.InvariantCulture));
                break;
            default:
                line.Append(CultureInfo.InvariantCulture, $"{cell.GetType().Name}:{cell}");
                break;
        }
    }
}
