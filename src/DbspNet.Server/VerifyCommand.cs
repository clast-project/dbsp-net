// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Globalization;
using DbspNet.Persistence;

namespace DbspNet.Server;

/// <summary>
/// <c>verify &lt;checkpoint-dir&gt; [--quick]</c>: check a checkpoint directory offline, serial or
/// parallel, without compiling a program (docs/design-robustness.md, Phase 2;
/// <see cref="CheckpointVerifier"/>). Exit code 0: intact; 1: damage found (each problem printed);
/// 2: usage.
/// </summary>
internal static class VerifyCommand
{
    public static async Task<int> RunAsync(string[] args, TextWriter output)
    {
        var quick = args.Contains("--quick");
        var paths = args.Where(a => !a.StartsWith("--", StringComparison.Ordinal)).ToArray();
        if (paths.Length != 1 || args.Any(a => a.StartsWith("--", StringComparison.Ordinal) && a != "--quick"))
        {
            await output.WriteLineAsync("usage: DbspNet.Server verify <checkpoint-dir> [--quick]").ConfigureAwait(false);
            await output.WriteLineAsync("  Checks every content checksum and cross-reference of a checkpoint directory.").ConfigureAwait(false);
            await output.WriteLineAsync("  --quick: manifests, run footers and cross-references only; no op file or block is read.").ConfigureAwait(false);
            return 2;
        }

        VerifyReport report;
        try
        {
            report = await CheckpointVerifier.VerifyAsync(paths[0], quick).ConfigureAwait(false);
        }
        catch (DirectoryNotFoundException e)
        {
            await output.WriteLineAsync(e.Message).ConfigureAwait(false);
            return 2;
        }

        foreach (var s in report.Snapshots)
        {
            await output.WriteLineAsync($"checked {s}").ConfigureAwait(false);
        }

        foreach (var n in report.Notes)
        {
            await output.WriteLineAsync($"note: {n}").ConfigureAwait(false);
        }

        foreach (var p in report.Problems)
        {
            await output.WriteLineAsync($"CORRUPT {p}").ConfigureAwait(false);
        }

        await output.WriteLineAsync(string.Create(
            CultureInfo.InvariantCulture,
            $"{(report.Ok ? "OK" : "FAILED")}: {report.Files} files, {report.Blocks} blocks, {report.Bytes:N0} bytes checked{(quick ? " (quick)" : string.Empty)}, {report.Problems.Count} problem(s)"))
            .ConfigureAwait(false);
        return report.Ok ? 0 : 1;
    }
}
