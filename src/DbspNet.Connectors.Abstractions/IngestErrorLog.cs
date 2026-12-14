// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Diagnostics;
using DbspNet.Sql.Compiler;

namespace DbspNet.Connectors.Abstractions;

/// <summary>
/// The runner's log of ingest errors (docs/design-data-errors.md, "Counters"), rate-limited as
/// Feldera's is: per table, a token bucket of <see cref="Burst"/> lines refilled over
/// <see cref="Window"/>; once a table's errors are allowed again, one line says how many were
/// suppressed and over how long.
/// </summary>
internal sealed class IngestErrorLog
{
    /// <summary>Lines a table may log per <see cref="Window"/> (Feldera's 10 a minute).</summary>
    internal const int Burst = 10;

    internal static readonly TimeSpan Window = TimeSpan.FromMinutes(1);

    private readonly Dictionary<string, Bucket> _buckets = new(StringComparer.Ordinal);
    private readonly Func<long> _now;

    internal IngestErrorLog(Action<string>? writer = null, Func<long>? now = null)
    {
        Writer = writer ?? (line => Console.Error.WriteLine(line));
        _now = now ?? Stopwatch.GetTimestamp;
    }

    /// <summary>Where lines go (standard error by default).</summary>
    internal Action<string> Writer { get; }

    /// <summary>Subscribe to <paramref name="sink"/>'s errors (a recovered program's new sink too).</summary>
    internal void Attach(IngestErrorSink sink) => sink.Logged += Log;

    internal void Detach(IngestErrorSink sink) => sink.Logged -= Log;

    internal void Log(string table, string message)
    {
        string? suppressedLine = null;
        lock (_buckets)
        {
            var now = _now();
            if (!_buckets.TryGetValue(table, out var b))
            {
                _buckets[table] = b = new Bucket { Tokens = Burst, Refilled = now };
            }

            // Refill: one token per Window / Burst since the last refill.
            var perToken = Window.TotalSeconds / Burst * Stopwatch.Frequency;
            var earned = (long)((now - b.Refilled) / perToken);
            if (earned > 0)
            {
                b.Tokens = Math.Min(Burst, b.Tokens + earned);
                b.Refilled = b.Tokens == Burst ? now : b.Refilled + (long)(earned * perToken);
            }

            if (b.Tokens == 0)
            {
                if (b.Suppressed++ == 0)
                {
                    b.FirstSuppressed = now;
                }

                return;
            }

            b.Tokens--;
            if (b.Suppressed > 0)
            {
                var seconds = (now - b.FirstSuppressed) / (double)Stopwatch.Frequency;
                suppressedLine = string.Create(
                    System.Globalization.CultureInfo.InvariantCulture,
                    $"dbspnet: suppressed {b.Suppressed} ingest errors of table '{table}' in the last {seconds:F2}s due to excessive rate");
                b.Suppressed = 0;
            }
        }

        if (suppressedLine is not null)
        {
            Writer(suppressedLine);
        }

        Writer($"dbspnet: ingest error in table '{table}': {message}");
    }

    private sealed class Bucket
    {
        public long Tokens;
        public long Refilled;
        public long Suppressed;
        public long FirstSuppressed;
    }
}
