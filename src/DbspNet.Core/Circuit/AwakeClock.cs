// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Diagnostics;

namespace DbspNet.Core.Circuit;

/// <summary>
/// The time in which this process ran, as far as it can tell (docs/design-distributed.md, D10). Whoever judges another by its silence looks here every so often. One
/// look adds no more than <paramref name="most"/>: if the last was longer ago, the process itself stood still, and nothing it did not hear meanwhile says
/// anything about others.
/// </summary>
/// <param name="now">Tests: in <see cref="Stopwatch"/> ticks; null: that clock.</param>
internal sealed class AwakeClock(TimeSpan most, Func<long>? now = null)
{
    private readonly Func<long> _now = now ?? Stopwatch.GetTimestamp;
    private readonly long _most = (long)(most.TotalSeconds * Stopwatch.Frequency);
    private readonly Lock _lock = new();
    private long _last = (now ?? Stopwatch.GetTimestamp)();
    private long _ran;

    /// <summary>Look. Returns the time since the clock was made. From any thread.</summary>
    internal TimeSpan Look()
    {
        lock (_lock)
        {
            var at = _now();
            _ran += Math.Clamp(at - _last, 0, _most);
            _last = at;
            return TimeSpan.FromSeconds((double)_ran / Stopwatch.Frequency);
        }
    }
}

/// <summary>A disk call that has not returned.</summary>
/// <param name="Seconds">For how long, in the time its process ran.</param>
internal sealed record DiskWait(string What, double Seconds);

/// <summary>
/// The disk calls that a group has under way for its inbox's file (docs/design-distributed.md, D5 and D10). A disk that neither answers nor fails gives no error, and the
/// group reads as busy. So its heartbeats say how old the oldest call is, and the control side judges.
/// </summary>
/// <remarks>Those of the traces' own spill are not here: that is every circuit's, and it has no control side.</remarks>
internal sealed class DiskCalls(AwakeClock clock)
{
    private readonly Dictionary<long, (string Doing, string Path, TimeSpan Since)> _running = []; // its own lock
    private long _next;

    internal DiskCalls()
        : this(new AwakeClock(ControlTimes.Shipped.MostPerLook))
    {
    }

    /// <summary>A call begins; it ends when the result is disposed.</summary>
    internal Call Begin(string doing, string path)
    {
        lock (_running)
        {
            _running.Add(++_next, (doing, path, clock.Look())); // under the lock, so the lowest number is the oldest
            return new Call(this, _next);
        }
    }

    /// <summary>The one that has run longest, or null.</summary>
    internal DiskWait? Oldest()
    {
        var now = clock.Look();
        lock (_running)
        {
            if (_running.Count == 0)
            {
                return null;
            }

            var (doing, path, since) = _running[_running.Keys.Min()];
            return new DiskWait($"{doing} {path}", Math.Max(0, (now - since).TotalSeconds));
        }
    }

    private void End(long id)
    {
        lock (_running)
        {
            _running.Remove(id);
        }
    }

    internal readonly struct Call(DiskCalls calls, long id) : IDisposable
    {
        public void Dispose() => calls.End(id);
    }
}
