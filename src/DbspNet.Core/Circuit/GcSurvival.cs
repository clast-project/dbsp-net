// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Runtime.InteropServices;

namespace DbspNet.Core.Circuit;

/// <summary>
/// What the GC promotes, for chosen allocation sites (docs/design-tpcdi-batch1.md §7): with
/// <c>DBSPNET_GC_SURVIVAL=1</c> a site <see cref="Track"/>s each object it allocates under a category
/// (block bytes, say). After every GC, each tracked object's generation is read again. A rise from
/// gen0 is bytes that GC promoted out of gen0 (the runtime's <c>TotalPromotedSize0</c>), and a rise to
/// gen2 is bytes promoted out of gen1 (<c>TotalPromotedSize1</c>). A tracked object found dead is
/// charged to the oldest generation it reached. The rest of the GC's promoted bytes, by subtraction,
/// are everything untracked. Off by default and free when off (a static readonly flag the JIT
/// folds). Diagnostic only: each tracked object costs a weak handle, and every GC walks them all.
/// </summary>
internal static class GcSurvival
{
    public static readonly bool Enabled = Environment.GetEnvironmentVariable("DBSPNET_GC_SURVIVAL") == "1";

    private static readonly object Gate = new();
    private static readonly List<string> Names = new();
    private static Entry[] _entries = new Entry[1024];
    private static int _count;
    private static Totals[] _totals = [];
    private static bool _sentinel;
    private static int _gcsSeen;

    private struct Entry
    {
        public GCHandle Handle;
        public long Bytes;
        public byte Category;
        public byte Gen;
    }

    /// <summary>Running totals for one category, in bytes.</summary>
    public struct Totals
    {
        /// <summary>Bytes tracked (allocated at the site).</summary>
        public long Allocated;

        /// <summary>Bytes seen to leave gen0 (promoted by a GC that collected gen0).</summary>
        public long Promoted0;

        /// <summary>Bytes seen to reach gen2 from gen1.</summary>
        public long Promoted1;

        /// <summary>Bytes found dead, by the oldest generation reached (0, 1, 2).</summary>
        public long Died0;

        /// <summary>Died after one promotion.</summary>
        public long Died1;

        /// <summary>Died in gen2.</summary>
        public long Died2;

        /// <summary>Bytes alive at the last poll, by generation.</summary>
        public long Live0;

        /// <summary>In gen1.</summary>
        public long Live1;

        /// <summary>In gen2 (or older: LOH, POH).</summary>
        public long Live2;
    }

    /// <summary>The id of a category name (registered on first use).</summary>
    public static int Category(string name)
    {
        lock (Gate)
        {
            var i = Names.IndexOf(name);
            if (i >= 0)
            {
                return i;
            }

            if (Names.Count == byte.MaxValue)
            {
                throw new InvalidOperationException("too many GC survival categories");
            }

            Names.Add(name);
            Array.Resize(ref _totals, Names.Count);
            return Names.Count - 1;
        }
    }

    /// <summary>Track <paramref name="obj"/> (<paramref name="bytes"/> on the heap) under
    /// <paramref name="category"/>. Call only when <see cref="Enabled"/>.</summary>
    public static void Track(object obj, long bytes, int category)
    {
        var gen = GC.GetGeneration(obj);
        lock (Gate)
        {
            if (!_sentinel)
            {
                _sentinel = true;
                _ = new Sentinel();
            }

            if (_count == _entries.Length)
            {
                Array.Resize(ref _entries, _count * 2);
            }

            _entries[_count++] = new Entry
            {
                Handle = GCHandle.Alloc(obj, GCHandleType.Weak),
                Bytes = bytes,
                Category = (byte)category,
                Gen = (byte)Math.Min(gen, 2),
            };
            _totals[category].Allocated += bytes;
            switch (Math.Min(gen, 2))
            {
                case 0: _totals[category].Live0 += bytes; break;
                case 1: _totals[category].Live1 += bytes; break;
                default: _totals[category].Live2 += bytes; break;
            }
        }
    }

    /// <summary>Re-read every tracked object's generation (after a GC; the sentinel calls it, and a
    /// harness may call it before reading <see cref="Snapshot"/>).</summary>
    public static void Poll()
    {
        lock (Gate)
        {
            var kept = 0;
            for (var i = 0; i < _count; i++)
            {
                ref var e = ref _entries[i];
                ref var t = ref _totals[e.Category];
                var target = e.Handle.Target;
                switch (e.Gen)
                {
                    case 0: t.Live0 -= e.Bytes; break;
                    case 1: t.Live1 -= e.Bytes; break;
                    default: t.Live2 -= e.Bytes; break;
                }

                if (target is null)
                {
                    e.Handle.Free();
                    switch (e.Gen)
                    {
                        case 0: t.Died0 += e.Bytes; break;
                        case 1: t.Died1 += e.Bytes; break;
                        default: t.Died2 += e.Bytes; break;
                    }

                    continue;
                }

                var gen = (byte)Math.Min(GC.GetGeneration(target), 2);
                if (e.Gen == 0 && gen >= 1)
                {
                    t.Promoted0 += e.Bytes;
                }

                if (e.Gen <= 1 && gen == 2)
                {
                    t.Promoted1 += e.Bytes;
                }

                e.Gen = Math.Max(e.Gen, gen);
                switch (e.Gen)
                {
                    case 0: t.Live0 += e.Bytes; break;
                    case 1: t.Live1 += e.Bytes; break;
                    default: t.Live2 += e.Bytes; break;
                }

                _entries[kept++] = e;
            }

            _count = kept;
        }
    }

    /// <summary>The totals so far, by category name.</summary>
    public static IReadOnlyList<(string Name, Totals Totals)> Snapshot()
    {
        lock (Gate)
        {
            return Names.Select((n, i) => (n, _totals[i])).ToArray();
        }
    }

    private static readonly List<(DateTime At, int Gc0, IReadOnlyList<(string Name, Totals Totals)> Totals)> HistoryList = new();

    /// <summary>The totals after each poll the sentinel made: when (UTC), <c>GC.CollectionCount(0)</c>
    /// then, and the totals.</summary>
    public static IReadOnlyList<(DateTime At, int Gc0, IReadOnlyList<(string Name, Totals Totals)> Totals)> History()
    {
        lock (Gate)
        {
            return HistoryList.ToArray();
        }
    }

    /// <summary>GCs the sentinel has seen (each one polled).</summary>
    public static int GcsSeen => Volatile.Read(ref _gcsSeen);

    /// <summary>Forget everything tracked (tests).</summary>
    public static void Reset()
    {
        lock (Gate)
        {
            for (var i = 0; i < _count; i++)
            {
                _entries[i].Handle.Free();
            }

            _count = 0;
            Array.Clear(_totals);
            HistoryList.Clear();
        }
    }

    // Finalized after each GC that collects it (every GC: it is always young), which polls and
    // re-arms. It runs on the finalizer thread, after the mutators restart: an object allocated in
    // between is still gen0 and so is not miscounted; one that died since keeps its target until
    // the next GC, which then sees it.
    private sealed class Sentinel
    {
        ~Sentinel()
        {
            if (Environment.HasShutdownStarted)
            {
                return;
            }

            Interlocked.Increment(ref _gcsSeen);
            Poll();
            var snap = Snapshot();
            lock (Gate)
            {
                HistoryList.Add((DateTime.UtcNow, GC.CollectionCount(0), snap));
            }

            _ = new Sentinel();
        }
    }
}
