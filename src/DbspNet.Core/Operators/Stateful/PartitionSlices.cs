// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
namespace DbspNet.Core.Operators.Stateful;

/// <summary>
/// A tick's delta grouped by partition into one flat buffer that an operator keeps across ticks
/// (docs/design-tpcdi-batch1.md §8g), in place of a list per touched partition. Two passes over the
/// delta: <see cref="Assign"/> each row's partition in order, then, after <see cref="Seal"/>,
/// <see cref="Place"/> each row in the same order. Groups come in order of first appearance and
/// keep the delta's row order, as a dictionary of lists did. <see cref="Release"/> drops every
/// reference it holds (and a buffer a huge tick grew), so nothing outlives the step.
/// </summary>
internal sealed class PartitionSlices<TKey, TItem>
    where TKey : notnull
{
    // Past this many rows a buffer is not kept for the next tick.
    internal const int KeepRows = 1 << 16;

    private readonly IEqualityComparer<TKey>? _comparer;
    private Dictionary<TKey, int> _index;
    private readonly List<TKey> _keys = [];
    private readonly List<int> _starts = [];
    private int[] _groupOf = [];
    private int[] _next = [];
    private TItem[] _items = [];
    private int _rows;

    public PartitionSlices(IEqualityComparer<TKey>? comparer)
    {
        _comparer = comparer;
        _index = new Dictionary<TKey, int>(comparer);
    }

    /// <summary>Partitions touched.</summary>
    public int Count => _keys.Count;

    /// <summary>Rows assigned.</summary>
    public int Rows => _rows;

    /// <summary>Start a delta of <paramref name="rows"/> rows.</summary>
    public void Begin(int rows)
    {
        if (_groupOf.Length < rows)
        {
            _groupOf = new int[rows];
        }

        if (_items.Length < rows)
        {
            _items = new TItem[rows];
        }

        _rows = 0;
    }

    /// <summary>Pass 1: the next row belongs to <paramref name="key"/>. True when the partition is
    /// new this tick.</summary>
    public bool Assign(TKey key)
    {
        var isNew = false;
        if (!_index.TryGetValue(key, out var g))
        {
            g = _keys.Count;
            _index.Add(key, g);
            _keys.Add(key);
            _starts.Add(0);
            isNew = true;
        }

        _starts[g]++; // a count until Seal
        _groupOf[_rows++] = g;
        return isNew;
    }

    /// <summary>Between the passes: counts become starts.</summary>
    public void Seal()
    {
        if (_next.Length < _keys.Count + 1)
        {
            _next = new int[Math.Max(_keys.Count + 1, _next.Length * 2)];
        }

        var at = 0;
        for (var g = 0; g < _keys.Count; g++)
        {
            var n = _starts[g];
            _starts[g] = at;
            _next[g] = at;
            at += n;
        }

        _next[_keys.Count] = at;
        _starts.Add(at); // the end of the last group
    }

    /// <summary>Pass 2: the <paramref name="i"/>-th row assigned is <paramref name="item"/>.</summary>
    public void Place(int i, TItem item) => _items[_next[_groupOf[i]]++] = item;

    /// <summary>The <paramref name="i"/>-th row of all groups, grouped (after every row is placed).</summary>
    public TItem ItemAt(int i) => _items[i];

    /// <summary>Partition <paramref name="g"/>'s key.</summary>
    public TKey Key(int g) => _keys[g];

    /// <summary>Partition <paramref name="g"/>'s rows, in delta order.</summary>
    public Span<TItem> Slice(int g) => _items.AsSpan(_starts[g], _starts[g + 1] - _starts[g]);

    /// <summary>The step is done with the groups: drop references, and buffers past <see cref="KeepRows"/>.</summary>
    public void Release()
    {
        if (_items.Length > KeepRows)
        {
            _items = [];
            _groupOf = [];
        }
        else
        {
            Array.Clear(_items, 0, _rows);
        }

        if (_index.Count > KeepRows)
        {
            _index = new Dictionary<TKey, int>(_comparer);
            _keys.Clear();
            _keys.TrimExcess();
            _starts.Clear();
            _starts.TrimExcess();
            _next = [];
        }
        else
        {
            _index.Clear();
            _keys.Clear();
            _starts.Clear();
        }

        _rows = 0;
    }
}
