"""Summarize a DBSPNET_EXCHANGE_CENSUS file (docs/design-distributed.md, I0.1).

parse() is shared with critical_path.py (I0.2).

Usage: report.py <census file> <batch tick ranges, e.g. 1-20,21-29,30-38> [P ...]

Each parallel circuit in the file is reported on its own, with its own worker count: exchange ids
restart in every circuit. P values are process counts for the cross-process table (default 2 4);
a P that does not divide the circuit's worker count is skipped. Bytes of -1 are unknown (typed-path
rows): they are left out of byte sums and reported separately, while their rows still count.
"""
import collections
import sys

MiB = 1 << 20


def parse(path):
    circuits = {}  # id -> {"workers": W, "ticks": [...], "matrices": {exchange: (label, matrix)}}
    for line in open(path):
        if line.startswith('#'):
            continue
        f = line.rstrip('\n').split(',')
        if f[0] == 'circuit':
            circuits[int(f[1])] = {'workers': int(f[2].split('=')[1]), 'ticks': [], 'matrices': {}}
        elif f[0] == 'tick':
            t = dict(tick=int(f[2]), ex=int(f[3]), label=f[4], rows=int(f[5]), bytes=int(f[6]),
                     lrows=int(f[7]), lbytes=int(f[8]), maxdst=int(f[9]))
            if len(f) > 12:  # this tick's source-by-destination bytes (I0.2 and later)
                t['matrix'] = [[int(x) for x in row.split(' ')] for row in f[12].split(';')]
            circuits[int(f[1])]['ticks'].append(t)
        elif f[0] == 'step':  # every tick, in order (since I0.2 review)
            circuits[int(f[1])].setdefault('steps', []).append(int(f[2]))
        elif f[0] == 'graphinfo':
            circuits[int(f[1])]['graphinfo'] = ','.join(f[2:])
        elif f[0] == 'graph':
            feeds = [int(x) for x in f[5].split(' ')] if f[5] else []
            circuits[int(f[1])].setdefault('graph', {})[int(f[2])] = (f[3], int(f[4]), feeds)
        elif f[0] == 'matrix':
            matrix = [[int(x) for x in row.split(' ')] for row in f[4].split(';')]
            circuits[int(f[1])]['matrices'][int(f[2])] = (f[3], matrix)
    return circuits


def batch_summary(W, ts, first):
    known = [t for t in ts if t['bytes'] >= 0]
    unknown = [t for t in ts if t['bytes'] < 0]
    rows = sum(t['rows'] for t in ts)
    off_rows = sum(t['rows'] - t['lrows'] for t in ts)
    byt = sum(t['bytes'] for t in known)
    local = sum(t['lbytes'] for t in known)
    per_tick = collections.Counter(t['tick'] for t in ts)
    counts = sorted(per_tick.values())
    print(f'   {rows:,} rows ({100 * off_rows / max(rows, 1):.0f}% off-worker); '
          f'exchanges/tick max {counts[-1] if counts else 0}, median {counts[len(counts) // 2] if counts else 0}')
    if known:
        worst = max(t['maxdst'] for t in known)
        print(f'   bytes (known): {byt / MiB:,.1f} MiB sent, {(byt - local) / MiB:,.1f} MiB off-worker '
              f'({100 * (byt - local) / max(byt, 1):.0f}%); worst single-destination load in one exchange-tick {worst / MiB:.1f} MiB')
    if unknown:
        print(f'   bytes unknown for {len(unknown)} exchange-ticks ({sum(t["rows"] for t in unknown):,} rows, typed path)')

    by_label = collections.defaultdict(lambda: [0, 0, 0, False])
    for t in ts:
        e = by_label[t['label']]
        e[0] += 1
        e[1] += t['rows']
        if t['bytes'] >= 0:
            e[2] += t['bytes'] - t['lbytes']
        else:
            e[3] = True
    for label, (n, r, by, unk) in sorted(by_label.items(), key=lambda kv: (-kv[1][2], -kv[1][1])):
        note = ' (+ unknown)' if unk else ''
        print(f'     {label:22s} {n:5d} exchange-ticks {r:>13,} rows {by / MiB:10.1f} MiB off-worker{note}')

    if first and known:
        tops = collections.defaultdict(lambda: [None, 0, 0.0])
        for t in known:
            e = tops[t['ex']]
            e[0] = t['label']
            e[1] += t['bytes'] - t['lbytes']
            if t['bytes'] > 0:
                e[2] = max(e[2], t['maxdst'] * W / t['bytes'])
        print('   top exchanges by off-worker bytes (skew = max destination / mean):')
        for ex, (label, by, skew) in sorted(tops.items(), key=lambda kv: -kv[1][1])[:8]:
            print(f'     #{ex:<4d} {label:20s} {by / MiB:9.1f} MiB  skew {skew:4.1f}')


def cross_process(W, matrices, procs):
    cells = [(s, d, v) for _, m in matrices.values() for s, row in enumerate(m) for d, v in enumerate(row)]
    unknown = sum(1 for _, _, v in cells if v < 0)
    total = sum(v for _, _, v in cells if v >= 0)
    print('   whole run, known bytes crossing a process boundary with the workers split evenly over P processes:')
    for p in procs:
        if W % p:
            continue
        per = W // p
        cross = sum(v for s, d, v in cells if v >= 0 and s // per != d // per)
        print(f'     P={p:2d} ({per} workers each): {cross / MiB:,.1f} MiB of {total / MiB:,.1f} MiB ({100 * cross / max(total, 1):.0f}%)')
    if unknown:
        print(f'     ({unknown} source-destination cells have unknown bytes and are left out)')


def main():
    path, ranges = sys.argv[1], sys.argv[2]
    procs = [int(p) for p in sys.argv[3:]] or [2, 4]
    batches = [tuple(int(x) for x in r.split('-')) for r in ranges.split(',')]
    for cid, c in sorted(parse(path).items()):
        W = c['workers']
        if not c['ticks']:
            continue
        print(f'circuit {cid}: W={W}; exchanges that moved data: {len({t["ex"] for t in c["ticks"]})}')
        for i, (a, b) in enumerate(batches, 1):
            ts = [t for t in c['ticks'] if a <= t['tick'] <= b]
            if ts:
                print(f'  batch {i} (ticks {a}-{b}):')
                batch_summary(W, ts, i == 1)
        if c['matrices']:
            cross_process(W, c['matrices'], procs)
        print()


if __name__ == '__main__':
    main()
