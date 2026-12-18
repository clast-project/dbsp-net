"""Summarize a DBSPNET_EXCHANGE_CENSUS file. Usage: census_report.py <csv> <batch tick ranges like 1-20,21-29,30-38> [procs...]"""
import sys, collections
path, ranges = sys.argv[1], sys.argv[2]
procs = [int(p) for p in sys.argv[3:]] or [2, 4]
batches = []
for r in ranges.split(','):
    a, b = r.split('-'); batches.append((int(a), int(b)))
ticks, mats, W = [], {}, None
for line in open(path):
    if line.startswith('#'): continue
    f = line.rstrip('\n').split(',')
    if f[0] == 'circuit': W = int(f[2].split('=')[1])
    elif f[0] == 'tick':
        ticks.append(dict(tick=int(f[2]), ex=int(f[3]), label=f[4], rows=int(f[5]), bytes=int(f[6]),
                          lrows=int(f[7]), lbytes=int(f[8]), maxdst=int(f[9]), maxsrc=int(f[10])))
    elif f[0] == 'matrix':
        mats[int(f[2])] = (f[3], [[int(x) for x in row.split(' ')] for row in f[4].split(';')])
MiB = 1 << 20
print(f'W={W}; exchanges that moved rows: {len({t["ex"] for t in ticks})}')
for i, (a, b) in enumerate(batches, 1):
    ts = [t for t in ticks if a <= t['tick'] <= b]
    rows = sum(t['rows'] for t in ts); byt = sum(t['bytes'] for t in ts); local = sum(t['lbytes'] for t in ts)
    per_tick = collections.Counter(t['tick'] for t in ts)
    worst = max((t['maxdst'] for t in ts), default=0)
    print(f'\nbatch {i} (ticks {a}-{b}): {rows:,} rows, {byt/MiB:,.1f} MiB sent, {(byt-local)/MiB:,.1f} MiB off-worker '
          f'({100*(byt-local)/max(byt,1):.0f}%); exchanges/tick max {max(per_tick.values(), default=0)}, '
          f'median {sorted(per_tick.values())[len(per_tick)//2] if per_tick else 0}; worst single-destination load in one exchange-tick {worst/MiB:.1f} MiB')
    bylabel = collections.defaultdict(lambda: [0, 0, 0])
    for t in ts:
        e = bylabel[t['label']]; e[0] += 1; e[1] += t['rows']; e[2] += t['bytes'] - t['lbytes']
    for lab, (n, r, by) in sorted(bylabel.items(), key=lambda kv: -kv[1][2]):
        print(f'   {lab:22s} {n:5d} exchange-ticks {r:>13,} rows {by/MiB:10.1f} MiB off-worker')
    if i == 1:
        tops = collections.defaultdict(lambda: [None, 0, 0])
        for t in ts:
            e = tops[t['ex']]; e[0] = t['label']; e[1] += t['bytes'] - t['lbytes']; e[2] = max(e[2], t['maxdst'] * W / max(t['bytes'], 1))
        print('   top exchanges by off-worker bytes (skew = max destination / mean):')
        for ex, (lab, by, sk) in sorted(tops.items(), key=lambda kv: -kv[1][1])[:8]:
            print(f'     #{ex:<4d} {lab:20s} {by/MiB:9.1f} MiB  skew {sk:4.1f}')
print('\nwhole run, bytes crossing a process boundary if W workers are split evenly over P processes:')
total = sum(sum(map(sum, m)) for _, m in mats.values())
for p in procs:
    if W % p: continue
    per = W // p
    cross = sum(m[s][d] for _, m in mats.values() for s in range(W) for d in range(W) if s // per != d // per)
    print(f'   P={p:2d} ({per} workers each): {cross/MiB:,.1f} MiB of {total/MiB:,.1f} MiB ({100*cross/max(total,1):.0f}%)')
