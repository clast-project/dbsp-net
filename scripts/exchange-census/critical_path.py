"""What a network would add to each tick's critical path (docs/design-distributed.md, I0.2).

Usage: critical_path.py <census file> <tick-times file> [P ...] [--skip=A-B,C,...]

<census file> is a DBSPNET_EXCHANGE_CENSUS file with the dependency graph, per-tick matrices and
step lines (written since I0.2). <tick-times file> is the same run's stderr with
DBSPNET_TICK_TIMES=on: its TICK lines pair, in order, with the census's step lines (whatever the
tick numbers, e.g. after a restore), and a TICK number that does not grow starts a new batch. The
script refuses to price what it cannot: a graph that may miss edges (stream release off, opaque or
unmapped operators, no producers), unknown bytes (typed-path rows), or tick counts that differ. P values are process counts (default 2 3 4), the circuit's workers split evenly.
--skip names exchange ids to treat as elided (they cost nothing and send nothing), to price a
compile-time change such as skipping exchanges whose input is already partitioned on the key.

Link model, per exchange per tick: one-way latency L, plus the bytes the busiest process sends or
receives across the process boundary in that exchange, over bandwidth B (each process has one
full-duplex link). Sender skew is not added: it is already inside today's step time. Independent
exchanges share their processes' links, so a D1(b) tick costs at least its link load, L plus the
whole tick's bytes through the busiest process's link over B: the D1(b) figures are the larger of
that floor and the longest chain. Transfers are not overlapped with compute.

- D1(b), end markers per source: an exchange waits only for the exchanges feeding it, so the tick
  pays the longest chain through the dependency graph. Two variants: `moved`, where only exchanges
  that moved data cost anything (as if an empty exchange were free), and `all`, where every
  exchange that ran pays at least L for its end markers. A third, `all, local skipped`, drops the
  exchanges that never sent a byte off-worker in this run (a compile-time partitioning proof could).
- D1(a), central barrier per exchange: every exchange that ran costs a round trip to the driver
  (2L) plus its transfer, one after another (each worker steps its operators in order).
"""
import collections
import os
import re
import statistics
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from report import parse  # noqa: E402

LATENCIES_US = (25, 250)
BANDWIDTHS = (('1GbE', 125e6), ('10GbE', 1250e6))  # bytes per second
CONDITIONAL = {'range-rank-samples'}  # runs only when a range rank re-splits


def tick_times(path):
    """[(batch, tick, step_ms)] in order; a TICK number that does not grow starts a new batch."""
    out, batch, last = [], 0, None
    for line in open(path):
        m = re.match(r'TICK (\d+) .*step_ms=(\d+)', line)
        if not m:
            continue
        n = int(m.group(1))
        if last is None or n <= last:
            batch += 1
        last = n
        out.append((batch, n, int(m.group(2))))
    return out


def process_bytes(matrix, per):
    """Bytes each process sends and receives across the process boundary; None if any is unknown."""
    W = len(matrix)
    procs = W // per
    send, recv = [0] * procs, [0] * procs
    for s in range(W):
        for d in range(W):
            v = matrix[s][d]
            if s // per == d // per:
                continue
            if v < 0:
                return None
            send[s // per] += v
            recv[d // per] += v
    return send, recv


def longest(order, feeds, weight):
    """Longest weighted path ending anywhere, with its length in nodes of positive weight."""
    best = {}
    for e in order:
        w = weight.get(e, 0.0)
        prev = max((best[p] for p in feeds[e] if p in best), default=(0.0, 0))
        best[e] = (prev[0] + w, prev[1] + (1 if w > 0 else 0))
    return max(best.values(), default=(0.0, 0))


def topo(graph):
    feeds = {e: [p for p in g[2] if p in graph] for e, g in graph.items()}
    order, seen = [], set()

    def visit(e):
        if e in seen:
            return
        seen.add(e)
        for p in feeds[e]:
            visit(p)
        order.append(e)

    for e in sorted(graph):
        visit(e)
    return order, feeds


def static_depth(order, feeds, nodes):
    w = {e: 1.0 for e in nodes}
    return longest(order, feeds, w)[1]


def longest_chain(order, feeds, nodes):
    """The exchanges on one longest chain through `nodes`, upstream first."""
    best, back = {}, {}
    for e in order:
        prev = max(((best[p], p) for p in feeds[e] if p in best), default=((0, 0), None))
        best[e] = (prev[0][0] + (1 if e in nodes else 0), e)
        back[e] = prev[1]
    e = max(best, key=lambda k: best[k][0], default=None)
    chain = []
    while e is not None:
        if e in nodes:
            chain.append(e)
        e = back[e]
    return chain[::-1]


def never_off_worker(graph, matrices):
    """Exchanges that never sent a byte off-worker in this run: no whole-run matrix (they never moved
    anything), or one with known bytes only on the diagonal (input already partitioned on the key).
    A compile-time proof could skip them."""
    local = {e for e in graph if e not in matrices}
    for e, (_, m) in matrices.items():
        if all(v == 0 for s, row in enumerate(m) for d, v in enumerate(row) if s != d):
            local.add(e)
    return local


def main():
    census, times = sys.argv[1], sys.argv[2]
    skipped = set()
    for a in [a for a in sys.argv[3:] if a.startswith('--skip=')]:
        for part in a[len('--skip='):].split(','):
            lo, _, hi = part.partition('-')
            skipped |= set(range(int(lo), int(hi or lo) + 1))
    procs = [int(p) for p in sys.argv[3:] if not p.startswith('--')] or [2, 3, 4]
    steps = tick_times(times)
    if any(p < 2 for p in procs):
        sys.exit('P must be at least 2: one process has no network boundary to price')
    # A circuit whose exchanges never moved data has step lines and a graph but no tick lines; its
    # latency-only cost is still priced.
    circuits = [c for _, c in sorted(parse(census).items()) if c.get('steps') and c.get('graph')]
    if len(circuits) != 1:
        sys.exit(f'expected one parallel circuit with step lines and a graph, found {len(circuits)}')
    c = circuits[0]
    W, graph = c['workers'], c['graph']
    info = dict(kv.split('=', 1) for kv in (c.get('graphinfo') or '').split(',') if '=' in kv)
    if (info.get('release') != 'on' or info.get('opaque') != '0' or info.get('unmapped') != '0'
            or int(info.get('streams_with_producer', '0')) == 0):
        sys.exit(f'the dependency graph may be missing edges ({c.get("graphinfo")}): it needs stream '
                 'release on, no opaque or unmapped operators, and a stepped circuit; not pricing it')
    if skipped:
        print(f'treating {len(skipped & set(graph))} exchanges as elided: {sorted(skipped & set(graph))}')
        c['ticks'] = [t for t in c['ticks'] if t['ex'] not in skipped]
    print(f'W={W}; graph: {c.get("graphinfo")}; {len(graph)} exchanges')
    order, feeds = topo(graph)
    runs_always = {e for e, g in graph.items() if g[0] not in CONDITIONAL and g[1] >= 0 and e not in skipped}
    print(f'static depth (every exchange that always runs): {static_depth(order, feeds, runs_always)}; '
          f'D1(a) count: {len(runs_always)} per tick')
    chain = longest_chain(order, feeds, runs_always)
    print('  one longest chain: ' + ' '.join(f'#{e}:{graph[e][0]}' for e in chain))
    local = never_off_worker(graph, c['matrices']) & runs_always
    skip = runs_always - local
    print(f'  {len(local)} of them never sent a byte off-worker; without those, static depth '
          f'{static_depth(order, feeds, skip)}, D1(a) count {len(skip)}')

    # Tick and step lines carry the same census tick number (both written by ExchangeCensus.EndTick for
    # one tick), so by_tick is keyed alike even when a restored circuit starts past 1; only the census
    # ticks and the stderr TICK lines are paired by order.
    by_tick = collections.defaultdict(dict)
    for t in c['ticks']:
        by_tick[t['tick']][t['ex']] = t
    census_ticks = c.get('steps', [])
    if len(census_ticks) != len(steps):
        sys.exit(f'census has {len(census_ticks)} step lines, tick-times file {len(steps)} TICK lines: '
                 'cannot pair them (a census from before step lines, or not the same run)')
    unknown = [(n, e) for n in census_ticks for e, t in by_tick.get(n, {}).items()
               if 'matrix' not in t or any(v < 0 for row in t['matrix'] for v in row)]
    if unknown:
        sys.exit(f'{len(unknown)} exchange-ticks have unknown bytes (typed-path rows) or no per-tick matrix; '
                 'their transfer cannot be priced')

    rows = []  # per tick: batch, step_ms, depth_moved, {(L, bw, P): (b_moved, b_all, a)}
    for census_tick, (batch, n, step_ms) in zip(census_ticks, steps):
        moved = by_tick.get(census_tick, {})
        ran = runs_always | {e for e in moved}
        depth_moved = static_depth(order, feeds, set(moved))
        costs = {}
        for P in procs:
            if W % P:
                continue
            per = W // P
            xfer, send, recv = {}, [0] * P, [0] * P
            for e, t in moved.items():
                s_e, r_e = process_bytes(t['matrix'], per)
                xfer[e] = max(max(s_e), max(r_e))
                send = [a + b for a, b in zip(send, s_e)]
                recv = [a + b for a, b in zip(recv, r_e)]
            link_bytes = max(max(send), max(recv))
            for L in LATENCIES_US:
                for bw_name, bw in BANDWIDTHS:
                    transfer = {e: b / bw * 1e3 for e, b in xfer.items()}  # ms
                    lat = L / 1e3
                    floor = lat + link_bytes / bw * 1e3 if link_bytes else 0.0
                    w_moved = {e: lat + transfer[e] for e in moved}
                    w_all = {e: lat + transfer.get(e, 0.0) for e in ran}
                    b_moved = max(longest(order, feeds, w_moved)[0], floor)
                    b_all = max(longest(order, feeds, w_all)[0], floor)
                    b_skip = max(longest(order, feeds, {e: w for e, w in w_all.items() if e not in local})[0], floor)
                    a = sum(2 * lat + transfer.get(e, 0.0) for e in ran)
                    costs[(L, bw_name, P)] = (b_moved, b_all, a, sum(transfer.values()), b_skip, floor)
        rows.append((batch, n, step_ms, depth_moved, len(moved), costs))

    for batch in sorted({r[0] for r in rows}):
        br = [r for r in rows if r[0] == batch]
        step = sum(r[2] for r in br)
        depths = [r[3] for r in br]
        counts = [r[4] for r in br]
        print(f'\nbatch {batch}: {len(br)} ticks, step {step} ms ({min(r[2] for r in br)}–{max(r[2] for r in br)} ms/tick); '
              f'exchanges that moved data per tick median {statistics.median(counts):.0f} max {max(counts)}; '
              f'moved-data chain depth median {statistics.median(depths):.0f} max {max(depths)}')
        print(f'  {"L":>6} {"link":>6} {"P":>2} | {"D1(b) moved":>18} {"D1(b) all":>18} {"D1(a)":>18} | '
              f'{"worst tick b-all":>16} {"worst tick a":>12} | xfer sum')
        for key in br[0][5]:
            L, bw_name, P = key
            tot = [sum(r[5][key][k] for r in br) for k in range(6)]
            worst_b = max((r[5][key][1] / max(r[2], 1) for r in br), default=0)
            worst_a = max((r[5][key][2] / max(r[2], 1) for r in br), default=0)
            cells = ' '.join(f'{t:8.1f} ms {100 * t / max(step, 1):5.1f}%' for t in tot[:3])
            print(f'  {L:>4}µs {bw_name:>6} {P:>2} | {cells} | {100 * worst_b:15.1f}% {100 * worst_a:11.1f}% | {tot[3]:8.1f} ms'
                  f' | b-all, local skipped {tot[4]:7.1f} ms {100 * tot[4] / max(step, 1):5.1f}%'
                  f' | link floor {tot[5]:7.1f} ms {100 * tot[5] / max(step, 1):5.1f}%')
        if batch == 1:
            print('  per tick (L=25µs, 10GbE, P=2): tick step_ms moved depth  D1(b)-all ms  D1(a) ms')
            key = (25, '10GbE', 2)
            for r in br:
                if key in r[5]:
                    print(f'    {r[1]:3d} {r[2]:7d} {r[4]:5d} {r[3]:5d} {r[5][key][1]:12.1f} {r[5][key][2]:9.1f}')


if __name__ == '__main__':
    main()
