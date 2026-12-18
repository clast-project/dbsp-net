"""Re-price a census with measured encodings (docs/design-distributed.md, I3.1, §6.3).

Usage: scale.py <census file> <sizes.csv> <variant> <output census file>

<sizes.csv> is what `DbspNet.Benchmarks exchangecodec` writes from a DBSPNET_EXCHANGE_CAPTURE of the
same workload: per tick and exchange, the census estimate of the captured buckets and their encoded
bytes under each codec variant (block, block+lz4, block+zstd, arrow, ...). A ratio is encoded bytes
over estimate. Each tick line of an exchange is multiplied by that exchange's ratio in the same tick
(ratios vary a lot by tick: an incremental tick's small buckets carry relatively more header), else
by the exchange's whole-run ratio, else its label's (exchange kind), else the overall ratio; the
script says how many bytes each fallback covered. Whole-run matrices take the whole-run ratios.
Ticks pair by order (the n-th step line with the capture's n-th tick); the census may come from a
different run of the same workload (one without the capture, whose step times are not inflated),
and the script refuses one whose tick numbers differ. The output feeds critical_path.py and
report.py unchanged. The census must hold one circuit (the capture names exchanges by id only).
"""
import collections
import csv
import sys


def ratios(path, variant):
    tick_est = collections.Counter()
    tick_enc = collections.Counter()
    ticks = {}  # capture tick ordinal -> tick number
    est = collections.Counter()
    enc = collections.Counter()
    by_label_est = collections.Counter()
    by_label_enc = collections.Counter()
    labels = {}
    with open(path) as f:
        for row in csv.DictReader(f):
            if variant not in row:
                sys.exit(f'{path} has no variant {variant!r}; it has {", ".join(list(row)[7:])}')
            ex, e, b = int(row['exchange']), int(row['estimate']), int(row[variant])
            if e < 0:
                continue
            o = int(row['ordinal'])
            ticks[o] = int(row['tick'])
            tick_est[o, ex] += e
            tick_enc[o, ex] += b
            est[ex] += e
            enc[ex] += b
            by_label_est[row['label']] += e
            by_label_enc[row['label']] += b
            labels[ex] = row['label']
    per_ex = {ex: enc[ex] / est[ex] for ex in est if est[ex] > 0}
    per_label = {lb: by_label_enc[lb] / by_label_est[lb] for lb in by_label_est if by_label_est[lb] > 0}
    per_tick = {k: tick_enc[k] / tick_est[k] for k in tick_est if tick_est[k] > 0}
    overall = sum(enc.values()) / sum(est.values())
    return per_tick, per_ex, per_label, overall, ticks


def scale_cells(text, r):
    return ';'.join(' '.join(x if x == '-1' else str(round(int(x) * r)) for x in row.split(' '))
                    for row in text.split(';'))


def main():
    census, sizes, variant, out = sys.argv[1:5]
    per_tick, per_ex, per_label, overall, ticks = ratios(sizes, variant)
    circuits = {line.split(',')[1] for line in open(census) if line.startswith('circuit,')}
    if len(circuits) != 1:
        sys.exit(f'{census} holds {len(circuits)} circuits; the capture names exchanges by id only')
    steps = [int(line.split(',')[2]) for line in open(census) if line.startswith('step,')]
    ordinal = {t: i for i, t in enumerate(steps)}
    bad = [o for o, t in ticks.items() if o >= len(steps) or steps[o] != t]
    if bad:
        sys.exit(f'{census} and {sizes} disagree on ticks (capture ordinal {bad[0]}): not the same workload')

    source = collections.Counter()  # bytes (estimate) priced by: exchange, label or overall
    lines = []
    for line in open(census):
        f = line.rstrip('\n').split(',')
        if f[0] in ('tick', 'matrix'):
            ex, label = int(f[3] if f[0] == 'tick' else f[2]), f[4] if f[0] == 'tick' else f[3]
            o = ordinal.get(int(f[2])) if f[0] == 'tick' else None
            if (o, ex) in per_tick:
                r, how = per_tick[o, ex], 'tick'
            elif ex in per_ex:
                r, how = per_ex[ex], 'exchange'
            elif label in per_label:
                r, how = per_label[label], 'label'
            else:
                r, how = overall, 'overall'
            if f[0] == 'tick':
                if int(f[6]) >= 0:
                    source[how] += int(f[6])
                for i in (6, 8, 9, 10, 11):
                    if int(f[i]) >= 0:
                        f[i] = str(round(int(f[i]) * r))
                if len(f) > 12:
                    f[12] = scale_cells(f[12], r)
            else:
                f[4] = scale_cells(f[4], r)
            line = ','.join(f) + '\n'
        lines.append(line)
    with open(out, 'w') as o:
        o.writelines(lines)
    total = sum(source.values()) or 1
    print(f'{variant}: overall ratio {overall:.3f}; estimate bytes priced by '
          + ', '.join(f'{how} {n:,} ({100 * n / total:.3f}%)' for how, n in source.most_common()))


if __name__ == '__main__':
    main()
