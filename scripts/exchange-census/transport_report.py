#!/usr/bin/env python3
"""Summarize `DbspNet.Benchmarks exchangecodec` results across jobs (docs/design-distributed.md §6.4).

Usage: transport_report.py [--by-cpu] <dir> [<dir> ...]

Each <dir> is one result directory (holding loopback.csv and, unless --loopback-only was given,
timing.csv), or a directory of them (the probe workflow's downloaded artifacts). Results are grouped
by the arch in a directory's runner.txt (the probe writes one), or else by the <dir> argument's name,
so local runs can be put beside CI's: `transport_report.py results m4`. With --by-cpu, CI groups are
split further by the CPU model in runner.txt (hosted runners of one label draw several models).

For each group and arm: the median over jobs of each job's median, the spread of job medians
(min-max), and the min-max over every run of every job. Wall ns/row and estimate MB/s come from
seconds; CPU is the process's user+system time over the arm; allocation is every thread's.
"""

import csv
import statistics
import sys
from collections import defaultdict
from pathlib import Path


def result_dirs(root: Path):
    if (root / "loopback.csv").exists():
        yield root
        return
    for d in sorted(p for p in root.rglob("loopback.csv")):
        yield d.parent


def group_of(result: Path, arg: Path, by_cpu: bool) -> str:
    runner = result / "runner.txt"
    if not runner.exists():
        return arg.name
    text = runner.read_text()
    arch = next((t[len("arch="):] for t in text.split() if t.startswith("arch=")), arg.name)
    if by_cpu:
        model = next((line.split(":", 1)[1].strip() for line in text.splitlines() if line.startswith("Model name")), "?")
        return f"{arch} {model}"
    return arch


def spread(job_medians, all_runs, fmt="{:,.1f}"):
    med = statistics.median(job_medians)
    lo, hi = min(job_medians), max(job_medians)
    rlo, rhi = min(all_runs), max(all_runs)
    return f"{fmt.format(med)} [{fmt.format(lo)}–{fmt.format(hi)}] ({fmt.format(rlo)}–{fmt.format(rhi)})"


def main(argv):
    by_cpu = "--by-cpu" in argv
    argv = [a for a in argv if a != "--by-cpu"]
    if not argv:
        print(__doc__, file=sys.stderr)
        return 2

    # group -> arm -> list of per-job run lists
    loop = defaultdict(lambda: defaultdict(list))
    codec = defaultdict(lambda: defaultdict(list))
    jobs = defaultdict(int)
    order = []
    for arg in map(Path, argv):
        for result in result_dirs(arg):
            group = group_of(result, arg, by_cpu)
            jobs[group] += 1
            runs = defaultdict(list)
            with open(result / "loopback.csv", newline="") as f:
                for row in csv.DictReader(f):
                    if row["arm"] not in order:
                        order.append(row["arm"])
                    runs[row["arm"]].append(row)
            for arm, rows in runs.items():
                loop[group][arm].append(rows)
            timing = result / "timing.csv"
            if timing.exists():
                per = defaultdict(list)
                with open(timing, newline="") as f:
                    for row in csv.DictReader(f):
                        if row["class"] == "all":
                            per[row["variant"]].append(row)
                for variant, rows in per.items():
                    codec[group][variant].append(rows)

    for group in sorted(loop):
        print(f"## {group}: {jobs[group]} job(s)")
        print()
        print("median of job medians [min–max of job medians] (min–max of all runs)")
        print()
        print("| arm | wall ns/row | est MB/s | CPU ns/row | alloc B/row |")
        print("|---|---|---|---|---|")
        for arm in order:
            if arm not in loop[group]:
                continue
            # Each run by its own rows and estimate: captures in one group need not be the same size.
            per_job = loop[group][arm]
            wall = [[float(r["seconds"]) * 1e9 / int(r["rows"]) for r in job] for job in per_job]
            cpu = [[float(r["cpu_seconds"]) * 1e9 / int(r["rows"]) for r in job] for job in per_job]
            alloc = [[int(r["allocated_bytes"]) / int(r["rows"]) for r in job] for job in per_job]
            mbs = [[int(r["estimate"]) / float(r["seconds"]) / 1e6 for r in job] for job in per_job]
            cells = [
                spread([statistics.median(j) for j in x], [v for j in x for v in j], fmt)
                for x, fmt in ((wall, "{:,.1f}"), (mbs, "{:,.0f}"), (cpu, "{:,.0f}"), (alloc, "{:,.0f}"))
            ]
            print(f"| {arm} | " + " | ".join(cells) + " |")
        print()
        if group in codec:
            print("codec, one core, all buckets:")
            print()
            print("| codec | encode ns/row | decode ns/row |")
            print("|---|---|---|")
            for variant, per_job in codec[group].items():
                enc = [[float(r["encode_ns"]) / int(r["rows"]) for r in job] for job in per_job]
                dec = [[float(r["decode_ns"]) / int(r["rows"]) for r in job] for job in per_job]
                e = spread([statistics.median(j) for j in enc], [v for j in enc for v in j])
                d = spread([statistics.median(j) for j in dec], [v for j in dec for v in j])
                print(f"| {variant} | {e} | {d} |")
            print()
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
