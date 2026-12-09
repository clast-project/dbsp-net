#!/usr/bin/env python3
"""Cut the vendored PR slice of the sqllogictest corpus (tests/DbspNet.Tests/EndToEnd/SqlLogicTest/corpus).

    python3 -I scripts/sqllogictest/slice.py "$(scripts/sqllogictest/fetch.sh)"

Each file in SLICE is copied whole, or cut before its (N+1)th query record (a cut falls on a record
boundary, so the file stays valid), and gzipped deterministically. The corpus's LICENSE and NOTICE go
beside it. Re-cutting the slice moves the baseline: rerun the gate and review baseline.txt's diff.
"""
import gzip
import os
import shutil
import sys

# (file, the queries kept; None keeps the file whole)
SLICE = [
    ("select1.test", None),
    ("select2.test", None),
    ("select3.test", None),
    ("select4.test", 500),
    ("random/aggregates/slt_good_0.test", 1000),
    ("random/expr/slt_good_0.test", 1000),
    ("random/groupby/slt_good_0.test", 1000),
    ("random/select/slt_good_0.test", 1000),
    ("index/between/10/slt_good_0.test", 1000),
    ("index/commute/10/slt_good_0.test", 1000),
    ("index/delete/10/slt_good_0.test", 1000),
    ("index/in/10/slt_good_0.test", 1000),
    ("index/orderby/10/slt_good_0.test", 1000),
    ("index/orderby_nosort/10/slt_good_0.test", 1000),
    ("index/random/10/slt_good_0.test", 1000),
    ("index/view/10/slt_good_1.test", 1000),
]


def cut(lines, keep):
    """The lines up to the record holding the (keep+1)th query header."""
    if keep is None:
        return lines
    queries = 0
    start = 0  # first line of the current record
    for i, line in enumerate(lines):
        if line.strip() == "":
            start = i + 1
            continue
        if line.startswith("query "):
            queries += 1
            if queries > keep:
                return lines[:start]
    return lines


def main(corpus, out):
    root = os.path.dirname(os.path.abspath(corpus.rstrip("/")))
    os.makedirs(out, exist_ok=True)
    for name, keep in SLICE:
        with open(os.path.join(corpus, name), encoding="utf-8") as f:
            lines = f.read().split("\n")
        text = "\n".join(cut(lines, keep)).rstrip("\n") + "\n"
        target = os.path.join(out, name + ".gz")
        os.makedirs(os.path.dirname(target), exist_ok=True)
        with open(target, "wb") as raw:
            with gzip.GzipFile(filename="", mode="wb", fileobj=raw, mtime=0, compresslevel=9) as gz:
                gz.write(text.encode("utf-8"))
    for meta in ("LICENSE", "NOTICE"):
        shutil.copyfile(os.path.join(root, "META-INF", meta), os.path.join(out, meta))


if __name__ == "__main__":
    here = os.path.dirname(os.path.abspath(__file__))
    default_out = os.path.join(here, "..", "..", "tests", "DbspNet.Tests", "EndToEnd", "SqlLogicTest", "corpus")
    main(sys.argv[1], sys.argv[2] if len(sys.argv) > 2 else os.path.normpath(default_out))
