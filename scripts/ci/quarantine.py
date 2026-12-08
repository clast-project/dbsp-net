#!/usr/bin/env python3
# Copyright (c) clast-project. All rights reserved.
# Licensed under the MIT License. See LICENSE in the project root for license information.
"""List the quarantined tests: every [Trait("Flaky", "#NN")] under tests/ (docs/ci.md, "Flaky tests").

A quarantined test is left out of the gating runs by the filter `Flaky!~#` and run alone by the nightly
`quarantined` job (`Flaky~#`). The trait's value must name the test's issue as `#NN`; anything else
fails this script, so a test can't be quarantined without a paper trail.

  quarantine.py            print the list (for the CI log and step summary); exit 1 on a malformed trait
  quarantine.py --json     print {"Namespace.Class.Method": NN, ...} for report_test_failures.py
  quarantine.py --count    print how many tests are quarantined
"""
import json
import os
import re
import sys

ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "tests")
# Matched on comment-free source, so a Trait split across lines or grouped with other attributes
# ([Fact, Trait("Flaky", "#42")]) is found, and a commented-out one is not.
TRAIT = re.compile(r'\bTrait(?:Attribute)?\s*\(\s*"Flaky"\s*,\s*"([^"]*)"\s*\)')
FLAKY = re.compile(r'"Flaky"')
NAMESPACE = re.compile(r"\bnamespace\s+([\w.]+)")
CLASS = re.compile(r"\b(?:class|record|struct)\s+(\w+)")
METHOD = re.compile(r"\b(?:public|internal|private|protected)\s+(?:static\s+)?(?:async\s+)?[\w<>\[\],.? ]+?\s+(\w+)\s*\(")


def strip(text):
    """(code, skeleton): code has comments blanked; skeleton also blanks string and char literal
    contents. Both keep every offset and newline, so positions and line numbers carry over."""
    code, skel = list(text), list(text)
    i, n = 0, len(text)

    def blank(buf, a, b):
        for k in range(a, b):
            if buf[k] != "\n":
                buf[k] = " "

    while i < n:
        c = text[i]
        if text.startswith("//", i):
            j = text.find("\n", i)
            j = n if j < 0 else j
            blank(code, i, j); blank(skel, i, j); i = j
        elif text.startswith("/*", i):
            j = text.find("*/", i + 2)
            j = n if j < 0 else j + 2
            blank(code, i, j); blank(skel, i, j); i = j
        elif c == '"' and text.startswith('"""', i):  # raw string: closes on as many quotes
            q = len(text[i:]) - len(text[i:].lstrip('"'))
            j = text.find('"' * q, i + q)
            j = n if j < 0 else j + q
            blank(skel, i + q, j - q); i = j
        elif c == '"':
            verbatim = i > 0 and text[i - 1] == "@" or i > 1 and text[i - 2:i] in ("@$", "$@")
            j = i + 1
            while j < n:
                if verbatim and text.startswith('""', j):
                    j += 2
                elif not verbatim and text[j] == "\\":
                    j += 2
                elif text[j] == '"':
                    break
                else:
                    j += 1
            blank(skel, i + 1, j); i = j + 1
        elif c == "'":
            j = i + 1
            while j < n and text[j] != "'" and text[j] != "\n":
                j += 2 if text[j] == "\\" else 1
            blank(skel, i + 1, j); i = j + 1
        else:
            i += 1
    return "".join(code), "".join(skel)


def classes_at(skel, offset):
    """The class nesting (Outer+Inner) at offset, from class declarations and braces."""
    stack, depth, pending = [], 0, None
    for m in re.finditer(r"\b(?:class|record|struct)\s+(\w+)|[{};]", skel[:offset]):
        t = m.group(0)
        if m.group(1):
            pending = m.group(1)
        elif t == "{":
            if pending:
                stack.append((pending, depth))
                pending = None
            depth += 1
        elif t == "}":
            depth -= 1
            while stack and stack[-1][1] >= depth:
                stack.pop()
        else:
            pending = None  # `record R(int X);` has no body
    return [c for c, _ in stack]


def scan():
    """Yield (file, line, namespace, class, member, value): member is None for a class-level trait.
    A "Flaky" literal that isn't a Trait("Flaky", "...") yields value None (unsupported)."""
    for dirpath, dirnames, filenames in os.walk(ROOT):
        dirnames[:] = [d for d in dirnames if d not in ("bin", "obj")]
        for name in sorted(filenames):
            if not name.endswith(".cs"):
                continue
            path = os.path.join(dirpath, name)
            with open(path, encoding="utf-8") as f:
                text = f.read()
            code, skel = strip(text)
            rel = os.path.relpath(path, os.path.join(ROOT, ".."))
            matched = set()
            for m in TRAIT.finditer(code):
                if skel[m.start()] != "T":
                    continue  # text inside a string literal, not an attribute
                matched.add(code.index('"Flaky"', m.start()))
                ns = ([n.group(1) for n in NAMESPACE.finditer(skel[:m.start()])] or [""])[-1]
                # The declaration the attribute sits on: the first class or method after it, on the same
                # line or a later one.
                rest = skel[m.end():]
                c, mm = CLASS.search(rest), METHOD.search(rest)
                outer = classes_at(skel, m.start())
                if c and (not mm or c.start() < mm.start()):
                    owner, member = "+".join([*outer, c.group(1)]), None
                else:
                    owner, member = "+".join(outer), mm.group(1) if mm else None
                yield rel, code.count("\n", 0, m.start()) + 1, ns, owner, member, m.group(1)
            for f in FLAKY.finditer(code):
                # A "Flaky" literal of its own (both quotes survive in the skeleton), not text in a string.
                real = skel[f.start()] == '"' and skel[f.end() - 1] == '"'
                if real and f.start() not in matched:
                    yield rel, code.count("\n", 0, f.start()) + 1, "", "", None, None


def main():
    entries = list(scan())
    bad = [e for e in entries if e[5] is None or not re.fullmatch(r"#[1-9]\d*", e[5])]
    for file, line, _, _, _, value in bad:
        why = (f"Flaky trait value '{value}' must name its issue as #NN" if value is not None else
               'a "Flaky" literal that isn\'t Trait("Flaky", "#NN"): write the trait in that form')
        print(f"::error file={file},line={line}::{why}", file=sys.stderr)

    def name(e):
        return ".".join(p for p in (e[2], e[3], e[4]) if p)

    if "--json" in sys.argv:
        print(json.dumps({name(e): int(e[5][1:]) for e in entries if e not in bad}, sort_keys=True))
    elif "--count" in sys.argv:
        print(len(entries))
    else:
        if not entries:
            print("Quarantined tests: none.")
        else:
            print(f"Quarantined tests ({len(entries)}), excluded by the filter Flaky!~# :")
            for e in entries:
                scope = "" if e[4] else " (whole class)"
                print(f"  {e[5] or '?':>6}  {name(e)}{scope}  [{e[0]}:{e[1]}]")
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
