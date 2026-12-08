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
TRAIT = re.compile(r'\[\s*(?:Xunit\.)?Trait\s*\(\s*"Flaky"\s*,\s*"([^"]*)"\s*\)\s*\]')
NAMESPACE = re.compile(r"^\s*namespace\s+([\w.]+)")
CLASS = re.compile(r"\bclass\s+(\w+)")
METHOD = re.compile(r"\b(?:public|internal|private|protected)\s+(?:static\s+)?(?:async\s+)?[\w<>\[\],.? ]+?\s+(\w+)\s*\(")


def scan():
    """Yield (file, line, namespace, class, member, value): member is None for a class-level trait."""
    for dirpath, dirnames, filenames in os.walk(ROOT):
        dirnames[:] = [d for d in dirnames if d not in ("bin", "obj")]
        for name in sorted(filenames):
            if not name.endswith(".cs"):
                continue
            path = os.path.join(dirpath, name)
            with open(path, encoding="utf-8") as f:
                lines = f.readlines()
            ns, classes, depth = "", [], 0  # classes: (name, brace depth outside it)
            for i, line in enumerate(lines):
                code = re.sub(r'"(?:[^"\\]|\\.)*"', '""', line.split("//", 1)[0])
                if m := NAMESPACE.match(code):
                    ns = m.group(1)
                if m := CLASS.search(code):
                    classes.append((m.group(1), depth))
                depth += code.count("{") - code.count("}")
                while "}" in code and classes and depth <= classes[-1][1]:
                    classes.pop()
                cls = "+".join(c[0] for c in classes)
                m = TRAIT.search(line)
                if not m:
                    continue
                # The declaration the trait sits on: the next line that declares a method or a class.
                member, owner = None, cls
                for nxt in lines[i + 1:]:
                    if c := CLASS.search(nxt):
                        owner = "+".join([*cls.split("+"), c.group(1)]) if cls else c.group(1)
                        break
                    if mm := METHOD.search(nxt):
                        member = mm.group(1)
                        break
                yield os.path.relpath(path, os.path.join(ROOT, "..")), i + 1, ns, owner, member, m.group(1)


def main():
    entries = list(scan())
    bad = [e for e in entries if not re.fullmatch(r"#[1-9]\d*", e[5])]
    for file, line, _, _, _, value in bad:
        print(f"::error file={file},line={line}::Flaky trait value '{value}' must name its issue as #NN", file=sys.stderr)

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
                print(f"  {e[5]:>6}  {name(e)}{scope}  [{e[0]}:{e[1]}]")
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
