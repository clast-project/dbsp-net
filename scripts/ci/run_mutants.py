#!/usr/bin/env python3
# Copyright (c) clast-project. All rights reserved.
# Licensed under the MIT License. See LICENSE in the project root for license information.
"""Scheduled mutation testing (docs/ci.md, "Mutation testing"; docs/design-robustness.md, Phase 1).

  run_mutants.py [--check] [--only ID]... [--shard I/N] [--out DIR] [--config C]
                 [--confirm-limit N] [--file-issues] [--dry-run] [--changed PATHS] [LIST ...]
  run_mutants.py --file-issues-from RESULTS_JSON... [--dry-run]

Each LIST is a TOML file of [[mutant]] entries (default: every tests/mutants/*.toml). A mutant is one
exact text replacement in one source file:

  [[mutant]]
  id      = "join-residual-negated"           # unique, kebab-case; the issue title uses it
  file    = "src/DbspNet.Core/.../IncrementalJoinCore.cs"
  find    = "return residual(row);"           # exact text; must occur `count` times (default 1)
  replace = "return !residual(row);"          # every occurrence is replaced
  count   = 1                                 # optional
  tests   = "FullyQualifiedName~JoinResidual"  # the dotnet test filter that should kill it
  expect  = "killed"                          # killed | equivalent | open
  reason  = "..."                             # required unless expect = killed
  issue   = 23                                # optional: the issue an `open` mutant waits on
  timeout = 600                               # optional: seconds for its test run (a hang = killed)
  canary  = true                              # canaries only, with expect = killed | survives

--only takes one id and repeats (--only a --only b); the canaries always run.
--check only validates the lists (fields, unique ids, every `find` present `count` times): no dotnet.
--changed PATHS (a file of repo-relative paths, one per line: a PR's changes) picks the lists when none
is named: the lists among them, plus the canaries.

A run:
  1. Rebuilds clean (--no-incremental) and records each engine assembly's hash. Builds are
     deterministic, so a hash says which source a binary came from. Then the union of every
     mutant's filter must pass on the pristine code, or the run is invalid.
  2. Runs the canaries (canary = true). Each must come out as it expects (one killed, one that
     survives because its filter can't reach it), or the run is invalid: the runner can't tell a
     survivor from a kill.
  3. For each mutant: apply it; build (incremental); its assembly's hash must change (else rebuild
     with --no-incremental; still unchanged = a list error), and so must its hash without debug
     identifiers (PDB id, MVID, timestamps: a whitespace edit changes only those), or it is a no-op;
     run its filter; restore the file and touch it; rebuild; every hash must be back to pristine (else
     the run aborts: a stale binary would score every later mutant wrongly).
  4. A mutant that `expect = "killed"` and survives its filter reruns the whole suite (Flaky!~#).
     The tests that fail there rerun on the pristine build; one failing there too didn't kill it.
     Killed by the rest = its filter is too narrow (a warning). Survived = a SURVIVOR; a coverage run of
     the whole suite on the pristine code then says whether any test reaches the mutated lines
     (a survivor nothing reaches needs a test that gets there; one that is reached needs an assertion).

Exit status: 0 clean; 1 a survivor or a list error; 2 usage or a malformed list (refused before
anything builds); 3 an invalid run (pristine red, canary wrong, a restore that didn't restore,
interrupted by Ctrl-C or SIGTERM: what was scored is still written). Results go to --out (results.json, summary.md, logs/), and the
summary to $GITHUB_STEP_SUMMARY too. --file-issues opens or comments on one issue per finding
(label mutation-survivor, title "Surviving mutant: <id>" or "Mutant list entry broken: <id>");
--file-issues-from does the same from earlier runs' results.json files (the workflow files issues in a
separate job, the only one with issues: write), one per --shard I/N run, each recording its shard. An
invalid run files nothing: it has no findings. A shard that is invalid (a time limit is an interrupt)
or has no results.json at all is reported, and makes --file-issues-from exit 3 once the valid shards'
findings are filed.
"""
import contextlib
import glob
import hashlib
import json
import os
import re
import shutil
import signal
import struct
import subprocess
import sys
import time
import tomllib
import xml.etree.ElementTree as ET

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
TEST_PROJECT = "tests/DbspNet.Tests"
SUITE_FILTER = "Flaky!~#"
EXPECTS = {"killed", "equivalent", "open"}
CANARY_EXPECTS = {"killed", "survives"}
LABEL = "mutation-survivor"

# Outcomes of one mutant.
KILLED = "killed"
SURVIVED = "survived"                      # survived its filter and, if confirmed, the whole suite
KILLED_OUTSIDE = "killed-outside-filter"   # survived its filter, killed by the whole suite
UNCONFIRMED = "survived-unconfirmed"       # survived its filter; past --confirm-limit, not confirmed
STALE_PATTERN = "stale-pattern"            # `find` no longer occurs `count` times
BUILD_FAILED = "build-failed"
NO_OP = "no-op"                            # the mutated assembly is byte-identical to pristine
FILTER_EMPTY = "filter-empty"              # its filter runs no test
LIST_ERRORS = {STALE_PATTERN, BUILD_FAILED, NO_OP, FILTER_EMPTY}


class InvalidRun(Exception):
    """The run can't be scored: pristine tests fail, a canary is wrong, or a restore didn't restore."""


# ---------------------------------------------------------------------------------------------
# The list


def load_lists(paths):
    """[mutant dict] from the TOML files, each with `list` (its file) set, in file order."""
    mutants = []
    for path in paths:
        with open(path, "rb") as f:
            data = tomllib.load(f)
        unknown = set(data) - {"mutant"}
        if unknown:
            raise ValueError(f"{path}: unknown top-level key(s) {sorted(unknown)}")
        for m in data.get("mutant", []):
            m = dict(m)
            m["list"] = os.path.relpath(path, ROOT) if os.path.isabs(path) else path
            mutants.append(m)
    return mutants


FIELDS = {"id", "file", "find", "replace", "count", "tests", "expect", "reason", "issue", "timeout", "canary", "list"}


def positive_int(value):
    return isinstance(value, int) and not isinstance(value, bool) and value > 0


def check(mutants, root, patterns=True):
    """List errors as strings (empty = valid): fields, unique ids, and (with patterns) each `find`
    present `count` times. A run refuses the list on any error but a pattern's: a typo such as
    expect = "killled" must not become an exemption. A stale pattern is scored and reported instead."""
    errors, seen = [], set()
    for m in mutants:
        where = f"{m.get('list', '?')}: {m.get('id', '<no id>')}"
        for key in ("id", "file", "find", "replace", "tests", "expect"):
            if not isinstance(m.get(key), str) or (key != "replace" and not m.get(key)):
                errors.append(f"{where}: `{key}` must be a non-empty string" if key != "replace"
                              else f"{where}: `replace` must be a string")
        extra = set(m) - FIELDS
        if extra:
            errors.append(f"{where}: unknown field(s) {sorted(extra)}")
        if not isinstance(m.get("id"), str):
            continue
        if not re.fullmatch(r"[a-z0-9]+(-[a-z0-9]+)*", m["id"]):
            errors.append(f"{where}: id must be kebab-case")
        if m["id"] in seen:
            errors.append(f"{where}: duplicate id")
        seen.add(m["id"])
        canary = m.get("canary", False)
        if not isinstance(canary, bool):
            errors.append(f"{where}: canary must be true or false")
            canary = False
        allowed = CANARY_EXPECTS if canary else EXPECTS
        if m.get("expect") not in allowed:
            errors.append(f"{where}: expect must be one of {sorted(allowed)}")
        if "reason" in m and not isinstance(m["reason"], str):
            errors.append(f"{where}: reason must be a string")
        elif not canary and m.get("expect") in ("equivalent", "open") and not m.get("reason", "").strip():
            errors.append(f"{where}: expect = {m['expect']} needs a `reason`")
        if "issue" in m and not positive_int(m["issue"]):
            errors.append(f"{where}: issue must be an issue number (a positive integer)")
        elif m.get("expect") == "open" and "issue" not in m:
            errors.append(f"{where}: expect = open needs the `issue` it waits on")
        if "timeout" in m and not positive_int(m["timeout"]):
            errors.append(f"{where}: timeout must be a positive integer (seconds)")
        count = m.get("count", 1)
        if not positive_int(count):
            errors.append(f"{where}: count must be a positive integer")
        if not isinstance(m.get("file"), str) or not isinstance(m.get("find"), str):
            continue
        if m["find"] == m.get("replace"):
            errors.append(f"{where}: replace is the same as find")
        # The file is checked on every run, not only with patterns: a typo must not reach the scoring.
        parts = os.path.normpath(m["file"]).replace("\\", "/").split("/")
        if os.path.isabs(m["file"]) or parts[0] not in ("src", "tests") or len(parts) < 3 or ".." in parts:
            errors.append(f"{where}: file must be a path under src/<Project>/ or tests/<Project>/")
            continue
        path = os.path.join(root, m["file"])
        if not os.path.isfile(path):
            errors.append(f"{where}: no file {m['file']}")
            continue
        if not patterns or not positive_int(count):
            continue
        found = read_text(path).count(m["find"])
        if found != count:
            errors.append(f"{where}: `find` occurs {found} time(s) in {m['file']}, expected {count}")
    return errors


def read_text(path):
    with open(path, encoding="utf-8", newline="") as f:
        return f.read()


def write_text(path, text):
    with open(path, "w", encoding="utf-8", newline="") as f:
        f.write(text)


def mutated_lines(text, find):
    """1-based line numbers the occurrences of `find` span in `text` (the pristine file)."""
    lines, start = [], 0
    while (i := text.find(find, start)) >= 0:
        first = text.count("\n", 0, i) + 1
        lines.extend(range(first, first + max(1, find.count("\n") + (0 if find.endswith("\n") else 1))))
        start = i + len(find)
    return sorted(set(lines))


# ---------------------------------------------------------------------------------------------
# The toolchain: dotnet build/test and the assemblies' hashes. Tests replace it with a fake.


def run_cmd(args, cwd, timeout):
    """(exit code, output). On timeout the whole process group is killed and the code is 124."""
    p = subprocess.Popen(args, cwd=cwd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
                         start_new_session=True)
    try:
        out, _ = p.communicate(timeout=timeout)
        return p.returncode, out
    except subprocess.TimeoutExpired:
        try:
            os.killpg(p.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        out, _ = p.communicate()
        return 124, (out or "") + f"\n[run_mutants] timed out after {timeout} s; process group killed\n"
    except BaseException:
        # Ctrl-C or SIGTERM (KeyboardInterrupt): kill and reap the build or test before the caller
        # restores the mutated file, so nothing still running can race the restore or outlive us.
        try:
            os.killpg(p.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        p.communicate()  # reap it and close the pipe
        raise


class DotnetToolchain:
    def __init__(self, root, config):
        self.root, self.config = root, config
        self.bin = os.path.join(root, TEST_PROJECT, "bin", config, "net10.0")

    def build(self, no_incremental=False):
        args = ["dotnet", "build", TEST_PROJECT, "-c", self.config, "--nologo"]
        # The release stamp says whether the source is clean (DbspNet.Persistence.csproj), and a mutant
        # makes it dirty: unpinned, every mutant would change DbspNet.Persistence.dll, whatever it mutates,
        # and a no-op mutant there would not be seen as one.
        args.append("-p:DbspNetCommit=mutants")
        if no_incremental:
            args.append("--no-incremental")
        return run_cmd(args, self.root, 1800)

    def test(self, test_filter, timeout, coverage_dir=None):
        """(exit code, output, tests run or None)."""
        args = ["dotnet", "test", TEST_PROJECT, "-c", self.config, "--no-build", "--nologo",
                "--filter", test_filter]
        if coverage_dir:
            args += ["--collect", "XPlat Code Coverage", "--results-directory", coverage_dir]
        code, out = run_cmd(args, self.root, timeout)
        return code, out, tests_run(out)

    def assembly_for(self, source_file):
        """The output assembly a source file compiles into (src/<Project>/... -> <Project>.dll)."""
        parts = source_file.replace("\\", "/").split("/")
        if len(parts) > 2 and parts[0] in ("src", "tests"):
            return os.path.join(self.bin, parts[1] + ".dll")
        raise ValueError(f"{source_file}: not under src/ or tests/")

    def assemblies(self):
        return sorted(glob.glob(os.path.join(self.bin, "DbspNet*.dll")))

    def hash(self, path):
        with open(path, "rb") as f:
            return hashlib.sha256(f.read()).hexdigest()

    def il_hash(self, path):
        with open(path, "rb") as f:
            return hashlib.sha256(without_debug_identifiers(f.read())).hexdigest()


def without_debug_identifiers(data):
    """The PE image with every field a deterministic build derives from the PDB or the content hash
    zeroed: the COFF and debug-directory timestamps, the PE checksum, the debug directory's data
    (CodeView PDB id, PdbChecksum), and the #GUID heap (the MVID). A whitespace-only edit moves
    sequence points, so it changes the PDB and therefore these bytes (measured: 71 bytes of
    DbspNet.Core.dll for one blank line), but nothing else: what remains is the code and metadata."""
    b = bytearray(data)
    pe = struct.unpack_from("<I", b, 0x3C)[0]
    if b[pe:pe + 4] != b"PE\0\0":
        raise ValueError("not a PE image")
    coff = pe + 4
    sections, = struct.unpack_from("<H", b, coff + 2)
    struct.pack_into("<I", b, coff + 4, 0)
    opt_size, = struct.unpack_from("<H", b, coff + 16)
    opt = coff + 20
    magic, = struct.unpack_from("<H", b, opt)
    struct.pack_into("<I", b, opt + 64, 0)
    dirs = opt + (96 if magic == 0x10B else 112)
    table = []
    for i in range(sections):
        vsize, va, rsize, rptr = struct.unpack_from("<IIII", b, opt + opt_size + 40 * i + 8)
        table.append((va, max(vsize, rsize), rptr))

    def offset(rva):
        for va, size, rptr in table:
            if va <= rva < va + size:
                return rva - va + rptr
        raise ValueError(f"RVA {rva:#x} is in no section")

    debug_rva, debug_size = struct.unpack_from("<II", b, dirs + 8 * 6)
    if debug_rva:
        start = offset(debug_rva)
        for e in range(debug_size // 28):
            entry = start + 28 * e
            struct.pack_into("<I", b, entry + 4, 0)
            # IMAGE_DEBUG_DIRECTORY: Characteristics, TimeDateStamp, Major/MinorVersion (2+2),
            # Type @12, SizeOfData @16, AddressOfRawData @20, PointerToRawData @24.
            kind, size, _, pointer = struct.unpack_from("<IIII", b, entry + 12)
            if kind == 2 and b[pointer:pointer + 4] != b"RSDS":  # CodeView: a misparse must not pass silently
                raise ValueError("the CodeView debug entry does not point at an RSDS record")
            b[pointer:pointer + size] = bytes(size)
    cli_rva, _ = struct.unpack_from("<II", b, dirs + 8 * 14)
    if cli_rva:
        root = offset(struct.unpack_from("<I", b, offset(cli_rva) + 8)[0])
        if struct.unpack_from("<I", b, root)[0] != 0x424A5342:
            raise ValueError("no CLI metadata root")
        version_length, = struct.unpack_from("<I", b, root + 12)
        p = root + 16 + version_length + 2
        streams, = struct.unpack_from("<H", b, p)
        p += 2
        for _ in range(streams):
            stream_offset, stream_size = struct.unpack_from("<II", b, p)
            end = b.index(0, p + 8)
            name = b[p + 8:end].decode("ascii")
            p = (end + 4) & ~3
            if name == "#GUID":
                b[root + stream_offset:root + stream_offset + stream_size] = bytes(stream_size)
    return bytes(b)


def failed_tests(output):
    """The failed test cases in dotnet test output: each full name with a theory's arguments, as in
    `  Failed N.C.M(a: 1, b: "x y") [3 ms]` (arguments can hold spaces; the timing ends the line)."""
    return sorted(set(re.findall(r"^\s*Failed ([A-Za-z_][^\s(]*(?:\(.*\))?) \[[^\]]*\]\s*$", output, re.M)))


def test_method(case):
    """A test case's method, its arguments dropped: what a FullyQualifiedName filter can select."""
    return case.split("(", 1)[0]


def tests_run(output):
    """Total tests run, from dotnet test's 'Passed!/Failed!' lines (summed over assemblies), or None."""
    totals = [int(t) for t in re.findall(r"(?:Passed|Failed)!\s+-\s+Failed:\s+\d+,\s+Passed:\s+\d+,\s+Skipped:\s+\d+,\s+Total:\s+(\d+)", output)]
    return sum(totals) if totals else (0 if "No test matches the given testcase filter" in output else None)


def coverage_hits(coverage_dir, source_file, lines):
    """{line: hits} for the given lines of source_file from the Cobertura reports under coverage_dir
    (summed over reports). Lines with no sequence point are absent."""
    hits, suffix = {}, "/" + source_file.replace("\\", "/")
    for path in glob.glob(os.path.join(coverage_dir, "**", "coverage.cobertura.xml"), recursive=True):
        try:
            root = ET.parse(path).getroot()
        except ET.ParseError:
            continue
        sources = [s.text or "" for s in root.iter("source")]
        for cls in root.iter("class"):
            name = (cls.get("filename") or "").replace("\\", "/")
            full = [name] + [os.path.join(s, name).replace("\\", "/") for s in sources]
            if not any(("/" + f.lstrip("/")).endswith(suffix) for f in full):
                continue
            for line in cls.iter("line"):
                n = int(line.get("number", "0"))
                if n in lines:
                    hits[n] = hits.get(n, 0) + int(line.get("hits", "0"))
    return hits


# ---------------------------------------------------------------------------------------------
# The run


class Runner:
    def __init__(self, tool, root, out_dir, confirm_limit, log=print):
        self.tool, self.root, self.out_dir, self.confirm_limit, self.log = tool, root, out_dir, confirm_limit, log
        self.pristine, self.pristine_il = {}, {}
        self.confirmations = 0
        self.results = []
        os.makedirs(os.path.join(out_dir, "logs"), exist_ok=True)

    def write_log(self, name, text):
        with open(os.path.join(self.out_dir, "logs", name + ".log"), "a", encoding="utf-8") as f:
            f.write(text)

    def hashes(self):
        return {os.path.basename(a): self.tool.hash(a) for a in self.tool.assemblies()}

    def prepare(self, mutants):
        """Clean rebuild, pristine hashes, and every filter passing on the pristine code."""
        code, out = self.tool.build(no_incremental=True)
        self.write_log("pristine-build", out)
        if code != 0:
            raise InvalidRun("the pristine clean build failed (logs/pristine-build.log)")
        self.pristine = self.hashes()
        self.pristine_il = {os.path.basename(a): self.tool.il_hash(a) for a in self.tool.assemblies()}
        filters = sorted({m["tests"] for m in mutants})
        union = "|".join(f"({f})" for f in filters)
        code, out, ran = self.tool.test(f"({union})&{SUITE_FILTER}", 3600)
        self.write_log("pristine-tests", out)
        if code != 0:
            raise InvalidRun("the mutants' filters fail on the pristine code (logs/pristine-tests.log)")
        self.log(f"pristine: {len(self.pristine)} assemblies hashed, {ran} tests pass under the {len(filters)} filters")

    def restore(self, path, text):
        """Put the pristine text back, uninterruptibly: SIGINT/SIGTERM are held until it is done (then
        delivered), and the text goes to a temporary file that replaces the source in one rename, so
        the file is never half-written. Read back before returning."""
        with signals_deferred():
            temp = path + ".mutant-restore"
            write_text(temp, text)
            shutil.copymode(path, temp)
            os.replace(temp, path)
            os.utime(path, None)  # a restored file must look newer than the mutant's binary
            if read_text(path) != text:
                raise InvalidRun(f"restoring {path} did not restore it; check `git status`")

    def verify_pristine(self, label):
        code, out = self.tool.build()
        now = self.hashes()
        if code != 0 or now != self.pristine:
            code2, out2 = self.tool.build(no_incremental=True)
            now = self.hashes()
            self.write_log(label, out + out2)
            if code2 != 0 or now != self.pristine:
                changed = sorted(k for k in set(now) | set(self.pristine) if now.get(k) != self.pristine.get(k))
                raise InvalidRun(f"after restoring {label}, the build is not pristine ({', '.join(changed) or 'build failed'})")
            self.log(f"  note: the incremental build after {label} was stale; a clean build restored it")

    def run_one(self, m):
        mid, path = m["id"], os.path.join(self.root, m["file"])
        res = {"id": mid, "list": m["list"], "file": m["file"], "expect": m["expect"],
               "canary": bool(m.get("canary")), "tests": m["tests"], "issue": m.get("issue"),
               "reason": m.get("reason", "")}
        started = time.monotonic()
        original = read_text(path)
        count = m.get("count", 1)
        if original.count(m["find"]) != count:
            res.update(outcome=STALE_PATTERN, detail=f"`find` occurs {original.count(m['find'])} time(s), expected {count}")
            return self.finish(res, started)
        res["lines"] = mutated_lines(original, m["find"])
        assembly = os.path.basename(self.tool.assembly_for(m["file"]))
        try:  # the write too: an interrupt mid-write must still restore the file
            write_text(path, original.replace(m["find"], m["replace"]))
            self.score(m, res, mid, assembly)
        finally:
            self.restore(path, original)
        self.verify_pristine(mid)
        if res.get("unsummarized") is not None:
            self.recheck_unsummarized(m, res)
        if res["outcome"] == KILLED_OUTSIDE:
            self.recheck_on_pristine(res)
        if res["outcome"] == SURVIVED and not res["canary"] and m["expect"] == "killed":
            res["reach"] = self.reach(m, res["lines"])
        return self.finish(res, started)

    def score(self, m, res, mid, assembly):
        """Build the applied mutant and run its tests; sets res['outcome'] (and 'detail')."""
        code, out = self.tool.build()
        self.write_log(mid, out)
        if code != 0:
            errs = [l.strip() for l in out.splitlines() if " error " in l][:3]
            res.update(outcome=BUILD_FAILED, detail="; ".join(errs) or "build failed")
            return
        if self.tool.hash(self.tool.assembly_for(m["file"])) == self.pristine.get(assembly):
            code, out = self.tool.build(no_incremental=True)
            self.write_log(mid, out)
            if code != 0 or self.tool.hash(self.tool.assembly_for(m["file"])) == self.pristine.get(assembly):
                res.update(outcome=NO_OP, detail=f"{assembly} is byte-identical to pristine with the mutant applied")
                return
            self.log(f"  note: the incremental build of {mid} was stale; a clean build picked the mutant up")
        if self.tool.il_hash(self.tool.assembly_for(m["file"])) == self.pristine_il.get(assembly):
            res.update(outcome=NO_OP, detail=f"{assembly} differs from pristine only in debug identifiers (PDB id, MVID, timestamps): the code is the same")
            return
        code, out, ran = self.tool.test(f"({m['tests']})&{SUITE_FILTER}", m.get("timeout", 600))
        self.write_log(mid, out)
        res["tests_run"] = ran
        if ran is None and code not in (0, 124):
            # No test summary: the test host crashed (a mutant can recurse forever) or the run never
            # got going (infrastructure). run_one() reruns the filter on pristine to tell which.
            res.update(outcome=KILLED, unsummarized=out.strip().splitlines()[-3:])
        elif ran is None and code == 0:
            raise InvalidRun(f"{mid}: dotnet test exited 0 with no test summary; can't tell what ran (logs/{mid}.log)")
        elif ran == 0:
            res.update(outcome=FILTER_EMPTY, detail="its filter runs no test")
        elif code != 0:
            res.update(outcome=KILLED, detail="timed out (a hang counts as killed)" if code == 124 else "")
        elif m.get("canary") or m["expect"] != "killed":
            res.update(outcome=SURVIVED)
        elif self.confirmations >= self.confirm_limit:
            res.update(outcome=UNCONFIRMED, detail=f"past --confirm-limit {self.confirm_limit}; the whole suite was not run")
        else:
            self.confirmations += 1
            code, out, ran = self.tool.test(SUITE_FILTER, 3600)
            self.write_log(mid + ".suite", out)
            res["suite_tests_run"] = ran
            if code != 0:
                res["killers"] = failed_tests(out)
                res.update(outcome=KILLED_OUTSIDE)
            else:
                res.update(outcome=SURVIVED)

    def recheck_unsummarized(self, m, res):
        """A test run that failed without a summary counts as a kill only if the same filter passes on
        the pristine build (prepare() ran it as part of the union, which is not the same process). If it
        fails there too, nothing can be scored: the run is invalid."""
        tail = res.pop("unsummarized")
        code, out, ran = self.tool.test(f"({m['tests']})&{SUITE_FILTER}", m.get("timeout", 600))
        self.write_log(m["id"] + ".pristine-recheck", out)
        if code != 0 or not ran:
            raise InvalidRun(f"{m['id']}: its tests failed without a test summary, and fail on the pristine build "
                             f"too (infrastructure, not the mutant): {' / '.join(tail) or 'no output'}")
        res["detail"] = "the test process failed without a test summary (a crash?) and passes on pristine: " + \
            (" / ".join(tail) or "no output")

    def recheck_on_pristine(self, res):
        """The whole-suite tests that failed with the mutant, run again on the pristine build (only
        prepare()'s filters were checked there). A test case that fails on pristine too (broken,
        flaky, order-dependent) didn't kill the mutant; if no killer is left, the mutant survived.
        Cases compare with their arguments: another case of the same theory failing on pristine
        doesn't cancel this one."""
        killers = res.pop("killers", [])
        if killers:
            # A filter can't pick one case of a theory: rerun the methods, compare the cases.
            test_filter = "|".join(f"FullyQualifiedName={m}" for m in sorted({test_method(k) for k in killers}))
        else:  # the run failed with no failed test named (a crash): the whole suite again
            test_filter = SUITE_FILTER
        code, out, ran = self.tool.test(test_filter, 3600)
        self.write_log(res["id"] + ".pristine-recheck", out)
        if code != 0 and (ran is None or code == 124 or not failed_tests(out)):
            # Timed out, crashed or failed naming no test: that says nothing about the mutant.
            raise InvalidRun(f"{res['id']}: rerunning its whole-suite failures on the pristine build "
                             f"{'timed out' if code == 124 else 'failed without naming a failed test'} "
                             f"(logs/{res['id']}.pristine-recheck.log)")
        if code == 0:
            res["detail"] = "killed by: " + (", ".join(killers[:5]) or "the whole suite (a crash)")
            return
        if not killers:
            # The mutant's run crashed naming no test, and pristine fails too: nothing to compare.
            raise InvalidRun(f"{res['id']}: the whole suite crashed with the mutant applied and fails on the "
                             f"pristine build as well ({', '.join(failed_tests(out)[:5])}), so the crash can't "
                             f"be scored (logs/{res['id']}.pristine-recheck.log)")
        also = set(failed_tests(out))
        genuine = [k for k in killers if k not in also]
        if genuine:
            res["detail"] = "killed by: " + ", ".join(genuine[:5])
        else:
            res.update(outcome=SURVIVED,
                       detail="the whole suite's failures also fail on pristine, so they don't count: "
                              + ", ".join(sorted(also)[:5]))

    def reach(self, m, lines):
        """Whether any test of the whole suite runs the mutated lines (a coverage run, pristine code)."""
        cov = os.path.join(self.out_dir, "coverage", m["id"])
        shutil.rmtree(cov, ignore_errors=True)  # only this run's report may count
        code, out, _ = self.tool.test(SUITE_FILTER, 3600, coverage_dir=cov)
        self.write_log(m["id"] + ".coverage", out)
        hits = coverage_hits(cov, m["file"], set(lines))
        if not hits:
            return {"verdict": "unknown", "detail": "no coverage data for those lines"}
        reached = sum(hits.values()) > 0
        return {"verdict": "reached" if reached else "not-reached", "hits": {str(k): v for k, v in sorted(hits.items())}}

    def finish(self, res, started):
        res["seconds"] = round(time.monotonic() - started, 1)
        res.setdefault("detail", "")
        res["verdict"] = verdict(res)
        self.log(f"{res['id']}: {res['outcome']} ({res['verdict']}, {res['seconds']} s){' - ' + res['detail'] if res['detail'] else ''}")
        return res

    def run(self, canaries, mutants):
        self.prepare(canaries + mutants)
        for m in canaries:
            r = self.run_one(m)
            self.results.append(r)
            if r["verdict"] != "ok":
                raise InvalidRun(f"canary {m['id']} came out {r['outcome']}, expected {m['expect']}")
        for m in mutants:
            self.results.append(self.run_one(m))
        return self.results


def verdict(res):
    """ok | note | warn | fail for one result."""
    o, e = res["outcome"], res["expect"]
    if res["canary"]:
        return "ok" if (o == KILLED) == (e == "killed") and o in (KILLED, SURVIVED) else "fail"
    if o in LIST_ERRORS:
        return "fail"
    if e == "killed":
        return {KILLED: "ok", KILLED_OUTSIDE: "warn", UNCONFIRMED: "fail", SURVIVED: "fail"}[o]
    return "ok" if o == SURVIVED else "note"  # an equivalent/open mutant now killed: its exemption can go


# ---------------------------------------------------------------------------------------------
# Reporting

REACH_TEXT = {
    "reached": "a test runs these lines but nothing checks what they do: add an assertion",
    "not-reached": "no test runs these lines: a test must get there first (check it can, before calling it equivalent)",
    "unknown": "coverage has no data for these lines",
}


def describe(res):
    o = res["outcome"]
    if o == SURVIVED:
        reach = res.get("reach", {})
        text = f"survived its filter and the whole suite; {REACH_TEXT.get(reach.get('verdict'), 'reach not measured')}"
        return text
    if o == UNCONFIRMED:
        return "survived its filter; " + res["detail"]
    if o == KILLED_OUTSIDE:
        return "survived its filter but the whole suite killed it: widen `tests` (" + res["detail"] + ")"
    if res["verdict"] == "note":
        return f"expected {res['expect']} but killed: drop the exemption (or retarget it)"
    return o + (": " + res["detail"] if res["detail"] else "")


def summary_markdown(results, mutants_total, invalid=None, shard=(0, 1)):
    i, n = shard
    lines = ["### Mutation testing" + (f" (shard {i + 1} of {n})" if n > 1 else ""), ""]
    if n > 1:
        lines += [f"This shard runs one mutant in {n} (and the canaries, which every shard runs); "
                  "the other shards' summaries are beside it.", ""]
    if invalid:
        lines += [f"**Invalid run:** {invalid}", ""]
    counts = {}
    for r in results:
        if not r["canary"]:
            counts[r["outcome"]] = counts.get(r["outcome"], 0) + 1
    lines.append(f"{len([r for r in results if not r['canary']])} of {mutants_total} mutants scored: " +
                 (", ".join(f"{v} {k}" for k, v in sorted(counts.items())) or "none"))
    flagged = [r for r in results if r["verdict"] != "ok"]
    if flagged:
        lines += ["", "| mutant | file | expect | result |", "|---|---|---|---|"]
        for r in flagged:
            lines.append(f"| `{r['id']}` | `{r['file']}` | {r['expect']} | **{r['verdict']}**: {describe(r)} |")
    exempt = [r for r in results if not r["canary"] and r["expect"] in ("equivalent", "open") and r["verdict"] == "ok"]
    if exempt:
        lines += ["", "Accepted survivors (expect = equivalent / open):", ""]
        lines += [f"- `{r['id']}` ({r['expect']}{', #' + str(r['issue']) if r.get('issue') else ''}): {r['reason']}" for r in exempt]
    return "\n".join(lines) + "\n"


ISSUE_INTRO = """This mutant was not detected by the weekly mutation run (docs/ci.md, "Mutation testing"). \
A surviving mutant is a missing test until shown otherwise.

Triage: if a test reaches the lines, add the assertion that kills it; if none does, write a test that \
gets there. Only if the mutant cannot change any observable result, mark it `expect = "equivalent"` with \
a `reason` in its list entry. A broken list entry (stale pattern, build failure, no-op, empty filter) is \
fixed in the list itself.

"""


def issue_body(res, ctx):
    fields = [
        f"**Run:** {ctx.get('url') or 'local run (no run link)'}",
        f"**Commit:** {ctx.get('sha', '?')}",
        f"**List:** `{res['list']}`, entry `{res['id']}`",
        f"**File:** `{res['file']}` lines {', '.join(map(str, res.get('lines', []))) or '?'}",
        f"**Filter:** `{res['tests']}`",
        f"**Result:** {describe(res)}",
    ]
    return "\n".join(fields)


def issue_title(res):
    return ("Mutant list entry broken: " if res["outcome"] in LIST_ERRORS else "Surviving mutant: ") + res["id"]


def issue_drafts(results, ctx):
    """(title, body) for each finding. Pure: a malformed result raises here, before anything is filed."""
    return [(issue_title(r), issue_body(r, ctx)) for r in results if r["verdict"] == "fail" and not r["canary"]]


def file_issues(results, ctx, github, drafts=None):
    drafts = issue_drafts(results, ctx) if drafts is None else drafts
    if not drafts:
        return
    github.ensure_label()
    for title, text in drafts:
        issue = github.find(title)
        if issue is None:
            github.gh("issue", "create", "--title", title, "--label", LABEL, "--body-file", "-",
                      input_text=ISSUE_INTRO + text, writes=True)
            print(f"opened: {title}")
            continue
        n = str(issue["number"])
        if issue["state"] != "OPEN":
            github.gh("issue", "reopen", n, writes=True)
        prefix = "Still undetected" + (" (reopened)" if issue["state"] != "OPEN" else "") + ".\n\n"
        github.gh("issue", "comment", n, "--body-file", "-", input_text=prefix + text, writes=True)
        print(f"commented on #{n}: {title}")


def file_issues_from(paths, ctx, github, warn=None):
    """Files the findings of every valid results.json in `paths` (one per shard). Returns the problems:
    a file that can't be read, an invalid shard (it files nothing), shards that disagree on N, and a
    shard with no results.json (its job hit a hard limit or never uploaded)."""
    warn = warn or (lambda text: print(("::error::" if os.environ.get("GITHUB_ACTIONS") else "run_mutants: ") + text))
    problems, seen = [], {}
    for path in paths:
        try:
            with open(path, encoding="utf-8") as f:
                data = json.load(f)
            if not isinstance(data, dict):
                raise ValueError("not a JSON object")
            i, n = data.get("shard", (0, 1))
            if not (type(i) is int and type(n) is int and 0 <= i < n):
                raise ValueError(f"shard {data.get('shard')!r} is not [I, N] with 0 <= I < N")
            results = data.get("results")
            if not (isinstance(results, list) and all(isinstance(r, dict) for r in results)):
                raise ValueError("`results` is not a list of objects")
        except (OSError, ValueError, TypeError) as e:
            problems.append(f"{path}: no readable results ({e})")
            continue
        seen.setdefault(n, set()).add(i)
        name = f"shard {i + 1} of {n}" if n > 1 else "the run"
        if data.get("invalid"):
            problems.append(f"{name} was invalid ({data['invalid']}); none of its results were filed")
            continue
        # Every issue is drafted before any is filed, so a malformed result (a missing key, a null where
        # an object belongs) files nothing from its shard, and an error from GitHub is never mistaken
        # for one.
        try:
            drafts = issue_drafts(results, ctx)
        except (KeyError, TypeError, AttributeError, ValueError) as e:
            problems.append(f"{path}: a malformed result ({e!r}); nothing from {name} was filed")
            continue
        file_issues(results, ctx, github, drafts)
    if len(seen) > 1:
        problems.append(f"the results disagree on the shard count ({', '.join(map(str, sorted(seen)))})")
    for n, have in sorted(seen.items()):
        for i in sorted(set(range(n)) - have):
            problems.append(f"shard {i + 1} of {n} has no results.json (did its job hit its time limit?); "
                            "its mutants were not scored")
    for p in problems:
        warn(p)
    return problems


def make_github(dry_run):
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    import report_test_failures as rtf

    class GitHub(rtf.GitHub):
        def ensure_label(self):
            try:
                self.gh("label", "create", LABEL, "--color", "d93f0b",
                        "--description", "A mutant the tests don't detect (docs/ci.md)", writes=True)
            except subprocess.CalledProcessError as e:
                if "already exists" not in (e.stderr or ""):
                    raise

    return GitHub(dry_run), rtf.run_context()


# ---------------------------------------------------------------------------------------------


def parse_args(argv):
    opts = {"check": False, "only": [], "shard": None, "out": os.path.join(ROOT, "TestResults", "mutants"),
            "config": "Release", "confirm_limit": 10, "file_issues": False, "dry_run": False, "lists": [],
            "issues_from": [], "changed": None}
    it = iter(argv)
    for a in it:
        if a == "--check":
            opts["check"] = True
        elif a == "--only":
            opts["only"].append(next(it))
        elif a == "--shard":
            i, n = next(it).split("/")
            opts["shard"] = (int(i), int(n))
            if not 0 <= opts["shard"][0] < opts["shard"][1]:
                raise ValueError("--shard I/N needs 0 <= I < N")
        elif a == "--out":
            opts["out"] = os.path.abspath(next(it))
        elif a == "--config":
            opts["config"] = next(it)
        elif a == "--confirm-limit":
            opts["confirm_limit"] = int(next(it))
        elif a == "--file-issues":
            opts["file_issues"] = True
        elif a == "--file-issues-from":
            opts["issues_from"].append(next(it))
        elif a == "--dry-run":
            opts["dry_run"] = True
        elif a == "--changed":
            with open(next(it), encoding="utf-8") as f:
                opts["changed"] = f.read().splitlines()
        elif a.startswith("--"):
            raise ValueError(f"unknown option {a}")
        else:
            opts["lists"].append(a)
    if not opts["lists"] and opts["changed"] is not None:
        opts["lists"] = lists_for_changes(opts["changed"])
    if not opts["lists"]:
        opts["lists"] = sorted(glob.glob(os.path.join(ROOT, "tests", "mutants", "*.toml")))
    return opts


# A PR's run (docs/ci.md, "Mutation testing"): the lists it changed, plus the canaries, which show the
# runner still tells a kill from a survivor. Every list is the weekly run's: together they no longer fit a
# PR's time limit. A runner change is covered by its unit tests (test_run_mutants.py) and the canaries.


def lists_for_changes(changed, root=ROOT):
    """The lists a PR that changed `changed` (repo-relative paths) runs, canaries first. A deleted list
    is not run."""
    changed = {p.strip() for p in changed if p.strip()}
    canary = os.path.join(root, "tests", "mutants", "canary.toml")
    lists = sorted(os.path.join(root, p) for p in changed
                   if p.startswith("tests/mutants/") and p.endswith(".toml") and os.path.isfile(os.path.join(root, p)))
    return [canary] + [p for p in lists if p != canary]


def select(mutants, only, shard):
    canaries = [m for m in mutants if m.get("canary")]
    rest = [m for m in mutants if not m.get("canary")]
    if only:
        missing = set(only) - {m["id"] for m in mutants}
        if missing:
            raise ValueError(f"--only: no mutant {sorted(missing)}")
        rest = [m for m in rest if m["id"] in only]
    if shard:
        i, n = shard
        rest = [m for k, m in enumerate(rest) if k % n == i]
    return canaries, rest


@contextlib.contextmanager
def signals_deferred():
    """Hold SIGINT and SIGTERM for the duration (POSIX); one that arrives is delivered on exit."""
    if not hasattr(signal, "pthread_sigmask"):
        yield
        return
    previous = signal.pthread_sigmask(signal.SIG_BLOCK, {signal.SIGINT, signal.SIGTERM})
    try:
        yield
    finally:
        signal.pthread_sigmask(signal.SIG_SETMASK, previous)


def restore_on_sigterm():
    """A SIGTERM (the CI step's timeout, a kill from a terminal) raises KeyboardInterrupt, so the
    `finally` around the current mutant restores its file, as Ctrl-C does. SIGKILL can't be caught:
    after one, check `git status`."""
    def handler(signum, frame):
        raise KeyboardInterrupt(f"signal {signum}")
    signal.signal(signal.SIGTERM, handler)


def main(argv, tool=None, github=None):
    try:
        opts = parse_args(argv)
        if opts["issues_from"]:
            gh, ctx = (github, {}) if github else make_github(opts["dry_run"])
            return 3 if file_issues_from(opts["issues_from"], ctx, gh) else 0
        mutants = load_lists(opts["lists"])
    except (ValueError, StopIteration, OSError, KeyError, json.JSONDecodeError, tomllib.TOMLDecodeError) as e:
        print(f"run_mutants: {e}", file=sys.stderr)
        return 2
    root = ROOT if tool is None else tool.root
    if opts["check"]:
        errors = check(mutants, root)
        for e in errors:
            print(e)
        print(f"{len(mutants)} mutants in {len(opts['lists'])} list(s): " + ("OK" if not errors else f"{len(errors)} error(s)"))
        return 1 if errors else 0
    errors = check(mutants, root, patterns=False)
    if errors:
        for e in errors:
            print(f"run_mutants: {e}", file=sys.stderr)
        print("run_mutants: the lists are invalid; nothing was run", file=sys.stderr)
        return 2
    try:
        canaries, chosen = select(mutants, opts["only"], opts["shard"])
    except ValueError as e:
        print(f"run_mutants: {e}", file=sys.stderr)
        return 2
    if not canaries:
        print("run_mutants: no canary in the lists; a run without one can't be trusted", file=sys.stderr)
        return 2
    if tool is None:
        restore_on_sigterm()
    tool = tool or DotnetToolchain(ROOT, opts["config"])
    runner = Runner(tool, tool.root, opts["out"], opts["confirm_limit"])
    invalid = None
    try:
        runner.run(canaries, chosen)
    except InvalidRun as e:
        invalid = str(e)
    except KeyboardInterrupt as e:
        # Ctrl-C, or SIGTERM from the workflow's time limit: keep what was scored, and report the run
        # as invalid (it is incomplete), so no issue is filed from it.
        invalid = f"interrupted ({e or 'Ctrl-C'}) after {len(runner.results)} result(s)"
    results = runner.results
    if invalid:
        print(f"run_mutants: INVALID RUN: {invalid}", file=sys.stderr)
    with open(os.path.join(opts["out"], "results.json"), "w", encoding="utf-8") as f:
        json.dump({"invalid": invalid, "shard": list(opts["shard"] or (0, 1)), "results": results}, f, indent=2)
    md = summary_markdown(results, len(chosen), invalid, opts["shard"] or (0, 1))
    with open(os.path.join(opts["out"], "summary.md"), "w", encoding="utf-8") as f:
        f.write(md)
    if os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a", encoding="utf-8") as f:
            f.write(md)
    print(md)
    if invalid:
        return 3
    if opts["file_issues"]:
        gh, ctx = (github, {}) if github else make_github(opts["dry_run"])
        file_issues(results, ctx, gh)
    return 1 if any(r["verdict"] == "fail" for r in results) else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
