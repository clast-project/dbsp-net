#!/usr/bin/env python3
# Copyright (c) clast-project. All rights reserved.
# Licensed under the MIT License. See LICENSE in the project root for license information.
"""Record failed tests from TRX files as flaky-test issues (docs/ci.md, "Flaky tests").

  report_test_failures.py [--file-issues] [--dry-run] DIR [DIR ...]

Each DIR holds one test run's results: *.trx files (searched recursively) and optionally
test-exit-code.txt, written by the workflow's test step. A DIR named like test-results-x64 or
nightly-forced gives the label (the arch or suite) after its last '-'; pass LABEL=DIR to name it.

Without --file-issues it only writes the failed tests as markdown (to $GITHUB_STEP_SUMMARY when set,
else stdout). With --file-issues it also opens one issue per failed test (label flaky-test, title
"Flaky test: Namespace.Class.Method"), or comments on the open one, or reopens and comments on a
closed one. A quarantined test's comment goes to the issue its trait names (quarantine.py --json).
A test step that failed with no failed test in its TRX (a crash, a hang killed by the timeout) is
recorded the same way, under "Flaky test: <workflow> / <job> (<label>) aborted"; a label ending in
-shard<k> (one shard of a job split across several) files under the label without it, so every
shard of the job shares one issue, and the shard is named in its "Where" line.
--dry-run prints the gh commands instead of running them.

The script reports; it never decides the run's result. The job that runs it fails or passes on its own
steps, and the test job it reads stays red.
"""
import json
import os
import re
import subprocess
import sys
import xml.etree.ElementTree as ET

LABEL = "flaky-test"
TITLE = "Flaky test: "
NS = "{http://microsoft.com/schemas/VisualStudio/TeamTest/2010}"
MAX_MESSAGE = 2000
MAX_STACK_LINES = 12


def test_key(test_name):
    """The issue key: the test's full name without a theory's arguments, so every case of one
    theory files to one issue."""
    return test_name.split("(", 1)[0].strip()


def read_failures(results_dir):
    """([(test name, message, stack)] for every failed result in the TRX files under results_dir,
    [paths of TRX files that don't parse]). A crash or a timeout can leave a TRX half written: it is
    skipped, and the step's nonzero exit code still records the run as aborted."""
    failures, unreadable = [], []
    for dirpath, _, filenames in os.walk(results_dir):
        for name in sorted(filenames):
            if not name.endswith(".trx"):
                continue
            path = os.path.join(dirpath, name)
            try:
                root = ET.parse(path).getroot()
            except ET.ParseError:
                unreadable.append(path)
                continue
            for r in root.iter(NS + "UnitTestResult"):
                if r.get("outcome") != "Failed":
                    continue
                msg = r.findtext(f"{NS}Output/{NS}ErrorInfo/{NS}Message") or ""
                stack = r.findtext(f"{NS}Output/{NS}ErrorInfo/{NS}StackTrace") or ""
                failures.append((r.get("testName", "?"), msg.strip(), stack.rstrip()))
    return failures, unreadable


def read_exit_code(results_dir):
    """The test step's exit code from test-exit-code.txt anywhere under results_dir, or None."""
    for dirpath, _, filenames in os.walk(results_dir):
        if "test-exit-code.txt" in filenames:
            try:
                with open(os.path.join(dirpath, "test-exit-code.txt"), encoding="utf-8") as f:
                    return int(f.read().strip())
            except (OSError, ValueError):
                return None
    return None


def run_context():
    env = os.environ
    server, repo, run_id = env.get("GITHUB_SERVER_URL"), env.get("GITHUB_REPOSITORY"), env.get("GITHUB_RUN_ID")
    url = f"{server}/{repo}/actions/runs/{run_id}" if server and repo and run_id else None
    attempt = env.get("GITHUB_RUN_ATTEMPT")
    if url and attempt and attempt != "1":
        url += f"/attempts/{attempt}"
    return {
        "url": url,
        "workflow": env.get("GITHUB_WORKFLOW", "local"),
        "event": env.get("GITHUB_EVENT_NAME", "local"),
        "ref": env.get("GITHUB_REF_NAME", ""),
        "sha": env.get("GITHUB_SHA") or git_head(),
    }


def git_head():
    try:
        return subprocess.run(["git", "rev-parse", "HEAD"], capture_output=True, text=True, check=True).stdout.strip()
    except (OSError, subprocess.CalledProcessError):
        return "unknown"


SHARD = re.compile(r"-shard\d+$")


def collect(dirs):
    """{key: [(label, test name, message, stack)]}, plus the markdown summary lines."""
    by_key, summary = {}, []
    for spec in dirs:
        label, _, path = spec.rpartition("=") if "=" in spec else ("", "", spec)
        label = label or os.path.basename(os.path.normpath(path)).rsplit("-", 1)[-1]
        if not os.path.isdir(path):
            summary.append(f"- **{label}**: no results directory (`{path}`): the test step did not run or upload.")
            continue
        failures, unreadable = read_failures(path)
        for bad in unreadable:
            summary.append(f"- **{label}**: `{os.path.relpath(bad, path)}` is not valid XML (cut short?); skipped")
        code = read_exit_code(path)
        for name, msg, stack in failures:
            by_key.setdefault(test_key(name), []).append((label, name, msg, stack))
        if failures:
            summary.append(f"- **{label}**: {len(failures)} failed test(s)")
            summary.extend(f"  - `{name}`" for name, _, _ in failures)
        elif code not in (None, 0):
            ctx = run_context()
            key = f"{ctx['workflow']} / {os.environ.get('REPORT_JOB', 'test')} ({SHARD.sub('', label)}) aborted"
            by_key.setdefault(key, []).append(
                (label, key, (f"The test run hit its time limit (exit {code}): a hang, or a run far slower than usual."
                 if code in (124, 137) else
                 f"The test step exited {code} with no failed test in its TRX: a crash or an abort."), ""))
            why = "timed out" if code in (124, 137) else "aborted run"
            summary.append(f"- **{label}**: test step exited {code} with no failed test recorded ({why})")
        else:
            summary.append(f"- **{label}**: no failed tests")
    return by_key, summary


def failure_text(ctx, cases):
    labels = sorted({c[0] for c in cases})
    lines = [
        f"**Run:** {ctx['url'] or 'local run (no run link)'}",
        f"**Workflow:** {ctx['workflow']} ({ctx['event']}{', ' + ctx['ref'] if ctx['ref'] else ''})",
        f"**Commit:** {ctx['sha']}",
        f"**Where:** {', '.join(labels)}",
    ]
    for label, name, msg, stack in cases:
        lines.append("")
        lines.append(f"`{name}` on **{label}**:")
        lines.append("```")
        lines.append(msg[:MAX_MESSAGE] + ("…" if len(msg) > MAX_MESSAGE else ""))
        if stack:
            lines.extend(stack.splitlines()[:MAX_STACK_LINES])
        lines.append("```")
    return "\n".join(lines)


ISSUE_INTRO = """This test failed where no code change explains it (a push to main or a nightly), so it is \
presumed flaky until triaged. A repeat failure adds a comment here; nothing retries it.

Triage (docs/ci.md, "Flaky tests"): find the cause and fix it, or quarantine the test with \
`[Trait("Flaky", "#NN")]` (NN = this issue) until it is fixed. If this is a real regression instead, relabel it `bug`.

"""


class GitHub:
    def __init__(self, dry_run):
        self.dry_run = dry_run

    def gh(self, *args, input_text=None, writes=False):
        if self.dry_run and writes:
            shown = " ".join(a if " " not in a and "\n" not in a else repr(a[:80] + "…" if len(a) > 80 else a) for a in args)
            print(f"[dry-run] gh {shown}")
            if input_text:
                print("[dry-run]   body:\n" + "\n".join("    " + l for l in input_text.splitlines()))
            return ""
        return subprocess.run(["gh", *args], input=input_text, capture_output=True, text=True, check=True).stdout

    def ensure_label(self):
        try:
            self.gh("label", "create", LABEL, "--color", "fbca04",
                    "--description", "A test that failed without a code cause (docs/ci.md)", writes=True)
        except subprocess.CalledProcessError as e:
            if "already exists" not in (e.stderr or ""):
                raise

    def find(self, title):
        # By title alone, whatever the labels: triage relabels a real regression `bug`, and its next
        # failure still belongs on that issue. The plain listing comes first: it is current at once,
        # where search lags by seconds (seen live: an issue just opened wasn't found), so two runs
        # close together would open duplicates. Search covers issues past the listing's limit.
        listing = ("issue", "list", "--state", "all", "--limit", "1000", "--json", "number,title,state")
        searched = ("issue", "list", "--state", "all", "--limit", "100",
                    "--search", f'"{title}" in:title', "--json", "number,title,state")
        for args in (listing, searched):
            matches = [i for i in json.loads(self.gh(*args) or "[]") if i["title"] == title]
            if matches:
                # Prefer an open issue; among several, the oldest.
                matches.sort(key=lambda i: (i["state"] != "OPEN", i["number"]))
                return matches[0]
        return None

    def view(self, number):
        return json.loads(self.gh("issue", "view", str(number), "--json", "number,title,state"))


def file_issues(by_key, ctx, github, quarantined):
    github.ensure_label()
    for key, cases in sorted(by_key.items()):
        text = failure_text(ctx, cases)
        title = TITLE + key
        # A quarantined test (or a test in a quarantined class) reports to the issue its trait names.
        owner = next((q for q in quarantined if key == q or key.startswith(q + ".")), None)
        issue = github.view(quarantined[owner]) if owner else github.find(title)
        if issue is None:
            body = ISSUE_INTRO + text
            github.gh("issue", "create", "--title", title, "--label", LABEL, "--body-file", "-",
                      input_text=body, writes=True)
            print(f"opened: {title}")
            continue
        n = str(issue["number"])
        if issue["state"] != "OPEN":
            github.gh("issue", "reopen", n, writes=True)
        prefix = "Failed again" + (" (reopened)" if issue["state"] != "OPEN" else "") + \
            (" while quarantined" if owner else "") + ".\n\n"
        github.gh("issue", "comment", n, "--body-file", "-", input_text=prefix + text, writes=True)
        print(f"commented on #{n}: {title}")


def quarantine_map():
    script = os.path.join(os.path.dirname(os.path.abspath(__file__)), "quarantine.py")
    # Exits 1 on a malformed trait (the quarantine step reports that); the well-formed ones still map.
    out = subprocess.run([sys.executable, script, "--json"], capture_output=True, text=True, check=False).stdout
    return json.loads(out or "{}")


def main(argv):
    file_flag, dry_run = "--file-issues" in argv, "--dry-run" in argv
    dirs = [a for a in argv if not a.startswith("--")]
    if not dirs:
        print(__doc__, file=sys.stderr)
        return 2
    by_key, summary = collect(dirs)
    ctx = run_context()
    md = [f"### Failed tests ({ctx['workflow']})", ""] + (summary or ["- no results"])
    if by_key:
        md += ["", "Each failed test is recorded as a `flaky-test` issue on a push to main or a nightly "
               "(docs/ci.md). Nothing is retried."]
    out = os.environ.get("GITHUB_STEP_SUMMARY")
    if out:
        with open(out, "a", encoding="utf-8") as f:
            f.write("\n".join(md) + "\n")
    print("\n".join(md))
    if file_flag and by_key:
        file_issues(by_key, ctx, GitHub(dry_run), quarantine_map())
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
