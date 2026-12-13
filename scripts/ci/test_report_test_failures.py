# Copyright (c) clast-project. All rights reserved.
# Licensed under the MIT License. See LICENSE in the project root for license information.
"""Tests for report_test_failures.py, with gh stubbed out: python3 -m unittest discover -s scripts/ci"""
import json
import os
import subprocess
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import report_test_failures as r  # noqa: E402

TRX = """<?xml version="1.0" encoding="utf-8"?>
<TestRun xmlns="http://microsoft.com/schemas/VisualStudio/TeamTest/2010"><Results>
  <UnitTestResult testName="N.C.Passes" outcome="Passed" />
  <UnitTestResult testName="N.C.Flaky" outcome="Failed"><Output><ErrorInfo>
    <Message>Assert.Equal() Failure</Message><StackTrace>   at N.C.Flaky() in C.cs:line 7</StackTrace>
  </ErrorInfo></Output></UnitTestResult>
  <UnitTestResult testName="N.C.Theory(x: 1)" outcome="Failed"><Output><ErrorInfo><Message>one</Message></ErrorInfo></Output></UnitTestResult>
  <UnitTestResult testName="N.C.Theory(x: 2)" outcome="Failed"><Output><ErrorInfo><Message>two</Message></ErrorInfo></Output></UnitTestResult>
  <UnitTestResult testName="N.Q.Quarantined" outcome="Failed"><Output><ErrorInfo><Message>q</Message></ErrorInfo></Output></UnitTestResult>
</Results></TestRun>"""


class FakeGitHub(r.GitHub):
    """Answers issue list/view from `issues` ({number: (title, state)}); records every write."""

    def __init__(self, issues):
        super().__init__(dry_run=False)
        self.issues, self.writes, self.reads = issues, [], []

    def gh(self, *args, input_text=None, writes=False):
        if writes:
            self.writes.append((args[:2], args, input_text))
            return ""
        self.reads.append(args)
        if args[:2] == ("issue", "list"):
            return json.dumps([{"number": n, "title": t, "state": s} for n, (t, s) in self.issues.items()])
        if args[:2] == ("issue", "view"):
            t, s = self.issues[int(args[2])]
            return json.dumps({"number": int(args[2]), "title": t, "state": s})
        raise AssertionError(args)


def write_run(root, name, trx=None, code=None, nested=""):
    d = os.path.join(root, name, nested)
    os.makedirs(d)
    if trx:
        with open(os.path.join(d, "results.trx"), "w") as f:
            f.write(trx)
    if code is not None:
        with open(os.path.join(d, "test-exit-code.txt"), "w") as f:
            f.write(f"{code}\n")
    return os.path.join(root, name)


class ReportTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        os.environ.pop("GITHUB_STEP_SUMMARY", None)

    def tearDown(self):
        self.tmp.cleanup()

    def test_collect_groups_theory_cases_and_labels_by_arch(self):
        x64 = write_run(self.tmp.name, "test-results-x64", TRX, 1)
        arm = write_run(self.tmp.name, "test-results-arm64", TRX, 1)
        by_key, _ = r.collect([x64, f"arm={arm}"])
        self.assertEqual(sorted(by_key), ["N.C.Flaky", "N.C.Theory", "N.Q.Quarantined"])
        self.assertEqual(len(by_key["N.C.Theory"]), 4)  # two cases on two arches, one key
        self.assertEqual(sorted({c[0] for c in by_key["N.C.Flaky"]}), ["arm", "x64"])

    def test_failed_step_with_no_failed_test_is_an_aborted_run(self):
        passed = TRX.replace('outcome="Failed"', 'outcome="Passed"')
        d = write_run(self.tmp.name, "nightly-forced", passed, 134, nested="TestResults")
        by_key, summary = r.collect([f"forced={d}"])
        [key] = by_key
        self.assertTrue(key.endswith("(forced) aborted"), key)
        self.assertIn("exited 134", by_key[key][0][2])

    def test_a_run_killed_by_its_time_limit_is_recorded_as_a_timeout(self):
        d = write_run(self.tmp.name, "test-results-x64", None, 124)
        by_key, _ = r.collect([d])
        [cases] = by_key.values()
        self.assertIn("hit its time limit", cases[0][2])

    def test_aborted_shards_of_one_job_share_the_job_issue_and_name_the_shard(self):
        # nightly crash-loops: five shards per arch; each aborted shard files under crash-loops-<arch>.
        s2 = write_run(self.tmp.name, "nightly-crash-loops-x64-shard2", None, 124)
        s5 = write_run(self.tmp.name, "nightly-crash-loops-x64-shard5", None, 124)
        arm = write_run(self.tmp.name, "nightly-crash-loops-arm64-shard1", None, 124)
        os.environ["REPORT_JOB"] = "nightly"
        os.environ["GITHUB_WORKFLOW"] = "Nightly"
        try:
            by_key, summary = r.collect([f"crash-loops-x64-shard2={s2}", f"crash-loops-x64-shard5={s5}",
                                         f"crash-loops-arm64-shard1={arm}"])
        finally:
            del os.environ["REPORT_JOB"], os.environ["GITHUB_WORKFLOW"]
        # The titles #41 and #42 were filed under before the job was split.
        self.assertEqual(sorted(by_key), ["Nightly / nightly (crash-loops-arm64) aborted",
                                          "Nightly / nightly (crash-loops-x64) aborted"])
        x64 = by_key["Nightly / nightly (crash-loops-x64) aborted"]
        self.assertEqual([c[0] for c in x64], ["crash-loops-x64-shard2", "crash-loops-x64-shard5"])
        self.assertIn("**Where:** crash-loops-x64-shard2, crash-loops-x64-shard5",
                      r.failure_text(r.run_context(), x64))
        self.assertTrue(any(s.startswith("- **crash-loops-x64-shard5**: test step exited 124") for s in summary), summary)

    def test_a_failed_test_in_a_shard_files_under_the_test_not_the_shard(self):
        d = write_run(self.tmp.name, "nightly-crash-loops-x64-shard3", TRX, 1)
        by_key, _ = r.collect([f"crash-loops-x64-shard3={d}"])
        self.assertEqual(sorted(by_key), ["N.C.Flaky", "N.C.Theory", "N.Q.Quarantined"])
        self.assertEqual(by_key["N.C.Flaky"][0][0], "crash-loops-x64-shard3")

    def test_a_truncated_trx_is_skipped_and_the_exit_code_still_records_the_run(self):
        d = write_run(self.tmp.name, "test-results-x64", TRX[:400], 124)
        with open(os.path.join(d, "other.trx"), "w") as f:
            f.write(TRX)  # a valid file beside it still counts
        by_key, summary = r.collect([d])
        self.assertIn("N.C.Flaky", by_key)
        self.assertTrue(any("not valid XML" in s for s in summary), summary)
        d2 = write_run(self.tmp.name, "test-results-arm64", TRX[:400], 124)
        by_key, _ = r.collect([d2])
        [cases] = by_key.values()
        self.assertIn("hit its time limit", cases[0][2])

    def test_green_run_and_missing_results_record_nothing(self):
        passed = TRX.replace('outcome="Failed"', 'outcome="Passed"')
        d = write_run(self.tmp.name, "test-results-x64", passed, 0)
        by_key, summary = r.collect([d, os.path.join(self.tmp.name, "absent")])
        self.assertEqual(by_key, {})
        self.assertIn("no results directory", summary[1])

    def test_new_test_opens_an_issue_open_one_gets_a_comment_closed_one_is_reopened(self):
        d = write_run(self.tmp.name, "test-results-x64", TRX, 1)
        by_key, _ = r.collect([d])
        gh = FakeGitHub({
            5: ("Flaky test: N.C.Theory", "OPEN"),
            6: ("Flaky test: N.C.Flaky", "CLOSED"),
            7: ("Flaky test: N.C.FlakyToo", "OPEN"),  # a search hit whose title isn't exact
            9: ("Quarantine me", "OPEN"),
        })
        ctx = {"url": "https://example/run/1", "workflow": "CI", "event": "push", "ref": "main", "sha": "abc"}
        r.file_issues(by_key, ctx, gh, {"N.Q": 9})  # a class-level quarantine
        ops = [(w[0], w[1][2] if w[0] != ("issue", "create") else w[1][3]) for w in gh.writes]
        self.assertEqual(ops, [
            (("label", "create"), "flaky-test"),
            (("issue", "reopen"), "6"),
            (("issue", "comment"), "6"),
            (("issue", "comment"), "5"),
            (("issue", "comment"), "9"),
        ])
        comments = {w[1][2]: w[2] for w in gh.writes if w[0] == ("issue", "comment")}
        self.assertTrue(comments["6"].startswith("Failed again (reopened)."))
        self.assertTrue(comments["9"].startswith("Failed again while quarantined."))
        self.assertIn("https://example/run/1", comments["5"])
        self.assertIn("**Commit:** abc", comments["5"])
        # Found by title alone: an issue triaged to `bug` (flaky-test removed) is still found.
        self.assertTrue(all("--label" not in a for a in gh.reads if a[:2] == ("issue", "list")))

    def test_an_issue_search_cannot_see_yet_is_still_found(self):
        class LaggingSearch(FakeGitHub):
            def gh(self, *args, input_text=None, writes=False):
                if "--search" in args:
                    return "[]"  # the search index hasn't caught up
                return super().gh(*args, input_text=input_text, writes=writes)

        gh = LaggingSearch({21: ("Flaky test: N.C.Flaky", "OPEN")})
        self.assertEqual(gh.find("Flaky test: N.C.Flaky")["number"], 21)
        gh = LaggingSearch({})
        self.assertIsNone(gh.find("Flaky test: N.C.Flaky"))

    def test_unknown_test_is_created_with_label_and_failure(self):
        d = write_run(self.tmp.name, "test-results-arm64", TRX, 1)
        by_key, _ = r.collect([d])
        gh = FakeGitHub({})
        ctx = {"url": None, "workflow": "Nightly", "event": "schedule", "ref": "main", "sha": "abc"}
        r.file_issues({"N.C.Flaky": by_key["N.C.Flaky"]}, ctx, gh, {})
        [create] = [w for w in gh.writes if w[0] == ("issue", "create")]
        self.assertIn("Flaky test: N.C.Flaky", create[1])
        self.assertIn("flaky-test", create[1])
        self.assertIn("Assert.Equal() Failure", create[2])
        self.assertIn("**Where:** arm64", create[2])

    def test_script_exits_zero_on_failures_without_filing(self):
        d = write_run(self.tmp.name, "test-results-x64", TRX, 1)
        script = os.path.join(os.path.dirname(os.path.abspath(__file__)), "report_test_failures.py")
        p = subprocess.run([sys.executable, script, d], capture_output=True, text=True)
        self.assertEqual(p.returncode, 0, p.stderr)
        self.assertIn("`N.C.Flaky`", p.stdout)


if __name__ == "__main__":
    unittest.main()
