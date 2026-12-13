# Copyright (c) clast-project. All rights reserved.
# Licensed under the MIT License. See LICENSE in the project root for license information.
"""Tests for run_mutants.py, with dotnet and gh replaced by fakes: python3 -m unittest discover -s scripts/ci"""
import contextlib
import glob
import hashlib
import io
import json
import os
import signal
import sys
import tempfile
import time
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import run_mutants as rm  # noqa: E402
from test_report_test_failures import FakeGitHub  # noqa: E402

BUILT_CORE = os.path.join(rm.ROOT, rm.TEST_PROJECT, "bin", "Release", "net10.0", "DbspNet.Core.dll")

SOURCE = """namespace N;
public static class Join
{
    public static bool Keep(int x) => x > 0;
    public static int Weight(int w) => w;
    public static int Unused() => 1;
}
"""


class FakeToolchain:
    """A deterministic fake 'build': an assembly's hash is the hash of its project's sources as last
    built, and its IL hash the same after stripping spaces (so a whitespace-only edit changes the
    bytes, as it changes a real DLL's PDB id, but not the code). `tests` maps a
    test name to a predicate over the built source of src/DbspNet.Core (True = passes); a filter selects
    the tests whose names it mentions, or all of them for the whole-suite filter."""

    def __init__(self, root, tests):
        self.root, self.tests = root, tests
        self.built = {}
        self.stale_incremental = False   # the incremental build keeps the old binary
        self.stuck = False               # no build ever changes the binary again (a broken restore)
        self.broken_marker = None        # source containing this fails to build
        self.builds, self.test_calls = [], []
        self.coverage = {}               # line -> hits, written by a coverage run
        self.interrupt_on = None         # a test filter mentioning this raises KeyboardInterrupt
        self.crash = None                # predicate over the built source: the test host crashes
        self.crash_filter = None         # a test filter containing this crashes the test host
        self.crash_whole = None          # predicate over the built source: the whole-suite run crashes

    def source(self):
        with open(os.path.join(self.root, "src/DbspNet.Core/Join.cs")) as f:
            return f.read()

    def build(self, no_incremental=False):
        self.builds.append(no_incremental)
        src = self.source()
        if self.broken_marker and self.broken_marker in src:
            return 1, "Join.cs(4,1): error CS1002: ; expected"
        if self.stuck and self.built:
            return 0, "ok"
        if self.stale_incremental and not no_incremental and self.built:
            return 0, "ok (stale)"
        self.built["DbspNet.Core.dll"] = src
        return 0, "ok"

    def test(self, test_filter, timeout, coverage_dir=None):
        self.test_calls.append(test_filter)
        if self.interrupt_on and self.interrupt_on in test_filter:
            raise KeyboardInterrupt("signal 15")
        whole = test_filter == rm.SUITE_FILTER
        chosen = [n for n in self.tests if whole or n.split("(", 1)[0] in test_filter]
        src = self.built.get("DbspNet.Core.dll", "")
        if coverage_dir:
            os.makedirs(os.path.join(coverage_dir, "g"), exist_ok=True)
            lines = "".join(f'<line number="{n}" hits="{h}"/>' for n, h in self.coverage.items())
            with open(os.path.join(coverage_dir, "g", "coverage.cobertura.xml"), "w") as f:
                f.write(f'<coverage><sources><source>{self.root}</source></sources><packages><package><classes>'
                        f'<class filename="src/DbspNet.Core/Join.cs"><lines>{lines}</lines></class>'
                        f'</classes></package></packages></coverage>')
        if whole and self.crash_whole and self.crash_whole(src):
            return 134, "The active test run was aborted. Reason: Test host process crashed", None
        if self.crash_filter and self.crash_filter in test_filter:
            return 134, "The active test run was aborted. Reason: Test host process crashed", None
        if self.crash and self.crash(src) and not whole:
            return 134, "The active test run was aborted. Reason: Test host process crashed", None
        failed = [n for n in chosen if not self.tests[n](src)]
        out = "".join(f"  Failed N.{n} [1 ms]\n" for n in failed)
        out += f"{'Failed' if failed else 'Passed'}!  - Failed: {len(failed)}, Passed: {len(chosen) - len(failed)}, Skipped: 0, Total: {len(chosen)}"
        return (1 if failed else 0), out, len(chosen)

    def assembly_for(self, source_file):
        return os.path.join(self.root, "bin", source_file.split("/")[1] + ".dll")

    def assemblies(self):
        return [os.path.join(self.root, "bin", "DbspNet.Core.dll")]

    def hash(self, path):
        return hashlib.sha256(self.built.get(os.path.basename(path), "").encode()).hexdigest()

    def il_hash(self, path):
        text = self.built.get(os.path.basename(path), "")
        return hashlib.sha256("".join(text.split()).encode()).hexdigest()


def toml_entry(**m):
    def val(v):
        if isinstance(v, bool):
            return "true" if v else "false"
        if isinstance(v, int):
            return str(v)
        return json.dumps(v)
    return "[[mutant]]\n" + "".join(f"{k} = {val(v)}\n" for k, v in m.items()) + "\n"


CANARIES = (
    toml_entry(id="canary-killed", canary=True, expect="killed", file="src/DbspNet.Core/Join.cs",
               find="x > 0", replace="x < 0", tests="KeepTests") +
    toml_entry(id="canary-survives", canary=True, expect="survives", file="src/DbspNet.Core/Join.cs",
               find="x > 0", replace="x < 0", tests="WeightTests"))


def keep_ok(src):
    return "x > 0" in src


def weight_ok(src):
    return "=> w;" in src


class RunnerTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = self.tmp.name
        os.makedirs(os.path.join(self.root, "src/DbspNet.Core"))
        with open(os.path.join(self.root, "src/DbspNet.Core/Join.cs"), "w") as f:
            f.write(SOURCE)
        self.tool = FakeToolchain(self.root, {"KeepTests": keep_ok, "WeightTests": weight_ok})
        self.out = os.path.join(self.root, "out")
        self.lines = []
        self._summary = os.environ.pop("GITHUB_STEP_SUMMARY", None)

    def tearDown(self):
        if self._summary is not None:
            os.environ["GITHUB_STEP_SUMMARY"] = self._summary
        self.tmp.cleanup()

    def run_list(self, entries, *extra, canaries=CANARIES, github=None):
        path = os.path.join(self.root, "list.toml")
        with open(path, "w") as f:
            f.write(canaries + entries)
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            code = rm.main(["--out", self.out, *extra, path], tool=self.tool, github=github)
        with open(os.path.join(self.out, "results.json")) as f:
            data = json.load(f)
        self.by_id = {r["id"]: r for r in data["results"]}
        self.invalid = data["invalid"]
        with open(os.path.join(self.out, "summary.md")) as f:
            self.summary = f.read()
        return code

    def assert_pristine_source(self):
        self.assertEqual(self.tool.source(), SOURCE)

    def test_a_killed_mutant_is_not_reported(self):
        code = self.run_list(toml_entry(id="weight-negated", file="src/DbspNet.Core/Join.cs",
                                        find="=> w;", replace="=> -w;", tests="WeightTests", expect="killed"))
        self.assertEqual(code, 0)
        self.assertEqual(self.by_id["weight-negated"]["outcome"], rm.KILLED)
        self.assertEqual(self.by_id["weight-negated"]["verdict"], "ok")
        self.assertNotIn("weight-negated", self.summary)
        self.assert_pristine_source()

    def test_a_surviving_mutant_is_reported_with_its_reach(self):
        self.tool.coverage = {6: 0}
        code = self.run_list(toml_entry(id="unused-changed", file="src/DbspNet.Core/Join.cs",
                                        find="=> 1;", replace="=> 2;", tests="KeepTests", expect="killed"))
        self.assertEqual(code, 1)
        r = self.by_id["unused-changed"]
        self.assertEqual((r["outcome"], r["verdict"]), (rm.SURVIVED, "fail"))
        self.assertEqual(r["lines"], [6])
        self.assertEqual(r["reach"]["verdict"], "not-reached")
        self.assertIn(rm.SUITE_FILTER, self.tool.test_calls)  # confirmed on the whole suite
        self.assertIn("`unused-changed`", self.summary)
        self.assertIn("no test runs these lines", self.summary)
        self.assert_pristine_source()

    def test_a_survivor_some_test_reaches_asks_for_an_assertion(self):
        self.tool.coverage = {6: 12}
        self.run_list(toml_entry(id="unused-changed", file="src/DbspNet.Core/Join.cs",
                                 find="=> 1;", replace="=> 2;", tests="KeepTests", expect="killed"))
        self.assertEqual(self.by_id["unused-changed"]["reach"], {"verdict": "reached", "hits": {"6": 12}})
        self.assertIn("add an assertion", self.summary)

    def test_killed_only_by_the_whole_suite_is_a_warning_to_widen_the_filter(self):
        code = self.run_list(toml_entry(id="weight-negated", file="src/DbspNet.Core/Join.cs",
                                        find="=> w;", replace="=> -w;", tests="KeepTests", expect="killed"))
        self.assertEqual(code, 0)
        r = self.by_id["weight-negated"]
        self.assertEqual((r["outcome"], r["verdict"]), (rm.KILLED_OUTSIDE, "warn"))
        self.assertIn("N.WeightTests", r["detail"])

    def test_past_the_confirm_limit_a_survivor_still_fails(self):
        code = self.run_list(toml_entry(id="unused-changed", file="src/DbspNet.Core/Join.cs",
                                        find="=> 1;", replace="=> 2;", tests="KeepTests", expect="killed"),
                             "--confirm-limit", "0")
        self.assertEqual(code, 1)
        self.assertEqual(self.by_id["unused-changed"]["outcome"], rm.UNCONFIRMED)
        self.assertNotIn(rm.SUITE_FILTER, self.tool.test_calls)

    def test_an_accepted_equivalent_survives_quietly_and_a_killed_one_is_a_note(self):
        code = self.run_list(
            toml_entry(id="eq-survives", file="src/DbspNet.Core/Join.cs", find="=> 1;", replace="=> 2;",
                       tests="KeepTests", expect="equivalent", reason="nothing calls Unused") +
            toml_entry(id="open-killed", file="src/DbspNet.Core/Join.cs", find="=> w;", replace="=> -w;",
                       tests="WeightTests", expect="open", reason="waits on a decision", issue=23))
        self.assertEqual(code, 0)
        self.assertEqual(self.by_id["eq-survives"]["verdict"], "ok")
        self.assertNotIn(rm.SUITE_FILTER, self.tool.test_calls)  # an accepted survivor isn't confirmed
        self.assertEqual(self.by_id["open-killed"]["verdict"], "note")
        self.assertIn("drop the exemption", self.summary)
        self.assertIn("nothing calls Unused", self.summary)

    def test_a_canary_that_comes_out_wrong_invalidates_the_run(self):
        wrong = (toml_entry(id="canary-killed", canary=True, expect="killed", file="src/DbspNet.Core/Join.cs",
                            find="=> 1;", replace="=> 2;", tests="KeepTests") +
                 toml_entry(id="canary-survives", canary=True, expect="survives", file="src/DbspNet.Core/Join.cs",
                            find="x > 0", replace="x < 0", tests="WeightTests"))
        code = self.run_list(toml_entry(id="weight-negated", file="src/DbspNet.Core/Join.cs",
                                        find="=> w;", replace="=> -w;", tests="WeightTests", expect="killed"),
                             canaries=wrong)
        self.assertEqual(code, 3)
        self.assertIn("canary canary-killed", self.invalid)
        self.assertNotIn("weight-negated", self.by_id)  # nothing scored after a bad canary
        self.assert_pristine_source()

    def test_a_list_without_canaries_is_refused(self):
        path = os.path.join(self.root, "list.toml")
        with open(path, "w") as f:
            f.write(toml_entry(id="weight-negated", file="src/DbspNet.Core/Join.cs", find="=> w;",
                               replace="=> -w;", tests="WeightTests", expect="killed"))
        with contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(rm.main(["--out", self.out, path], tool=self.tool), 2)

    def test_pristine_tests_failing_invalidates_the_run(self):
        self.tool.tests["KeepTests"] = lambda src: False
        self.assertEqual(self.run_list(""), 3)
        self.assertIn("pristine", self.invalid)

    def test_a_stale_incremental_build_is_caught_by_the_hash_and_rebuilt_clean(self):
        self.tool.stale_incremental = True
        code = self.run_list(toml_entry(id="weight-negated", file="src/DbspNet.Core/Join.cs",
                                        find="=> w;", replace="=> -w;", tests="WeightTests", expect="killed"))
        self.assertEqual(code, 0)
        self.assertEqual(self.by_id["weight-negated"]["outcome"], rm.KILLED)  # not a false survivor
        self.assertIn(True, self.tool.builds[1:])

    def test_a_mutant_that_compiles_to_the_same_bytes_is_a_list_error(self):
        code = self.run_list(toml_entry(id="whitespace", file="src/DbspNet.Core/Join.cs",
                                        find="=> w;", replace="=>  w;", tests="WeightTests", expect="killed"))
        self.assertEqual(code, 1)
        self.assertEqual(self.by_id["whitespace"]["outcome"], rm.NO_OP)
        self.assertIn("debug identifiers", self.by_id["whitespace"]["detail"])

    def test_a_restore_that_does_not_restore_invalidates_the_run(self):
        entries = (toml_entry(id="weight-negated", file="src/DbspNet.Core/Join.cs", find="=> w;", replace="=> -w;",
                              tests="WeightTests", expect="killed") +
                   toml_entry(id="unused-changed", file="src/DbspNet.Core/Join.cs", find="=> 1;", replace="=> 2;",
                              tests="KeepTests", expect="equivalent", reason="r"))
        real_restore = rm.Runner.restore

        def restore_then_stick(runner, path, text):
            real_restore(runner, path, text)
            if runner.tool.built.get("DbspNet.Core.dll", "").find("-w") >= 0:
                runner.tool.stuck = True   # the binary keeps the mutant whatever is built next
        rm.Runner.restore = restore_then_stick
        try:
            code = self.run_list(entries)
        finally:
            rm.Runner.restore = real_restore
        self.assertEqual(code, 3)
        self.assertIn("not pristine", self.invalid)
        self.assertNotIn("unused-changed", self.by_id)

    def test_a_stale_pattern_build_failure_and_empty_filter_are_list_errors(self):
        self.tool.broken_marker = "BROKEN"
        code = self.run_list(
            toml_entry(id="gone", file="src/DbspNet.Core/Join.cs", find="x >= 0", replace="x < 0",
                       tests="KeepTests", expect="killed") +
            toml_entry(id="no-build", file="src/DbspNet.Core/Join.cs", find="=> 1;", replace="=> BROKEN;",
                       tests="KeepTests", expect="killed") +
            toml_entry(id="no-tests", file="src/DbspNet.Core/Join.cs", find="=> w;", replace="=> -w;",
                       tests="NoSuchTests", expect="killed"))
        self.assertEqual(code, 1)
        self.assertEqual(self.by_id["gone"]["outcome"], rm.STALE_PATTERN)
        self.assertEqual(self.by_id["no-build"]["outcome"], rm.BUILD_FAILED)
        self.assertIn("CS1002", self.by_id["no-build"]["detail"])
        self.assertEqual(self.by_id["no-tests"]["outcome"], rm.FILTER_EMPTY)
        self.assert_pristine_source()

    def test_only_and_shard_pick_mutants_but_always_run_the_canaries(self):
        entries = "".join(toml_entry(id=f"m{i}", file="src/DbspNet.Core/Join.cs", find="=> w;",
                                     replace=f"=> w + {i + 1};", tests="WeightTests", expect="killed")
                          for i in range(4))
        self.run_list(entries, "--shard", "1/2")
        self.assertEqual(sorted(self.by_id), ["canary-killed", "canary-survives", "m1", "m3"])
        self.run_list(entries, "--only", "m2")
        self.assertEqual(sorted(self.by_id), ["canary-killed", "canary-survives", "m2"])

    def test_a_shard_records_itself_in_its_results_and_summary(self):
        entries = "".join(toml_entry(id=f"m{i}", file="src/DbspNet.Core/Join.cs", find="=> w;",
                                     replace=f"=> w + {i + 1};", tests="WeightTests", expect="killed")
                          for i in range(4))
        self.run_list(entries, "--shard", "1/3")
        with open(os.path.join(self.out, "results.json")) as f:
            self.assertEqual(json.load(f)["shard"], [1, 3])
        self.assertIn("### Mutation testing (shard 2 of 3)", self.summary)
        self.assertIn("1 of 1 mutants scored", self.summary)
        self.run_list(entries)
        with open(os.path.join(self.out, "results.json")) as f:
            self.assertEqual(json.load(f)["shard"], [0, 1])
        self.assertTrue(self.summary.startswith("### Mutation testing\n"))

    def shard_results(self, entries, shard, interrupt=None):
        """Runs one shard into its own directory, as the workflow does; returns its results.json."""
        self.out = os.path.join(self.root, "out-" + shard.replace("/", "-"))
        self.tool.interrupt_on = interrupt
        self.run_list(entries, "--shard", shard)
        return os.path.join(self.out, "results.json")

    def file_from(self, *paths):
        gh, warnings = FakeGitHub({}), []
        with contextlib.redirect_stdout(io.StringIO()):
            problems = rm.file_issues_from(list(paths), {}, gh, warn=warnings.append)
        created = [w[1] for w in gh.writes if w[0] == ("issue", "create")]
        return sorted(c[c.index("--title") + 1] for c in created), warnings

    def survivors(self, n):
        return "".join(toml_entry(id=f"s{i}", file="src/DbspNet.Core/Join.cs", find="=> 1;", replace=f"=> {i + 2};",
                                  tests="KeepTests", expect="killed") for i in range(n))

    def test_issues_are_filed_from_every_shard(self):
        self.tool.coverage = {6: 0}
        paths = [self.shard_results(self.survivors(3), f"{i}/3") for i in range(3)]
        titles, warnings = self.file_from(*paths)
        self.assertEqual(titles, [f"Surviving mutant: s{i}" for i in range(3)])
        self.assertEqual(warnings, [])
        gh = FakeGitHub({})
        with contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(rm.main([a for p in paths for a in ("--file-issues-from", p)], github=gh), 0)

    def test_an_invalid_or_missing_shard_is_reported_and_the_rest_still_file(self):
        self.tool.coverage = {6: 0}
        good = self.shard_results(self.survivors(3), "0/3")
        # Shard 2 hits its time limit (SIGTERM) after scoring one survivor: it files nothing.
        timed_out = self.shard_results(self.survivors(4) + toml_entry(
            id="w", file="src/DbspNet.Core/Join.cs", find="=> w;", replace="=> -w;", tests="WeightTests|Unrelated",
            expect="killed"), "1/3", interrupt="(WeightTests|Unrelated)&")
        self.assertIn("s1", self.by_id)
        # Shard 3 was killed outright: no results.json at all.
        titles, warnings = self.file_from(good, timed_out)
        self.assertEqual(titles, ["Surviving mutant: s0"])
        self.assertEqual(len(warnings), 2, warnings)
        self.assertIn("shard 2 of 3 was invalid (interrupted", warnings[0])
        self.assertIn("shard 3 of 3 has no results.json", warnings[1])
        gh = FakeGitHub({})
        with contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(rm.main(["--file-issues-from", good, "--file-issues-from", timed_out], github=gh), 3)

    def test_unreadable_or_disagreeing_results_are_reported(self):
        a = self.shard_results(self.survivors(1), "0/2")
        b = self.shard_results(self.survivors(1), "0/3")
        _, warnings = self.file_from(a, b, os.path.join(self.root, "nowhere.json"))
        self.assertTrue(any("no readable results" in w for w in warnings), warnings)
        self.assertTrue(any("disagree on the shard count" in w for w in warnings), warnings)

    def test_a_malformed_results_file_is_reported_and_later_shards_still_file(self):
        self.tool.coverage = {6: 0}
        good = self.shard_results(self.survivors(2), "1/2")
        bad = []
        for k, data in enumerate([[], {"shard": [0, 2]}, {"shard": [5, 2], "results": []},
                                  {"shard": [0, 2], "invalid": None, "results": [{"verdict": "fail"}]},
                                  {"shard": [0, 2], "invalid": None, "results": [  # a null where an object belongs
                                      {"verdict": "fail", "canary": False, "outcome": "survived", "reach": None,
                                       "expect": "killed", "id": "x", "file": "f", "list": "l", "tests": "t"}]}]):
            bad.append(os.path.join(self.root, f"bad{k}.json"))
            with open(bad[-1], "w") as f:
                json.dump(data, f)
        titles, warnings = self.file_from(*bad, good)
        self.assertEqual(titles, ["Surviving mutant: s1"])
        self.assertEqual(sum("no readable results" in w for w in warnings), 3, warnings)
        self.assertEqual(sum("a malformed result" in w for w in warnings), 2, warnings)
        self.assertFalse(any("shard 1 of 2 has no results.json" in w for w in warnings), warnings)

    def test_findings_file_one_issue_each_and_a_repeat_comments(self):
        gh = FakeGitHub({7: ("Surviving mutant: unused-changed", "CLOSED")})
        self.tool.coverage = {6: 0}
        self.run_list(
            toml_entry(id="unused-changed", file="src/DbspNet.Core/Join.cs", find="=> 1;", replace="=> 2;",
                       tests="KeepTests", expect="killed") +
            toml_entry(id="gone", file="src/DbspNet.Core/Join.cs", find="x >= 0", replace="x < 0",
                       tests="KeepTests", expect="killed") +
            toml_entry(id="weight-negated", file="src/DbspNet.Core/Join.cs", find="=> w;", replace="=> -w;",
                       tests="WeightTests", expect="killed"),
            "--file-issues", github=gh)
        kinds = [(w[0], w[1][2] if w[0] == ("issue", "create") else None) for w in gh.writes if w[0] != ("label", "create")]
        self.assertIn((("issue", "reopen"), None), kinds)
        self.assertIn((("issue", "comment"), None), kinds)
        created = [w[1] for w in gh.writes if w[0] == ("issue", "create")]
        self.assertEqual([c[c.index("--title") + 1] for c in created], ["Mutant list entry broken: gone"])
        self.assertEqual(created[0][created[0].index("--label") + 1], rm.LABEL)
        self.assertFalse(any("weight-negated" in str(w) for w in gh.writes))  # a killed mutant files nothing


    def test_issues_can_be_filed_later_from_results_json(self):
        self.tool.coverage = {6: 0}
        self.run_list(toml_entry(id="unused-changed", file="src/DbspNet.Core/Join.cs", find="=> 1;",
                                 replace="=> 2;", tests="KeepTests", expect="killed"))
        gh = FakeGitHub({})
        with contextlib.redirect_stdout(io.StringIO()):
            code = rm.main(["--file-issues-from", os.path.join(self.out, "results.json")], github=gh)
        self.assertEqual(code, 0)
        created = [w[1] for w in gh.writes if w[0] == ("issue", "create")]
        self.assertEqual([c[c.index("--title") + 1] for c in created], ["Surviving mutant: unused-changed"])
        body = [w[2] for w in gh.writes if w[0] == ("issue", "create")][0]
        self.assertIn("lines 6", body)
        self.assertIn("no test runs these lines", body)


    def test_a_whole_suite_failure_that_fails_on_pristine_too_does_not_kill(self):
        # BrokenTests fails with or without the mutant: it is outside every filter, so prepare()
        # never ran it. The survivor must still be reported.
        self.tool.tests["BrokenTests"] = lambda src: False
        self.tool.coverage = {6: 3}
        code = self.run_list(toml_entry(id="unused-changed", file="src/DbspNet.Core/Join.cs",
                                        find="=> 1;", replace="=> 2;", tests="KeepTests", expect="killed"))
        self.assertEqual(code, 1)
        r = self.by_id["unused-changed"]
        self.assertEqual((r["outcome"], r["verdict"]), (rm.SURVIVED, "fail"))
        self.assertIn("N.BrokenTests", r["detail"])
        self.assertIn("FullyQualifiedName=N.BrokenTests", self.tool.test_calls)

    def test_a_genuine_kill_beside_a_broken_test_still_counts(self):
        self.tool.tests["BrokenTests"] = lambda src: False
        code = self.run_list(toml_entry(id="weight-negated", file="src/DbspNet.Core/Join.cs",
                                        find="=> w;", replace="=> -w;", tests="KeepTests", expect="killed"))
        self.assertEqual(code, 0)
        r = self.by_id["weight-negated"]
        self.assertEqual(r["outcome"], rm.KILLED_OUTSIDE)
        self.assertEqual(r["detail"], "killed by: N.WeightTests")

    def test_a_whole_suite_crash_with_pristine_failing_too_invalidates_the_run(self):
        # The mutant's whole-suite run crashes (no failed test named); pristine fails BrokenTests.
        # The crash can't be compared with that, so it is neither a kill nor a survivor.
        self.tool.tests["BrokenTests"] = lambda src: False
        self.tool.crash_whole = lambda src: "=> 2;" in src
        code = self.run_list(toml_entry(id="unused-changed", file="src/DbspNet.Core/Join.cs",
                                        find="=> 1;", replace="=> 2;", tests="KeepTests", expect="killed"))
        self.assertEqual(code, 3)
        self.assertIn("crashed with the mutant applied", self.invalid)
        self.assertNotIn("unused-changed", self.by_id)
        self.assert_pristine_source()

    def test_a_whole_suite_crash_that_pristine_passes_is_a_kill(self):
        self.tool.crash_whole = lambda src: "=> 2;" in src
        code = self.run_list(toml_entry(id="unused-changed", file="src/DbspNet.Core/Join.cs",
                                        find="=> 1;", replace="=> 2;", tests="KeepTests", expect="killed"))
        self.assertEqual(code, 0)
        r = self.by_id["unused-changed"]
        self.assertEqual((r["outcome"], r["detail"]), (rm.KILLED_OUTSIDE, "killed by: the whole suite (a crash)"))

    def test_a_kill_by_one_theory_case_counts_when_another_case_is_broken(self):
        # Case 1 fails only with the mutant; case 2 fails regardless. Same method, different cases:
        # case 2 failing on pristine must not cancel case 1's kill.
        self.tool.tests['TheoryTests.Case(x: 1, s: "a b")'] = lambda src: "=> 2;" not in src
        self.tool.tests['TheoryTests.Case(x: 2, s: "a b")'] = lambda src: False
        code = self.run_list(toml_entry(id="unused-changed", file="src/DbspNet.Core/Join.cs",
                                        find="=> 1;", replace="=> 2;", tests="KeepTests", expect="killed"))
        self.assertEqual(code, 0)
        r = self.by_id["unused-changed"]
        self.assertEqual(r["outcome"], rm.KILLED_OUTSIDE)
        self.assertEqual(r["detail"], 'killed by: N.TheoryTests.Case(x: 1, s: "a b")')
        self.assertIn("FullyQualifiedName=N.TheoryTests.Case", self.tool.test_calls)

    def test_reach_ignores_an_earlier_runs_coverage(self):
        stale = os.path.join(self.out, "coverage", "unused-changed", "old")
        os.makedirs(stale)
        with open(os.path.join(stale, "coverage.cobertura.xml"), "w") as f:
            f.write('<coverage><packages><package><classes><class filename="src/DbspNet.Core/Join.cs">'
                    '<lines><line number="6" hits="99"/></lines></class></classes></package></packages></coverage>')
        self.tool.coverage = {6: 0}
        self.run_list(toml_entry(id="unused-changed", file="src/DbspNet.Core/Join.cs",
                                 find="=> 1;", replace="=> 2;", tests="KeepTests", expect="killed"))
        self.assertEqual(self.by_id["unused-changed"]["reach"]["verdict"], "not-reached")

    def test_bad_metadata_refuses_the_run_before_anything_builds(self):
        path = os.path.join(self.root, "list.toml")
        with open(path, "w") as f:
            f.write(CANARIES + toml_entry(id="typo", file="src/DbspNet.Core/Join.cs", find="=> 1;",
                                          replace="=> 2;", tests="KeepTests", expect="killled"))
        with contextlib.redirect_stderr(io.StringIO()) as err:
            code = rm.main(["--out", self.out, path], tool=self.tool)
        self.assertEqual(code, 2)
        self.assertIn("expect must be", err.getvalue())
        self.assertEqual(self.tool.builds, [])

    def test_a_mistyped_file_or_timeout_refuses_the_run_too(self):
        # Not only --check: a path that doesn't exist, or a timeout of the wrong type, would otherwise
        # escape the scoring as an exception and leave no results.
        for entry, needle in (({"file": "src/DbspNet.Core/Jion.cs"}, "no file"), ({"timeout": "600"}, "timeout must be")):
            with self.subTest(needle):
                fields = dict(id="typo", file="src/DbspNet.Core/Join.cs", find="=> 1;", replace="=> 2;",
                              tests="KeepTests", expect="killed")
                fields.update(entry)
                path = os.path.join(self.root, "list.toml")
                with open(path, "w") as f:
                    f.write(CANARIES + toml_entry(**fields))
                with contextlib.redirect_stderr(io.StringIO()) as err:
                    code = rm.main(["--out", self.out, path], tool=self.tool)
                self.assertEqual(code, 2)
                self.assertIn(needle, err.getvalue())
                self.assertEqual(self.tool.builds, [])

    def test_an_interrupted_run_keeps_its_results_and_files_nothing(self):
        # SIGTERM (the workflow's time limit) arrives during the second mutant's tests.
        self.tool.interrupt_on = "(WeightTests|Unrelated)&"
        self.tool.coverage = {6: 0}
        code = self.run_list(
            toml_entry(id="unused-changed", file="src/DbspNet.Core/Join.cs", find="=> 1;", replace="=> 2;",
                       tests="KeepTests", expect="killed") +
            toml_entry(id="weight-negated", file="src/DbspNet.Core/Join.cs", find="=> w;", replace="=> -w;",
                       tests="WeightTests|Unrelated", expect="killed"))
        self.assertEqual(code, 3)
        self.assertIn("interrupted (signal 15)", self.invalid)
        self.assertEqual(self.by_id["unused-changed"]["outcome"], rm.SURVIVED)  # scored before the interrupt
        self.assertNotIn("weight-negated", self.by_id)
        self.assert_pristine_source()                                          # the mutant in flight was restored
        gh = FakeGitHub({})
        with contextlib.redirect_stdout(io.StringIO()):
            # Reported, and the filing step fails: its findings are incomplete.
            self.assertEqual(rm.main(["--file-issues-from", os.path.join(self.out, "results.json")], github=gh), 3)
        self.assertEqual(gh.writes, [])


    def test_an_interrupt_while_the_mutant_is_written_still_restores_the_file(self):
        real = rm.write_text

        def torn(path, text):
            if "=> -w;" in text:  # the mutant: truncate the file, then SIGTERM arrives
                real(path, text[:len(text) // 2])
                raise KeyboardInterrupt("signal 15")
            real(path, text)
        rm.write_text = torn
        try:
            code = self.run_list(toml_entry(id="weight-negated", file="src/DbspNet.Core/Join.cs", find="=> w;",
                                            replace="=> -w;", tests="WeightTests", expect="killed"))
        finally:
            rm.write_text = real
        self.assertEqual(code, 3)
        self.assertIn("interrupted (signal 15)", self.invalid)
        self.assert_pristine_source()

    @unittest.skipUnless(hasattr(signal, "pthread_sigmask"), "POSIX signal masks")
    def test_a_sigterm_during_the_restore_waits_for_it_to_finish(self):
        real, sent = rm.write_text, []

        def signalled(path, text):
            if text == SOURCE and not sent:  # the first restore: SIGTERM arrives mid-write
                sent.append(path)
                real(path, text[:len(text) // 2])
                os.kill(os.getpid(), signal.SIGTERM)
            real(path, text)
        previous = signal.getsignal(signal.SIGTERM)
        rm.restore_on_sigterm()
        rm.write_text = signalled
        try:
            code = self.run_list(toml_entry(id="weight-negated", file="src/DbspNet.Core/Join.cs", find="=> w;",
                                            replace="=> -w;", tests="WeightTests", expect="killed"))
        finally:
            rm.write_text = real
            signal.signal(signal.SIGTERM, previous)
        self.assertTrue(sent)
        self.assertEqual(code, 3)
        self.assertIn("interrupted (signal 15)", self.invalid)
        self.assert_pristine_source()
        self.assertEqual(os.listdir(os.path.join(self.root, "src/DbspNet.Core")), ["Join.cs"])

    def test_a_pristine_recheck_that_crashes_invalidates_the_run_rather_than_reporting_a_survivor(self):
        # The mutant fails only BrokenTests (outside the filter); rerunning that on pristine crashes,
        # which says nothing about the mutant, so it must not be filed as a survivor.
        self.tool.tests["BrokenTests"] = lambda src: False
        self.tool.crash_filter = "FullyQualifiedName="
        code = self.run_list(toml_entry(id="unused-changed", file="src/DbspNet.Core/Join.cs",
                                        find="=> 1;", replace="=> 2;", tests="KeepTests", expect="killed"))
        self.assertEqual(code, 3)
        self.assertIn("failed without naming a failed test", self.invalid)
        self.assertNotIn("unused-changed", self.by_id)
        self.assert_pristine_source()

    def test_a_mutant_that_crashes_the_test_host_is_killed(self):
        # No test summary, and the same filter passes on pristine: the mutant did it.
        self.tool.crash = lambda src: "=> -w;" in src
        code = self.run_list(toml_entry(id="weight-negated", file="src/DbspNet.Core/Join.cs", find="=> w;",
                                        replace="=> -w;", tests="WeightTests", expect="killed"))
        self.assertEqual(code, 0)
        r = self.by_id["weight-negated"]
        self.assertEqual(r["outcome"], rm.KILLED)
        self.assertIn("Test host process crashed", r["detail"])
        self.assertNotIn("unsummarized", r)

    def test_a_test_run_that_fails_without_a_summary_on_pristine_too_invalidates_the_run(self):
        # Infrastructure: the filter's tests fail with no summary whatever the source. Without the
        # pristine recheck every mutant here would look killed.
        state = {"broken": False}
        real_test = self.tool.test

        def test(test_filter, timeout, coverage_dir=None):
            if state["broken"] and "WeightTests|Unrelated" in test_filter:
                return 1, "error: testhost.dll not found", None
            return real_test(test_filter, timeout, coverage_dir)
        self.tool.test = test
        real_build = self.tool.build

        def build(no_incremental=False):
            state["broken"] = "=> -w;" in self.tool.source() or state["broken"]
            return real_build(no_incremental)
        self.tool.build = build
        code = self.run_list(toml_entry(id="weight-negated", file="src/DbspNet.Core/Join.cs", find="=> w;",
                                        replace="=> -w;", tests="WeightTests|Unrelated", expect="killed"))
        self.assertEqual(code, 3)
        self.assertIn("fail on the pristine build too", self.invalid)
        self.assertIn("testhost.dll not found", self.invalid)
        self.assert_pristine_source()

    def test_a_test_run_that_passes_without_a_summary_invalidates_the_run(self):
        real_test = self.tool.test

        def test(test_filter, timeout, coverage_dir=None):
            if test_filter.startswith("(WeightTests|Unrelated)&"):
                return 0, "", None
            return real_test(test_filter, timeout, coverage_dir)
        self.tool.test = test
        code = self.run_list(toml_entry(id="weight-negated", file="src/DbspNet.Core/Join.cs", find="=> w;",
                                        replace="=> -w;", tests="WeightTests|Unrelated", expect="killed"))
        self.assertEqual(code, 3)
        self.assertIn("no test summary", self.invalid)
        self.assert_pristine_source()


class CheckTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        os.makedirs(os.path.join(self.tmp.name, "src/DbspNet.Core"))
        with open(os.path.join(self.tmp.name, "src/DbspNet.Core/Join.cs"), "w") as f:
            f.write(SOURCE)

    def tearDown(self):
        self.tmp.cleanup()

    def errors(self, *mutants):
        base = {"file": "src/DbspNet.Core/Join.cs", "find": "=> w;", "replace": "=> -w;", "tests": "T",
                "expect": "killed", "list": "l.toml"}
        return rm.check([{**base, **m} for m in mutants], self.tmp.name)

    def test_a_valid_entry_passes(self):
        self.assertEqual(self.errors({"id": "ok"}), [])

    def test_each_rule(self):
        cases = [
            ({"id": "a"}, {"id": "a"}, "duplicate id"),
            ({"id": "Bad_Id"}, None, "kebab-case"),
            ({"id": "eq", "expect": "equivalent"}, None, "needs a `reason`"),
            ({"id": "op", "expect": "open", "reason": "r"}, None, "needs the `issue`"),
            ({"id": "cnt", "find": "public"}, None, "occurs 4 time(s)"),
            ({"id": "nofile", "file": "src/DbspNet.Core/X.cs"}, None, "no file"),
            ({"id": "same", "replace": "=> w;"}, None, "same as find"),
            ({"id": "exp", "expect": "maybe"}, None, "expect must be"),
            ({"id": "can", "canary": True, "expect": "equivalent", "reason": "r"}, None, "expect must be"),
            ({"id": "typo", "test": "T"}, None, "unknown field"),
            ({"id": "tmo", "timeout": "600"}, None, "timeout must be"),
            ({"id": "tm0", "timeout": 0}, None, "timeout must be"),
            ({"id": "cnb", "count": True}, None, "count must be"),
            ({"id": "cny", "canary": "yes", "expect": "killed"}, None, "canary must be"),
            ({"id": "iss", "expect": "open", "reason": "r", "issue": "#25"}, None, "issue must be"),
            ({"id": "rsn", "expect": "equivalent", "reason": 5}, None, "reason must be"),
            ({"id": "abs", "file": "/etc/hosts"}, None, "file must be"),
            ({"id": "esc", "file": "src/../../x.cs"}, None, "file must be"),
        ]
        for first, second, needle in cases:
            with self.subTest(needle):
                errs = self.errors(*[m for m in (first, second) if m])
                self.assertTrue(any(needle in e for e in errs), errs)

    def test_the_checked_in_lists_are_valid(self):
        # Every list under tests/mutants must still apply to the source: an engine change that moves a
        # mutant's text fails here, in PR CI, rather than in the weekly run.
        paths = sorted(glob.glob(os.path.join(rm.ROOT, "tests", "mutants", "*.toml")))
        self.assertTrue(paths)
        mutants = rm.load_lists(paths)
        self.assertEqual(rm.check(mutants, rm.ROOT), [])
        self.assertEqual({m["expect"] for m in mutants if m.get("canary")}, {"killed", "survives"})


class ChangedListsTests(unittest.TestCase):
    """A PR runs the lists it changed, plus the canaries."""

    def setUp(self):
        self.root = tempfile.mkdtemp()
        os.makedirs(os.path.join(self.root, "tests", "mutants"))
        for name in ("canary", "hang", "joins"):
            with open(os.path.join(self.root, "tests", "mutants", name + ".toml"), "w", encoding="utf-8") as f:
                f.write("")

    def path(self, name):
        return os.path.join(self.root, "tests", "mutants", name + ".toml")

    def test_a_changed_list_runs_with_the_canaries(self):
        self.assertEqual(rm.lists_for_changes(["src/X.cs", "tests/mutants/hang.toml\n"], self.root),
                         [self.path("canary"), self.path("hang")])

    def test_no_changed_list_runs_only_the_canaries(self):
        self.assertEqual(rm.lists_for_changes(["docs/ci.md", ""], self.root), [self.path("canary")])
        self.assertEqual(rm.lists_for_changes(["tests/mutants/canary.toml"], self.root), [self.path("canary")])

    def test_a_deleted_list_is_not_run(self):
        self.assertEqual(rm.lists_for_changes(["tests/mutants/gone.toml", "tests/mutants/joins.toml"], self.root),
                         [self.path("canary"), self.path("joins")])

    def test_a_runner_or_workflow_change_runs_only_the_canaries(self):
        self.assertEqual(rm.lists_for_changes(["scripts/ci/run_mutants.py", ".github/workflows/mutation.yml"], self.root),
                         [self.path("canary")])

    def test_changed_picks_the_lists_unless_some_are_named(self):
        changed = os.path.join(self.root, "changed.txt")
        with open(changed, "w", encoding="utf-8") as f:
            f.write("tests/mutants/hang.toml\n")
        picked = rm.parse_args(["--changed", changed])["lists"]
        self.assertEqual([os.path.relpath(p, rm.ROOT) for p in picked],
                         [os.path.join("tests", "mutants", "canary.toml"), os.path.join("tests", "mutants", "hang.toml")])
        self.assertEqual(rm.parse_args(["--changed", changed, "a.toml"])["lists"], ["a.toml"])
        self.assertEqual(rm.parse_args([])["lists"], sorted(glob.glob(os.path.join(rm.ROOT, "tests", "mutants", "*.toml"))))


class ParsingTests(unittest.TestCase):
    def test_tests_run_sums_assemblies_and_reads_no_match(self):
        out = ("Passed!  - Failed:     0, Passed:     4, Skipped:     0, Total:     4, Duration: 1 s - A.dll\n"
               "Failed!  - Failed:     1, Passed:     2, Skipped:     1, Total:     4, Duration: 1 s - B.dll\n")
        self.assertEqual(rm.tests_run(out), 8)
        self.assertEqual(rm.tests_run("No test matches the given testcase filter `X` in /a.dll"), 0)
        self.assertIsNone(rm.tests_run("crashed"))

    def test_failed_tests_keeps_each_cases_arguments(self):
        out = ('  Failed N.C.Plain [< 1 ms]\n'
               '  Failed N.C.Theory(join: "FULL JOIN", mirrored: False) [12 ms]\n'
               '  Failed N.C.Theory(join: "JOIN", mirrored: False) [6 ms]\n'
               '  Failed N.C.Long(sql: "SELECT l.a FROM l LE"\u00b7\u00b7\u00b7) [2 s]\n'
               '  Failed to negotiate protocol, waiting for response timed out\n'
               'Failed!  - Failed:     4, Passed:     0, Skipped:     0, Total:     4, Duration: 1 s - A.dll\n')
        self.assertEqual(rm.failed_tests(out), [
            'N.C.Long(sql: "SELECT l.a FROM l LE"\u00b7\u00b7\u00b7)', "N.C.Plain",
            'N.C.Theory(join: "FULL JOIN", mirrored: False)', 'N.C.Theory(join: "JOIN", mirrored: False)'])
        self.assertEqual(rm.test_method('N.C.Theory(join: "JOIN", mirrored: False)'), "N.C.Theory")

    def test_mutated_lines_spans_each_occurrence(self):
        text = "a\nfoo\nb\nfoo(\n  x)\n"
        self.assertEqual(rm.mutated_lines(text, "foo"), [2, 4])
        self.assertEqual(rm.mutated_lines(text, "foo(\n  x)"), [4, 5])
        self.assertEqual(rm.mutated_lines(text, "b\n"), [3])

    def test_an_interrupt_kills_the_process_group_before_it_propagates(self):
        pidfile = os.path.join(tempfile.mkdtemp(), "pid")
        child = ("import os, subprocess, time; subprocess.Popen(['sleep', '30']); "
                 f"open({pidfile!r}, 'w').write(str(os.getpgid(0))); time.sleep(30)")

        def interrupt(signum, frame):
            raise KeyboardInterrupt
        old = signal.signal(signal.SIGALRM, interrupt)
        signal.setitimer(signal.ITIMER_REAL, 1.0)
        try:
            with self.assertRaises(KeyboardInterrupt):
                rm.run_cmd([sys.executable, "-c", child], None, 60)
        finally:
            signal.setitimer(signal.ITIMER_REAL, 0)
            signal.signal(signal.SIGALRM, old)
        with open(pidfile) as f:
            group = int(f.read())
        for _ in range(50):  # the orphaned `sleep` is reaped by init a moment later
            try:
                os.killpg(group, 0)
            except ProcessLookupError:
                return
            time.sleep(0.1)
        self.fail(f"process group {group} still alive")

    @unittest.skipUnless(os.path.isfile(BUILT_CORE), "needs a Release build of DbspNet.Tests")
    def test_the_il_hash_ignores_debug_identifiers_but_not_code(self):
        with open(BUILT_CORE, "rb") as f:
            data = bytearray(f.read())
        base = rm.without_debug_identifiers(bytes(data))
        # The CodeView entry's PDB GUID (as a whitespace edit changes it): ignored.
        guid = bytes(data).index(b"RSDS") + 4
        debug = bytearray(data)
        debug[guid] ^= 0xFF
        self.assertEqual(rm.without_debug_identifiers(bytes(debug)), base)
        # A user string in the metadata (as a changed literal would be): not ignored.
        name = bytes(data).index("IncrementalJoinCore".encode())
        code = bytearray(data)
        code[name] ^= 0x01
        self.assertNotEqual(rm.without_debug_identifiers(bytes(code)), base)

    def test_a_timeout_kills_the_process_group(self):
        code, out = rm.run_cmd([sys.executable, "-c", "import time; time.sleep(30)"], None, 1)
        self.assertEqual(code, 124)
        self.assertIn("timed out", out)


if __name__ == "__main__":
    unittest.main()
