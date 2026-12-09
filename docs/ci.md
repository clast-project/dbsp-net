# CI

Two GitHub Actions workflows gate the repository (docs/design-robustness.md, Phases 0 and 1).

| Workflow | Job | What it checks |
|---|---|---|
| `ci.yml` (every push to main, every PR) | `build-test (x64, arm64)` | Release build with analyzers as errors, the full test suite (with the sqllogictest PR slice, below), the Nexmark B/ev gate ([benchmarks-bev-gate.md](benchmarks-bev-gate.md)) |
| | `ci-scripts` | the tests for `scripts/ci` (the flake reporter and the quarantine list) |
| | `record-flakes` | push to main only: files the failed tests as issues (below) |
| `nightly.yml` (07:17 UTC, manual, PRs that change it) | `bounded-memory (forced, forced-critical)` | the full suite under forced spilling ([design-bounded-memory.md](design-bounded-memory.md)) |
| | `quarantined (x64, arm64)` | the quarantined tests, alone (below) |
| | `nexmark-bev (x64, arm64)` | the B/ev gate on the newest 10.0.x runtime |
| | `tpcdi-gold` | TPC-DI SF=3 gold output ([benchmarks-tpcdi-gate.md](benchmarks-tpcdi-gate.md)) |
| | `random-programs (x64, arm64)` | the random-program oracles at nightly size (below) |
| | `sqllogictest (x64, arm64)` | select4, select5 and the day's rotation of the sqllogictest corpus (below) |
| | `record-flakes` | nightly on main only: files the failed tests as issues (below) |

CI builds and tests in **Release**. A plain local `dotnet test` runs **Debug**, where the JIT keeps
locals alive to the end of their method. A test about object lifetimes has to pass in both
configurations: see the GcSurvival case below.

## Random programs

The random-program oracles (`tests/DbspNet.Tests/EndToEnd/RandomPrograms`, Phase 1 of
[design-robustness.md](design-robustness.md)) generate programs over six column-type families and
check each one after every tick, incremental ≡ batch and W=1 ≡ W=N. A second test checks serial
runner ≡ parallel runner. Two checkpoint-chaos tests interrupt the same programs: they checkpoint at
ticks (or runner batches) the seed picks, restore or re-shard, and must match the uninterrupted run.
The reference test (`BatchOracleEqualsDuckDb`) compares each program's final views with DuckDB's,
run in-process from the `DuckDB.NET.Data.Full` package, a test-only dependency with native
libraries for linux-x64, linux-arm64 and osx; every CI job that runs the test suite loads it.
The tests carry `[Trait("Category", "RandomPrograms")]`.

- **PR CI** runs a fixed-seed subset in `build-test`, as part of the full suite: 30 programs per
  family and stream mode, and 30 runner programs per family; for checkpoint chaos, 15 engine
  programs per family and stream mode and 15 runner programs per family; and for the DuckDB
  reference, 30 programs per family and stream mode. It takes a few seconds.
- **The nightly `random-programs` job** sets `DBSPNET_RANDOM_PROGRAMS=4000` (per family and stream
  mode, as does the DuckDB reference; the runner test takes a quarter of that, engine checkpoint
  chaos a quarter, runner checkpoint chaos an eighth) and `DBSPNET_RANDOM_SEED` to the run id. The seed
  is the same on x64 and arm64, so a failure on one only is an architecture difference. The step
  summary records the seed. A failure is red, and `record-flakes` files it like any failed test.
  Triage relabels a real divergence `bug`.
- **A failure message** starts with the failing program's seed, family and stream mode, then a
  replay command, then the divergence (tick, view, which two runs differ, the differing rows). It
  ends with the program: its SQL and its change stream, shrunk to the smallest one that still
  diverges. Program i of a run has seed `DBSPNET_RANDOM_SEED + i`, so this replays it alone:

  ```
  DBSPNET_RANDOM_SEED=<seed> DBSPNET_RANDOM_PROGRAMS=1 dotnet test tests/DbspNet.Tests \
    --filter "FullyQualifiedName~RandomProgramTests"
  ```

  The message prints the exact command, filtered to the failing test, with the program count that
  makes that test run the one program (the runner tests divide the count). A checkpoint-chaos
  failure also prints its chaos plan, which the seed fixes too.

  A program is a pure function of (family, seed, stream mode), built with `System.Random`'s seeded
  algorithm, which gives the same sequence on every runtime and architecture.
- **A real divergence** gets a fix and a regression test in `RandomProgramFindingsTests` that fails
  with the fix undone. If the divergence is deliberate, it is listed with its reason in
  design-robustness.md, Phase 1; a deliberate difference from DuckDB also goes into
  `DuckDbReference.Differences` (or, for a spelling, `Rewrites`) with a program in
  `RandomProgramOracleTests` that needs it. Never widen the comparison to make one pass. The comparison is
  exact under the engine's own row equality: a double's -0.0 is 0.0 and every NaN is one value.

## sqllogictest

The sqllogictest gate (`tests/DbspNet.Tests/EndToEnd/SqlLogicTest`, Phase 1 item 3 of
[design-robustness.md](design-robustness.md)) runs SQLite's sqllogictest corpus as Feldera runs it:
hydromatic's `sql-logic-test` jar (0.3, MIT), whose `PostgresPolicy` decides which `skipif` /
`onlyif` records apply (we answer to `postgresql`). Each query becomes a view over the tables'
change history, pushed over three ticks with rows retracted and reinserted on the way, and checked
incremental ≡ batch after each tick and against the file's answer after the last. A query passes,
is skipped for a class in `SltClasses.cs` (each names a `docs/skipped.md` entry or a dialect
difference; `EveryClass_PointsAtAWrittenReason` checks the entries exist), or fails. Only a
refusal (the query does not compile) or an error the batch evaluator raises too is ever classified;
a wrong answer never is.

- **PR CI** runs the vendored slice in `build-test`, as part of the full suite
  (`SltGateTests.PrSlice_MatchesTheBaseline`): select1–3 whole, and the first 500 queries of
  select4 and 1,000 of one file from each `index/*` and `random/*` directory, 16 files gzipped in
  `SqlLogicTest/corpus` (0.5 MB, with the corpus's LICENSE and NOTICE), cut by
  `scripts/sqllogictest/slice.py`. Every record that does not pass is listed with its class in
  `SqlLogicTest/baseline.txt`, and the run must match it exactly: a query that passed and now does
  not fails the gate, and so does one that now passes. The baseline moves only deliberately: on a
  mismatch the test writes the run's own baseline to `$TMPDIR/dbspnet-slt-baseline.txt` and names
  it; review the diff and copy it over. About 30 s on the M4 (the files run in parallel).
- **The nightly `sqllogictest` job** fetches the jar from Maven Central
  (`scripts/sqllogictest/fetch.sh`, pinned by version and SHA-1, cached by actions/cache) and sets
  `DBSPNET_SLT_CORPUS`. `SltGateTests.Nightly_HasNoUnexplainedFailure` runs select4 and select5
  whole and the day's rotation: `SltGateTests.FilesPerNight` (20) consecutive files of the sorted
  corpus (`evidence/` excepted: SQLite's language-feature files, triggers, REINDEX and the like), by UTC day, so the 610
  files come round about monthly. It stops starting files after 20 minutes. It fails on any
  failure no class explains; the step summary has the pass-rate table.
- **A failure message** gives `file:line`, the detail (the differing values, or the error), the
  record's SQL, and the replay:

  ```
  DBSPNET_SLT_CORPUS=<dir> DBSPNET_SLT_FILES=<file> dotnet test tests/DbspNet.Tests -c Release \
    --filter "FullyQualifiedName~SltGateTests.Nightly"
  ```

  (`DBSPNET_SLT_FILES` takes a comma-separated list and runs it whole, with no time budget.)
- **A real bug** gets a fix and a regression test in `SltFindingsTests` that fails with the fix
  undone. A gap or a dialect difference gets a class with its written reason, never a wider
  comparison.

## Flaky tests

A flaky test is one that fails without a code cause. The rule: **record it, never retry it.** A
retry turns a red run green and hides the one signal we have, which is the failure.

### Nothing retries

Checked on 2026-12-07:
- Neither workflow has a retry step, a `continue-on-error`, or a rerun action.
- The test project has no `.runsettings` or `xunit.runner.json`, and it uses no retry package or
  attribute: only xunit 2.9.3, and no `RetryFact`, `SkippableFact` or similar.
- The nightly scripts (`scripts/tpcdi-gold/*.sh`) build data and specs. They don't run tests.
- Three loops in tests look like retries but aren't. They redo setup or wait for a GC condition, a
  bounded number of times, and then assert once:
  - `GcSurvivalTests.Promotions_AndDeaths_AreChargedToTheirCategory` redoes its allocation phase
    if another test's GC landed inside it, before any assertion has run. It also collects until
    the kept arrays leave gen0, because the GC chooses whether to promote.
  - `GcSurvivalTests.TheSentinel_PollsAfterEveryGc` forces up to 10 GCs until the sentinel has
    polled, then asserts that it did.
  - `KeyProbeTests` runs one pass unmeasured, every time, so that one-off runtime allocations land
    outside the pass it measures.

  None of them reruns a failed assertion.

GitHub's **Re-run failed jobs** button is a manual retry. Before you use it on a red run, file the
flake as an issue (see "Recording" below), so the rerun isn't quiet.

### How a flake is recognized

- **On main and in the nightlies, a failed test is presumed flaky.** The code already passed its
  PR's CI, so a failure there is a flake, a dependency or runtime drift, or merge skew. All three
  need an issue, so `record-flakes` files one for every failed test. Triage decides which it is:
  a real regression gets relabelled `bug`.
- **On a PR, a failed test is presumed to be the PR's own fault.** Nothing is filed
  automatically, but the run's step summary lists the failed tests ("List failed tests"). If a
  failure has nothing to do with your change, file it with the **Flaky test** issue template.
  Do the same for a flake you see locally.

### Recording

`scripts/ci/report_test_failures.py` reads the TRX files of the failed run:

- **One issue per test**, titled `Flaky test: Namespace.Class.Method` and labelled `flaky-test`.
  The title is the key: a theory's cases all share one issue. Don't rename these issues. Labels
  don't matter to the lookup, so an issue triaged to `bug` still collects the test's next
  failure.
- **A test with an open issue gets a comment.** A test whose issue is closed has it reopened and
  gets a comment. A quarantined test's failure goes to the issue its trait names.
- **The issue or comment records** the run link, the workflow and event, the commit, where it
  failed (x64 or arm64, or the nightly suite), and the failure message with the top of the stack.
- **A test step that fails with no failed test in its TRX** is recorded as
  `Flaky test: <workflow> / <job> (<where>) aborted`. That covers a testhost crash or a hang.
  Each test run has its own `timeout` inside its job's limit: 20 minutes in `build-test` and
  `quarantined`, and 90 minutes in the forced suites. So a hung run is killed with exit 124 while
  there's still time to save its exit code and upload its results.
  The step writes its exit code to `TestResults/test-exit-code.txt` so the reporter can tell
  these apart from failures elsewhere, such as the B/ev gate or the forced suites' wall-time floor.
- **The B/ev and TPC-DI gates are deterministic checks, not tests.** A failure in one of them
  shows as a red job and isn't filed.

`record-flakes` only reports. It runs after the test jobs have failed and can't change their
result, so the run stays red. It has `issues: write` and `contents: read`, nothing else. It runs
only for `push` (ci.yml), or a scheduled or manual run (nightly.yml), on `refs/heads/main`, and
never for `pull_request`. Its token can't be a PR's, a fork's or any other. Both workflows use
`pull_request`, never `pull_request_target`.

To try the reporter locally, without writing anything:

```
dotnet test tests/DbspNet.Tests --logger "trx;LogFileName=r.trx" --results-directory /tmp/r
python3 scripts/ci/report_test_failures.py --file-issues --dry-run local=/tmp/r
```

`--dry-run` still searches the real issues, which is read-only, and prints the `gh` commands it
would run.

### Quarantine

A test that keeps flaking and can't be fixed yet can be quarantined. The trait names its issue:

```csharp
[Fact]
[Trait("Flaky", "#42")]   // https://github.com/clast-project/dbsp-net/issues/42
public void SomethingTimingDependent() { ... }
```

- **Every gating run excludes it** with `--filter "Flaky!~#"`: `build-test` and both
  `bounded-memory` suites.
- **Each of those jobs prints the quarantined list** first, in its "Quarantined tests" step and in
  the step summary, with each test's issue, file and line (`scripts/ci/quarantine.py`).
- **The trait must name an issue.** A `Flaky` value that isn't `#NN` fails that step, so a test
  can't be quarantined without one. So does a `"Flaky"` literal that isn't part of a
  `Trait("Flaky", "#NN")`, such as a trait built from a constant, which the list couldn't read.
- **The trait can be written in any form:** stacked, grouped with other attributes
  (`[Fact, Trait("Flaky", "#42")]`), split across lines, or on the same line as the method.
  Neither a commented-out trait nor trait text inside a string literal counts.
- **The trait can go on a class**, which quarantines every test in it.
- **The nightly `quarantined` job runs only the quarantined tests** (`--filter "Flaky~#"`), in the
  default env, on x64 and arm64. Its failures go red and are commented on the test's issue. That
  run is the test's record while it's quarantined.
- **The PR that adds the trait** links the issue and says why the test can't be fixed now.

### Leaving quarantine

There are two ways out. In both, the PR that removes the trait closes the issue (`Fixes #NN`).

1. **Fixed with a reproduction.** The cause is understood, and a mutation shows it: with the fix
   undone, the test fails deterministically, locally or under a stated condition. The same PR
   removes the trait. Its own CI (x64 and arm64) is the first green run.
2. **Fixed without a reproduction.** The fix merges with the trait still in place. The test then
   needs **5 consecutive green nightly `quarantined` runs on both arches**, with no new comment on
   its issue. Then a PR removes the trait and links those runs.

If a released test fails again, `record-flakes` reopens its issue.

### The first case: GcSurvival (2026-12-07)

`GcSurvivalTests.Promotions_AndDeaths_AreChargedToTheirCategory` failed every time locally (M4,
arm64, .NET 10.0.15) at `Assert.Equal(keptBytes, k.Died2)`: after `holder.Arrays = null` and a
full blocking GC, the kept arrays were still alive. It was not a flake, and it wasn't new:

| Before the fix | Release | Debug |
|---|---|---|
| the test alone (main, 76155a4) | passes, 3 of 3 | **fails, 3 of 3** |
| full suite | passes, main (4,130 passed, 0 failed) | **fails**, the 2026-12-06 tree f647163 (only this test; 4,104 passed) |
| Release IL under `DOTNET_JITMinOpts=1`, `DOTNET_TieredCompilation=0`, or `DOTNET_TC_OnStackReplacement=0` | passes | |

After the fix, the full Debug suite passes (4,130 passed, 0 failed), and so does the test alone, 3 of 3.

It fails only with Debug (debuggable) codegen, on code that hasn't changed since 2026-12-02. So
"passed on 12-06, failed on 12-07" reflects a change from a Release run to a Debug one, not a code
change.

**The cause.** The test built its list inline: `holder = new Holder { Arrays = TrackArrays(kept, 100) }`.
In debuggable code the JIT keeps the returned list in a frame temp that stays reported live until
the method returns, so nulling the field didn't make the arrays unreachable.

**The fix** builds the holder in a `NoInlining` helper (`NewHolder`), so the list never appears in
the test's own frame. Moving only the later `CollectUntilOutOfGen0(holder.Arrays!)` argument out
of the frame did not fix it. The fix is confirmed by mutation: with the call site put back, Debug
fails again at the same assertion.

PR #11 had fixed an earlier variant of this test, a real CI flake: gen0 survivors weren't always
promoted. That cause was different. CI runs Release, so it never saw this one.
