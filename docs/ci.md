# CI

Three GitHub Actions workflows gate the repository (docs/design-robustness.md, Phases 0 and 1).

| Workflow | Job | What it checks |
|---|---|---|
| `ci.yml` (every push to main, every PR) | `build-test (x64, arm64)` | Release build with analyzers as errors, the full test suite (with the sqllogictest PR slice and the cgroup memory tests, below), the Nexmark B/ev gate ([benchmarks-bev-gate.md](benchmarks-bev-gate.md)) |
| | `ci-scripts` | the tests for `scripts/ci` (the flake reporter, the quarantine list, the mutation runner), including that every checked-in mutant still applies to the source |
| | `record-flakes` | push to main only: files the failed tests as issues (below) |
| `nightly.yml` (07:17 UTC, manual, PRs that change it) | `bounded-memory (forced, forced-critical, each also -programs)` | the full suite under forced spilling, `ClusterProgramTests` and `CodecExchangeProgramTests` in jobs of their own ([design-bounded-memory.md](design-bounded-memory.md)) |
| | `exchange-codec` | the full suite with every parallel SQL circuit's exchanges encoding each batch (below) |
| | `quarantined (x64, arm64)` | the quarantined tests, alone (below) |
| | `nexmark-bev (x64, arm64)` | the B/ev gate on the newest 10.0.x runtime |
| | `tpcdi-gold` | TPC-DI SF=3 gold output ([benchmarks-tpcdi-gate.md](benchmarks-tpcdi-gate.md)) |
| | `random-programs (x64, arm64) × 4 shards` | the random-program oracles at nightly size, split by theory across four jobs per arch (below) |
| | `corruption (x64, arm64)` | the checkpoint corruption sweep at nightly size (below) |
| | `crash-loops (x64, arm64) × 5 shards` | the real-process crash loops at nightly size, split across five jobs per arch (below) |
| | `sqllogictest (x64, arm64)` | select4, select5 and the day's rotation of the sqllogictest corpus (below) |
| | `record-flakes` | nightly on main only: files the failed tests as issues (below) |
| `mutation.yml` (Sundays 05:23 UTC, manual, PRs that change it or the lists) | `mutants` | the hand-written mutants of the core operators must each be killed (below) |
| | `file-issues` | on main only: files each surviving mutant as an issue (below) |
| `cluster-windows.yml` (manual) | `cluster-windows` | the cluster's tests on Windows (below) |

CI builds and tests in **Release**. A plain local `dotnet test` runs **Debug**, where the JIT keeps
locals alive to the end of their method. A test about object lifetimes has to pass in both
configurations: see the GcSurvival case below.

## Exchange codec

In one process an exchange hands over objects, so nothing would show that a batch survives being sent as bytes. With
`DBSPNET_EXCHANGE_CODEC_STATS` set to a file, the test assembly gives every parallel circuit that the public SQL entry points compile
a backend that encodes each batch in Send and decodes it in Receive (`tests/DbspNet.Tests/Circuit/CodecExchange.cs`;
[design-distributed.md](design-distributed.md), D14). Every test's own assertions then judge the result. An
exchange without a codec fails the build and is named. The nightly `exchange-codec` job runs the default suite this way, and
fails if no batch was encoded. Before a push that touches the compiler's exchanges or the codec:

```bash
DBSPNET_EXCHANGE_CODEC_STATS=$PWD/TestResults/codec-stats.txt dotnet test tests/DbspNet.Tests -c Release
```

The file gets the counts by exchange and kind of bucket. Not covered: typed plans, circuits a test builds by hand, and those it
compiles with an `ExecutionShape` of its own.

## The cluster on Windows

What a cluster does with processes, their start times, kills, its guard, sockets and spill files has code of its own on Windows
([design-distributed.md](design-distributed.md) §6.5). `cluster-windows.yml`, started by hand, runs the tests whose class begins with
`Cluster` there, and then looks for a process that they left. It takes about 5 minutes. Nothing else of the suite runs on Windows. Start it after a change to
`src/DbspNet.Cluster` or to the TCP transport. A test that cannot run there says why: `[FactNotOnWindows("...")]` reports it as skipped.

## Random programs

The random-program oracles (`tests/DbspNet.Tests/EndToEnd/RandomPrograms`, Phase 1 of
[design-robustness.md](design-robustness.md)) generate programs over six column-type families and
check each one after every tick, incremental ≡ batch and W=1 ≡ W=N. A second test checks serial
runner ≡ parallel runner. Two checkpoint-chaos tests interrupt the same programs: they checkpoint at
ticks (or runner batches) the seed picks, restore or re-shard, and must match the uninterrupted run.
The reference test (`BatchOracleEqualsDuckDb`) compares each program's final views with DuckDB's,
run in-process from the `DuckDB.NET.Data.Full` package, a test-only dependency with native
libraries for linux-x64, linux-arm64 and osx; every CI job that runs the test suite loads it.
The data-error gate (`DataErrors_EndInAValueOrOneCleanError`, [design-data-errors.md](design-data-errors.md))
runs the same engine oracle over six boundary-value families (`edge-text`, `edge-time`,
`edge-decimal`, each in both dialects), at the same counts: every program must end in the batch
oracle's value or one clean data error, and the oracle range-checks each DATE, TIMESTAMP and
DECIMAL it produces, so a silently wrapped value fails even when every engine agrees.
`ClusterRandomProgramTests` runs programs of every family in the groups of a simulated cluster
([design-distributed.md](design-distributed.md), D14); the seed also picks the worker count, the
placement, the order in which a worker hears its sources, and which messages its network delays or repeats.
The tests carry `[Trait("Category", "RandomPrograms")]`.

- **PR CI** runs a fixed-seed subset in `build-test`, as part of the full suite: 30 programs per
  family and stream mode, and 30 runner programs per family; for checkpoint chaos, 15 engine
  programs per family and stream mode and 15 runner programs per family; and for the DuckDB
  reference, 30 programs per family and stream mode; and 15 per family and stream mode through a simulated cluster. It takes a few seconds.
- **The nightly `random-programs` job** sets `DBSPNET_RANDOM_PROGRAMS=4000` (per family and stream
  mode, as does the DuckDB reference; the runner test takes a quarter of that, engine checkpoint
  chaos a quarter, the simulated cluster a quarter, runner checkpoint chaos an eighth) and `DBSPNET_RANDOM_SEED` to the run id. The seed
  is the same on x64 and arm64, so a failure on one only is an architecture difference. The step
  summary records the seed. A failure is red, and `record-flakes` files it like any failed test.
  Triage relabels a real divergence `bug`.
- **Shards.** The job runs as five shards per arch, `random-programs (<arch>, k/5)`, split by theory
  with a test filter: 1, every theory the others don't name (the engine, DuckDB, runner and
  checkpoint-chaos oracles, about 20 minutes on the runners); 2, `DataErrors_*` and
  `WeightArithmetic_*` (about 17); 3, `IngestErrors_AreRejectedCleanly_*` (about 13); 4,
  `IngestErrors_AreQuarantined_*` and the ingest facts (about 13); 5, `ClusterRandomProgramTests`, which
  took shard 1 past 25 minutes. One job of 40 minutes held all
  of it until the data-error gates (#48, #50, #52) and the weight-order gate (#57) took it to about
  63 (issues #53, #54). A new theory runs in shard 1 unless a shard names it; if that takes shard 1
  past about 25 minutes, give it a shard of its own (the matrix, the `/5` and the filter) rather
  than minutes. Each shard uploads `nightly-random-programs-<arch>-shard<k>`, and an aborted shard
  files under `Nightly / nightly (random-programs-<arch>) aborted`, one issue per arch.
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

## Corruption sweep

`ChecksumCorruptionTests` (`tests/DbspNet.Tests/Persistence`, `[Trait("Category", "Corruption")]`;
Phase 2 of [design-robustness.md](design-robustness.md), content checksums in
[persistence.md](persistence.md)) writes real checkpoints in seven configurations (serial and
parallel, run and stream layouts, uncompressed runs, restore and re-shard) and flips one bit per trial anywhere in any
file. Offline verify must flag every flip; the restore and the ticks after it must either fail with a
`CorruptStateException` naming the flipped file or (a block no later tick read) match the
uncorrupted run. Any other exception or a different answer fails the test. The same class flips
every byte of a tick journal, sampled bytes of a WAL, and spill files under forced spilling. `BatchCodecTests` flips bits in
the frames of exchange batches under the same setting.

- **PR CI** runs 150 flips per configuration in `build-test`, as part of the full suite (about
  5 seconds).
- **The nightly `corruption` job** sets `DBSPNET_CORRUPTION_FLIPS=5000`: 35,000 checkpoint flips
  per architecture (about 4 minutes on the runners). Flip i of a configuration is seeded by i, so the nightly is a superset of PR CI, and a
  failure, which names its configuration and flip, replays with `DBSPNET_CORRUPTION_FLIPS=<i + 1>`
  and `--filter "FullyQualifiedName~ChecksumCorruptionTests"`. A failure is red, and `record-flakes`
  files it like any failed test.

## Crash loops

The real-process crash loops (`tests/DbspNet.Tests/Persistence/CrashLoops`,
`[Trait("Category", "CrashLoops")]`; Phase 2 of [design-robustness.md](design-robustness.md),
"Crash recovery" in [persistence.md](persistence.md)) run a child process
(`dotnet DbspNet.Tests.dll crash-child <spec.json>`) over a store on disk, one launch after another:
killed with SIGKILL at the k-th file mutation of a category (checkpoint, journal, WAL, spill,
compaction), on a full disk, on a read-only store, on slow fsync, and finally let finish. Every
restart must land on a commit, and the last launch's views must equal an uninterrupted run. Twelve
configurations: serial and parallel (with restarts at another W), run and stream layouts, a snapshot
every batch, the journal with or without snapshots, the WAL, managed traces (the only ones that
compact in the background), the forced bounded-memory settings (every run and every in-step
delta spills), and two with Delta sources and Truncate, Incremental and Changelog Delta sinks, whose
kills also land in sink data files and Delta log commits and whose final sinks must equal an
uninterrupted run's (exactly-once output; the changelog row for row with batch ids).

- **PR CI** runs one fixed seed per configuration in `build-test`, as part of the full suite
  (about 70 seconds of child processes, in four test classes that run in parallel).
- **The nightly `crash-loops` job** sets `DBSPNET_RANDOM_PROGRAMS=2000` and `DBSPNET_RANDOM_SEED` to
  the run id: 10 loops per configuration (`n / 200`), from seed base + i, three full-disk points per
  category, and kills on a timer from the parent as well. A failure prints the configuration, the
  seed and every launch's spec and output; `DBSPNET_RANDOM_SEED=<seed> DBSPNET_RANDOM_PROGRAMS=1`
  replays its loop (a timer kill only approximately), whichever shard it ran in.
- **Shards.** The job runs as five shards per arch, `crash-loops (<arch>, k/5)`, each with
  `DBSPNET_CRASH_SHARD=k/5`: loop i of every configuration runs in shard i mod 5 + 1, so each shard
  runs two loops of every configuration in every test class, and the shards take about the same
  time (about 10 minutes of tests on the runners). The step limit is 30 minutes per shard, so a
  hang still turns its job red. One job of 45 minutes held the suite until the Delta
  configurations (#39) and step faults (#40) roughly doubled it; the slowest classes run their
  cases one after another, so the job's time was the disk-full class's alone (issues #41, #42).
  Each shard uploads `nightly-crash-loops-<arch>-shard<k>`. A failed test files under its own
  name, as anywhere; a shard that times out or crashes files under `Nightly / nightly
  (crash-loops-<arch>) aborted`, one issue per arch whichever shard it was, with the shard in the
  issue's "Where" line. If the suite grows again, add shards (the matrix and the `/5`) rather than
  minutes. The real full-disk test mounts a tmpfs with
  the runners' passwordless sudo, and on macOS makes an `hdiutil` image; elsewhere it says it skipped.

## Memory limits

The memory-limit tests (`[Trait("Category", "MemoryLimits")]`; [design-memory-limits.md](design-memory-limits.md)
§6.5) run on the crash-loop harness, in PR CI's `build-test` on both arches, as part of the full suite:

- `MemoryLimitTests`: a real out-of-memory under `DOTNET_GCHeapHardLimit` in a child process, in a step (W=1
  and W=2), a checkpoint and a restore; each must be that phase's budget error, poisoned, then recover under a
  larger limit to the oracle. About 25 seconds. Every OS (macOS and Windows locally).
- `CgroupMemoryLimitTests`: each child in a 1 GiB `systemd-run` scope (the runners' passwordless sudo), only
  with `DBSPNET_CGROUP_TESTS=on`, which `build-test`'s Test step and the mutation job set; off, they return at
  once, and on, a scope that cannot be made fails them. The gate (default heap limit, bounded-memory mode) must
  never be killed by the kernel; the recovery test is killed on purpose and must recover.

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

## Mutation testing

`mutation.yml` runs `scripts/ci/run_mutants.py` weekly over the mutants in `tests/mutants/*.toml`
(Phase 1 item 4 of [design-robustness.md](design-robustness.md)). A mutant is one exact text
replacement in one source file: a flipped comparison, a negated weight, a dropped NULL check, or the
reverted form of a past fix. Each names the tests that should kill it. A mutant the tests don't
detect is a missing test.

```toml
[[mutant]]
id      = "join-residual-negated"
file    = "src/DbspNet.Core/Operators/Stateful/IncrementalJoinCore.cs"
find    = "return residual(row);"     # must occur `count` times (default 1); all are replaced
replace = "return !residual(row);"
count   = 2
tests   = "FullyQualifiedName~DbspNet.Tests.Sql.JoinResidualPushdownTests"
expect  = "killed"                    # killed | equivalent | open
```

**Scope.** The core operators: in `DbspNet.Core`, Z-set collections and row comparison, the linear
operators, integrate/distinct, the joins (incl. residuals and deferred residual errors), aggregation,
TOP-K and rank, window aggregates, LATENESS and temporal filters, and the semi-naive fixpoint; in
`DbspNet.Sql`, the structural and typed aggregators, the two expression compilers (3VL, NULLs,
checked arithmetic), join and aggregate emission in `PlanToCircuit`, and the optimizer's narrowing
gates. Left out: `BatchPlanEvaluator` (the oracle), the parser and resolver (sqllogictest covers
them), spine, sketches, spill internals and persistence codecs.

**How a run scores.** Builds are deterministic, so an assembly's hash says which source it came from.
The runner never trusts a timestamp (the stale-mutant landmine: a file restored from a backup keeps
an old mtime and the incremental build keeps the mutant binary):

1. A clean (`--no-incremental`) build; the engine assemblies' hashes are recorded. The union of
   every mutant's filter must pass on this pristine build.
2. The canaries (`tests/mutants/canary.toml`): one mutant its tests kill, and the same mutant under
   a filter that can't reach it, which must survive. If either comes out otherwise, the run is
   invalid (exit 3): the runner can't tell a kill from a survivor.
3. Each mutant: apply, build, and require its assembly's hash to have changed (if not, a clean
   rebuild). The code must have changed too: a second hash zeroes what a deterministic build derives
   from the PDB or the content hash (PDB id and checksum, MVID, timestamps), since a whitespace-only
   edit changes those bytes (71 of `DbspNet.Core.dll` for one blank line) and nothing else. Same
   code = a no-op, a list error. Run its filter (a failure with no test summary, such as a crashed
   test host, counts as a kill only if the same filter passes on the pristine build; if it fails
   there too, the run is invalid). Restore and touch the file (an interrupt at any point after the
   write, even mid-write, restores it; the restore itself holds SIGINT/SIGTERM until done and swaps
   the file in with one rename, so it is never half-written), rebuild, and require every hash to be pristine again, or the
   run aborts.
4. A mutant expected killed that survives its filter reruns the whole suite (`Flaky!~#`). The tests
   that fail there run again on the pristine build: one that fails there too (broken, flaky) didn't
   kill the mutant (compared case by case: another case of the same theory failing doesn't count); a rerun that times out or fails without naming a test makes the run invalid
   rather than calling the mutant a survivor, as does a mutant run that crashed (naming no test)
   against a pristine run with failures of its own. Killed by the rest is a warning (its filter is too narrow). Survived is a
   finding; a coverage run of the whole suite on the pristine build then says whether any test runs
   the mutated lines, which separates "add an assertion" from "no test gets there yet".

**Reporting.** A list with a malformed entry (a typo in `expect`, an `equivalent` without a
`reason`) is refused before anything builds (exit 2): a typo must not become an exemption. The job
fails on a survivor or a broken list entry (a `find` that no longer matches,
a mutant that doesn't build, compiles to the same bytes, or whose filter runs no test). Each shard
(below) puts its summary table in its job summary ("Mutation testing (shard 2 of 3)"), and its
`results.json` (which records the shard), `summary.md` and per-mutant logs in its own
`mutation-results-<shard>` artifact. On main, `file-issues` downloads every shard's artifact and
opens one issue per finding (label `mutation-survivor`; "Surviving mutant: <id>" or "Mutant list
entry broken: <id>"), or comments on the open one, reopening it if closed. An invalid shard files
nothing, and neither does a shard that hit its time limit (an interrupt is an invalid run); a shard
with no `results.json` at all (killed outright, or its job never uploaded) is caught because every
other shard's results name the shard count. Either is reported as an error, and `file-issues` fails
after filing the other shards' findings.

**Shards.** The full run (weekly, or a dispatch without `only`) is a matrix of four jobs
(`fail-fast: false`): shard *I* of *N* (`run_mutants.py --shard I/N`) runs the mutants whose index in
the lists is *I* mod *N*. Every shard also runs the canaries and pays for its own clean build and
pristine test run, so each further shard saves less than the one before. A PR is three shards, an `only`
dispatch is one. Each shard has the 130-minute step limit (150 for the job). A mutant takes 26–28 s on the
runners: with three shards the slowest of the full run took 130 minutes on 2026-12-27, and one shard no
longer held `sql.toml` (264 of its 269 mutants in 130 minutes, on 2026-12-28). A day later nor did two
(161 of 168 in the slower one).

**Accepting a survivor.** Only after checking that the path is reachable (example: `IncrementalAggregateOp`
keeps no cached state for groups of 8 rows or fewer, so a checkpoint mutant survives every test
with small groups; that is a missing test, not an equivalent mutant):

- `expect = "equivalent"` with a `reason`: no observable result can change.
- `expect = "open"` with the `issue` it waits on: the mutant touches an undecided semantic question.
  None is open today; the last, `opt-min-not-presence`, became must-kill when #25 (signed
  presence) was decided.

Both still run every week without failing the job; if one is ever killed, the summary says the
exemption can go.

**Keeping the list alive.** `ci-scripts` checks on every PR that each `find` still occurs the
expected number of times, so an engine change that moves a mutant's text fails there and the entry
is updated in the same PR. A bug fix adds its reverted form as a mutant.

**On a PR.** A PR runs only the lists it changes, plus the canaries (`run_mutants.py --changed`, fed
the PR's diff against its base). A PR that changes the runner or `mutation.yml` runs the canaries,
which show the runner still tells a kill from a survivor; its unit tests (`test_run_mutants.py`) run
in `ci-scripts`. Every list together took 77–130 minutes by December 2026, against the step's
130-minute limit, so the full run is the weekly one on main, in shards; dispatch the workflow by hand
for a full run on a branch.

**Running it locally.**

```sh
python3 scripts/ci/run_mutants.py --check                       # validate the lists, no dotnet
python3 scripts/ci/run_mutants.py --only join-weight-not-multiplied --only sql-sum-bigint-unchecked  # chosen mutants (plus the canaries)
python3 scripts/ci/run_mutants.py --confirm-limit 0             # skip whole-suite reruns while iterating
python3 scripts/ci/run_mutants.py --shard 1/3                   # the second of three shards
git diff --name-only origin/main...HEAD > /tmp/changed.txt
python3 scripts/ci/run_mutants.py --changed /tmp/changed.txt     # what a PR would run
```

Results go to `TestResults/mutants` (give two concurrent runs different `--out` directories, and
different worktrees: both rebuild the same `bin/`). The runner restores each file itself; Ctrl-C or
SIGTERM kills the build or test in flight, restores the file it was on, and writes what was
scored as an invalid run (exit 3; the workflow's time limit ends a run this way, and no issue is
filed from it). SIGKILL can't be caught, so check `git status` after one.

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
    the kept arrays leave gen0, adding survivors before each GC: a compacting GC can keep a few
    in gen0 however often it runs (#237).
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
  A `<where>` ending in `-shard<k>` drops that suffix, so all the shards of one job share an
  issue (the crash loops, above). Each test run has its own `timeout` inside its job's limit:
  35 minutes in `build-test` (the suite takes 7 to 19 minutes there: the runners' speed varies about
  twofold), 20 minutes in `quarantined`, 30 minutes in a crash-loop shard, and 90 minutes
  in the forced suites. So a hung run is killed with exit 124 while
  there's still time to save its exit code and upload its results.
  A run killed at its limit leaves no TRX. In `build-test` its log tells a hang from a slow run: once no
  test has started or finished for 2 minutes, xUnit logs `[Long Running Test] '<name>'` for each one
  still running, and again every 2 minutes. A log that ends with the same names repeating is a hang; one
  without them was still getting through its tests. A few of these lines in a green run are only a
  long test running alone, such as the sqllogictest slice.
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

- **Every gating run excludes it** with `--filter "Flaky!~#"`: `build-test`, the
  `bounded-memory` jobs and `exchange-codec`.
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
