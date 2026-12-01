# Nexmark B/ev gate

A regression gate on per-row allocation (docs/design-robustness.md, Phase 0). It runs ten
Nexmark queries at W=1 and checks each one's managed allocation against a pinned baseline. It
fails if any query moves.

It runs in two places:
- On every push and PR, as the "Nexmark B/ev gate" step of `build-test` in
  `.github/workflows/ci.yml`. A change that moves B/ev fails its own PR, and that PR
  re-baselines.
- Nightly, as the `nexmark-bev` job in `.github/workflows/nightly.yml`. This catches drift
  that arrives with no commit, because CI installs the newest 10.0.x .NET runtime patch.

## What it measures

`dotnet run --project src/DbspNet.Benchmarks -c Release -- bevgate check` runs the same
measurement as `w1profile` (`W1ProfileBenchmark`), for the same ladder of queries: q0, q1, q2,
q22, q3, q20, q4, q9, q18, q19. Each query runs on a single non-parallel circuit. It gets
`runs` + 1 full passes over the generated stream first, so the JIT has tiered up. Then a fresh
circuit takes one measured pass, and the gate records the bytes that thread allocated
(`GC.GetAllocatedBytesForCurrentThread`), divided by the number of stream events.

The gate measures the configuration that ships: every optimizer and operator mode is left at its
default. `w1profile` run without lever arguments turns join-column pruning off and pins
non-linear narrowing to `Never`. So for q3, q4 and q20 its B/event column does not match the
gate's numbers. The other queries match.

## Why the gate can be exact

Bytes per event at W=1 are deterministic and host-independent
(docs/design-row-representation.md §25). A build of the same commit gave byte-identical tables
on the i9 and on the M4, which differ in CPU architecture, core count and .NET patch. Timing
(`ns/ev`) is noise and is not gated.

"Exact" here means ±0.1 B/ev. Repeated processes on one host agree to within a few KB per query,
out of 10^8–10^9 bytes. Examples: q9 measured +4,472 B (0.004 B/ev) in one run of six, and
q18 alternates between two values about 4.7 KB apart. The cause
is an occasional one-off runtime allocation on the measuring thread. The smallest real engine
change this instrument has recorded is about 1 B/ev, so a 0.1 B/ev tolerance separates noise
from real changes. The tolerance is stored in the baseline file (`toleranceBytesPerEvent`).

A query's output must also match exactly. A separate pass, after the allocation pass, counts
it over every tick: `outputDeltaRows` is the number of non-zero entries in each tick's output
delta, summed, and `outputNetWeight` is the sum of their weights, which is the size of the
integrated view. (The last tick's delta alone would miss a change in any earlier tick.) A
change there means the query's result changed, which is a correctness question before it is
a performance one.

## The baseline

`src/DbspNet.Benchmarks/Baselines/nexmark-bev.json` holds, for each query, the total bytes,
B/ev and the two output counts, plus the run parameters (`events`, `batch`, `runs`). A check always
measures with the baseline's parameters. The file also records the .NET runtime, the
architecture and the commit the measured code was built from: `HEAD` at write time, with
`+dirty` appended if anything other than the baseline file was uncommitted. These are for
diagnosis only and are not compared.

The job runs on both Linux x64 and Linux arm64 against the same file. Because the measure is
host-independent, one baseline covers every host, including a Mac.

## When it fails

The job summary has a per-query table: baseline bytes, measured bytes, Δ, Δ B/ev and output
rows. Each failing query is also reported as an annotation.

1. **Check whether the drift is meant.** On a PR, the cause is in that PR. On a nightly with no
   new commits, suspect the runtime (item 5). Otherwise, look at the commits since the last
   green run. A change
   to per-row work (operators, row representation, ingest/egest, the compiler's plan shapes)
   is expected to move B/ev. A change that wasn't meant to touch the row path is not.
2. **Reproduce locally** (≈20 s on the M4):
   `dotnet run --project src/DbspNet.Benchmarks -c Release -- bevgate check`. Build from
   clean if a stale binary is possible (see the mutant-restore and iCloud-copy notes).
3. **Unintended:** fix it. A real regression in B/ev means more allocation per row, which
   costs throughput and GC time on every workload.
4. **Intended** (a win, or a cost accepted on purpose): re-baseline in the same PR as the
   change, as described below.
5. **A .NET runtime update** can also move B/ev, because the JIT may stack-allocate or box
   differently. When that happens, the `measured` runtime in the summary differs from the
   baseline's, and every changed query moves with no engine change. Re-baseline, and say in
   the commit message that the cause is the runtime.

## Re-baselining on purpose

Re-baselining is a deliberate, reviewed commit and never an automatic step:

```sh
dotnet build src/DbspNet.Benchmarks -c Release
dotnet run --project src/DbspNet.Benchmarks -c Release --no-build -- bevgate write
git diff src/DbspNet.Benchmarks/Baselines/nexmark-bev.json
```

- Commit the change first, then run `write` and commit the baseline on its own (or amend
  it in). The recorded commit is then exactly the code the numbers came from. A recorded
  `+dirty` means they came from uncommitted code, so re-run it.
- In the commit message, give the per-query Δ B/ev and the reason for it, for example
  "q4 −154 B/ev: join probe no longer boxes the key". Reviewers read the JSON diff together
  with that explanation.
- Don't re-baseline just to turn a failing gate green without explaining the drift. If you
  can't explain it, that is the bug.
- Optional arguments: `bevgate write [path] [events] [batch] [runs]`. Without them, `write`
  keeps the existing baseline's parameters and tolerance. With no baseline yet, the defaults
  (1,000,000 events, batch 10,000, 5 runs) are the documented `w1profile` run. Change them only on
  purpose, since that resets every number.
- Every CI run also uploads its measurements in baseline format (artifact
  `nexmark-bev-<arch>`, file `nexmark-bev-measured.json`), so you can copy them in to
  re-pin from a CI run.

To change the tolerance, edit `toleranceBytesPerEvent` in the baseline file, with a reason.
