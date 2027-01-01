# Persistence and recovery — design sketch

All four approaches below have shipped: (A), (B) and (C) in
`DbspNet.Persistence`, and (D), the log-structured spine trace, in
`DbspNet.Core.Operators.Stateful.Spine` (selected with
`CompileOptions { TraceFamily = TraceFamily.Spine }` on both compiler
paths). The design discussion is kept for history. "Current state" at the
bottom describes what ships today.

Later work goes beyond this sketch. It added a tick journal, crash-safe
parallel checkpoints, re-sharding to another worker count, a run-file
state layout with incremental checkpoints and lazy restore, and
block-held trace state that checkpoints from its own blocks. Those are
summarised under "Current state". Their full designs are in
[`design-durable-state.md`](design-durable-state.md),
[`design-incremental-persistence.md`](design-incremental-persistence.md)
and [`design-flat-trace-state.md`](design-flat-trace-state.md).

The natural checkpoint point is a **step boundary**: between ticks every
operator is in a consistent "end-of-tick T" state.

## Four approaches, ordered by engineering effort

### A. Input replay only — no state serialization

Persist every input delta to a durable log keyed by tick number + table.
On restart, rebuild the circuit from scratch and replay the whole log.

- **Pros:** simplest possible; no per-operator serialization story needed;
  bootstraps the other approaches (WAL is needed anyway for a hybrid).
- **Cons:** recovery time = O(total history). Degrades badly for
  long-running circuits; fine for bounded workloads.

### B. End-of-tick state snapshot

Walk every stateful operator and serialize its state to disk between
ticks. Restart rebuilds the same circuit from the plan, then loads each
operator's state.

- **What needs to be serialized today:** the two trace types, the two
  aggregator caches (`_aggCache`, `_stateCache`) inside
  `IncrementalAggregateOp`, the per-aggregator `object?` state blobs
  produced by `SqlAggregator.Update` (SUM/COUNT/AVG state classes),
  `RecursiveCteOp._r` and `_previousResult`, and any pending input
  (`InputHandle._pending`).
- **What we'd need to add:**
  1. **Stable operator identity** across restarts. Today operators are
     fresh objects from `PlanToCircuit.Compile` with no IDs — a snapshot
     chunk can't find its owner on restart. Fix: give every operator a
     deterministic path-in-the-plan identifier.
  2. **Row codec for `StructuralRow`**. Rows are `object?[]` today; a
     snapshot needs per-schema encoding. The generic version boxes /
     dispatches on runtime types; Feldera's answer is to generate a
     per-schema columnar layout at compile time.
  3. **Atomic write.** Tmp-file + rename, or a manifest pointer that
     swaps to the new snapshot in one operation.
- **Recovery:** O(snapshot size), independent of history length.

### C. Snapshot + WAL hybrid

(A) and (B) combined: periodic full snapshots, plus a WAL of deltas since
the last snapshot. Classical database approach. Bounds both recovery time
(proportional to snapshot size + unsaved deltas) and snapshot cost
(amortized across N ticks).

This is roughly what Feldera does, tied to input-source offsets (Kafka,
etc.) so "resume from offset X" and "load snapshot at tick T" stay
consistent.

### D. Log-structured trace ("spine")

The big architectural move: stop using mutable dicts for `Trace`, instead
keep a sequence of immutable *batches* (LSM-style), with periodic
compaction. The name "spine" comes from Differential Dataflow, DBSP's
research ancestor — the type there is literally `Spine<B>`, a stacked
sequence of immutable batches in order of age/size.

- Checkpointing becomes almost free: each batch is already a file; a
  snapshot is a manifest of batch-file paths.
- Unlocks out-of-memory state (spill batches to disk), cheap compaction,
  and time travel ("what did tick T look like?").
- Not a bolt-on — a meaningful re-architecture of the Core trace
  abstraction. Every stateful operator (`IncrementalJoinOp`,
  `IncrementalAggregateOp`, `IncrementalLeftJoinOp`, `DistinctOp`,
  `RecursiveCteOp`) reads traces, so all of them would move onto the
  new abstraction.

(D) has landed, including SQL compiler integration; see "What ships
in (D) — spine" below. Flat traces remain the default.

## Could we build the spine on a generic LSM (RocksDB, etc.)?

Considered. Mismatch is specifically in **merge semantics**. A spine
isn't storing (key → latest-value); it's storing
(key, value, time) → **weight in an abelian group**, and merging two
batches for the same (key, value, time) means *adding the weights* and
dropping entries whose weight becomes zero — commutative-additive merge
over a ring. Generic LSMs are built around "last write wins" with
user-defined merge operators as an extension point. You *can* encode
additive weights through RocksDB's `MergeOperator`, but several things
don't fit:

- **Time-frontier consolidation has no LSM analogue.** Once you advance
  the `since` frontier past time t, spine updates at the same (key, value)
  below t can collapse into one entry whose weight is their sum —
  reducing record count, not just bytes. RocksDB's compactor doesn't
  know about frontiers and won't schedule consolidation that way.
- **Batch-at-a-time cursors.** DBSP operators (especially bilinear joins)
  iterate whole batches in order, not single keys. RocksDB's iterator
  API gives you a single merged view; per-SST cursors exist but are
  below the supported abstraction line.
- **Row layout.** Spine batches want typed, ideally columnar layouts so
  iteration is cheap. RocksDB stores opaque bytes — serialize /
  deserialize every read.
- **Compaction policy coupling.** LSM compactors are tuned for read
  amplification over key-value data; spine compactors are tuned for
  consolidation-on-frontier-advance, driven by circuit progress.

Technically buildable on RocksDB, but you'd reimplement the interesting
half (frontier, consolidation, typed layouts) and pay for the half you
don't use. The more natural generic substrate is one layer lower: an
append-log / blob store (local files, or S3-shaped) as the "persist a
batch" primitive, with spine structure + merge policy + row codec built
on top. Feldera ran their own storage layer rather than embedding a KV
engine — probably a signal about where the abstraction line actually
cuts.

## Cross-cutting concerns (regardless of approach)

- **Circuit determinism.** Restart must build an identical topology.
  Plan fingerprinting protects against optimizer drift — include a hash
  of the compiled plan in the checkpoint and refuse to load into a
  different one.
- **Input-source offsets.** Checkpoint has to pair operator state with
  "last input offset seen from each source," otherwise you replay
  already-folded deltas on recovery.
- **Output idempotency.** On restart you may re-emit output. Downstream
  either needs to tolerate it, or the system tracks last-emitted tick
  per sink and suppresses duplicates.

## Recommended staging

This was the original plan; (A), (B), (C), and (D) — including wiring
the spine into the SQL compiler — have all landed. See the "Spine"
section below.

1. **(A) input replay.** Honest, mechanical proof of concept. Persist
   every input delta with tick number; implement replay. Validates the
   determinism / offset / plan-fingerprint plumbing.
2. **(B) end-of-tick state snapshots.** Adds per-operator
   serialization. Solves recovery time.
3. **(D) spine as its own project.** Rearchitects the Core trace
   abstraction; enables out-of-memory state and gives (C) almost for
   free.

(C) — snapshot + WAL hybrid — is what production looks like, but falls
out of (A) + (B) naturally.

## Current state

| Piece | Entry points |
|---|---|
| (A) input replay | `WalRecorder.CreateAsync(compiled, walFs)` |
| (B) end-of-tick snapshot | `Snapshot.WriteAsync` / `Snapshot.ReadAsync` |
| (C) snapshot + WAL hybrid | `WalRecorder.CreateAsync(compiled, walFs, snapshotFs)` + `WriteSnapshotAsync` |
| (D) log-structured trace | `CompileOptions { TraceFamily = TraceFamily.Spine }`; `DbspNet.Core.Operators.Stateful.Spine.*` |
| Tick journal (offsets per batch, snapshot by policy) | `TickJournal`; `CheckpointPolicy` in `DbspNet.Connectors.Abstractions` (default: journal every batch, snapshot every 60 s) |
| Parallel checkpoint (one commit for W workers) | `ParallelSnapshot.WriteAsync` / `ReadAsync` |
| Re-shard a parallel snapshot to another W | `ParallelReshard.RewriteAsync` |
| Run-file layout: incremental checkpoints, lazy restore, background compaction | default since 2026-11-27; `DBSPNET_STATE_LAYOUT=stream` opts out; `DbspNet.Persistence/Runs/` |
| Block-held traces checkpoint as run chains from their blocks, restore lazily | `BlockedTraceCheckpoint`, under the run layout, wherever `DBSPNET_TRACE_BLOCKS` holds a trace as blocks (default: all); under `stream` they are decoded and written whole |
| Connector-driven checkpoints (state + source offsets) | `SnapshotCheckpointStore` (keeps 2 snapshots) |
| Exactly-once output: changelog batches journaled before they are written, deduped by batch id at the sink | `ProgramRunner` with an `OutputMode.Changelog` output; `DeltaOutputConnector` (Delta `txn` action); see "Crash recovery" |
| Content checksums on every persisted byte; offline check | `ContentChecksum`, `SealedFile` (`DbspNet.Core.IO`); `CheckpointVerifier.VerifyAsync`; `DbspNet.Server verify <dir> [--quick]` |
| Format compatibility: golden checkpoint corpus and policy | `tests/checkpoint-corpus/`, `CheckpointCorpusTests`; `scripts/regen-checkpoint-corpus.sh`; see "Format compatibility" |

**Operating the run layout** (default since 2026-11-27; see
[`design-durable-state.md`](design-durable-state.md), "Decision: runs are the default"):
- **Either layout loads.** Restore reads either format, whatever `DBSPNET_STATE_LAYOUT` says. A
  single-stream snapshot restores eagerly, and its next checkpoint rewrites the state as runs.
  Snapshots written before content checksums (below) are refused in both layouts.
- **No rollback to a build without run files** once a run-layout checkpoint exists: it cannot read
  them.
- **Keep the snapshot directory in place while the process runs.** Lazy restore reads cold state
  from the run files until every key has been touched, so moving or deleting them breaks the next
  cold read.
- **A snapshot is not self-contained.** Consecutive snapshots share files under `runs/`; each
  snapshot's `runs.txt` lists the ones it needs. Copy both to back one up.
- `DBSPNET_STATE_LAYOUT=stream` restores the old behaviour. Any other value fails the deploy.

### Content checksums

Every byte a checkpoint, a WAL or a spill writes is covered by an XxHash3-64 checksum (seed
`DBSPCHK1`, so a value never collides with the unseeded schema and plan fingerprints), computed over
the bytes as stored (after compression) and checked before anything is decompressed or decoded
(docs/design-robustness.md, Phase 2). A mismatch throws `CorruptStateException` (an `IOException`)
naming the file, the offset and length of the range, and the expected and found values:

    checksum mismatch in 'runs/snap-6/op-2/left.arrows' at offset 4120 (run block, 3811 bytes):
    expected xxh3 9c0e…, found 51a7…; not decoded

Feldera checksums each block too (a 32-bit CRC32C in its block header); we keep its granularity and
use XxHash3, which is already a dependency, vectorizes, and gives 64 bits.

| What | How it is covered |
|---|---|
| Run file (format 6, magic `DBSPRUN2`) | a checksum per block in the footer's block index (44-byte entries); header (Arrow schema) and tail (end-of-stream marker) checksums in the footer; the footer's own in a 24-byte trailer `[footer length 8][footer checksum 8][magic 8]`. Blocks must lie end to end from the header to the tail, so every byte is in exactly one checked range. |
| Block set (`.manifest`, version 3) | sealed; each block's index entry carries its checksum |
| Op files of a stream-layout snapshot, `runs.txt` | listed in the snapshot's manifest (`files`: path → length and `xxh3`), checked whole before decode; a file not listed is refused |
| `manifest.json` (since v7), `parallel.json` (v4), `runs.txt`, `current.txt`, journal files (v2), WAL `manifest.json` (v3) | **sealed**: a last line `xxh3:<16 lowercase hex>` over everything before it |
| WAL segment files | length and checksum recorded in the WAL manifest when the segment closes (with ticks or without); checked whole before replay. After a failed write a file may hold more than the segment's `ticks` at its end; it is recorded as it is, and replay reads only `ticks` batches. If it cannot be read back yet, the segment is marked `unverified`: its checksums cover what each file must start with, which a reader checks |
| Spine spill files | length and checksum recorded as written (in process), checked whole on every reload |
| Step-spill runs (`DBSPNET_BLOCK_SPILL_DIR`) | run files, so per block as above |

**The chain from the root.** `current.txt` names the committed snapshot and records its marker's
checksum (`manifest.json`, or `parallel.json`); `parallel.json` records each worker manifest's
checksum; a manifest lists every file of its directory with length and checksum (the run index
`runs.txt` among them); each run checks itself. A manifest that is whole but not the one its parent
recorded (a stale copy, another snapshot's) is refused as a mismatch "named by its parent". The run
index does not record each run's footer checksum: run paths are written once and never reused, and
every byte of a run checks itself.

**When it is checked.** On restore: the pointer, the manifests and every listed file, and each
run's footer, header and tail as it is opened. A block is checked when it is read: at restore for
eager state, and for lazy state (the run layout) on the cold read that first needs it — that is,
inside the step, which fails with the `CorruptStateException` (under parallel, as the worker's
error); the process and its other state are untouched. A spill reload is checked the same way. A
background compaction that reads a damaged run fails the next checkpoint, on the checkpointing
thread, rather than being dropped with the merge; so does every retry while the chain still starts
with the damaged run (restoring from a good checkpoint clears it). Re-sharding reads and checks every byte of the
old snapshot before it commits the new one.

**Old checkpoints.** Snapshot manifest 6, parallel manifest 3, run format 5 (`DBSPRUN1`, 16-byte
trailer), block set 2, journal 1 and WAL manifest 2 are refused with a message that they predate
content checksums and that the program must start from empty state (as for the earlier version
bumps above). The restore fails, and so does the deploy; nothing is discarded automatically. Each
refusal is tested with bytes the last build before checksums wrote (see "Format compatibility").

**Checking a store offline.** `DbspNet.Server verify <dir>` (or `CheckpointVerifier.VerifyAsync`)
checks every committed snapshot directory, serial or parallel, and every checksum and
cross-reference, without compiling a program; it also checks the journal (sealed, contiguous past
the current snapshot, or from tick zero when nothing is committed, as recovery replays it; an
interrupted write's temporary is a note), and a WAL store if the directory is one (every closed
segment, with ticks or without; WAL segment files with no WAL manifest are a problem, not an empty
store, except empty segment-0 files alone, which a first start leaves when it fails or is killed
before its first manifest (a note: nothing was recorded, and the next start begins fresh over them; the rest of the store is still checked); a segment file for a table the manifest does not list is a problem, one with an id it does
not name is a note, since a pruned segment's delete is best effort and replay ignores it). Snapshot directories with no `current.txt` are a problem (the pointer may have been lost), except
where the journal still holds every tick from the first up to each snapshot's (the one its manifest
records, or without a manifest the one its directory is named for): a note, as nothing can have been lost. A process killed during its first snapshot leaves that, and a restart
replays from tick zero. With no journal beside the snapshots (a snapshot every batch, or a WAL, which
is another store), or one that ends before the snapshot (a forced checkpoint also covers ticks not
journaled), an interrupted first snapshot cannot be told from a lost one, and is a problem.
It reports files a manifest lists that are missing, files in a snapshot directory no
manifest lists, incomplete snapshot directories (an interrupted write; a note), and run files no
snapshot names (a note). `--quick` reads manifests, run footers and cross-references only, and
checks listed files' and WAL segments' lengths, and that every block a block set names lies within
its file: no op file or block is read. Exit code 0 intact, 1 damage found (each
problem printed with its file), 2 usage. Run it on a stopped process's directory or a copy: a live
checkpoint may be mid-write.

**Cost.** None measurable at TPC-DI SF=3 batch 1: run-layout checkpoint +1.0% (5.76 → 5.81 s),
lazy restore 49 → 52 ms, stream-layout checkpoint and restore within their noise, snapshot +0.7 MiB
of 1.46 GiB (docs/design-robustness.md, Phase 2). There is no setting to turn checks off.

**Tests.** `ChecksumCorruptionTests` flips one bit per trial anywhere in real checkpoints (serial
and parallel, run and stream layouts, uncompressed runs, restore and reshard: seven configurations; 150 flips per configuration in PR CI,
5,000 nightly via `DBSPNET_CORRUPTION_FLIPS`), every byte of a journal, and sampled bytes of a WAL
and of spill files. Each flip must be flagged by verify, and the restore and later steps must either
fail with a `CorruptStateException` naming the flipped file or (a block no later tick read) match
the uncorrupted run. Must-kill mutants for each check are in `tests/mutants/checksums.toml`.

### Format compatibility

What a build restores, what it refuses, and how state moves from one release to the next (issue
#105). A snapshot answers three separate questions, and a restore checks each:

| Question | Recorded in each `manifest.json` | A restore refuses when |
|---|---|---|
| How are the bytes parsed? | the **format versions** | a format's version is not the one this build reads |
| Which engine computed them? | the **release stamp** (`stamp`) | another build wrote the snapshot |
| For which query, laid out how? | the **plan fingerprint** (`plan_fingerprint`), the operator fingerprint (`operator_fingerprint`) and the schema fingerprint | the program, or the operators it compiles to, differ |

A refusal is an `InvalidDataException`, raised before the program runs, that names the check, what was
recorded, what was expected and what to do. The restore and the deploy fail, and the operator removes
the store. The engine never discards state on its own, since re-ingesting from the sources could
duplicate output into a sink that does not truncate.

**Format versions.** The six persisted formats are versioned independently: snapshot manifest
(`manifest.json`), parallel manifest (`parallel.json`), run file, block set, tick journal and WAL
manifest. A version changes only when the meaning of the bytes does. A **generation** is one
combination of their versions, named after them: `m10-p4-r6-b3-j2-w3` is snapshot manifest 10, parallel
4, run 6, block set 3, journal 2, WAL 3. Files without a version of their own (`runs.txt`, stream-layout
op files, WAL segments) are covered by the manifest that lists them.

**The release stamp** (`EngineStamp`) says whose results the state holds, so a change to results needs
no format bump of its own. The build of `DbspNet.Persistence` records its source's state, and the stamp
is one of:

| Stamp | Build |
|---|---|
| `release 1.2.0` | a release (`-p:DbspNetRelease=1.2.0`) from a clean checkout |
| `commit <sha>` | a clean checkout of a commit |
| `commit <sha>+dirty.<hash>` | that commit with uncommitted or untracked changes under `src/` or in a root file the build picks up (`Directory.Build.props`, `Directory.Build.targets`, `Directory.Build.rsp`, `Directory.Packages.props`, `global.json`, `nuget.config`), or where git could not tell; the hash is of the engine's assemblies, the server's included, so two different edits differ |
| `build <hash>` | no commit is known: a source archive, or a Docker context without `.git` |

Builds are deterministic, so rebuilding the same source at the same path keeps the hash, and a dirty build
restores its own checkpoints. The server image has no `.git` to ask; pass
`--build-arg SOURCE_COMMIT="$(scripts/source-commit.sh)"`, which marks
untracked engine files too (`git describe --dirty` does not).

*The development override.* `DBSPNET_ACCEPT_STAMP='<stamp>'` restores a snapshot another build wrote. It
must name exactly the recorded stamp, which the refusal quotes, so a value left set accepts nothing else.
It skips only the stamp's check. Each use is logged, and every later snapshot of that state lists the
stamps it accepted (`accepted_stamps`), since its rows are still partly the other build's. A release build
ignores it.

**The plan fingerprint** (`PlanFingerprint`) covers the program's tables and every compiled view's whole
optimized plan, CTE bodies included: predicates, projections, constants, keys, aggregate arguments,
frames, padding values, types and column names. It is strict: nothing is normalized, so reordering a
`WHERE`'s conjuncts is a change. Only names that guide name lookup and nothing else do not count: table
aliases and CTE names. The plan is walked by reflection, so a field added to a plan record is covered from
the start. The fingerprint is taken before the plan is lowered, so it is the same in every process, on
every platform and at every worker count, serial included; re-sharding relies on that.

The **operator fingerprint** (operator types in order; before manifest 9 this alone was the "plan
fingerprint") stays beside it, for a different question. One plan can compile to other operators by a
setting or compile option, and state is found by an operator's position, so the layout must match too.
An operator that can place rows on the workers in several ways adds which one it uses, since its type does
not tell (`IFingerprintPlacement`: the exchanges before the pairs of a subquery without an equality).
`IFingerprintIdentity` (two operators with the same files) and `IFingerprintAlias` (an operator that reads
its predecessor's files) apply to this check, as before: they are what lets one build restore its own state
under another setting. The names it hashes no longer hold assembly versions, which would have made every
new version number refuse every program; they hold the assembly's simple name, since a hand-built circuit has
no plan fingerprint and a host's assemblies may each have a type of the same name.

**The WAL and the journal.** A WAL's own fingerprint covers only the input schemas, on purpose: recorded
input may be replayed into a changed query or by another build, which computes the state afresh. The
snapshot it starts from gets every check above. The tick journal likewise holds source offsets, not state.

**Policy (decided 2026-12-21; replaces that of 2026-12-11).**

- *Builds between releases*, and everything before the first release: a build restores the snapshots its
  own stamp wrote and no other. One built after release N may `migrate` N's state, which is then that
  build's alone.
- *Releases:* release N+1 restores its own state directly, and release N's only through an explicit
  `migrate` command ("Migrating to the next release", below). Nothing is migrated on the way by, at a restore
  or at the next checkpoint. There is no going back to N once N+1 has written to an external sink.
- *One release at a time.* Going from N to N+3 means running the `migrate` of N+1, N+2 and N+3 in turn. A
  release does not support several older ones.
- *Refuse only affected programs.* An upgrade must not refuse a program whose state is still right.
- *A change of encoding is migrated; a wrong result is refused.* The rows needed to correct it may never
  have been stored, and everything downstream, external sinks included, would need correcting too.
- *Never:* an older build reading a newer generation. Every reader checks for its exact version. A field
  may be added without a bump only where an older reader that ignores it stays correct (the manifest's
  `metadata` is the precedent).
- *A format change is deliberate.* It bumps that format's version and adds a corpus generation. The
  replaced generation stays in the corpus unchanged: its stores that use the bumped format become refusal
  tests, and the rest keep being restored. Every reader's message for a version it does not read ends by
  saying to start from empty state.

**Making a release.** No release has been made yet. When one is:

1. Its version is `MAJOR.MINOR.PATCH`. Every published version, a patch included, is a release of its own
   for state: it has its own stamp and its own migration step.
2. Tag the commit on `main` `v<version>`, and build from a clean checkout of the tag with
   `-p:DbspNetRelease=<version>`. The image takes `--build-arg RELEASE=<version>` beside `SOURCE_COMMIT`.
   Uncommitted changes make the stamp `commit …+dirty…`, so check it before publishing.
3. Keep every release's build available for good. An upgrade goes through each release in between, and
   going back needs the old one.
4. The release notes list which programs the release refuses to migrate and why (the `StateChanges` of
   `ThisRelease`). An upgrade over several releases can be refused at its last step, so read all of them
   first.
5. Straight after the tag, on `main`: set `ThisRelease.Shipped` to the new release with empty lists, and
   delete the old entries with the plan switches and old-version readers they used.

### Migrating to the next release

Release N+1 reads release N's checkpoint only through `migrate`. No release exists yet, so today every
build's `migrate` refuses with "no earlier release".

**What the operator does.**

1. On N, wait for the batch, then `POST /checkpoint`. The default policy checkpoints every 60 s and leaves
   the batches since then in the journal alone, and `migrate` refuses a journal with batches past the
   checkpoint: it says which source versions were read, not what N made of them. The call returns when the
   checkpoint is committed and cleaned up. It answers with an error during a deploy, a batch, a recovery or
   another checkpoint, and for a program with no `snapshotDir`; while it runs the other calls are refused. It
   is also refused while a sink may be behind the engine: after a batch that failed before all its outputs
   were written, until another batch succeeds. After a restart or a recovery it is not: the first batch then
   writes every output whole, whatever was checkpointed before it.
2. Stop N.
3. With N+1, under the same `DBSPNET_*` settings:

       DbspNet.Server migrate <program.json> <old-dir> <new-dir> [--check]

   `<program.json>` is the body the program was deployed with. `<new-dir>` must not exist (inside a mounted
   volume, name a new subdirectory). `--check` does everything but write. Exit code 0: migrated; 1: refused
   or failed, each reason on its own line, and nothing written unless it names what it left; 2: called wrongly.
4. Deploy on N+1 with `snapshotDir` set to `<new-dir>`. The worker count stays the snapshot's; a deploy
   re-shards it as any other.

`<old-dir>` is only read, so N can go back to it, until N+1 has written to an external sink.

**What it checks** (`StateMigration`). There is one path whether or not a format changed: load, then save.

- The snapshot carries N's stamp and holds nothing accepted by `DBSPNET_ACCEPT_STAMP`, in every worker's
  manifest, and every byte of it passes its checksum. An older snapshot in the directory, and a run only it names, is not looked at.
- Nothing past the checkpoint is left behind: no batch in the journal, and no input in a `WalRecorder`'s log
  that shares the directory (log segments without a manifest, and input in a segment the log does not count, are refused too). A log kept elsewhere is not seen: end it with `WriteSnapshotAsync`.
- No listed change to results affects the program.
- The program, planned *as N planned it*, has the recorded plan fingerprint. So the state is this
  program's, and every difference in how N+1 plans it is one somebody listed as leaving state alone. The
  operator and schema fingerprints must match N+1's own plan, as in any restore.
- The new checkpoint is written beside `<new-dir>`, verified, and renamed into place. A directory without a
  pointer would deploy as an empty store and silently start over, so a failure leaves none. If the rename
  cannot be made durable it is undone. If that fails, or cannot be made durable either, the checkpoint is
  kept and the message says where it is and that it must be deleted. So does the message when what a failed
  write left cannot be removed.
- `<new-dir>` is not inside `<old-dir>`, by the directories' identity on disk and not their names. A directory of
  the store that is a link, or is mounted elsewhere as well, counts there too.

**The list** (`src/DbspNet.Persistence/Migration/ThisRelease.cs`) says what changed since release N. The PR
that makes a change adds its entry:

| The change | Entry | If it is forgotten |
|---|---|---|
| gives other results | `StateChange`: the PR, what changed, and which programs it affects | **wrong state gets through**, unless the plan changed too |
| plans a program differently, with the same state | `PlanRewrite`: why state is unchanged, and a switch that plans the old way | the programs it touches are refused |
| gives a plan or expression record a property | `AddedPlanField`: the values that mean what N meant. None if the property is `[FingerprintedWhenSet]`: null means what N meant, and leaves the fingerprint as it was | the programs that use the record are refused |
| moves the version of `manifest.json` or `parallel.json` | `OldManifest`: how the old JSON becomes the new | everything is refused |

A `StateChange` must say yes when it cannot tell: a program refused in error starts from empty state, one
passed in error stays wrong. It sees each view's syntax tree and optimized plan. Run files, block sets,
the journal and the WAL have no hook for an old version yet: a change to a run file or block set must keep
its old reader, used only while `MigrationRead.Current` is set.

**How it is tested without a second release.**

- `MigrationTests` runs a synthetic pair, 1.0.0 and 1.1.0 (injected stamps and a test's own list): every
  corpus shape and random programs at one and two workers go on from the migrated store, the old one
  deleted, exactly as an uninterrupted run; and each refusal leaves the old store byte-identical and writes
  nothing. `DbspNetEngineTests` does the operator's steps above through the server.
- `scripts/migration-history.sh` checks real entries against real history. `MigrationHistory` lists #97,
  #98 and #99 as a release would have, and the script runs the same programs on the build from before them
  and on this one. Of 42,000 programs 5,780 gave other results, and every one was flagged; 9,931 more were
  flagged though their results were the same on those inputs. With any one entry removed, the script fails.
  Run by hand, in about ten seconds.
- `tests/mutants/migrate.toml` has the must-kill mutants.
- *Once release N exists*, a nightly should run random programs half-way on N's published build, migrate,
  finish on `main` and compare with a run of `main` alone. A difference nobody listed fails it. That is the
  only check that finds a forgotten `StateChange`.

**The corpus.** `tests/checkpoint-corpus/<generation>/` holds one directory per entry, each a store
as the engine leaves it, and a `generation.json` (its versions and the recipe that wrote it). A
generation is never edited once committed: what this build does with each file follows from that
file's format version (`CheckpointCorpus.Reads`, what each reader accepts), so retiring a version is
a change to its reader, and the corpus test then expects every store using it to be refused. The
entries, written by recipe 1 (`tests/DbspNet.Tests/Persistence/Corpus/CheckpointCorpus.cs`):

| Entry | Program | Shape |
|---|---|---|
| `serial-runs`, `-lz4`, `-none` | mixed | run layout; zstd (the default), LZ4, uncompressed blocks |
| `serial-runs-incremental` | mixed | two checkpoints; the second's chains extend the first's (a base run in `snap-5`, a delta in `snap-6`) |
| `serial-stream` | mixed | stream layout |
| `parallel-runs`, `parallel-stream` | mixed | 3 workers, one commit |
| `window-blocksets` | window | window stores: large partitions as block sets, small ones in the record |
| `journal` | journal | connector runner: a snapshot after batch 2, batch 3 only in the journal |
| `wal` | mixed | WAL recorder: a snapshot at tick 3, then WAL segments to tick 6 |

The mixed program has a block-held join, GROUP BY with exact and DOUBLE aggregates (whose per-group
state is persisted), DISTINCT and TOP-K; the window program LAG, RANK and a framed SUM. A generation
is about 360 KiB. Five generations are checked in: `m10-p4-r6-b3-j2-w3`, the current one;
`m9-p4-r6-b3-j2-w3` (from before #209's DOUBLE sums, below),
`m8-p4-r6-b3-j2-w3` (no stamp and no plan fingerprint, below) and `m7-p4-r6-b3-j2-w3` (from before exact
AVG over integers, design-data-errors.md), whose snapshot manifests are no longer read, so each of their
entries is a refusal test; and `m6-p3-r5-b2-j1-w2`, written by the same recipe on `b287f16` (the last build
before content checksums), none of whose versions is read.

Entries are written and restored under a fixed stamp, `commit corpus` (`EngineStamp.Use`): a generation is
written by one commit and read by every later one, and its bytes must not depend on which. The real stamp's
check is tested by `StateVersioningTests`. The plan, operator and schema fingerprints are the real ones, so
a change that moves one for the recipe's programs fails the corpus test.

*A change of plan alone* (an optimizer rewrite, say) moves no format version, and may be right. It then
gets a **revision**: `scripts/regen-checkpoint-corpus.sh` writes the same formats' next one,
`m10-p4-r6-b3-j2-w3.2`, and leaves the older as it is. The newest revision at the formats this build writes is
the current generation, and all of it must restore. An entry of an older one that this build plans or
compiles to other fingerprints may be refused for that, as any build's state is by another build between
releases, or restored (`IFingerprintAlias`) and match the oracle; its files must still be read by their
formats' readers. Review a revision as a statement that the plan was meant to change. Whether a release's
state survives the change is `migrate`'s question, not the corpus's.

*Why version 8 is refused.* A version 8 manifest records neither the build nor the query, so nothing can
tell right state from wrong. Builds since give other results for filters over a FULL JOIN (#97) and for
correlated scalar subqueries with no matching row (#98), and other columns for `SELECT *` beside a
`NOT IN`, `IN` or `EXISTS` subquery (#99). A query compiled on its own (not a program) counted a row on which
`COUNT`'s argument fails, as in `COUNT(i / z)`, where the step now fails (#102). A version 8 checkpoint of `WHERE g = 1` also restored into `WHERE g = 2`.

**What the tests require** (`CheckpointCorpusTests`, in every PR run, about a second):

- each entry of the current generation, and each older one whose formats this build all reads and whose
  fingerprints have not moved, passes `DbspNet.Server verify` (full and
  `--quick`), restores, and the ticks after it match an uninterrupted run of the same recipe; a
  parallel entry is also re-sharded to 2 workers and does the same;
- each entry with a format this build does not read is refused, saying to start from empty state
  (never reported as damage), and `verify` flags it;
- every file with a version of its own, in every generation, goes through its own format's reader
  and version check, as production restores it (a journal-only or WAL-only store has no pointer,
  and a whole-store restore stops at its first refusal, so this is how each check sees old bytes):
  it is read if its version is read and refused if not, across all six formats and the pointer;
- a sealed file whose version field is damaged to an older version (one bit) is reported as damage,
  not refused as old: only a file with no checksum line predates checksums;
- a generation exists for exactly the versions this build writes, and its newest revision holds the
  fingerprints this build computes;
- writing an entry twice gives the same bytes.

Retiring each format's current version was tried, one at a time, against this corpus (bump it,
write the new generation, run the tests): only the stores using that format were refused, each
with its reader's message, and the rest of the older generation restored to the oracle.

Must-kill mutants for each check are in `tests/mutants/compat.toml` (40, all killed): each version
bumped with no generation; symmetric format changes that every round-trip test passes (the seal tag,
the checksum seed, the run and block-set magic, a manifest property name, the journal's `ticks`
property name, the WAL segment name); each old-version refusal dropped; the block set's taking a
sealed file with a damaged version for old, and the JSON formats' version sniff reading a sealed
file; a timestamp in a manifest; and for the stamp and the plan fingerprint, a check dropped, a part of the
plan left out, a fingerprint that depends on the process or the worker count, and an override that accepts
more than it names or leaves no record.

**Changing a format.** Bump its version; run `scripts/regen-checkpoint-corpus.sh` (it refuses with
any `DBSPNET_*` variable set, naming them, and refuses to overwrite a generation unless given
`--force`, which is only for one not yet merged); commit the new generation beside the old ones.
The older generations' stores that use the bumped format now must be refused, so the reader's
message for the old version must say to start from empty state (the readers' defaults do). Never edit recipe 1: the old generations'
bytes and the oracle that judges them both come from it. A new shape is a new entry; a different
program or input is a recipe 2 beside it.

**Determinism.** The corpus is byte-identical when rewritten: inputs come from integer arithmetic,
the writer runs with background compaction off and waits for post-commit cleanup, nothing
persisted holds a time or a random value, and directory names come from ticks. One dependency is
outside our control: a zstd or LZ4 library upgrade may compress differently. That changes only
what a regeneration would write, not what is read, and a committed generation is not rewritten.
`.gitattributes` marks the corpus as bytes, so no line-ending conversion can break a seal.

### Crash recovery

The recovery contract, as the real-process crash loops test it (docs/design-robustness.md,
Phase 2; `tests/DbspNet.Tests/Persistence/CrashLoops`):

- **A process killed anywhere restarts on its last commit.** A commit that returned is durable
  against a process crash (a power loss is the simulated tests' concern: `CrashSafeCheckpointTests`
  and `ParallelCrashSafeCheckpointTests`). The restart lands on that commit, or on the next one when
  the kill came after a commit finished and before anyone heard of it, and never between commits.
  This holds for a snapshot, a tick-journal append, a WAL snapshot and a re-shard, in both layouts,
  serial and parallel, and for kills inside a step's spill and a background compaction, whose files
  a restart never reads. A killed process's spill directory is deleted by the next process that
  spills (`dbspnet-spill-<pid>`, once that pid is gone).
- **A full disk fails loudly, as a full disk.** The `IOException` reaches the caller of the commit
  or the step; nothing reports it as damage, and the last commit still passes `verify`. A failed
  commit can be retried in the same process once there is room: the runner keeps the batch's
  journal ticks and its traces' pending changes until a commit succeeds, and the WAL keeps the
  segment it closed and takes no tick until a retry of `WriteSnapshotAsync` succeeds ("What ships in
  (C)"). A step that failed in a spill fails like any other step (below). A background
  compaction that fails is dropped at the next checkpoint.
- **A failed step is fail-stop** (docs/design-robustness.md, Phase 3). The operators before the
  fault have stepped and the rest have not, and the tick's input is consumed, so the circuit (serial,
  or every worker of a parallel one, at any W) is *poisoned*: every later step, snapshot and
  checkpoint throws `DbspPoisonedException`, whose inner exception is the original fault. The
  runners poison too, from a version's first push to the end of its step (a failed read before the
  push is retriable), and in a restore that fails part-way. `ProgramRunner.RecoverAsync` is the one
  recovery path: it compiles the program again from its SQL into fresh state (releasing the old one
  and its workers first), rebinds the inputs and outputs, forgets the batch in progress (cursors,
  journal ticks held for the commit, pending output changes), resets each output connector
  (`IOutputConnector.ResetAsync`), and restores as `RestoreAsync` does: snapshot, journal replay,
  changelog catch-up. Without a store it starts from the sources' initial offsets. A deterministic
  fault (a data error) fails again the same way after every recovery; nothing advances past it
  (what to do with the row instead is the data-error policy). A program compiled from plans rather
  than with `SqlProgram` cannot be rebuilt (`NotSupportedException`): create a new runner.
  `PipelineRunner` and `WalRecorder` are fail-stop only: create a new one and restore. A WAL keeps
  the failed tick's input (it was recorded before the step), so reopening it replays that tick: the
  host must not push it again. The server answers a poisoned batch with 409 until `POST /recover`
  (no automatic recovery, as in Feldera, which stops the pipeline on a worker error and restores on
  restart). While a recovery runs, `/resume`, `/wait`, `/deploy` and a second `/recover` are refused,
  and a deploy that was compiling when the recovery started is refused when it would publish its
  program; a deploy is refused while a batch runs too.
- **A hung parallel step is a failed step** (docs/design-robustness.md, Phase 3, "Hang detection").
  When every worker waits at a rendezvous and they are not all the same one (a deadlock), the step
  fails at once with `DbspHangException`, whose message is the dump: each worker's tick, operator and
  the rendezvous it waits at. With `DBSPNET_STALL_TIMEOUT_SECS` set, a worker that makes no progress
  (stays in one operator, or in a spill while it waits under memory pressure) for that long fails the
  step the same way, and its thread is abandoned:
  nothing waits for it, `Dispose` does not join it, and if it ever returns it exits at its next
  rendezvous without touching the rest of the circuit; until then it keeps its own replica's state
  alive (`ParallelCircuit.AbandonedWorkers`,
  `/stats` `abandonedWorkers`). Unset (the default, as in Feldera, which has no hang detection) a slow
  worker is waited for. Either way the circuit is poisoned and `RecoverAsync` (or `POST /recover`)
  recovers it like any failed step. A serial or W=1 step is never failed for a hang, since the
  caller's own thread is the one stuck; `ProgramRunner.Progress` and `/stats` `progress` show where
  every worker (or the serial circuit) is, during a step too (`/stats` leaves the output row counts
  out while a batch runs, so reading it never touches the workers), and a process restart recovers to the
  last commit.
- **Out of memory is a failed step** (docs/design-memory-limits.md, D1, D3, D4). An
  `OutOfMemoryException` (or a block load's `InsufficientMemoryException`) in a step, a checkpoint or
  a restore is rethrown as `DbspMemoryBudgetException`, with the original inside. It poisons like any
  step fault, and so does one in a checkpoint, unlike an `IOException` there, which stays retryable.
  Its message is the report: each worker's tick and operator in flight (or the operator being saved
  or loaded), the five largest operators by an estimate of their resident bytes (blocks in memory,
  plus managed entries times a per-trace average, spilled bytes apart), the heap at the last
  collection and the memory-pressure history. It says that recovery under the same memory settings
  will likely fail again, and that a process restart is the safe recovery after a real out-of-memory.
  The same estimate is in `OperatorStat` and in `/stats` `memory` (the top ten, between batches).
  An out-of-memory in an output write is the one exception (§6.3 of that doc): it is a
  `DbspMemoryBudgetException` with `Phase` `OutputWrite`, naming the view being written and its
  estimate, and it does **not** poison. The write changed no state, so it is retried in place, as
  any failed output write below; its message says a retry under the same limit will likely fail
  again (a first or truncate write is whole-view-sized) and does not send the reader to
  `/recover`. The exception within the exception: a parallel program's output decode runs as a
  data-parallel job on the workers, and one that runs out of memory has aborted them and poisoned
  the circuit already (`Phase` `DataParallelJob`), so the runner is poisoned too.
- **Output in a container** (D2, issue #71). A view's first write from its blocks streams to the
  sink one batch at a time (up to 1M rows or 64 MiB of Arrow), in managed buffers reused batch
  after batch, so it holds one batch and the row index it builds, and runs out of memory, if at
  all, as the managed budget error above rather than a kernel kill. A first write by rows (when the
  view cannot be read from its blocks) and every truncate write still build the whole view, in
  Apache.Arrow's native buffers. At startup the server warns (stderr, and `/stats` `memoryLimitWarning`) when an explicit heap limit,
  or the `DBSPNET_MEMORY_LIMIT_MIB` pressure threshold, is above 85% of `memory.max`.
- **Checkpoint and restore markers** (D5). The checkpoint store writes `checkpoint-in-progress`
  (tick, time, pid) at its root, beside `current.txt`, before a checkpoint, and removes it in a
  `finally` whether the checkpoint committed or failed in process; a restore does the same with
  `restore-in-progress`. They are diagnosis only: nothing reads them to decide what to restore,
  they are not fsynced, and a store they cannot be written to (read-only, full) runs the
  operation unmarked. A restore that finds one left behind logs "the process (pid P) ended during
  the checkpoint of tick T; cause unknown", counts it (`/stats` `leftoverMarkers`,
  `lastLeftoverMarker`) and removes it, so each is reported once. It never claims an out-of-memory
  kill. `verify` notes a leftover marker. The WAL recorder's snapshots are not marked.
- **A failed output write is retried in place.** The engine's state is intact, so the runner does
  not poison; until a `WriteOutputsAsync` succeeds, a commit or checkpoint is refused (the sinks are
  behind, and outputs are written before the batch's commit): an Incremental sink whose write threw is sent the whole view by the next write, and
  takes it as a first write (truncate, and a new position index; the Delta sink forgets its index
  when a write fails, since the index changes before the Delta commit). If the sink's call succeeded and
  the runner failed after it, the runner resets the sink (`ResetAsync`) before the retry, so that whole
  view is a first write too; an Incremental sink that cannot reset poisons the runner. Each changelog batch is
  queued under its id before any output is written, and leaves the queue only once written, so
  whichever write fails, every changelog output's batch is retried under its own id, before any
  later batch. A `PipelineRunner` whose output write failed writes the
  current view before its next drain or checkpoint, so a retry with no new input catches the sinks
  up, and no checkpoint records cursors past what they hold. A recovery resets every output
  connector; an Incremental connector must implement `ResetAsync`, or the recovery fails with
  `NotSupportedException` rather than send the whole view to a sink that would apply it as a change.
- **A read-only store.** A restore only reads, so it succeeds; the first commit then fails with
  `UnauthorizedAccessException` naming the path, and once write access is back the same runner
  commits. With a changelog output the commit starts in `WriteOutputsAsync` (the journal append,
  before any sink is written), so that is where it fails, and the same runner writes and commits. Opening a WAL writes its manifest, so a WAL store must be writable to open.
- **Slow storage** changes nothing but time: a kill inside a slow fsync recovers like any other.
- **Output is neither lost nor duplicated** (docs/design-connectors.md, "Exactly-once"). Outputs
  are written before the batch's commit, so a sink is never behind the last commit. Truncate and
  Incremental sinks hold the view and are rewritten whole by the next write after a restart. A
  Changelog sink appends: the runner journals each batch (with a changelog output, whatever the
  policy) before writing it, the Delta sink commits each batch's rows with its id (the tick the
  batch ends at) in a `txn` action, and a restore replays the journal and writes again, under its
  first id, each batch the sink does not hold. A store without a journal is refused with a
  changelog output. The sinks catch up at the next write after a restore (`RunBatchAsync` always
  writes): a restore that replays journaled batches can leave the engine ahead of a sink until
  then. The crash loops' Delta configurations kill the child in sink data files and Delta log
  commits too, and check the final sinks against an uninterrupted run's, the changelog row for
  row with batch ids.

The crash loops run the child processes `dotnet DbspNet.Tests.dll crash-child <spec>`, with a test
hook (`LocalFileFaults`, internal, null in production) that every local file mutation calls first:
it kills the child at the k-th mutation of a category, fails writes with ENOSPC, or delays fsyncs.
The real full-disk test fills a small real volume instead (an `hdiutil` image on macOS, a tmpfs
under `sudo -n` on Linux). docs/ci.md, "Crash loops", has how the loops run and replay.

### Storage abstraction

Persistence is written against `ITableFileSystem`
(`DbspNet.Core/IO/ITableFileSystem.cs`), an async, path-keyed file
abstraction: `ListAsync`, `OpenReadAsync` (random access), `CreateAsync`
(sequential write), `RenameAsync`, `DeleteAsync`, `ExistsAsync`,
`ReadAllBytesAsync`, and `WriteAllBytesAsync`. A store that also implements
`IDurableTableFileSystem` gets explicit fsyncs during a commit. A store
without it (an object store, `InMemoryTableFileSystem`) must make each
write durable on return, and its `WriteAllBytesAsync` must be atomic.

Multi-file state is replaced by writing every new file first and then
committing a small pointer (`current.txt`) last. Partial state stays
invisible until the pointer commits (see the commit protocol below).

Built-in stores, all in `DbspNet.Persistence/IO/`: `LocalTableFileSystem`,
`InMemoryTableFileSystem` (a test double), and `PrefixedTableFileSystem`
(a sub-tree view of another store). Most entry points also have a
`string`-path overload that opens a `LocalTableFileSystem`.

### Open read handles

A block read from a local run file goes through a kept-open handle: `LocalReadHandles`, an LRU of up to 512
open files (`DBSPNET_READ_HANDLES`; [design-bounded-memory.md](design-bounded-memory.md) §3.6). The cache is
process-wide, so it outlives the circuits and stores that filled it. Every create, rename, write and delete
through `LocalTableFileSystem` drops the handle on its path first.

**Decided 2026-12-20: a kept handle does not hold its file in place.** A handle shares its file for reading,
writing and deletion (`FileShare.ReadWrite | FileShare.Delete`), as a Unix descriptor does. It used to share it
for reading only, so on Windows nothing could delete, rewrite or sync a file the cache held: a spill directory
was left behind at every clean exit (the forced-spill crash loops reported "spill directories left behind"), a
process could not delete a checkpoint it had restored from, and a sync of a held file failed with a sharing
violation. Nothing changes on Unix.

- *Deleting.* On Unix and on NTFS (which deletes with POSIX semantics) a held file can be deleted, a new file
  written under its name, and its directory deleted, while the handle stays open. The handle goes on reading
  the deleted file.
- *Syncing.* `LocalDurability.SyncFile` opens the file for writing on Windows; a held file can be synced.
- *What Windows still refuses* while a handle under them is open, whatever it shares: renaming or moving a
  directory, and renaming another file onto a held one. The store's own renames drop the handle first.
- *File systems that delete a file only when its last handle closes* (FAT, SMB shares, older Windows): the
  name stays until then, so the directory cannot be removed. Code that removes a directory first drops every
  handle under it (`LocalReadHandles.InvalidateUnder`): handles not in use close at once, the others when
  their read ends. The spill root's cleanup at exit does this (`BlockSpill.DeleteRoot`). The only other
  directories DbspNet removes of its own are the spill roots of processes that died without that cleanup
  (`BlockSpill.SweepStale`), where this process holds no handles. A store or checkpoint directory is removed by
  its owner, and there is no public call to drop the handles under one first.
- *Case.* Invalidation ignores case, on every OS. On a file system that ignores case (NTFS and APFS by
  default), two spellings of a path are one file, and a store opened under a differently cased root still
  drops the other's handles. A handle is used only for the exact spelling it was opened under (another
  spelling replaces it; an idle one closes before the new spelling opens), so on a
  case-sensitive file system the rule at worst closes a handle early. Keys that ignore case outright would
  not be safe: in a case-sensitive directory (Linux, or a Windows directory with case sensitivity turned on)
  `a` and `A` are two files, and a shared handle would read the wrong one.
- *Changes behind the store's back* (another process, or code that does not go through
  `LocalTableFileSystem`) do not drop a handle. A file rewritten in place is read anew through it; a file
  deleted and written again is still read as it was, until the handle is evicted. Every block is checksummed,
  so a block that no longer matches its index fails as corrupt instead of being used. This was already so on
  Unix; Windows used to refuse the change instead. The rule above stands: keep the snapshot directory in
  place while a circuit restored from it runs.
- *A restore drops the handles under its store's root first* (2026-12-20). `Snapshot.ReadAsync`,
  `ParallelSnapshot.ReadAsync` and `ParallelReshard.RewriteAsync` (2026-12-22: it reads the committed checkpoint
  before a restore at another worker count, a window operator's store through the kept handles) call
  `LocalReadHandles.InvalidateStore`, which drops every handle under the root
  of a `LocalTableFileSystem`: handles not in use close at once, the others when their read ends. So a checkpoint directory replaced in the same process (a
  restore from a backup: the directory deleted and the backup copied in, its files under the same names) is
  read as it is now. Before, a handle kept from the replaced directory's run file went on reading the deleted
  file, and the restored circuit failed its first step with `CorruptStateException` ("checksum mismatch in
  'runs/snap-1/…'") although the new checkpoint was sound. A circuit that still reads the old directory then
  opens the new files, whose blocks do not match its index, and fails as corrupt: the rule above.

`LocalReadHandlesSharingTests` holds each point on the platform it runs on (on Windows: a held file deleted and
its name reused, its directory deleted, a sync of it, a restored circuit's checkpoint directory deleted while
the circuit lives, the handles under a directory closed and no others, invalidation across spellings, a
respelling that cannot be opened, a missing file leaving the idle handles open, the spill root's cleanup, and a
checkpoint replaced behind the store read as it is now, by a serial and a parallel restore and by a re-shard);
its mutants are below, under "Test coverage".

### What ships in (B)

Every stateful operator implements `ISnapshotable` (about 26 classes:
joins, aggregates, DISTINCT, TOP-K and rank, window operators, the
recursive fixpoint operators, temporal filters, stored views, and so on).
Most own Z-set / indexed-Z-set traces (and, for the aggregate, per-group
caches that bootstrap from the trace on `Load`); the `LatenessOperator`
is the odd one out — it serialises only its scalar
`max_seen` watermark (9 bytes in `frontier.bin`, a schemaless `""`
fingerprint), and on `Load` re-advances the shared `MutableFrontier` to
`max_seen − d` so the input-side late-drop resumes consistently with the
sub-frontier trace state the other operators GC'd away. Codecs are wired via
`PlanToCircuit.Compile(plan, ArrowSqlSnapshotCodecs.Instance)`; on-disk
format is Arrow IPC under per-operator `op-{i}/` subdirectories with a
top-level `manifest.json` recording schema version, release stamp, plan and
operator fingerprints ("Format compatibility"), and tick.

The `_aggCache` / `_stateCache` problem from the original B sketch was
originally solved by *not* serialising them: on `Load` the operator walked
the restored trace and called `aggregator.Update(ref state, None, group,
group)` per group — the existing increment path with a fresh state.

**That is exact only for an associative accumulator, and it shipped a silent
bug for the ones that aren't.** A bulk fold of a restored group can differ in
the last bits from the incremental per-tick fold that built the live state,
because `+=` over `double` is not associative. The operator then retracted a
value the downstream view never held, the retraction failed to cancel, and the
view kept both the stale row and the new one — plus a negative-weight ghost.
Found on real SF=3 state; see `docs/design-incremental-persistence.md` §7.2.

The fix is narrow. Aggregators whose accumulator is order-sensitive
(`SUM`/`AVG` over DOUBLE, `STDDEV`/`VAR`) now persist their per-group state
verbatim; everything exact (integer SUM, COUNT, MIN/MAX, the Decimal128 forms)
still reconstructs by folding, since folding lands on the same state either
way. The blob is framed **per sub-aggregate**, so a mixed group such as
`SELECT AVG(x), MIN(y) … GROUP BY k` persists the AVG slot and folds the MIN
slot — an all-or-nothing rule would have written nothing for that group and let
the AVG drift.

Mechanically: `IAggregator` gained `CanPersistState` / `WriteState` /
`MergePersistedState` (defaulted, so only the three lossy aggregators override
them), and `IIndexedZSetTraceCodec` gained an optional keyed-blob capability —
per-key state cannot be persisted by the operator alone, which is generic in
`TKey`, so only the codec can encode one. On `Load` the operator still folds
first, then overlays the persisted slots, then re-derives each affected group's
emitted value by calling `Update` with an **empty delta** (every aggregator
answers that from state without mutating it — pinned per aggregate kind by
`AggregatorEmptyDeltaTests`). Manifest schema bumped to v4: a v3 snapshot has
no state file, so accepting it would silently re-enter the buggy path.

**Layout and retention.** Each snapshot lives under its own key prefix — `snap-{tick}/`, or
`snap-{tick}.{gen}/` when a directory for that tick already exists — with the per-op `op-{i}/`
contents and the snapshot's `manifest.json`. A top-level `{snapshotDir}/current.txt` names the
committed snapshot and is the source of truth — `Snapshot.ReadAsync` reads it to find the loadable
snapshot. `Snapshot.WriteAsync(circuit, fs, retainCount: N)` keeps the current snapshot plus the
newest N−1 complete ones before it, and deletes everything else after the commit, including
orphans of crashed writes. `Snapshot.WriteAsync`'s own default `retainCount` is 1;
`SnapshotCheckpointStore` (the connector path) defaults to 2, as Feldera does.
`Snapshot.ListSnapshotsAsync(fs)` returns retained ticks in ascending order.

**Commit protocol (crash-safe since the durable-state arc, increment 0).** A write never touches a
directory a committed snapshot occupies — a second snapshot at the same tick (an idle batch) goes
to `snap-{tick}.1`, and so on. The sequence is:

1. write every op's files under the fresh prefix;
2. make them durable (`IDurableTableFileSystem.SyncAsync` — fsync each file and every directory up
   to the root; on macOS one `F_FULLFSYNC` device flush at the end);
3. write `manifest.json` and make it durable — so a manifest's presence implies complete, durable
   op files;
4. replace `current.txt` atomically and durably in one operation
   (`WriteAllBytesDurableAsync`: fsync a temp file, rename over the pointer, fsync the directory).
   This is the commit;
5. prune.

A store without `IDurableTableFileSystem` (an object store, `InMemoryTableFileSystem`) is taken to
make each write durable on return, and its `WriteAllBytesAsync` must be atomic. On the local
store, `WriteAllBytesAsync` is now write-temp-then-rename, so it is atomic too.
`DBSPNET_SNAPSHOT_FSYNC=0` (or `Snapshot.Durable = false`) drops steps 2–4's fsyncs for
measurement; the commit then survives a process crash but not power loss. Measured cost on the
M4's APFS volume for a 4 GiB, 168-file checkpoint: about 0.07 s per device flush, three per
checkpoint. Per-file `fsync` there is about free.

The previous protocol had three crash windows, all closed: it rewrote the committed directory in
place on a same-tick write (a crash mid-rewrite corrupted the only snapshot); it never fsynced; and
it deleted `current.txt` before renaming the new pointer in, so a crash between the two left no
pointer and the runner silently restarted from its sources' initial offsets. Pruning also used to
keep the highest-numbered directories, so an orphan at a later tick could cause the *current*
snapshot to be deleted. `CrashSafeCheckpointTests` crashes before every mutation of a commit, as a
process crash and as a power loss (`CrashSimulatingFileSystem` keeps a separate image of what was
fsynced), and requires restore to land exactly on the old or the new commit, the new one once
the write has returned. Reverting any one of the four fixes fails it.

**Parallel programs (durable-state increment 1).** `ParallelSnapshot` uses the same pointer and
directory naming with one commit for all `W` workers. `snap-{tick}[.{gen}]/` holds a
`worker-{w}/` subtree per replica, each with its op files and its own `manifest.json`, plus a
`parallel.json` (W, tick, metadata such as connector offsets). The workers write concurrently;
then one sync covers every file under the directory, `parallel.json` is written and synced, and
`current.txt` is replaced. That last write is the one commit point. Prune counts a directory as
complete only if its `parallel.json` exists. Restore checks every worker's manifest tick against
`parallel.json` before it loads any state.

The old layout gave each worker its own `current.txt` and its own prune, and kept `parallel.json`
at the root as a marker nobody cross-checked, so a crash mid-write restored a mix of ticks without
any error. That layout is no longer read; a store in it fails with a message saying so.
`ParallelCrashSafeCheckpointTests` runs the serial crash matrix over three concurrent workers.

A checkpoint pins the worker count, as in Feldera, because the hash partition is part of the
state. `ParallelSnapshot.RecordedWorkersAsync` reports it: W, 1 for a serial snapshot, or none.
`DbspNetEngine.DeployAsync` uses the recorded W over `DBSPNET_WORKERS` and logs the override.
Serial and parallel restores refuse each other's snapshots and name the worker count.
The hash function is pinned too. `parallel.json` records the circuit's `PartitionFingerprint`,
and a circuit whose fingerprint differs refuses the snapshot. The SQL compilers set it to
`StablePartitionHash.Fingerprint`; a hand-built `ParallelCircuit` sets its own or leaves it null. The fingerprint came with manifest
schema version 3, so a build from before it refuses a new snapshot too instead of ignoring the field. Run files record the row hash of
`RunFile.FingerprintRow`, and a run from another hash is refused when it is opened. Both
fingerprints include a NaN whose payload differs from `double.NaN`. The stream layout has no run
files, so the serial manifest's schema version went to 5 at the same change. Snapshots and runs
written before every NaN hashed alike (2026-12, docs/input-contract.md row K) are therefore
refused in either layout, and the program starts from empty state. Schema version 6 (2026-12)
refuses version 5 the same way: the DuckDB reference oracle's fixes changed results that operator
state holds (BOOLEAN text TRUE / FALSE, DOUBLE and REAL text as ryu's, NaN equal to itself and above
every value, a RANGE window's NULL key where it sorts; docs/design-robustness.md, Phase 1), so a
restored snapshot could retract rows the new build never emits. A parallel snapshot is refused too,
since each worker's manifest is a serial one.
Schema version 8 (2026-12) refuses version 7: AVG of an integer typed DOUBLE (the default dialect)
keeps its sum exactly (docs/design-data-errors.md), and the linear aggregate's cell for it went from
a double running total (16 bytes) to an Int128 sum (24 bytes), which a version-7 cell would be
misread as. The trace-backed AVG no longer persists that state at all; it refolds.
Schema version 10 (2026-12) refuses version 9: a DOUBLE sum (SUM, AVG, VAR, STDDEV) is no longer one
double, which stayed NaN after the NaN that made it so was deleted (#209). It is a `DoubleSum`: the total
of the ordinary values, bit for bit as before, and beside it, only while a group holds any, the summed
weights of NaN and of each infinity and the exact sum of the values of at least 2^800. The state is the
total's 8 bytes and one flag byte, plus 52 bytes and the exact sum's own when the flag is set.
`SnapshotCheckpointStore` implements both `ICheckpointStore` and `IParallelCheckpointStore`, and
the parallel `ProgramRunner.CreateAsync` overload takes the latter. A persistent deploy with
`DBSPNET_WORKERS > 1` therefore runs parallel instead of falling back to serial.

A checkpoint also pins the **broadcast-join choice** (docs/design-tpcdi-batch1.md §4a). A parallel
deploy broadcasts dimensions of at most `DBSPNET_BROADCAST_MAX_ROWS` rows (default 1,000; `0` or
`off` disables), sized from the inputs' Delta-log row counts at deploy. Zero and unknown counts
count as large. Views have no size at deploy; `DBSPNET_BROADCAST_VIEWS=a,b` names relations to
count as small anyway (recorded as row count 1; docs/design-bounded-memory.md §5.44). INNER and LEFT
joins broadcast. A broadcast side's state is replicated, so the choice is part of the plan. The
server records `{max_rows, row_counts}` under `compile.broadcast` in every snapshot's metadata
(`SnapshotCheckpointStore.ProgramMetadata`), and a restore compiles with the recorded values, never
fresh counts. Without that, a dimension grown past the threshold would compile a hash join and the
restore would refuse the snapshot (operator fingerprint mismatch). A snapshot with no key restores
without broadcast. Re-sharding copies the metadata forward, and broadcast state is placed
`OnEveryWorker`.

Where the **pairs of a correlated subquery without an equality** are kept (`b.v < a.v`;
docs/design-structural-parallel.md §9.7) is pinned the same way: `compile.subquery_pairs` is `gather` in a snapshot
written with `DBSPNET_SUBQUERY_PAIRS=gather`, and absent where they were spread. A small side of such a join
is found by the recorded row counts of `compile.broadcast`. The state is placed `OnLine`: a row is on every
worker of one line of a grid. A program compiled to another placement refuses the snapshot (operator fingerprint mismatch).
Re-sharding reads each side from one line across the old workers' grid, which has every row once, and
sends the rows to the lines of the new one.

The **input order** is deliberately not pinned (docs/design-tpcdi-batch1.md §4c). The server reads
inputs smallest first by the same deploy-time counts (`DBSPNET_INPUT_ORDER=size`, the default;
`spec` keeps the spec's order). Order changes neither results nor state layout, and the tick
journal replays by source name, so a restore may read its inputs in a different order.

`Snapshot.ExistsAsync(fs)` returns true iff `current.txt` exists and names a snap-T whose manifest
exists. `Snapshot.PointerExistsAsync(fs)` is the "was anything ever committed" test:
`SnapshotCheckpointStore` treats only a missing pointer as a fresh start. A pointer naming an
unreadable snapshot fails the restore instead of silently re-ingesting from scratch.

**Schema drift detection.** The manifest carries two fingerprints:

- `PlanFingerprint` — operator types in positional order, including
  generic args. Catches op add/remove/reorder and type-arg drift.
- `SchemaFingerprint` — every snapshottable operator's
  `ISnapshotable.SchemaFingerprint`, derived from its codec(s)' column
  names + `SqlType.Display`. Catches drift the operator-type
  fingerprint can't see: VARCHAR length changes (Arrow's `StringType`
  carries no length), DECIMAL precision/scale changes, NULL/NOT NULL
  flips, intermediate column rename/reorder. Manifest schema bumped to
  v2 with the new field; v1 manifests are rejected on read.

### What ships in (C)

`WalRecorder` works over **any `ICompiledCircuit`** — the three-member interface
(`Circuit`, `Inputs`, `Step()`) that both `CompiledQuery` and `CompiledProgram`
implement — so (A) and (C) are reachable from the multi-view **program** path
that the ivm-bench server drives, not just from a single compiled query. That
was A1 of `docs/design-incremental-persistence.md`; before it, the recorder was
typed on `CompiledQuery` and the program path had no route to the WAL at all.
Coverage: `ProgramWalRecorderTests` (per-table segments over a two-source
program, replay restoring every output view, snapshot+WAL and snapshot-only
recovery, input-schema drift and table-set mismatch refused, and a view-body
refactor still replaying — the fingerprint covers input schemas only).

`WalRecorder.CreateAsync` accepts an optional snapshot store. On reopen,
the recorder loads the snapshot first (if there is a `current.txt`; one naming a
snapshot that cannot be read fails the open), then
replays only WAL ticks past
the snapshot's tick. `WalSegment` carries `StartTick` (manifest schema
v2, with v1 → v2 cumulative-reconstruction on read) so whole segments
below the snapshot tick are skipped without opening their files;
straddling segments read-and-discard ticks below.

`WalRecorder.WriteSnapshotAsync(snapshotRetainCount: N)` takes an
end-of-tick snapshot, optionally retaining the N most-recent ones,
and prunes WAL segments fully covered by the latest snapshot.
The WAL is always pruned against the *latest* snapshot tick — older
retained snapshots are point-in-time-only and can't be rolled forward
with the current WAL. Operations are ordered for crash safety:

1. The current segment is closed, and the WAL manifest is rewritten to record it.
2. `Snapshot.WriteAsync` (atomic via the `current.txt` commit).
3. A fresh segment is opened, and the WAL manifest is rewritten with the pruned segments removed
   (tmp+rename atomic at the manifest level).
4. Best-effort delete of the now-orphaned `.arrows` files.

**What is durable, and when.** Input is durable once a `WriteSnapshotAsync` or a dispose after it has
succeeded (on a store that can sync, and unless `DBSPNET_SNAPSHOT_FSYNC=off`, through a power loss too: the
closed segment's files and the manifest are synced, before the snapshot commits). A `StepAsync` alone
promises nothing: a process that ends without a snapshot or a dispose reopens, without an error, at the last
one that succeeded, and every tick since is lost, even where its bytes had reached the segment's file. This
is a choice (#136): durable steps would need a sync per tick and per-tick checksums, and so another format.
A host that cannot push its input again should snapshot as often as the input it can afford to lose, or use
a `ProgramRunner` with the tick journal over sources that can be read again.

**When a write to the log fails** (#136), every tick a step accepted stays recorded, and no later one is
accepted unrecorded:
- `StepAsync` throws before the circuit steps, and then refuses until a `WriteSnapshotAsync` succeeds.
  The failed tick's input stays queued: after the snapshot, step again without pushing it again. A
  recorder with no snapshot store must be disposed and reopened with a new circuit, and the failed
  tick's input pushed to that one.
- `WriteSnapshotAsync` that throws is to be retried; `StepAsync` refuses until the new segment is open
  and the manifest names it. Input pushed meanwhile goes into the new segment's first tick.
- A dispose that throws is to be retried too, or followed by a `WriteSnapshotAsync`: until one of them
  succeeds, the ticks since the last snapshot may not be recorded. It throws for as long as the segment
  cannot be read back after a failed write (each call reads it again). If the process ends there, or in a
  snapshot not committed yet, the next open reads the files itself: it replays the ticks if they are
  whole, and else reports the damage. Files that cannot be read back are still synced before the manifest
  names them, if they can be; an open syncs the files it replayed before it writes its own manifest.

A crash during step 1 or 2 leaves the old snapshot, and a WAL that covers every tick past it;
during step 3, the snapshot is committed and the WAL manifest still references the segments it
covers, and replay just skips already-applied ticks; during step 4, the manifest no longer
references the orphan files so replay never opens them, and the next `WriteSnapshotAsync` cleans the
leftovers, after a reopen too (opening lists the segment files that the manifest does not name). Step 1 came first only after the crash loops (below, "Crash recovery"): with the
manifest rewritten only in step 3, a kill between the snapshot's commit and that rewrite left a
snapshot ahead of every tick the WAL recorded, which the next open refused as another session's.

`Snapshot.ReadAsync` also restores `RootCircuit.TickCount` to the snapshot's
tick so absolute tick numbers stay consistent across the
snapshot/WAL boundary. The recorder validates the pairing on open:
if the snapshot's tick exceeds the WAL's coverage, it throws
`InvalidDataException` rather than silently producing wrong state.
So it does if the WAL starts past the snapshot's tick, or past tick
zero with no snapshot (#235): the WAL is cut only up to a committed
snapshot, so that snapshot has been lost, or the store was opened
without it or with an older one. A store where no snapshot ever
committed has a WAL from tick zero, and opens by replaying all of it.

### What ships in (D) — spine

The flat trace abstraction now has an LSM-style sibling in
`DbspNet.Core.Operators.Stateful.Spine`: `SpineZSetTrace<TKey,TWeight>`
and `SpineIndexedZSetTrace<TKey,TValue,TWeight>` hold the running
integral as a tiered sequence of immutable sorted-columnar batches
(`SpineBatch`) instead of a single consolidated dictionary, with
compaction driven by an `ICompactionStrategy` (default:
`TieredCompactionStrategy` at 4 batches per level). Every stateful
operator has a spine-backed variant exposed through
`SpineStatefulOperators` extensions: `SpineDistinct`,
`SpineIncrementalAggregate`, `SpineIncrementalJoin`,
`SpineIncrementalLeftJoin`. Snapshot is per-batch and uses the same
Arrow IPC codec contract as the flat path, via the `SpineSnapshot`
helper — each batch lives in its own `prefix.batch_i.arrows` file,
with a tiny `prefix.manifest` recording the count. Optional disk
spill: `SpineSpillConfig` lets levels at or below a configurable
threshold stay resident while deeper batches serialise to an
`ITableFileSystem`, with a per-batch bloom filter so probes typically
don't touch disk.

**SQL compiler integration.** `PlanToCircuit.Compile(plan,
snapshotCodecs, new CompileOptions { TraceFamily = TraceFamily.Spine })`
emits the spine operator family in place of the flat one
(`DistinctOp`, `IncrementalAggregateOp`, `IncrementalJoinOp`,
`IncrementalLeftJoinOp`). The structural compile routes its four
stateful sites through `EmitDistinct` / `EmitInnerJoin` /
`EmitLeftJoin` / `EmitAggregate` helpers that select flat vs spine and
supply a `StructuralRowComparer` for the sorted batches; the snapshot
story lined up for free because `DistinctOp` ↔ `SpineDistinctOp` etc.
speak the same `IZSetTraceCodec` / `IIndexedZSetTraceCodec` interface.
A flat snapshot and a spine snapshot are not cross-loadable — the
operator fingerprint differs, so a mismatched load is
rejected. Validation: the random-query equivalence PBT runs a spine
pass against the batch oracle, and the persistence suite covers spine
snapshot round-trips for distinct / aggregate / inner / left-join
compositions (`tests/.../Persistence/SpineSnapshotTests.cs`).

Both earlier limits are gone. Recursive CTEs honour spine mode: the
fixpoint's import-relation integral is a `SpineZSetTrace`. The typed-row
fast path also emits the spine family, using the emitted structs'
generated `IComparable<TSelf>`. Spine is still not the default
([`decision-trace-family.md`](decision-trace-family.md) explains why). The
cheap file-per-batch checkpointing that (D) promised arrived on the flat
side instead, through the run-file layout and block-held traces.

### Test coverage

The persistence test suite (under `tests/DbspNet.Tests/Persistence/`)
covers each stateful operator's snapshot round-trip in isolation, the
snapshot-foundation contracts (manifest, fingerprints, schema
version), the WAL recorder's input-replay path, the snapshot+WAL
hybrid (snapshot-only, WAL-only, both, mid-session checkpoints, prune
behavior, error paths), crash safety (`CrashSafeCheckpointTests` and
`ParallelCrashSafeCheckpointTests` crash before every mutation of a
commit, as process crash and as power loss; the real-process crash loops
kill a child process at file mutations and on a timer, fill its disk and
make its store read-only: "Crash recovery" above), re-sharding, the run-file
layout and incremental checkpoints, lazy restore, block-held trace
checkpoints, and multi-stateful-op compositions
(JOIN+GROUP BY, three-way JOIN, UNION+GROUP BY, LEFT JOIN+GROUP BY,
recursive CTE+GROUP BY, plus a manifest assertion that
`SnapshottedIndices` records every stateful op in plan order).
Format compatibility is tested against the checked-in corpus (`CheckpointCorpusTests`; see
"Format compatibility").

The kept read handles ("Open read handles" above) are tested by `LocalReadHandlesSharingTests` and
`LocalReadHandlesTests`. Ten mutants, run on Windows one at a time (2026-12-20), were all killed: the handle
shared for reading only, without deletion, or without writing; the spill root's cleanup not dropping its
handles; `InvalidateUnder` dropping nothing, dropping without closing, or taking in a sibling directory whose
name starts with the same text; invalidation comparing case, by its slot or by its directory prefix; and one
handle shared by two spellings of a path. The three share-mode ones change nothing on Unix, where CI runs, so
they are not in `tests/mutants/`; the other seven are in `tests/mutants/checksums.toml` (2026-12-22; they are
killed on macOS too). So are the mutants of the invalidation before a read of the committed checkpoint (neither
restore nor the re-shard drops the handles, or `InvalidateStore` drops none: 2026-12-20, the re-shard's
2026-12-22), of the handle another spelling replaces (closed only after the new spelling opened) and of a
missing file (it closes the idle handles). `LocalReadHandlesSharingTests` kills each.
