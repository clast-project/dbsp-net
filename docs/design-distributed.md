# Distributed execution: survey, options and investigations

How to take DbspNet from W workers in one process to W workers across processes and
machines. This document comes before any decision: it records what the code assumes today,
lists reasonable options for each decision, and names the investigation that should choose
between them.

Status: **goal decided (Q1, 2026-12-17: G1 capacity and G2 throughput on bulk loads); bars and
deployment target decided (I0.3, Q3, Q4, 2026-12-18); no design decision taken, nothing built.**
Survey taken 2026-12-17 on `main` @ `e61ea47`. I0.1 and I0.2 measured 2026-12-17 (§6): on bulk
loads the network cost is bandwidth, not latency, and D1(b) needs no asynchronous dataflow (D1(c)).
I3.1 and I7.1 measured 2026-12-18 (§6.3): the block encoding with zstd sends 0.31× the estimated
bytes, the codec costs ~2–3% of batch-1 step, and multiprocess on one host ~2%. I3.2 measured
2026-12-18 (§6.4): framed TCP beats HTTP/2 (D3(a) lean), and on CI-class cores the transport holds
while the codec runs up to 3× slower.
It started from an architecture note of 2026-12-14 (journal, `research/dbsp/distributed.md`).
That note's model is kept as the starting point and revised here: flat logical workers,
topology-aware execution, exchanges as the data-plane seam, synchronous ticks, abort on
failure.

**How options are chosen.** Options come from first principles, our own measurements and
public literature: the DBSP paper, Spark, Flink's barrier snapshots (Chandy–Lamport),
Naiad/timely dataflow, FoundationDB's deterministic simulation. We do not read other
engines' source for this design. That rule is for architecture. Black-box benchmarking
against Feldera (ivm-bench, Nexmark) carries on as before. Whether to compare designs
with Feldera at the very end, as a check for missed failure modes, is open question Q2 (§5).

## 0. What distribution is for

The goal decides most of the options below, so it comes first.

| goal | what it means | example workload | fits synchronous ticks? |
|---|---|---|---|
| G1 capacity | state or working set larger than one machine's memory and disk bandwidth | TPC-DI SF100, extended TPC-DS (issue #2) | yes |
| G2 throughput on large ticks | more cores than one machine, on ticks of millions of rows | TPC-DI batch 1 at SF10+ | yes, if exchange volume per tick is moderate |
| G3 throughput on fine ticks | many small ticks per second | Nexmark | probably not, see below |
| G4 availability | survive losing a machine without a long outage | any | separate: needs replication or fast recovery |

What we already know about G3: our in-process scaling ceiling at fine ticks is barrier
coordination, not computation ([design-row-representation.md](design-row-representation.md) §15). An
in-process barrier costs microseconds; a network hop costs tens to hundreds. How many hops
sit on a tick's critical path depends on the progress model (D1):

- **D1(a), central barrier per exchange:** each exchange costs a round trip to the driver
  (two one-way hops) plus waiting for the slowest sender.
- **D1(b), end markers per source:** each exchange costs one one-way hop (payload, then the
  end marker) plus sender skew. Independent exchanges overlap; only exchanges that feed one
  another add up along the critical path.

So a program with 20 exchanges pays somewhere between its longest chain of dependent
exchanges and 20 round trips per tick, depending on the model. Q1 (§5) has since taken G3 out
of scope: the goal is G1 and G2 on bulk loads, and I0.2 (§6.2) prices both models for those.

**Investigations**
- **I0.1 Exchange volume and count per tick.** Count bytes and rows each exchange sends to
  each destination per tick, and exchanges per tick, on TPC-DI batches 1–3 (SF3, W=12) and
  a Nexmark query. The existing exchanges already count rows for sizing (`gatherRows`), and
  the codecs exist, so this is instrumentation only. It gives the network bill for G1/G2.
- **I0.2 Latency budget, per progress model.** From I0.1, and from the exchange dependency
  graph of each program: for D1(a), exchanges per tick × an assumed RTT; for D1(b), the
  longest chain of dependent exchanges × an assumed one-way latency. Use 25 µs one-way
  (same rack) and 250 µs (cross-zone), against today's step time. If the D1(b) term alone
  exceeds ~10% of step on the target workload, lockstep needs rethinking for that
  workload, and D1(c) comes into play.
- **I0.3 Target and bar. Decided 2026-12-18:**
  - **G2 bar:** TPC-DI SF10 batch 1 at 2 processes × 6 workers runs within 5% of 1 process × 12
    workers on the M4. Later, on two machines joined by 10 GbE, ≥1.6× one machine.
  - **G1 bar:** TPC-DI SF100 batch 1 completes on N machines that each have less memory than the
    working set.

  Step 3 (§4) measures against these: the one-host G2 bar first, then the two-machine one.

## 1. What we have

### 1.1 Execution model

`ParallelCircuit.Build(W, configure)` runs the same construction closure W times, one
replica per worker, each on its own thread (SPMD). Operator state is per replica. Workers
meet at three kinds of rendezvous:

- the driver's "go"/"done" barriers around each tick, and around data-parallel jobs;
- each exchange's barrier, inside a tick;
- `IPhaseSync.Sync` inside a data-parallel job (ingest and egest phases).

Keys are placed by `partition(key) % W`. Partition hashes are `StableHash`/
`StablePartitionHash`, which are the same in every process. A snapshot records
`PartitionFingerprint`, and restore refuses a mismatch. Changing W is offline:
`ParallelReshard` rewrites a snapshot.

At W == 1 `ParallelCircuit` spawns no thread and builds no exchanges. That is a
single-process shortcut: a process hosting one worker of a larger cluster still has to
exchange.

### 1.2 Where shared memory does the work

Every item below works today because all replicas share one address space and one driver
thread. Each needs a replacement, or an explicit "stays local" ruling.

| coupling | what it does today | what distribution needs |
|---|---|---|
| `ExchangeCoordinator<T>` | W×W mailbox of object references plus one `Barrier`. `Publish` writes a row, `Wait` rendezvouses, `Read` peeks (used for sizing in `ExchangeOp`, `ExchangeStepOp`, `BroadcastExchangeOp`), `Take` clears the cell so a bucket dies at once (bounded-memory §4: 4.2 GB). | Delivery with explicit per-source completion; sizes carried in the completion message instead of a peek; ownership rules for received batches. |
| Six exchange operators | `ExchangeOp`, `ExchangeStepOp`, `ExchangeIndexOp`, `ExchangeIndexStepOp`, `ExchangeIndexJoinOp` (sends a pair of buckets), `BroadcastExchangeOp`. | One contract covering all six, including paired payloads and broadcast. |
| Raw `Rendezvous<T>()` | `CircuitBuilder.Rendezvous` hands an operator a bare coordinator. `RangeRankOp` uses three per instance: a sizes all-gather, a samples gather, and a routing exchange (bounded-memory §5.50). Also `GlobalRankStandIn` in benchmarks. | These are collectives with arbitrary payloads (`List<StructuralRow>`, `Int128[]`). They need the same codec and completion rules, or a dedicated collectives API. |
| Work done while parked in `Wait` | `ExchangeCoordinator.Wait` runs `PressureRelief.WaitRelieving` (spills while blocked), reports to `WorkerProgress` (hang watch), and is a `StepFaults` injection point. | A remote wait must keep all three: relieve memory pressure, report "waiting on process P", and be injectable. |
| Positional matching | `NextCoordinator`/`NextReduction` match the i-th exchange in every replica by build order. | Same order in every process (same binary, same plan), checked rather than assumed: see D13. |
| `GlobalMaxReduction` (`IStepBoundaryReduction`) | The driver reads every replica's local max between "done" and "go", then writes the global max back. No barrier, no messages. | Collect, combine and apply across processes, at the same tick boundary everywhere, or processes disagree on what LATENESS may drop. |
| `AdvanceTime` | The driver writes the `NOW()` clock into every replica. The journal records the clock per tick. | One clock value per tick for the whole cluster, chosen in one place. |
| `RunDataParallel` + `IPhaseSync` | Ingest (`ParallelIngestor`) and egest (`DisjointOutputGather`) run arbitrary closures on the workers. | Closures are not remote commands: ingest and egest become explicit protocol operations (D9). |
| `ShardedInputHandle` / `ShardedOutputHandle` | Split a pushed Z-set by `partition % W` into local replica handles; union replica outputs. | Named remote ports, or partitioned sources and sinks (D9). |
| Shared abort token | One `CancellationTokenSource`. A faulting worker cancels it and every waiter wakes. | A cluster-wide abort message, with incarnation fencing so stale messages are ignored (D10). |
| Poison and recovery | `ParallelCircuit` and `ProgramRunner` poison on a mid-tick fault. `RecoverAsync` rebuilds from the last checkpoint and replays the journal. | The same, cluster-wide: one process's fault poisons all of them, and recovery is coordinated (D10). |
| Hang watch | Deadlock detection is always on; abandoned workers are leaked and counted (`AbandonedWorkers`). | Remote waits have to fit the watch: a peer that never answers looks the same as a deadlock. |
| `ParallelSnapshot` | All W replicas at one tick, committed together with one manifest; checksums; `CheckpointVerifier`. | A two-phase commit across processes, and a manifest that names every process's part (D11). |
| `ProgramRunner` journal | `TickJournal` records tick, connector, source offset and clock; the exactly-once changelog is journal-first. | Decide who owns the journal (D9, D11). |
| `StreamRelease` | The release planner skips `ParallelBuildContext` and reductions, because walking them reaches other replicas' streams. | A distributed context must stay opaque to the planner in the same way. |
| Process-wide state | `MemoryPressure` epoch, the spiller, `StepProfiler`, GC settings, `error_view` rows. | Stays per process. Memory budgets become per process (D12); errors and stats are gathered. |
| Worker-count special cases | About 89 checks of the form `Workers <= 1` / `> 1`: `PlanToCircuit` 52 (+4 in `StarJoin`), `TypedPlanCompiler` 15, `CircuitBuilder` 8, `DbspNetEngine` 4, a few more. | Each must mean the global worker count. A wrong one silently skips an exchange and gives wrong answers, and a single-process test cannot catch it. |

### 1.3 Existing safety nets

The robustness work gives this project gates it can lean on: the W=1 ≡ W=N oracle, the
TPC-DI gold gate, the B/ev gate, crash loops, mutation testing, chaos, and the hang and
step-fault injection points. A behaviour-preserving refactor of the seams can be
checked by those gates as they are.

## 2. Decisions, options and investigations

Each decision lists options, what favours each, and the investigation that should choose.
Where there is a current lean it is marked as a lean, to be tested, not a decision.

### D1. Progress model

- **(a) Lockstep ticks from one driver.** Today's model, stretched over a network: the
  driver says "go", each exchange is a cluster-wide rendezvous, the driver collects "done".
  Simplest; every tick boundary is a consistent cut for free.
- **(b) Lockstep ticks, decentralized exchange completion.** Tick start and end are still
  global, but exchanges complete by per-source end markers, so no central barrier inside
  a tick. A worker starts on an exchange's output as soon as its own inputs are complete,
  not when every worker has finished sending.
- **(c) Asynchronous dataflow with progress tracking** (Naiad/timely): no global tick
  barrier; operators run when their input frontier allows. Best for G3; a large rewrite of
  the scheduler, and checkpoints need a consistent-cut protocol, since no tick boundary
  is quiescent: aligned barriers, recording in-flight messages, or message logs (D11).

Lean: (b). It costs little more than (a) and removes the per-exchange round trip to the
driver.
Investigation: I0.2 decides whether (c) is ever needed for the chosen goal. Result (§6.2): not
for G1/G2; (b) adds 4.2–5.5% of batch-1 step at 10 GbE, (a) 5.7% in a rack and 19.4% across zones.

### D2. Control plane: who drives ticks

- **(a) A dedicated coordinator process.** Holds membership, starts ticks, folds
  collectives, owns the journal and the checkpoint commit. Workers are passive. The
  cluster presents the single-engine API (Phase 4a) through the coordinator.
- **(b) One worker process also acts as leader.** Fewer processes; the leader's crash
  takes out both a worker and the control plane.
- **(c) Peer-to-peer.** An external system (Kubernetes, etcd) handles membership; peers
  agree on ticks among themselves. Most moving parts; best availability.

Ties to Phase 4a: under (a) and (b), hosts see one engine and the engine API stays
single-engine. Under (c), every process exposes the API and hosts orchestrate.
Investigation: sketch the Phase 4a engine API calls (step, checkpoint, recover, stats)
against (a) and (c) before 4a freezes it.

### D3. Transport and codec

Transport:
- **(a) One TCP connection per process pair**, framed, all exchanges multiplexed over it.
- **(b) gRPC or HTTP/2 streams.** Ready-made framing, flow control and TLS; extra
  copying and a dependency.
- **(c) Same-host processes:** shared memory or Unix sockets as a fast path, later.
- **(d) A broker** (Kafka and the like): durable, decoupled. Duplicates the journal and
  adds a hop per exchange; listed for completeness.

Codec:
- **(a) The existing block/span encodings** from flat trace state and checkpoints.
- **(b) Arrow IPC** (`DbspNet.Arrow` exists): columnar, standard, but rows are not
  stored columnar in the engine.
- **(c) A new wire format.**

Investigation: **I3.1** encode/decode throughput of (a) and (b) on payloads captured by
I0.1 (done, §6.3: (a) with zstd, a third of the estimated bytes); **I3.2** loopback throughput of (a) and (b) transports on the M4 and on CI runners (done, §6.4: (a); one HTTP/2 stream is 1.6–5× slower and costs 4–17× the transport CPU); **I3.3** the same over a real link, Azure VMs then AKS pods (planned, §4 step 3).

Lean: transport (a), framed TCP, with encoding and decoding on the workers, never on a connection's
thread; codec (a), block with zstd below 10 GbE (§6.3).

### D4. Exchange contract (seam 2)

- **(a) Abstract today's `Publish/Wait/Read/Take`.** Smallest change; freezes mailbox
  assumptions (whole-bucket publish, peek for sizing).
- **(b) Batches with explicit completion.** Sender: `Send(dest, batch)` any number of
  times, then `Complete(sizes)`. Receiver: consume batches until every source has
  completed. Local delivery hands over the object; remote delivery encodes.
- **(c) Pull-based.** Receivers request from senders; simple flow control, an extra round
  trip.

Lean: (b), with whole-bucket handoff as the local fast path, so in-process behaviour is
unchanged. Investigation: **I4.1** build (b) with the single-process backend only and show
it is neutral: B/ev (`w1profile`), TPC-DI batch-1 step at W=12, all gates green.

### D5. Flow control and memory for exchanges in flight

**Requirement, whatever the option: receiving always makes progress.** An independent
receive pump is not enough on its own. If its queues are bounded and full while every
worker is blocked sending, the pumps stop draining and the cycle of waits is back. If its
queues are unbounded, it can exhaust memory. At the memory limit, the receiver must still
be able to accept or drain every incoming contribution, by spilling it or by never having
been sent more than it reserved room for. If neither is possible, the tick fails with a
budget error (D12) rather than hanging.

- **(a) TCP backpressure plus an independent receive pump,** whose queues spill to disk
  at the budget limit, so a full queue never stops the pump.
- **(b) Credit-based flow control** per (exchange, destination): a sender sends only
  what the receiver has reserved memory or spill space for.
- **(c) Receive into spillable buffers** counted by the memory budget (bounded memory);
  this is how (a) meets the requirement, and it combines with (b).

Investigation: **I5.1** a skew test where one destination receives most of a tick, under
a memory limit, in-process first (D14(b)).

### D6. Partitioning and ownership

- **(a) `StableHash(key) % W`**, today. Changing W rehashes everything.
- **(b) Fixed virtual partitions,** P ≫ W, mapped to workers by a table. Moving work
  moves whole partitions, and per-partition snapshots make that cheap. Costs an
  indirection per row and more, smaller state structures.
- **(c) Range partitioning,** already used by `RangeRankOp`; skew-adaptive, needs
  sampling.

This affects the checkpoint format, so it should be decided before D11 is built, even if
elasticity comes much later. Investigation: **I6.1** step and B/ev cost of (b) at P = 256
or 1024 in-process.

### D7. Placement

- **(a) One process per machine, many workers each.** Most local traffic; one GC per
  machine.
- **(b) One worker per process.** Simplest model, everything remote, more GC heaps.
- **(c) Mixed,** chosen per deployment.

Process-level optimizations apply under (a) and (c): local delivery without encoding,
combining collectives within a process first, sending a broadcast once per process. They
must not change results or add a tick.
Investigations:
- **I7.1 Encoding and loopback tax, standalone.** A microbenchmark: encode payloads
  captured by I0.1, send them over loopback, decode, and compare with handing over the
  object. Runs on today's code; it bounds the tax before anything is built. Done, §6.3:
  ~2% of batch-1 step at P=2, nearly all of it the codec.
- **I7.2 The same circuit across processes.** On the M4, 2 processes × 6 workers versus
  1 × 12 on batch 1. Needs the multiprocess backend (§4 step 3): today's
  `ParallelCircuit.Build` puts every replica and mailbox in one address space, and two
  independent six-worker circuits would not compute the twelve-worker workload.

### D8. Collectives and the clock

Collectives: `GlobalMaxReduction`, the `RangeRankOp` rendezvous, and any future ones.
- **(a) Fold at the coordinator** between ticks, as the driver does now.
- **(b) All-reduce among processes.**
- **(c) Piggyback** on tick-completion messages: each process sends its partial with
  "done"; the coordinator sends the result with the next "go".

The `NOW()` clock follows the same path: chosen once per tick at the control plane and sent
with "go". The journal already records the clock per tick, so replay is unchanged.
Lean: (c) for step-boundary collectives; mid-tick collectives (`RangeRankOp`) ride the
exchange contract (D4).

### D9. Ingest and output

Ingest:
- **(a) Central:** the coordinator reads sources and ships shards.
- **(b) Partitioned:** each process reads assigned files or partitions (Delta and Parquet
  split naturally), then an exchange moves rows to owners.
- **(c) Source-aware placement:** align partitions with the source layout to skip the
  exchange.

Output:
- **(a) Gather at the coordinator** and write once.
- **(b) Each process writes its part,** committed as one Delta transaction.

In every option, the assignment of input to ticks must be the same everywhere and must be
journaled once. Investigation: **I9.1** ingest share of batch-1 time today, to see
whether (a) is good enough for G1/G2.

### D10. Failure handling and recovery

Detection: TCP errors plus heartbeats with a timeout, joined with the hang watch so a
silent peer becomes a named state ("waiting on process P since tick T").

Fencing: every message carries an incarnation number; a restarted cluster ignores
anything from an earlier incarnation.

Recovery:
- **(a) Restart everything** from the last committed checkpoint and replay the journal.
  This is `RecoverAsync` today, cluster-wide.
- **(b) Recover only the failed process** from its checkpoint part plus replayed inputs.
  Needs upstream logs or deterministic replay of exchanges.
- **(c) Replicas or hot standbys.**

Lean: (a) first. Never retry a partly run tick: some operators already changed state, and a
duplicated message double-counts weights.

### D11. Checkpoints

- **(a) Two-phase at a tick boundary.** Prepare: each process writes its part. Commit: the
  coordinator writes one manifest naming all parts. Synchronous ticks make the boundary
  quiescent, so no in-flight messages need recording.
- **(b) Asynchronous barrier snapshots** (Chandy–Lamport, as in Flink): needed only under
  D1(c).
- **(c) Independent per-process checkpoints with message logs.**

Storage: shared object storage or per-machine disks. Checksums, `CheckpointVerifier` and
the golden-corpus compatibility policy extend to the multi-part manifest; the format
version goes up.
Lean: (a).

### D12. Memory limits

Budgets become per process (see [design-memory-limits.md](design-memory-limits.md)).
Received exchange buffers count against the budget (D5). A budget error in one process
poisons the cluster (D10). Nothing to decide yet beyond keeping memory-limits free of
single-process assumptions.

### D13. Plan agreement

All processes must agree on the plan, the order of exchanges, payload schemas, partition
functions and placement.
- **(a) Each process compiles the same SQL with the same binary,** then all exchange a
  fingerprint (plan, exchange list, `PartitionFingerprint`, binary version) at startup and
  refuse to run on a mismatch.
- **(b) The coordinator compiles and ships a serialized plan.** Each worker still
  generates its own code.

Lean: (a). Positional matching is deterministic under (a), and the fingerprint turns any
divergence into a clean startup error instead of a wrong answer.

### D14. Testing

- **(a) Several processes on one host** over loopback, in CI.
- **(b) In-process simulation:** several "process groups" in one process, joined by a
  transport that really encodes, with injected delays, reordering, drops and crashes, all
  drawn from a seed. A seed reproduces the **fault schedule**, not the whole run: worker
  threads, the hang watch's wall-clock sampling and `MemoryPressure` changes (driven by
  the GC) stay nondeterministic. Full FoundationDB-style determinism, where every bug
  reproduces from a seed, would additionally need a deterministic scheduler for worker
  threads, virtual time for the hang watch and timeouts, and pressure events injected
  rather than observed. That is a possible later extension; the first version promises
  only seeded fault injection.
- **(c) Real multi-machine runs** for performance only.

Oracles: distributed ≡ single-process on the existing oracles; crash loops extended to
kill processes; mutation testing over the new code. The worker-count special cases (§1.2)
get a specific test: one worker per process, so every exchange is remote.
Lean: (b) as the main correctness tool, (a) in CI, (c) for measurements.

### D15. Out of scope at first

Recursive queries (the parallel compiler rejects recursive CTEs today; distributed
fixpoint needs a global completion test), elasticity (live state migration; `ParallelReshard`
stays offline), and availability (D10(b)/(c)).

## 3. Interactions with work in progress

- **Memory limits (Phase 3):** let the fail-stop wiring land first, so cluster abort can
  reuse it. Keep the budget design per process.
- **Hang detection (merged):** the D4 refactor moves the code the watch hooks into; the
  hang tests check that it still works.
- **Phase 4a, the engine API:** decide D2 before the API is frozen. Building distribution
  first is not needed.
- **Settings:** new `DBSPNET_*` settings go through the settings census like the rest.

## 4. Sequence

0. **Investigations first, no refactor:** I0.1 (done, §6.1), I0.2 (done, §6.2), I0.3 (decided, §0),
   I3.1 and I7.1 (done, §6.3) and I3.2 (done, §6.4) run on today's code with instrumentation or a
   standalone benchmark. I7.2 waits for step 3; I3.3 (real link) runs before step 3 goes to two
   machines.
1. **Seams with single-process backends, behaviour unchanged:** an execution context with
   global and local worker counts (seam 1), the exchange contract (D4), explicit collectives
   including `RangeRankOp`'s (D8), and an audit of the ~89 worker-count checks. Gates:
   everything in §1.3, B/ev and batch-1 step neutral.
2. **In-process simulation backend (D14(b)):** encoded transport, completion, flow
   control, fencing and abort, all under a seeded fault injector. Distributed ≡ single
   process.
3. **Multiprocess over TCP**, fixed membership, on one host (I7.2), then two machines. Measure
   against the bars from I0.3 (§0): first the one-host G2 bar (SF10 batch 1, 2 × 6 within 5% of
   1 × 12 on the M4), then ≥1.6× one machine on two machines at 10 GbE, and the G1 bar (SF100
   batch 1 on machines each smaller than the working set). Before the two-machine part, **I3.3
   real link** (planned): run the `exchangecodec` loopback arms across a real network, first between
   two Azure VMs and then between two AKS pods, to check I0.2's assumptions (25 µs one way, 10 GbE)
   and to price container networking against the VM-to-VM link. That needs the arms split into a
   sender process and a receiver process on different hosts; today both ends share one process.
4. **Control plane and engine API** (D2), together with Phase 4a.
5. **Checkpoint and recovery** (D10(a), D11(a)).
6. **Later:** partitioned ingest and output, virtual partitions and elasticity,
   availability, recursion.

## 5. Open questions

- **Q1 Goal. Decided 2026-12-17:** G1 capacity plus G2 throughput on bulk loads (large ticks,
  such as TPC-DI batch 1 at SF10 and up). G3 (fine ticks, Nexmark) and G4 (availability) are not
  targets: a design may leave them slow or unsupported, though it should not rule them out for
  good. The workload and bar were decided on 2026-12-18 (I0.3, §0): for G2, TPC-DI SF10 batch 1,
  2 × 6 within 5% of 1 × 12 on the M4, then ≥1.6× one machine on two machines at 10 GbE; for G1,
  TPC-DI SF100 batch 1 completing on N machines that each have less memory than the working set.
- **Q2 Feldera.** Compare designs with Feldera at the end as a check for missed failure
  modes, or not at all?
- **Q3 Deployment. Decided 2026-12-18:** the eventual target is Kubernetes on Azure, in a variety of
  configurations. It ties to the Phase 4b deployment decision and to D2, but nothing before step 3
  depends on it: step 3's first bar is one host.
- **Q4 Hardware. Decided 2026-12-18:** Azure (VMs, then AKS pods), as for Q3; not needed before
  step 3. The first use is I3.3 (§4), before step 3 goes to two machines.

## 6. Results

### 6.1 I0.1: exchange volume and count per tick (2026-12-17, M4 Pro, 14 cores)

Instrument: `DBSPNET_EXCHANGE_CENSUS=<file>` ([settings.md](settings.md)). Each exchange records the
rows it sends from every source worker to every destination, and an estimate of their encoded
bytes: fixed widths, strings as length plus UTF-8 bytes, a null bitmap per row, the weight, no
compression. The driver writes one line per exchange per tick, and at exit a whole-run
source-by-destination matrix per exchange, from which the traffic of any process placement can be
computed (`scripts/exchange-census/report.py <file> <batch tick ranges> [P ...]` summarizes a
file). Rows on the typed path have no byte estimate (reported as -1); rows still count.
`RangeRankOp`'s three rendezvous are counted too (`range-rank-*`). Ingest sharding is not an
exchange and is not counted. Output digests with the census on match the pinned gold baseline.

**TPC-DI SF=3, batches 1–3, W=12** (the gold gate: `tpcdigate write <scratch.json> <data> 12`,
built on `main` @ `ea30ada` plus the instrument):

| | batch 1 (bulk, 20 ticks) | batch 2 (9 ticks) | batch 3 (9 ticks) |
|---|---|---|---|
| step time | 10.3 s (13.0 s drain) | 109 ms (3–42 ms/tick) | similar |
| rows through exchanges | 29.0 M | 15.7 K | 16.3 K |
| bytes sent (estimate) | 3,110 MiB | 2.7 MiB | 2.7 MiB |
| of which leaves its worker | 1,778 MiB (57%) | 2.0 MiB | 2.0 MiB |
| exchanges per tick, median / max | 15 / 54 | 17 / 44 | 17 / 44 |

- **Batch 1 is the whole network bill.** 155 of the program's 161 exchanges move rows. The
  busiest tick (`batch1_trade_history`) sends 1.1 GiB off-worker during a 3.5 s step, about
  317 MiB/s summed over all workers. Over the whole batch the average is ~170 MiB/s.
- **Placement matters.** Of the whole run's 3.1 GiB, the share that crosses a process boundary
  with the 12 workers split evenly over P processes: P=2 974 MiB (31%), P=3 1,297 MiB (42%),
  P=4 1,461 MiB (47%), P=6 1,621 MiB (52%), P=12 1,782 MiB (57%). At P=2 the busiest tick
  needs on the order of 175 MiB/s (~1.5 Gbit/s) between the two processes, which fits 10 GbE
  with room to spare and is roughly the limit of 1 GbE. These are at SF=3; batch 1 grows about
  linearly with scale factor.
- **Skew is low.** In the largest exchanges the busiest destination gets 1.0–1.3× the mean.
  The largest single destination load in one exchange-tick is 36 MiB.
- **Exchange kinds.** By off-worker bytes in batch 1: `exchange-index-step` 1,305 MiB,
  `exchange-index` 247 MiB, `exchange-step` 127 MiB, `exchange` 94 MiB; broadcasts and the
  `RangeRankOp` collectives under 4 MiB together.
- **Many exchanges are already local.** 47 exchanges (35% of bytes sent in batch 1) keep
  ≥90% of their rows on the sending worker, most of them 100%: their input is already
  partitioned on the exchange key. In process this costs little (the closed window-exchange
  probe put 22 such exchanges at 0.6% of step). Over a network a fully local exchange still
  costs a synchronization hop under D1(a) or (b), so finding and skipping partition-preserving
  exchanges at compile time is worth more distributed than it was in process.
- **The incremental batches are latency, not bandwidth.** Batches 2 and 3 move under 3 MiB
  each, with a median of 17 exchanges per 3–42 ms tick, up to 44.
- **`RangeRankOp`'s collectives run every tick.** The program has 6 range-partitioned ranks,
  and each sends its sizes all-gather and its routing exchange on every tick, even when no
  rows move. That is 12 of the median 17 exchanges in an incremental tick. Any latency work
  on fine ticks should start there.

**Nexmark, 1 M events in 10 K-event ticks, W=14** (`NEXMARK_QUERIES="q4 q9" … nexmark 1000000
10000 1 14`; typed path, so rows only):

| query | events/s at W=14 | tick | exchanges per tick | rows per tick | leaves its worker |
|---|---|---|---|---|---|
| q4 | 3.86 M | ~2.6 ms | 4 (`exchange-index-step`) | ~18.8 K | 93% |
| q9 | 4.85 M | ~2.1 ms | 3 | ~11.2 K | 81% |

### 6.2 I0.2: what a network adds to a tick's critical path (2026-12-17, M4 Pro, 14 cores)

Instrument: the I0.1 census now also writes, once per circuit at dispose, the exchange dependency
graph (`graph` lines: for each exchange, the exchanges nearest upstream of it through the operator
graph), and each `tick` line ends with that tick's source-by-destination bytes. The graph comes from
the stream-release scan (an operator reads the streams its fields reach; a stream's producer is the
operator that wrote it on the first tick), forward edges only, so feedback through a delay is not a
dependency within the tick. `RangeRankOp`'s rendezvous run in order inside one operator, each after
the last. A first tick stepped with operator profiling on names producers too. A `step` line marks
every tick, so ticks pair with other per-tick output by order, whatever their numbers (a restored
circuit starts past 1). `scripts/exchange-census/critical_path.py <census> <stderr with
DBSPNET_TICK_TIMES=on> [P ...] [--skip=ids]` pairs `step` lines with `TICK` lines in order (a `TICK`
number that does not grow starts a new batch) and prices each tick. It refuses what it cannot price:
a graph that may miss edges (stream release off, opaque or unmapped operators), unknown bytes
(typed-path rows), or tick counts that differ.

**Link model.** Per exchange per tick: one-way latency L, plus the bytes the busiest process sends
or receives across the process boundary in that exchange, over bandwidth B (one full-duplex link
per process; the 12 workers split evenly over P processes). Sender skew is not added: it is already
inside today's step time, where every exchange waits for its slowest worker. Bytes are I0.1's
uncompressed estimate. Independent exchanges share their processes' links, so a tick also costs at
least its **link floor**: L plus all of the tick's bytes through the busiest process's link, over B.
The cost is added to the step as if nothing overlapped it with compute. It is an estimate, not a
bound either way: overlap with compute would lower it, and congestion, framing and encoding
overheads would raise it.

- **D1(b)**, end markers per source: a tick pays the longest chain through the dependency graph,
  or its link floor if that is larger.
  `moved`: only exchanges that moved data cost anything. `all`: every exchange that ran pays at
  least L for its end markers (a receiver cannot know an exchange is empty until it hears from every
  source). `all` is the honest D1(b) number; `moved` is what eliding empty exchanges would reach.
  D1(b) needs a worker to publish an exchange and go on with operators that do not depend on it,
  waiting only where the result is read. Today each exchange is one operator that publishes and
  waits, so the split into send and receive is part of the D4 refactor.
- **D1(a)**, central barrier per exchange: every exchange that ran costs a round trip to the driver
  (2L) plus its transfer, one after another, since each worker steps its operators in order.

**TPC-DI SF=3, batches 1–3, W=12** (gold gate, `tpcdigate write <scratch.json> <data> 12`, on
`main` @ `e8427db` plus this change; output digests match the pinned baseline; re-measured after
review with the link floor and step lines):

The program has 161 exchanges, all mapped to operators (no opaque operators). 155 run every tick;
the six `range-rank-samples` run only when a range rank re-splits. **The static depth is 41**: the
longest chain of exchanges that every tick passes through, whether or not they move data. That chain
is dominated by dim_customer's 22 windows (`MAX(..) OVER (PARTITION BY customer_id, x_grp)`, one
exchange each, #13–#34), which feed one another in a line. Those are the 22 exchanges the
window-exchange probe found skippable by the subset rule ([xview-census](xview-census/README.md));
skipping them gives a static depth of 19. Also leaving out the exchanges that never sent a byte
off-worker gives 17, and without `RangeRankOp`'s collectives too, 15.

Share of step time, summed over each batch (batch 1: 20 ticks, 10.1 s step; batches 2 and 3:
9 ticks, ~105 ms step), at P=2. P=3 and P=4 are a few points lower on batch 1 (the busiest process
carries less at higher P: at 1 GbE 41% at P=2, 37% at P=3, 32% at P=4) and the same on batches 2–3.

| | L | B | link floor | D1(b) moved | D1(b) all | D1(a) | D1(b) all, window chain skipped |
|---|---|---|---|---|---|---|---|
| batch 1 | 25 µs | 1 GbE | 40.6% | 40.8% | 40.9% | 43.0% | 40.6% |
| batch 1 | 25 µs | 10 GbE | 4.1% | 4.1% | 4.2% | 5.7% | 4.1% |
| batch 1 | 250 µs | 1 GbE | 40.7% | 40.9% | 42.0% | 56.8% | 41.1% |
| batch 1 | 250 µs | 10 GbE | 4.1% | 4.3% | 5.5% | 19.4% | 4.8% |
| batch 2 | 25 µs | 10 GbE | 0.7% | 2.3% | 8.7% | 65% | 4.1% |
| batch 2 | 250 µs | 10 GbE | 2.6% | 21% | 86% | 646% | 40% |

Batch 3 matches batch 2 to within a few points.

- **Batch 1 is bandwidth-bound.** Its D1(b) cost is its link floor: at P=2 the busiest process's
  link carries 4.1 s of bytes at 1 GbE (0.41 s at 10 GbE), and the longest chain adds almost nothing
  on top. Latency barely registers under D1(b): 25 µs → 250 µs adds 1.3 points at 10 GbE. The big
  ticks are 1–7% at 25 µs and 10 GbE (trade history: 257 ms on a 3.54 s tick); the worst shares are
  3–10 ms ticks where 41 × L is most of the tick.
- **10 GbE is the floor for G2; 1 GbE is not enough.** At 1 GbE the network adds 32–42% of
  today's step even before scaling; at 10 GbE it adds 3–6%. These shares are against today's
  one-process W=12 step. Spread over P machines with all their cores, compute shrinks while bytes do
  not, so at P=2 the 10 GbE share would be roughly twice as large (~8%) if compute scaled perfectly.
  Bytes and compute both grow about linearly with scale factor, so the share should hold at SF10.
- **D1(a) is acceptable for bulk loads inside a rack, D1(b) everywhere.** On batch 1, D1(a) costs
  5.7% at 25 µs and 10 GbE against D1(b)'s 4.2%, but 19.4% at 250 µs, where D1(b) stays at 5.5%.
  On incremental batches D1(a) costs 155 round trips per tick (7.8 ms at 25 µs), more than half the
  step. The lean towards D1(b) stands: it costs a send/receive split in the exchange contract (D4),
  and the cost of D1(a) grows with exchange count, which grows with the program.
- **D1(c) is not needed for G1/G2.** Under D1(b) the latency term on batch 1 is under 1.5% of step
  even at 250 µs, far below I0.2's 10% bar. The remaining cost is bandwidth, which an asynchronous
  scheduler would not remove.
- **What the critical path asks of the compiler.** The static depth of 41, not the exchange count,
  sets the latency floor under D1(b), and more than half of it is one view's window chain. Skipping
  partition-preserving exchanges at compile time halves the depth (41 → 19) and the incremental
  batches' D1(b) cost (8.7% → 4.1% at 25 µs, 86% → 40% at 250 µs). In process this was 0.6% of step and was closed; with
  a network it is the largest single latency lever. It matters for G3-like ticks, which are not a
  target, so it is not urgent, but it belongs with the seams of step 1 if it comes cheaply.
- **For G1/G2 the lever is bytes.** Batch 1's network cost is the volume of the few largest
  exchanges, on the trade history, daily market and watch history ticks. An encoding
  more compact than the estimate (dictionary-coded strings, compression, I3.1), or placing those
  exchanges so more of their rows stay in process (D6/D7), moves the result more than any change to
  the progress model.

### 6.3 I3.1 and I7.1: real encodings, codec speed and the loopback tax (2026-12-18, M4 Pro, 14 cores)

Instrument: `DBSPNET_EXCHANGE_CAPTURE=<directory>` ([settings.md](settings.md)), beside the census
and only with it. It saves every bucket worker 0 publishes, in every exchange and tick, with the
census's estimate for that bucket: whole buckets at real sizes, about 1/W of the traffic. Each
`RangeRankOp` sample is saved once, as a broadcast. Some bytes go raw, beside the rows or with
none: a route's nets (16 bytes per worker, to every destination, rows or not), the sizes all-gather
(32 bytes) and a sample's population count. The capture records their bytes, and the benchmark adds
them uncompressed to every codec's size. A capture directory holds one circuit's file (exchange ids restart per circuit).
`DbspNet.Benchmarks exchangecodec <capture dir> [runs] [out dir]` reads the capture, types each
exchange's columns from its cells, and runs every bucket through each codec on one thread, checking
that every row and weight decodes unchanged. It writes `sizes.csv` (bytes per tick, exchange and
codec) and `timing.csv`. `scripts/exchange-census/scale.py <census> <sizes.csv> <codec> <out>`
multiplies each exchange's bytes in each tick of a census by its measured ratio (encoded over
estimate) in that tick, and `critical_path.py` prices the result as in §6.2. Ratios are per tick
because they vary: one exchange ranges from 3.6× the estimate under zstd in one incremental tick to
18.6× in another, as small buckets are mostly header. The census may come from a separate run of the
same workload; the script checks that the ticks line up. Here 99.998% of the census's bytes are
priced by their own tick's ratio and the rest by the exchange's whole-run ratio.

Codecs, each raw, with LZ4 (fast mode) and with zstd level 1, compressing the whole message as one
unit as run files do (`BlockCompression`; a message under 256 bytes, or one a codec does not shrink,
goes raw):
- **block**: the flat trace block (`BlockWriter`): an Arrow IPC record-batch message written by hand,
  with the row's columns, `__weight` and `__hash`, decoded by the direct header read (`TraceBlock`).
- **arrow**: the run codec (`ArrowZSetTraceCodec`): the same columns through Apache.Arrow's builders,
  `ArrowStreamWriter` and `ArrowStreamReader`.

The schema message is not counted: a connection would send each exchange's schema once. Apache.Arrow's
own per-buffer IPC compression is not tested (we do not ship its compression package).

Workload: TPC-DI SF=3 batches 1–3, W=12 (`tpcdigate write <scratch.json> <data> 12`, `main` @
`97a376d` plus this change). Output digests match the pinned baseline with the capture on and in a
second, census-only run, which gives the step times priced below (the capture slows the step it
records). The capture holds 1,093 buckets with rows, 2.34 M rows and 251 MiB of estimate, 112.5 B/row
against 112.3 B/row for the whole run's traffic, plus 5,462 buckets of raw bytes alone (route nets and sizes all-gathers, 0.6 MB).
Every exchange that moved bytes appears in it.

**Bytes per row** (all captured buckets, raw bytes included; the census estimate is 112.8 B/row):

| codec | B/row | × estimate | trade history tick | daily market | watch history | batches 2–3 |
|---|---|---|---|---|---|---|
| block | 117.7 | 1.044 | 1.022 | 1.041 | 1.127 | 1.112 |
| block + LZ4 | 51.0 | 0.452 | 0.448 | 0.368 | 0.449 | 0.478 |
| block + zstd | 34.7 | 0.308 | 0.273 | 0.302 | 0.338 | 0.432 |
| arrow | 118.3 | 1.049 | 1.023 | 1.042 | 1.128 | 1.226 |
| arrow + LZ4 | 50.9 | 0.452 | | | | |
| arrow + zstd | 34.8 | 0.309 | | | | |

- **The estimate was close for raw encodings.** Block is 4% over it: 4 bytes of `__hash` a row, plus
  Arrow's message header and 8-byte buffer alignment per bucket. That overhead swamps small buckets:
  a one-row bucket is 10× the estimate as a block and 21× through Apache.Arrow, whose header is
  larger. It barely touches the large ones (1.01–1.03× on the biggest exchange-ticks).
- **Compression shrinks the traffic to a third.** zstd 0.31×, LZ4 0.45×. The largest exchange-ticks
  compress best: trade history's two biggest `exchange-index-step`s, 153 and 217 B/row, go to 0.185×
  and 0.128× under zstd. By kind, zstd gives 0.24–0.34× on every exchange kind with real volume, and
  0.69× on `RangeRankOp`'s routes, whose nets are random 16-byte sums that do not compress. In
  batches 2–3 the nets are a large share of the bytes, so compression does less there (zstd 0.43×).
- Block and arrow write the same columns; their sizes differ only by Apache.Arrow's padding and
  header, under 1% on batch 1.

**Speed on one core** (median of 7 runs, all buckets; min–max in brackets; MB/s are 10^6 estimate
bytes, so rates compare with the link directly):

| codec | encode ns/row | decode ns/row | encode MB/s | decode MB/s | encode B/row allocated | decode B/row allocated |
|---|---|---|---|---|---|---|
| block | 141 [140–141] | 103 [100–142] | 798 | 1,096 | 240 | 509 |
| block + LZ4 | 211 [210–212] | 120 [120–175] | 533 | 934 | 173 | 626 |
| block + zstd | 245 [244–246] | 158 [157–176] | 460 | 712 | 157 | 626 |
| arrow | 188 [188–260] | 124 [110–190] | 597 | 904 | 303 | 726 |
| arrow + LZ4 | 313 [311–334] | 137 [128–151] | 359 | 823 | 236 | 844 |
| arrow + zstd | 293 [292–308] | 223 [221–247] | 384 | 505 | 220 | 844 |

Allocation is counted per thread and repeats to the byte across runs (one Apache.Arrow arm varies by
a few KB in 2 GB). Wall times repeat within a few percent for block; the Apache.Arrow arms are noisier.
Three full runs of the benchmark (two on an earlier capture of the same run) agreed to within 2% on
every block median.

- **Block is the faster encoder and decoder of the two**: Apache.Arrow takes 20–48% longer to encode
  and allocates more on both sides.
- **One core is slower than a 10 GbE link** (1,250 MB/s): block encodes 798 MB/s and decodes
  1,096 MB/s. But each worker encodes its own buckets, so a process's encoding scales with its
  workers: at P=2 six workers encode raw blocks at ~4.8 GB/s, or zstd at ~2.8 GB/s of estimate (850
  MB/s of compressed output). **The codec is not the bottleneck; it is CPU taken from the step**,
  priced below.
- **Decode is a third row hashing.** A decoded row hashes its cells in its constructor: 34 ns of
  block's 102 ns. The block already carries each row's hash (`__hash`, the same `StructuralRowHash`),
  and the row has a constructor that takes it: adopting the shipped hash costs 3 ns. A wire decoder
  should do that.
- **Bucket size matters.** Buckets under 1 K rows encode at 159 ns/row (block) and decode at 180;
  1 K–64 K rows at 80 and 94; the nine buckets of 64 K rows and more at 249 and 106. The large ones'
  slow encode is not explained here; one guess is the message array, which lands on the large object
  heap (a wire encoder would write into pooled chunks). Not investigated.

**Loopback against handing over the object (I7.1)**: one TCP connection on 127.0.0.1 (Nagle off),
one sender thread encoding and writing length-prefixed frames, one receiver thread reading, decoding
and reading every row's hash (a gather inserts each row into a hash builder); in memory, the sender
passes each bucket's reference through a channel and the receiver reads its rows' cached hashes. All
2.34 M rows, median of 7 runs:

| arm | seconds [min–max] | ns/row | estimate MB/s |
|---|---|---|---|
| in-memory handover | 0.014 [0.014–0.019] | 6.1 | 18,303 |
| loopback, bytes only (pre-encoded blocks) | 0.042 [0.040–0.048] | 18.0 | 6,254 |
| loopback, block | 0.468 [0.428–0.482] | 200 | 563 |
| loopback, block + LZ4 | 0.548 [0.543–0.602] | 234 | 481 |
| loopback, block + zstd | 0.627 [0.626–0.682] | 268 | 420 |
| loopback, arrow | 0.702 [0.683–0.722] | 299 | 376 |

- **The transport is cheap; the codec is the tax.** Loopback moves 6 GB/s of estimate through one
  connection, 12 ns/row above handing the object over (route nets are left out of this arm). Encoding and decoding add ~240 ns/row of CPU
  (block). The single pipeline's 200 ns/row is its slower stage, the receiver.
- **Multiprocess on one host costs ~2% of batch 1 at P=2.** Batch 1 sends 972 MiB across the boundary
  of two six-worker processes, about 9.1 M rows. At ~254 ns/row (block encode, decode and loopback)
  that is 2.3 core-seconds, 0.19 s over 12 workers if spread evenly: 1.9% of the 10.06 s step
  (1.7% adopting the shipped hash). Under 3% even at the largest exchanges' 1.3× skew. Local delivery
  within a process stays an object handover (D7), so P=1 pays nothing.

**Re-priced §6.2** (census-only run: batch 1 20 ticks, 10.06 s step; D1(b) `all` at L=25 µs, P=2; the
I0.2 estimate re-measured on this run first). Link is the scaled `critical_path.py` result. Codec is
the CPU to encode and decode the bytes that cross the boundary, at the medians above, over 12
workers, added in full (no overlap with the transfer or with compute):

| codec | ratio | 1 GbE link | 10 GbE link | codec CPU | total at 1 GbE | total at 10 GbE |
|---|---|---|---|---|---|---|
| estimate (I0.2) | 1.000 | 41.2% | 4.2% | — | 41.2% | 4.2% |
| block | 1.044 | 43.1% | 4.4% | 1.8% | 44.9% | 6.2% |
| block + LZ4 | 0.452 | 17.0% | 1.8% | 2.5% | 19.5% | 4.3% |
| block + zstd | 0.308 | 11.8% | 1.3% | 3.0% | 14.8% | 4.3% |

At P=3 and P=4 the link share is lower, as before (zstd at 1 GbE: 10.8% and 9.4%); codec CPU grows
with the bytes that cross (P=4: 1,457 MiB, 2.7% raw to 4.5% zstd). Latency 250 µs adds the same
~1.4 points under D1(b) as in §6.2. Batches 2–3 move under 3 MiB and are latency-bound: their D1(b)
cost barely changes, and only their link floor moves (zstd at 1 GbE: 4.3% and 4.7%, from 5.7% and
5.9% on the estimate).

What this means:
- **D3 codec: the block encoding, with zstd level 1 on the wire for anything slower than 10 GbE, and
  a per-exchange choice (or LZ4) above that.** Block beats the Apache.Arrow path on speed and
  allocation for the same bytes, and needs no new format (D3(a) over (b); (c) is not needed for
  size: compression gets to a third). At 10 GbE raw blocks cost 6.2% against 4.3% compressed, so
  compression still wins, narrowly; LZ4 and zstd tie there, LZ4 spending less CPU and zstd fewer
  bytes. Small buckets should skip compression (as `BlockCompression` already does under 256 bytes)
  and would gain from a leaner header than one Arrow message per bucket: in batches 2–3 the headers
  are why block is 1.11× and Arrow 1.23× the estimate. The decoder should adopt the shipped
  `__hash`.
- **D3 transport: plain framed TCP (D3(a)) is enough.** One loopback connection moves 6 GB/s, far
  above any link here, and on one host the whole multiprocess tax is the codec's ~2%. Nothing here
  calls for the shared-memory fast path (D3(c)) yet; it would save the ~12 ns/row transport and,
  only with an encoding that need not be decoded, the codec.
- **"10 GbE is the floor" softens to "10 GbE is comfortable, 1 GbE is possible".** With zstd,
  batch 1 at 1 GbE costs 15% of today's step at P=2, not 41%; at 10 GbE about 4%. As in §6.2 these
  are against the one-process step: with compute spread over two machines the link share roughly
  doubles (zstd: ~27% at 1 GbE, ~5.6% at 10 GbE; raw blocks at 10 GbE ~10.6%), while codec CPU
  shrinks with compute. So 1 GbE stays a poor fit for G2 throughput, but no longer rules a cluster
  out, and at 10 GbE the network is a small cost either way.
- **I7.1's bound for I7.2**: two processes of six workers on the M4 should cost about 2% of batch-1
  step over one process of twelve, plus whatever the multiprocess backend adds in coordination. A
  larger gap there points at the backend, not at the bytes.

### 6.4 I3.2: framed TCP against HTTP/2, on the M4 and on CI runners (2026-12-18)

Questions: is plain framed TCP (D3(a)) enough against HTTP/2 streams (D3(b)) in throughput per
connection, CPU per row and allocation? And do the M4's I7.1 numbers (§6.3) hold on GitHub's hosted
runners?

Instrument: `DbspNet.Benchmarks exchangecodec` (as in §6.3) gains HTTP/2 arms beside the unchanged TCP
arms. The TCP arm's frames go as the body of one long-lived HTTP/2 request, the shape a
client-streaming call would use: HttpClient sends, Kestrel receives, decodes and reads every row's
hash, over cleartext h2c with prior knowledge. One set runs at default settings. A **tuned** set
raises Kestrel's receive windows to 32 MiB (defaults 1 MiB per connection, 768 KiB per stream) and
its largest frame to 1 MiB (default 16 KiB). The connection is open before the clock starts, as in
the TCP arm. Every arm now also reports the process's CPU time (user plus system, both ends, GC
threads included) and every thread's allocated bytes over its own clock. `--loopback-only` skips the
codec timing.

Why plain HTTP/2 and not gRPC: .NET's gRPC runs on these same two HTTP/2 implementations (Kestrel
on the server, `SocketsHttpHandler` on the client). It adds a 5-byte prefix per message and
marshalling: with a protobuf `bytes` field, one more copy of each payload on each side. So plain
HTTP/2 is the floor of D3(b)'s cost in .NET. It also needs no new package: ASP.NET Core already
comes into the benchmarks through DbspNet.Server, and nothing changes in the engine.

CI: `.github/workflows/exchange-transport-probe.yml`, on `ubuntu-latest` (x64) and
`ubuntu-24.04-arm` (arm64), 4 vCPU and 16 GiB each, three jobs per architecture per workflow run, two
runs: 6 jobs per architecture. Each job restores the TPC-DI SF3 input from the nightly tpcdi-gold
job's cache (the same key and path; restore-only, and a PR run can read `main`'s cache on either
architecture). It captures its own payload from the gold run at W=12 with the census and capture on
(workstation GC for the capture: peak RSS 12.0–12.7 GiB) and checks the output digests against
`tpcdi-gold.json`: all 12 matched. Then 7 runs of every arm, with ServerGC and call counting off
(`DOTNET_TC_CallCountingDelayMs=0`). The M4 reference is two invocations of 7 runs on one capture
under the same settings. `scripts/exchange-census/transport_report.py [--by-cpu] <dirs>` gives the
median of job medians with the range of job medians.

**The runners are not one machine.** Each label drew several CPU models: arm64 Neoverse-N2 (4 jobs)
and Neoverse-V3 (2); x64 AMD EPYC 9V74 (2), Intel Xeon 6975P-C (2), AMD EPYC 9V45 (1) and Intel Xeon
Platinum 8370C (1). The model explains most of the spread between jobs, so the tables give the
per-architecture median and, in brackets, the range of job medians. Within one model, jobs agree
to within a few percent.

**Transport alone** (pre-encoded blocks, nothing decoded; GB/s of estimate bytes through one
connection; CPU ns per row, both ends):

| host | TCP ns/row | TCP GB/s | TCP CPU | HTTP/2 ns/row | HTTP/2 GB/s | HTTP/2 CPU | tuned ns/row | tuned GB/s | tuned CPU |
|---|---|---|---|---|---|---|---|---|---|
| M4 | 17.8 | 6.3 | 29 | 70.8 | 1.59 | 517 | 71.8 | 1.57 | 491 |
| x64 | 41.8 [37–45] | 2.7 | 102 | 128 [106–158] | 0.90 [0.71–1.06] | 469 | 97 [81–119] | 1.18 [0.95–1.39] | 373 |
| arm64 | 35.7 [32–46] | 3.2 | 89 | 186 [90–204] | 0.61 [0.55–1.25] | 688 | 167 [66–182] | 0.68 [0.62–1.71] | 616 |

(The arm64 lows are the Neoverse-V3, which runs HTTP/2 twice as fast as the N2 and TCP a little
slower.) Allocation is the same in every arm, 118–122 B/row: the receive buffers.

**With the codec** (one sender thread encoding, one receiver decoding; wall ns per row, then CPU ns
per row):

| host | TCP block | HTTP/2 block | tuned block | TCP block+zstd | HTTP/2 block+zstd | tuned block+zstd |
|---|---|---|---|---|---|---|
| M4 | 203 / 484 | 294 / 829 | 218 / 749 | 271 / 439 | 328 / 597 | 281 / 584 |
| x64 | 450 [333–545] / 957 | 676 [511–787] / 1,421 | 553 [428–664] / 1,363 | 563 [424–692] / 1,115 | 726 [544–869] / 1,386 | 638 [515–761] / 1,371 |
| arm64 | 374 [267–395] / 803 | 662 [416–727] / 1,521 | 518 [316–556] / 1,350 | 491 [376–524] / 1,011 | 662 [475–694] / 1,290 | 581 [407–599] / 1,262 |

Allocation: block 866 B/row over TCP, 868 over HTTP/2 and 880 tuned; zstd 817 against 818–837.
Block+LZ4 falls between the two in every column (`transport_report.py` prints it).

- **HTTP/2 moves bytes 1.6–5× slower per connection and spends 4–17× the CPU doing it.** On the M4
  one stream carries 1.6 GB/s against TCP's 6.3. On the CI cores it carries 0.55–1.25 GB/s at
  default settings, below a 10 GbE link's 1.25 GB/s on all six CPU models, and 0.63–1.58 GB/s tuned,
  still below it on three; TCP carries 2.4–3.5 GB/s. Transport CPU is 29 ns/row (M4) and ~90–100
  (CI) for TCP, and 370–690 for HTTP/2. Part of that is
  thread-pool spin-waiting between Kestrel's and HttpClient's asynchronous hops: on the M4, with
  spinning off (`DOTNET_ThreadPool_UnfairSemaphoreSpinLimit=0`, one 3-run check) HTTP/2's bare-bytes
  CPU fell from ~540 to ~370 ns/row, still 13× TCP's.
- **With the codec in the pipe the gap narrows, and it depends on the windows.** Tuned HTTP/2 costs
  7% more wall than TCP for raw blocks on the M4, 23% on x64 and 38% on arm64 (zstd: 4%, 13%, 18%).
  At default windows it is 45–77% more (zstd: 21–35%). Tuning barely moves bare bytes, so the default windows'
  cost is not framing. They stop the sender from running far ahead of a slower receiver, which a TCP
  connection's socket buffers allow. Tuned HTTP/2 adds 145–550 ns/row of CPU to the codec arms.
- **Allocation does not separate them.** Allocation is the codec's (≈820–880 B/row, mostly decoded
  rows); HTTP/2 adds 1–3%.

**CI against the M4** (§6.3's numbers on the CI cores; single core, ns per row):

| | M4 | x64 | arm64 |
|---|---|---|---|
| loopback transport above handover | 12 | 32 | 27 |
| one TCP connection, GB/s | 6.3 | 2.7 [2.5–3.0] | 3.2 [2.4–3.5] |
| block encode / decode | 144 / 104 | 294 [218–336] / 262 [201–319] | 238 [150–256] / 280 [212–288] |
| block+zstd encode / decode | 250 / 171 | 452 [335–533] / 351 [269–442] | 406 [288–420] / 372 [297–384] |
| row hash: from cells / adopted | 34 / 3.2 | 49–86 / 4.9–8.1 | 62–79 / 5.7–7.3 |

- **The shape holds; the speeds do not.** The transport is still small next to the codec: 27–32
  ns/row against encode plus decode of ~520–560. A connection still carries more than twice a 10
  GbE link. But a CI core encodes up to 2.3× slower than an M4 core (the Neoverse-V3 matches it)
  and decodes 1.9–3.1× slower. Decode
  suffers most: it allocates ~510 B/row, and four ServerGC heaps collect it. The codec ranking is
  unchanged: block is faster than block+LZ4, which is faster than block+zstd; Apache.Arrow trails block by
  20–50%. Adopting the shipped `__hash` saves more on CI (45–80 ns/row) than on the M4 (31).
- **The codec's share of a step probably grows on such cores.** §6.3 put multiprocess on one host
  at 1.9% of batch-1 step at P=2, using 254 ns/row of encode, decode and transport. On CI cores that
  is ~550–590 ns/row, 2.2× the M4. The step slows too. The capture runs (W=12, census and capture on,
  workstation GC) took 50–83 s for batch 1 on 4 vCPU against 12.8 s on the M4's 14 cores: 1.1–1.9× the
  M4's core-seconds. The settings differ, so this is only a rough guide: on cores like these the
  codec would cost ~1.2–2× its M4 share, about 2.5–4% of step rather than 2%, and the 10 GbE totals
  of §6.3 would rise by a point or two. I7.2 and step 3 measure the real thing.

What changes in §6.3's conclusions: nothing in the choices, two things in the numbers. "One loopback
connection ~6 GB/s, transport ~12 ns/row" is an M4 number; on the CI cores it is 2.7–3.2 GB/s and
~30 ns/row. That is still more than twice 10 GbE, so one connection per process pair stays enough
there. At 25 GbE and above a pair might need more than one; I3.3 should check that on Azure's NICs.
The codec's share of step is M4-optimistic by up to 2×. One point is sharper than §6.3 put it: a
single encode-and-send pipeline runs at 200–420 MB/s on the CI cores (550 on the M4), below a 10 GbE
link. So encoding and decoding must run on the workers, each on its own buckets, and never on a
connection's send or receive thread. A connection thread should only move bytes.

**D3 transport lean: framed TCP (D3(a)).** HTTP/2 would give stream multiplexing, flow control and
TLS. Framing over one TCP connection is a few lines (the benchmark's 12-byte header). The flow
control D5 needs is per (exchange, destination) and must count against the memory budget, which
HTTP/2's per-stream windows do not do; at their defaults they also throttled the pipeline here. TLS
is available over TCP (`SslStream`), or from a service mesh on Kubernetes (Q3). Against that, HTTP/2
costs 1.6–5× the per-connection throughput (below 10 GbE line rate on every CI-class core at default
settings), 4–17× the transport CPU, and 4–38% more wall time with the codec once tuned. gRPC would add its marshalling on top.
D3(b) stays listed for a deployment that can only reach peers over HTTP, which pod-to-pod exchange
traffic on Kubernetes does not need. If encryption in transit is required, I3.3 should add an
`SslStream` arm to price TLS on a real link.
