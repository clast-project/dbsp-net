# Distributed execution: survey, options and investigations

How to take DbspNet from W workers in one process to W workers across processes and
machines. This document comes before any decision: it records what the code assumes today,
lists reasonable options for each decision, and names the investigation that should choose
between them.

Status: **goal decided (Q1, 2026-12-17: G1 capacity and G2 throughput on bulk loads); bars and
deployment target decided (I0.3, Q3, Q4, 2026-12-18); no other design decision taken;
step 1 (seams 1 and 2, step-boundary collectives) built (2026-12-27 and 12-28), behaviour unchanged but for two
diagnostics; step 2 (the simulated cluster) built (2026-12-28 to 12-31); step 3 (processes over TCP on one host) designed and
approved 2026-12-31, its first two parts built: the transport (§6.5, "Groups over TCP") and the control side (§6.5, "The control side").**
Survey taken 2026-12-17 on `main` @ `e61ea47`. I0.1 and I0.2 measured 2026-12-17 (§6): on bulk
loads the network cost is bandwidth, not latency, and D1(b) needs no asynchronous dataflow (D1(c)).
I3.1 and I7.1 measured 2026-12-18 (§6.3): the block encoding with zstd sends 0.31× the estimated
bytes, the codec costs ~2–3% of batch-1 step, and multiprocess on one host ~2%. I3.2 measured
2026-12-18 (§6.4): framed TCP beats HTTP/2 (D3(a) lean), and on CI-class cores the transport holds
while the codec runs up to 3× slower.
Step 1 began 2026-12-18 with the worker-count audit (§6.5): 370 sites, 96 worker-count checks of which
88 mean the global count, so `Workers` stays global and seam 1 adds a local count. It found a
wrong-answer bug in the typed parallel compiler (RIGHT/FULL join then GROUP BY; since fixed, #82). Seam 1 itself, `ExecutionShape`, was built on
2026-12-27 (§6.5, "Built"), and seam 2, the exchange contract (D4(b)), on 2026-12-28 (§6.5, "Seam 2"), as were the
step-boundary collectives (D8(c)), which end step 1.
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

Every item below works today (the survey's day: seam 2 has since replaced the coordinator and the raw
`Rendezvous`, D4) because all replicas share one address space and one driver
thread. Each needs a replacement, or an explicit "stays local" ruling.

| coupling | what it does today | what distribution needs |
|---|---|---|
| `ExchangeCoordinator<T>` | W×W mailbox of object references plus one `Barrier`. `Publish` writes a row, `Wait` rendezvouses, `Read` peeks (used for sizing in `ExchangeOp`, `ExchangeStepOp`, `BroadcastExchangeOp`), `Take` clears the cell so a bucket dies at once (bounded-memory §4: 4.2 GB). | Delivery with explicit per-source completion; sizes carried in the completion message instead of a peek; ownership rules for received batches. |
| Seven exchange operators | `ExchangeOp`, `ExchangeStepOp`, `ExchangeIndexOp`, `ExchangeIndexStepOp`, `ExchangeIndexJoinOp` (sends a pair of buckets), `BroadcastExchangeOp`, `GridExchangeOp` (one bucket to every worker of a grid line). | One contract covering all seven, including paired payloads, broadcast and a bucket for some of the workers. |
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
| Worker-count special cases | 96 checks of the form `Workers <= 1` / `> 1` (audited, §6.5): `PlanToCircuit` 52 (+4 in `StarJoin`), `TypedPlanCompiler` 15, `CircuitBuilder` 8, `ParallelStructuralCompiledQuery` 5, `DbspNetEngine` 4, 8 more; 370 W-dependent sites in all. | 88 checks mean the global worker count, 5 the local one, 3 need a decision. A wrong one silently skips an exchange and gives wrong answers, and a single-process test cannot catch it. |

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

**Built (2026-12-31):** the control side is an object, `ClusterControl` (§6.5, "The control side"), which reaches the groups by direct calls or over TCP. A launcher
could host it, as in (a), or one of the groups, as in (b).

**Decided (2027-01-01): (a).** The launcher and the coordinator are two classes that share a process on one host. So no group's crash takes the control side with it, and the launcher, which sees a process exit, can tell it at once.
**Built (2027-01-01):** `ClusterCoordinator` and `ClusterLauncher` (§6.5, "How a cluster runs as processes"). With step 3c done (2027-01-02), what is open here is the engine API through it (step 4).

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

**Transport (a) is built (2026-12-31)**, for one host: `TcpGroupTransport` (§6.5, "Groups over TCP").

Lean: transport (a), framed TCP, with encoding and decoding on the workers, never on a connection's
thread; codec (a), block with zstd below 10 GbE (§6.3).

**Decided for the simulation (2026-12-28; built, below):** the block encoding, with each exchange's row schema given by the
compiler. The row format hangs on the stream, as `DeltaFormat` does, is set only when the circuit has a transport, and a
build that lacks one for an exchange fails and names it. Self-describing cells would need nothing from the compiler, but
they are not what §6.3 measured. Refused at first: INTERVAL and untyped NULL columns, which have no block encoding, and typed
rows, whose parallel compile only benchmarks and tests call. A spilled bucket goes as rows and is rebuilt, as the kind of bucket
it was, in the receiver's own spill. Compression waits for a real link (step 3).

**Built (2026-12-28):** `BatchCodec<TBatch>`, with one codec for each kind of batch in §6.5, "Batch codec". A batch becomes frames of at
most 8,192 rows and about 1 MiB, in pooled buffers. The sending worker encodes, the receiving one decodes. A frame names neither its exchange nor the
tick, source or destination: those belong to the transport's envelope. Only a frame's own bytes are checked by its checksum,
so the reader also checks everything a wrong encoder could get wrong before it allocates for it.

**Built (2026-12-29):** the compiler gives each exchange its rows' schema where it opens it, and the build resolves every codec
at its end or fails, naming each exchange without one (§6.5, "Exchange row formats"). Typed plans are refused as decided: they get no codec
and are not compiled another way, so a caller is told.

### D4. Exchange contract (seam 2)

- **(a) Abstract today's `Publish/Wait/Read/Take`.** Smallest change; freezes mailbox
  assumptions (whole-bucket publish, peek for sizing).
- **(b) Batches with explicit completion.** Sender: `Send(dest, batch)` any number of
  times, then `Complete(sizes)`. Receiver: consume batches until every source has
  completed. Local delivery hands over the object; remote delivery encodes.
- **(c) Pull-based.** Receivers request from senders; simple flow control, an extra round
  trip.

Lean: (b), with whole-bucket handoff as the local fast path, so in-process behaviour is
unchanged. The audit (§6.5) adds cases (b) must name. **A bucket that has already spilled:**
today a gather unions the sender's spilled runs without decoding and leases the sender's spill
files. A remote one should go as block bytes and be written into the receiver's own spill (D5(c)),
with formats matched by id, not by object reference. **Per-source metadata:** `RangeRankOp`'s route
sends a small `Int128[]` beside each bucket, which fits in `Complete`. **The spill divisor:** the sender
splits its spill budget across the buckets it holds (`parts`), so the exchange, not the worker count,
should say how many.
Investigation: **I4.1** build (b) with the single-process backend only and show
it is neutral: B/ev (`w1profile`), TPC-DI batch-1 step at W=12, all gates green. Done (§6.5, "Seam 2").

**Decided and built: (b)** (2026-12-28), as `ExchangePort<TBatch>`, one worker's end of an exchange. Its rules, for every
backend:

- **Send.** `Send(destination, batch, rows)` any number of times, or `Broadcast(batch, rows)`, or
  `Multicast(destinations, batch, rows)` for the workers of a grid line (`GridExchangeOp`), then `Complete(metadata)`.
  The completion carries the rows sent to each destination, which the port adds up, so sizes cannot disagree with what
  was sent. Metadata is a short `Int128[]` for every worker, sent a batch or not.
- **Receive.** `Receive(out source, out batch)` returns batches until every source has completed. Only then are
  `ReceivedRows` (exact, to size a gather) and `Metadata(source)` readable. Batches of one source arrive in order;
  between sources there is no order.
- **Ownership.** A sent batch belongs to its receiver, and the exchange drops it on delivery. A broadcast or
  multicast batch and metadata are shared, and nobody changes them. A spilled batch's files travel with the object in one process; across
  processes the backend writes the rows into the receiver's own spill, so a file lease never leaves its process.
- **Progress (D5).** Workers send before they receive, so a send must not wait for a peer to receive unless the backend
  itself keeps receiving meanwhile.
- **Failure.** A source that fails never completes; the abort releases its peers. A tick is never retried, so what they had
  received is lost with it.
- **Spill.** Formats are matched by `ITraceBlockFormat.Id`, the string they are interned by, and `HeldBuckets` is the spill
  divisor.

**One rule to add with the second backend:** one `Send` is one `Receive`. A backend that cuts a batch into frames puts it together
again. Two operators rely on it: `RangeRankOp` keeps one sample batch per source, and `ExchangeIndexStepOp` reads any bucket that
is not grouped as a list, so a batch also has to come back as the kind of bucket it was. The batch codec does both (§6.5, "Batch codec"). The simulation delivers in source
order, as `LocalExchange` does, so the two can be compared bit for bit; a test option permutes the sources.

**Built: the backend between groups** (`GroupExchange`, 2026-12-29; §6.5, "Groups of a cluster"). Workers of one group hand over objects;
a batch for another group is encoded on the sender's thread and decoded on the receiver's. A broadcast is encoded once in all and sent
once to each group, whose workers share the frame and each decode a batch of their own. A multicast is encoded once too, and goes once to a
group of which every worker is named; to another it goes once for each worker named, since a message names one worker or all. The port and its rules did not change.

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

**Decided for the simulation (2026-12-28) and built (2026-12-30; §6.5, "Bounded links and the inbox budget"):** links are bounded, and a
receive thread per process only files what arrives and never waits for a worker, so full links drain while every worker is sending. The inbox it files into has
a byte budget, past which it appends encoded frames to a file: (c), measured by I5.1. Left for later: credits (b), and lowering the budget under memory pressure
(§6.5; `MemoryBudget`, named here at first, is the report of an out-of-memory error, not an account that could be charged).

A waiting worker still relieves memory pressure, whatever it waits for: `PressureRelief.WaitRelieving` takes a `WaitPoint`
(built 2026-12-28; §6.5, "Wait points").

### D6. Partitioning and ownership

- **(a) `StableHash(key) % W`**, today. Changing W rehashes everything.
- **(b) Fixed virtual partitions,** P ≫ W, mapped to workers by a table. Moving work
  moves whole partitions, and per-partition snapshots make that cheap. Costs an
  indirection per row and more, smaller state structures.
- **(c) Range partitioning,** already used by `RangeRankOp`; skew-adaptive, needs
  sampling.

This affects the checkpoint format, so it should be decided before D11 is built, even if
elasticity comes much later. Today's formula `((h % W) + W) % W` is written out in four places
(exchange operators, `ShardedInputHandle`, `ParallelIngestor`, `ParallelReshard`) and they agree
(§6.5). Whichever option wins should be one function. `PartitionSlicing` assumes that workers
split by the hash's low bits. Investigation: **I6.1** step and B/ev cost of (b) at P = 256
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
The audit (§6.5) found more of these than the list above: per-replica LATENESS drop counters, view
row counts (an exact `Int128` sum), ingest-error counts, operator profiles and worker progress, all
folded in-process today, and no decision names them. Lean: counters needed every tick ride (c) with
"done"; diagnostics are gathered on request. `RangeRankOp`'s three rendezvous moved onto D4 with seam 2: the sizes are
metadata alone, the samples a broadcast whose metadata is the rows it stands for, and the net weights metadata beside the
routed rows. So a multi-process build need not refuse range rank.

**Decided and built: (c)** (2026-12-28), as `StepBoundary` (a process's side) and `BoundaryCombiner` (the control plane's).

- **When a result is applied.** The combined result of tick t travels in **the first control message after the last "done" of
  t, whatever it is**: the next "go", a checkpoint's "prepare" (D11), a request for stats. A process applies it before it does
  anything else. Carried by "go" alone, a checkpoint between ticks would save each worker's own max: the frontier files would
  differ between workers, a re-shard would refuse them, and a restore would admit rows that serial drops. A message of its own
  after every tick would be right too, and costs one more per process per tick. In one process `Step` combines and applies
  before it returns, so a checkpoint is what it was, byte for byte. A shutdown without a checkpoint applies nothing: replay
  computes it again. The first "go" after a restore carries no value: the restored max is already global.
- **Contract.** A partial, like a result, is `CollectiveValue(HasValue, Int128 Value)`: a plain value, whose default is the
  identity ("no value seen yet"). The kinds are a closed set, `Max` and `Sum`. A generic collective would need a codec per
  type, and nothing needs one. A sum is of running totals, so applying a result twice does no harm. Collectives match by
  position. The combiner refuses a set that lacks a process, mixes ticks, or differs in length; that every process has the
  same kinds in the same order is for D13's comparison (`StepBoundary.Kinds`).
- **"Go"** (`TickGo`) carries the tick, the clock, and the last boundary's result. **"Done"** (`TickDone`) carries the tick and
  the partials.
- **The clock** is part of "go". `AdvanceTime` still checks it and writes the replicas of its own process at once, since
  `LogicalTime` and a checkpoint between ticks read it there; a process whose clock differs from the "go" takes the go's. The
  journal records what it did.
- **Failure.** A process that fails a tick never says "done", so the tick is never combined, and nothing is applied. A poisoned
  circuit's collectives hold the last completed tick's result. Its operators may hold more, but it can neither step nor be
  checkpointed. If a result cannot be applied, the circuit is poisoned, since its replicas may disagree.

Counters, checked against their readers:

| counter | read by, and when | ruling |
|---|---|---|
| LATENESS drops | `PublishLate` after every step (the log, the last error); `/stats`, during a batch too | with "done", a `Sum`: **built** |
| view row counts | `/stats` between batches; the first read runs a job on the workers | on request, an exact `Int128` sum (#49) |
| view bytes | every full output write | with egest (D9) |
| ingest errors | counted by the driver at the push, not by the replicas | with ingest (D9) |
| operator profiles | the runner's report at the end of a batch | on request |
| operator memory | `/stats` between batches; a budget error | on request; the budget error is per process (D12) |
| worker progress, abandoned workers | `/stats` during a tick, above all one that hangs | on request, or with a heartbeat (D10): a hung process never says "done" |

So only one counter is needed every tick. The requests wait for a control plane (D2).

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
journaled once. Under (c) one compiler claim breaks: the compiler marks every table scan as
shard-disjoint and placed by whole-row hash (`PlanToCircuit:189/1036`), and temporal filters
pass that placement on and re-shard their state by it. Source-aware placement would have to drop the claim (§6.5).
Investigation: **I9.1** ingest share of batch-1 time today, to see
whether (a) is good enough for G1/G2.

**Built for a cluster on one host (2027-01-01; §6.5, "How a cluster runs as processes"):** none of these yet. Every process reads the whole input and keeps its own workers' rows, as the simulation's groups do. The launcher fixes the
order, the versions and the row counts once, each "go" names the version, and every tick is checked: all must have read the same numbers of rows, and the rows that they kept must add up. Each process writes its own workers' output. Under (a) or (b) the check stays.
With Delta tables it is the same (2027-01-02; §6.5, "TPC-DI on a cluster, and Windows"): every process reads every file. At SF=3 that is 10 to 15% of batch 1, and it does not get shorter with more processes, since each decodes all of it. **(b) is what a second machine needs first.** For output, (b)'s one transaction does not exist: each process can write a table of its own.

### D10. Failure handling and recovery

Detection: TCP errors plus heartbeats with a timeout, joined with the hang watch so a
silent peer becomes a named state ("waiting on process P since tick T"). **Built (2026-12-31; §6.5, "The control side").**

Fencing: every message carries an incarnation number; a restarted cluster ignores
anything from an earlier incarnation.

Recovery:
- **(a) Restart everything** from the last committed checkpoint and replay the journal.
  This is `RecoverAsync` today, cluster-wide.
- **(b) Recover only the failed process** from its checkpoint part plus replayed inputs.
  Needs upstream logs or deterministic replay of exchanges.
- **(c) Replicas or hot standbys.**

The hang watch's deadlock rule assumes it sees every waiter (`HangWatch.Deadlock`), and
`PressureRelief.WaitRelieving` takes an in-process `Barrier`. Each process should watch its own
workers behind a wait abstraction, with the cluster rule applied at the control plane (§6.5).
Lean: (a) first. Never retry a partly run tick: some operators already changed state, and a
duplicated message double-counts weights.

**Decided and built, in part (2026-12-28; §6.5, "Wait points"):**

- **Waits** are behind an abstraction, `WaitPoint`. It says whether something outside the circuit can still end the wait.
- **The local deadlock rule** gives no verdict while any of the process's workers is in such a wait. In a healthy cluster all
  the workers of one process can wait at different exchanges, which the rule used to call a deadlock.
- **Abort.** `ParallelCircuit.Abort(reason)` releases every worker, poisons the circuit, and makes the tick throw the reason even
  if its workers all finish. The control side calls it on every process when one fails.
- **One worker of a larger circuit** runs on a thread of its own, like any other, so the hang watch, the pressure relief and
  the abort reach it. A whole circuit of one worker still runs inline.

**Built (2026-12-29; §6.5, "Groups of a cluster"):** the wait for another group's completions is a `WaitPoint` that ends from outside until
every one of them has come. After that a group whose own workers are stuck can tell, and fails. The first
three rows of the table below are built (2026-12-30; §6.5, "Faults a cluster survives"), and so are the others, with the rule (§6.5, "The cluster's rule").

**The cluster's rule.** The control side applies it: a deadlock is every worker of every process waiting, and the
sent and received counts of every link equal, in one round of reports (termination detection by channel
counting; Mattern 1987. First decided with two equal rounds: those are for counts summed over the links, see §6.5). Counts that stay unequal do not show by themselves that a message is lost, since a slow link looks the same
for as long as it is slow. So, when every group waits and the counts differ, each sender puts a **marker** on the link: "I have sent you
n messages". The transport delivers it after everything sent before it that will ever arrive, which one TCP connection does by itself. A
receiver that has the marker and fewer than n messages has lost one. No clock is involved; a link that is dead or half open is for step 3's connection
errors and heartbeats. What a transport's faults must lead to:

| fault | outcome |
|---|---|
| delay; reordering on a link or between links | the right result: a message carries its position, the completion the count |
| duplicate | the right result: ignored |
| message of an older incarnation, or of a finished tick | ignored, and counted |
| dropped message | the tick fails: every worker waits, and a marker shows that fewer came than were sent |
| a process or an operator that fails | the tick fails |

A failed tick is a clean failure in every process, never retried. A process may then hold part of tick t, or all of it
without its boundary; neither can be stepped or read, and the cluster is discarded.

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
Lean: (a). The audit (§6.5) adds two points. The manifest's `workers` today is `replicas.Count`,
which becomes the local count once a process builds only its own replicas; it must record the global
W. And the run sweep spares only runs pinned **in this process** (`RunPins`, matched by store
identity): with a shared store, a sweep must stay within the process's own worker prefixes, or the
coordinator must sweep against the union of every process's pins.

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
divergence into a clean startup error instead of a wrong answer. Same binary and same SQL are not
enough on their own. The compile-mode switches are thread-static, read on the build thread, and some
of them change which exchanges get built (`RangeRankMode`, `PartitionedTopKStateMode`,
`SignedInputsMode`, `IndexFusionMode`), so the fingerprint must cover them (§6.5). One example:
`RangeRankOp`'s agreement check omits `MinRows`, and processes that disagree on it would hang rather
than fail.

**Decided and built for the simulation (2026-12-29; §6.5, "Groups of a cluster"):** the processes are compared before the first tick, and the first difference
is named. Covered: W and the placement, the plan and partition fingerprints, the kinds of the step-boundary collectives, the
exchanges in order with their payload formats, the operators, and the values in force of the thread-static compile switches,
`MinRows` included. Added when built: the cluster's incarnation, the scale of a decimal (the frames leave it out), the compile options, the arguments of the resolve, and
the compile overrides of an async context (trace blocks, step spill). A test fails when a new switch is not covered.

**The rest, and the comparison over the control connection (2027-01-01; §6.5, "How a cluster starts up"):** the binary version, as the id of every managed module, the runtime, and the settings that can change a row. They are compared
before anything is compiled, and the plans before any data link opens. Tests fail when a new setting is not said to be compared or exempt, and when a new static that can change is not.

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

**Decided (2026-12-28), as step 2 of §4.** The backend (`GroupExchange`: an inbox per worker and exchange, framing, the codec) goes
in `src`, because step 3 uses it over TCP. The simulated transport, the fault injector and the cluster that drives the
groups are test code. An `ExecutionShape` carries the backend, so no compile signature changes and a circuit without one
uses `LocalExchange`. The cluster is a harness: a driver thread per group, which calls `RunTick`; every group is given
every push and queues its own workers' rows; the groups' shards are summed. "Go" and "done" are direct calls and are not faulted.

A seed reproduces the program, the placement and the fault schedule. Whether a message is hit depends on the seed and the
message's identity (tick, exchange, source, destination, position), not on when it arrives, so thread timing cannot change
it. Delays are counted in later messages, and end when the link goes idle, so a slow machine does not turn one into a failure. Thread
interleaving, the hang watch's timing and memory pressure are not reproduced. What the simulation cannot show: two groups that
share a static by mistake, since they live in one real process.

In PRs: (1) wait points, **built**; (2) the codec, in two parts: (2a) the codec itself, **built** (§6.5, "Batch codec"), and
(2b) the row formats from the compiler, the refusals, and real programs run through the codec, **built** (§6.5, "Exchange row formats"); (3) the backend, a reliable transport, the cluster, and D13's comparison, **built** (§6.5, "Groups of a cluster");
(4) faults and fencing, in two parts: (4a) the faults a cluster survives, **built** (§6.5, "Faults a cluster survives"), and (4b) the cluster's rule, drops, crashes, and a cluster that
starts again on the same network, **built** (§6.5, "The cluster's rule"); (5) bounded links, the bounded inbox and I5.1, **built** (§6.5, "Bounded links and the inbox budget").

**(a) is built too (2027-01-01; §6.5, "How a cluster runs as processes"):** `ClusterProcessTests` runs the 26 views and random programs as real processes and compares them worker by worker with one circuit, kills processes at every stage, and looks for what is left behind.
They also run on Windows, by hand (`cluster-windows.yml`), and `ClusterDeltaProgramTests` compares a program over Delta tables with the engine that is shipped (2027-01-02; §6.5, "TPC-DI on a cluster, and Windows").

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
   including `RangeRankOp`'s (D8), and an audit of the worker-count checks (done, §6.5: 96 checks,
   370 sites). Seam 1's shape and edit list come from the audit: `Workers` keeps meaning global, the
   context adds `LocalWorkers`, a global id and a local index, and `CompileContext.Workers` is read
   from the builder. Gates: everything in §1.3, B/ev and batch-1 step neutral.
   **Seam 1 is built** (§6.5, "Built"), **and so is the exchange contract** (I4.1; §6.5, "Seam 2"), with `RangeRankOp`'s
   collectives on it, **and so are the step-boundary collectives** (D8(c); §6.5, "Step-boundary collectives"). This step is done.
2. **In-process simulation backend (D14(b)):** encoded transport, completion, flow
   control, fencing and abort, all under a seeded fault injector. Distributed ≡ single
   process. Designed 2026-12-28 (D14); the wait points, the batch codec, the row formats, and the groups with their cluster are built (§6.5, "Wait points", "Batch codec", "Exchange row formats" and "Groups of a cluster"), and so are the faults a cluster survives, those that fail a tick, the cluster's rule, and bounded links with a bounded inbox (§6.5). **This step is done**; what it leaves for step 3 is at the end of
   §6.5, "Bounded links and the inbox budget".
3. **Multiprocess over TCP**, fixed membership, on one host (I7.2), then two machines. The first host's part is approved in four pieces
   (2026-12-31): the transport (**built**, §6.5, "Groups over TCP"); the control side's loop in the engine with its own connections, heartbeats and verdicts (**built**, §6.5, "The control side"); real processes
   with a launcher, in three parts (the start-up and what is compared, **built**, §6.5, "How a cluster starts up"; the processes, their launcher and its guard, **built**, §6.5, "How a cluster runs as processes"; TPC-DI, and a run on Windows, **built**, §6.5, "TPC-DI on a cluster, and Windows"); and I7.2, which is what is left on one host. What that and the two-machine part need is at the end of that last section. Measure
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

### 6.5 Seam 1: worker-count audit (2026-12-18, `main` @ `ac06512`)

Question: every place in `src/` that reads or depends on the worker count, or on all workers sharing
one address space. Once workers span processes, which count does each mean? §1.2 estimated about 89
checks of the form `Workers <= 1`; this audit counts the checks, and every other site that uses W.

Method: grep for the carriers of W (`ParallelBuildContext.Workers`/`WorkerId`, `ParallelCircuit.Workers`,
`replicas.Length`, `CompileContext.Workers`, `ExchangeCoordinator.Workers`, `_shards.Length`,
`buckets.Length`, `% W`, arrays sized by W, `Rendezvous`, `RunDataParallel`, worker 0), then read
each candidate and follow values derived from W under other names (`parts`, `_workers`,
`_shards.Count`, `sizes.Workers`, `replicas.Count`, `oldW`/`newW`, `exchanges`, `fuseLeft` and others).
About 1,600 grep hits were discarded after reading: `w` as a Z-set weight (most of them), W as a width,
SQL PARTITION BY partitions, Bloom-filter and calendar `%`, `Environment.ProcessorCount` used to split a
sort inside one worker, and comments. A site is one code location; repeated lines with one meaning in
one method count once. The harnesses (`DbspNet.Benchmarks`, `DbspNet.Demo`) are tallied at the end,
not listed. No behaviour changed; the full test suite passes on the branch (5,340 passed, 1 skipped).

Classes, for a worker count that spans processes:
- **G** means the global worker count: partitioning (`StableHash % W`), exchange fan-out, "is there an
  exchange at all", worker-0 designation, the snapshot's recorded W.
- **L** means the workers in this process: threads, local barriers, per-thread slots, thread-pool sizing.
- **B** is ambiguous today and needs a decision.
- **S** assumes shared memory beyond the count. An S site may also have a count aspect, written
  `S (G)` and so on; it is counted once, under S.

**Counts**

| subsystem | G | L | B | S | sites |
|---|---|---|---|---|---|
| Core runtime and exchange (`Core/Circuit`, `Configuration`, `Collections`) | 26 | 28 | 21 | 41 | 116 |
| SQL compiler (`Sql/**`) | 97 | 11 | 10 | 31 | 149 |
| Operators (`Core/Operators/**`) | 14 | 2 | 5 | 14 | 35 |
| Checkpoint and restore (`Persistence/**`) | 28 | 2 | 3 | 5 | 38 |
| Server and runner (`Server`, `Connectors.*`, `Arrow`) | 12 | 3 | 4 | 13 | 32 |
| **total** | **177** | **46** | **43** | **104** | **370** |

**The worker-count checks: 96, not 89.** Checks of the form `Workers <= 1`, `> 1` or `== 1`, by file:
`PlanToCircuit` 52 and `PlanToCircuit.StarJoin` 4 (exactly §1.2's figures), `TypedPlanCompiler` 15,
`CircuitBuilder` 8, `ParallelStructuralCompiledQuery` 5 (on `_shards.Count` and `_handle.Workers`),
`DbspNetEngine` 4, `ParallelCircuit` 3 (one explicit, two as `_barrier is null`), `ShardedInputHandle` 2,
and one each in `ParallelIngestor`, `ProgramRunner` and `StatefulOperators` (`Rendezvous` returning
null). §1.2's "a few more" is 13.

| meaning | checks | where |
|---|---|---|
| G | 88 | all 56 in `PlanToCircuit`, 14 of 15 in `TypedPlanCompiler`, all 8 in `CircuitBuilder`, `DbspNetEngine` 4, `ShardedInputHandle` 2, `ParallelStructuralCompiledQuery:265/296/317`, `StatefulOperators:338` |
| L | 5 | `ParallelCircuit:105/350/418` (step inline, no thread), `ParallelStructuralCompiledQuery:525/625` (encode on the pool) |
| B | 3 | `TypedPlanCompiler:227` (concat gather of a disjoint output), `ParallelIngestor:95` (serial path), `ProgramRunner:1306` (report label) |

**Findings**

- **Nearly every check already means the global count, so `Workers` should keep meaning global.** 88
  of 96 checks decide whether an exchange, broadcast, gather or reshard placement exists. If the
  execution context keeps one `Workers` that means the global count, and adds a separate
  `LocalWorkers`, those 88 need no edit, and the edit touches only the 8 that mean something else.
  The alternative, `Workers` meaning local, would leave all 88 silently wrong: §1.2's failure mode.
- **The `IndexFusionMode` checks are G, not L.** `PlanToCircuit:3991/4217/4594/5862` and the star join
  (`StarJoin:215/341`) take a "W ≤ 1" branch that indexes the input with **no exchange operator**. A
  process hosting one worker of a larger cluster that took it would join or aggregate only its own
  shard. These look like single-thread optimizations, and each one gives wrong answers if it reads
  the local count. The W > 1 path has its own fusion inside the exchange sender (`FusesExchange`,
  3922), so nothing is lost by reading global.
- **The riskiest sites are G sites that read a local array length.** These compute W from the number
  of replicas or shards this process holds. Today that number is W. Once `ParallelCircuit.Build`
  builds only the local replicas, it is the local count, and nothing fails to compile:
  `ParallelCircuit.Workers` (`_replicas.Length`, :176), `ShardedInputHandle.Workers` and
  `ShardedOutputHandle.Workers` (`_shards.Length`), `ParallelIngestor._workers` (`circuit.Workers`, :75),
  the `_shards.Count == 1` view fast paths (`ParallelStructuralCompiledQuery:296/317`),
  `DisjointOutputGather` (`circuit.Workers`, :47), and `ParallelSnapshot:115/250`, which writes `replicas.Count`
  into the manifest as the cluster's W and checks a restore against it. Close to these, the exchange
  operators, `ExchangeBuckets` (`buckets.Length`) and `RangeRankOp` take W from whatever the
  coordinator was built with (`coordinator.Workers`). Seam 1 should replace each of these with an
  explicit read of the context's global count.
- **One `WorkerId` does two jobs.** It is the mailbox coordinate and worker-0 identity (`FirstTick`,
  `Exchange(_ => 0)`, `ReshardPlacement.Worker0`: global), and also the index into `_status`,
  `_replicas` and the `StepProfiler` slots (`ParallelCircuit:916`, `StepProgress:175/363`: local). The
  context needs both a global id and a local index.
- **The compiler and Core read W separately.** `CompileContext.Workers` (the compiler's checks) and
  `ParallelBuildContext.Workers` (Core's `Workers <= 1` identity in every `CircuitBuilder` exchange)
  come from one `int` today. About 25 exchange calls in `PlanToCircuit` are unconditional and rely on
  Core's check. If the two counts ever differ, the compiler records a partition claim that Core did
  not build. `CompileContext.Workers` should be derived from the builder's context, not passed beside it.
- **One shard formula, four copies.** `((h % W) + W) % W` is written out in the exchange operators,
  `ShardedInputHandle`, `ParallelIngestor` and `ParallelReshard.Bucket`. All four agree today. D6
  should own it as one function, since every process must apply it identically.
- **B sites with a lean.** `DBSPNET_WORKERS` (`DbspNetSettings:79`, `DbspNetEngine:86`): global W, with
  the processes and placement from a cluster spec. Then the checkpoint pin (`DbspNetEngine:157–174`)
  and the reshard logic stay right as written. The exchange census, the capture and the `WorkerPosition`
  display: global ids in what is shown or written, local indices for storage. The spill divisor `parts`
  (`BlockedDeltas`, `BlockedGroups`, `BlockedIndexedTrace.SpillFloorDivisor`): global W while buckets
  are handed over whole. Under D4(b) it becomes the number of buckets the sender still holds, which the
  exchange knows, so the exchange should supply it rather than the context. The public `Workers` on
  compiled queries: global. The remaining B sites are the entry points' `int workers`, which become
  the context itself.

**The S sites**

104 sites, in 17 concerns:

| concern | sites | decision | proposed handling |
|---|---|---|---|
| Exchange mailbox: `Publish`, `Wait`, `Read` peek for sizing, `Take` ownership; the seven operators; a broadcast publishes one object to all W cells, and a grid exchange one to the cells of a line; `ExchangeIndexJoinOp` sends pairs | `ExchangeCoordinator:53/72/80/98/103`, each op's publish/wait/take block, `BroadcastExchangeOp:70/86`, `ExchangeIndexJoinOp:119` | D4 (+D1, D5, D10) | D4(b) as leaned: `Send`/`Complete(sizes)`, local destinations keep the whole-bucket handoff, sizes travel in completion instead of `Read`, a broadcast goes once per process and is shared locally. |
| Spilled buckets adopted across workers: a gather unions the **sender's** spilled runs without decoding, recognizes them by `ReferenceEquals` on a format object shared by every replica, and leases the sender's spill files | `ExchangeBuckets:246/338`, `BlockedDeltas:472/583`, `BlockedGroups:277`, `RunFileLease:66` | **none** | Add to D4 as a named case. A remote bucket that has already spilled is sent as block bytes (D3 codec (a)), and the receiver writes them into its **own** spill files (D5(c)), so leases never cross processes. Match formats by id, not by reference: otherwise every remote bucket silently takes the slow decode path. |
| Positional registries: the i-th exchange or reduction in every replica is one shared object; the build closure's driver-side collections | `ParallelBuildContext:46/76`, `CircuitBuilder:277` (+5), `PlanToCircuit:157/957`, `TypedPlanCompiler:170/185` | D13 | Positional ids become wire ids; D13(a)'s fingerprint covers them. The fingerprint must also cover the compile-mode switches (below). |
| Raw `Rendezvous` collectives: `RangeRankOp`'s sizes all-gather (one `long[]` to every cell), samples broadcast and route exchange (one `nets` `Int128[]` to every cell) | `CircuitBuilder:347`, `RangeRankOp:158/173/197/234/263/322/379`, `PlanToCircuit:3367` | D8 (mid-tick rides D4) | A typed collectives API on the D4 contract. `nets` becomes per-source completion metadata. Until then, refuse range rank in a multi-process build: the gather fallback (`PlanToCircuit:3391`) is already correct. |
| Step-boundary reduction: the driver reads every replica's LATENESS max and writes the global max back | `GlobalMaxReduction:39/52`, `ParallelCircuit:386`, `CircuitBuilder:48`, `LatenessOperator:225`, `StatefulOperators:43/66`, `PlanToCircuit:302` | D8(c) | Each process folds its local participants, sends the partial with "done", and applies the result from "go". `IGlobalMaxParticipant` already has that shape; operators do not change. |
| `NOW()` clock written into every replica | `ParallelCircuit:317`, `ProgramRunner:487`, `PlanToCircuit:329` | D8 | Chosen once at the control plane and sent with "go"; each process applies it to its local replicas. |
| Counters and stats folded in-process: per-replica LATENESS drop counters, view row counts, operator profiles, worker progress, ingest-error counts | `IngestQuarantine:562`, `PlanToCircuit:209/228/987/1104`, `ParallelStructuralCompiledQuery:265`, `ParallelCircuit:268`, `ProgramRunner:200/1198`, `RunnerProgram:149` | **none** (§1.2 says only "gathered") | Name them in D8: counters needed every tick ride D8(c) with "done" (keeping #49's exact `Int128` sums); diagnostics (profiles, progress) are gathered on request. |
| Driver "go"/"done" barriers; `Step` from one thread | `ParallelCircuit:117`, `ProgramRunner:493` | D1(b), D2 | Barriers stay local in each process; "go"/"done" gain a remote leg to the control plane. |
| Data-parallel jobs: arbitrary closures on every worker, a phase barrier that hands shared arrays to every worker | `ParallelCircuit:124/412`, `ParallelIngestor:162`, `DisjointOutputGather:61` | D9 | Legal within one process over local workers. Never across processes: there they become ingest and egest protocol operations. |
| Ingest into every replica's handle | `ParallelCircuit:642/666`, `ShardedInputHandle:42/76/138`, `ParallelIngestor:79`, `ShardedTableInput` (`ParallelStructuralCompiledQuery:419`), `ArrowExtensions:330`, `RunnerProgram:164`, `PlanToCircuit:218/233/1091`, `TypedPlanCompiler:196/210`, `IngestQuarantine:526` | D9 | The shard function stays global. A handle per global worker is local (hand over) or remote (send to its process). One caveat for D9(c): the compiler claims every scan is shard-disjoint and whole-row placed (`PlanToCircuit:189/1036`). Source-aware placement with no exchange breaks that claim, which temporal filters pass on and re-shard their state by. |
| Output read from every replica: sharded outputs, view integrals, view traces, disjoint gather | `ShardedOutputHandle:44`, `ParallelCircuit:684`, `PlanToCircuit:220/238/1008/1110`, `ParallelStructuralCompiledQuery:84/233/244/328`, `TypedPlanCompiler:216`, `DisjointOutputGather:47`, `ViewArrow:53`, `ProgramRunner:1096`, `RunnerProgram:184/254` | D9 | Per-process pre-sum, then gather at the control plane (D9 output (a)), or each process writes its part of one Delta commit (D9 output (b)), which keeps the zero-decode block path. |
| Shared abort token; a hang cancels every waiter | `ParallelBuildContext:68`, `ParallelCircuit:164/563` | D10 | A local token per process, linked to a cluster abort that carries the incarnation. |
| Hang watch and waits: the deadlock rule assumes it sees every participant; `PressureRelief.WaitRelieving` takes an in-process `Barrier`; `DiscardQueued` drops every replica's queued input | `StepProgress:320`, `PressureRelief:88`, `ParallelStructuralCompiledQuery:466` (`DiscardQueued`) | D10, D4 | `WaitRelieving` takes a wait abstraction, so a remote completion wait keeps relief, progress and fault injection. Each process watches its local workers and reports "waiting on process P since tick T"; the control plane applies the cluster deadlock rule. `DiscardQueued` becomes "drop version v", fenced. |
| Checkpoint: one caller snapshots every replica, one shared `CheckpointSession`, one `current.txt` swap, `IParallelCheckpointStore` takes the whole circuit | `ParallelSnapshot:80/90/124`, `ParallelCircuit:192`, `ICheckpointStore:42` | D11(a) | Prepare per process (writes `worker-{g}/` for its global ids), commit at the coordinator (manifest naming every part, pointer swap); one session per process, committed on "committed". |
| Run sweep: `RunPins` is a process-static table matched by store identity; a sweep deletes runs not pinned **in this process** | `RunSweep:40` | **none** | Add to D11: with a shared store, sweep only runs under this process's own worker prefixes, or have each process report its pins with "prepared" and let the coordinator sweep against their union. |
| Journal and recovery | `ProgramRunner:98/409` | D9, D11, D2; D10(a) | The coordinator owns the journal (it already chooses input-to-tick and the clock); recovery restarts the cluster. |
| Release planner must not walk into shared registries | `StreamRelease:419` | **none** (seam 1 itself) | Add the execution context, and any transport or collective handle type, to the planner's opaque list. |

**Bug found (reported, not fixed here).** The typed parallel compiler marks every join's output as
partitioned by the **left** key, RIGHT and FULL OUTER joins included (`TypedPlanCompiler.cs:1171`). An
unmatched right row has NULL left-key columns but lives on the worker its right key hashed to. A
following GROUP BY on the left key then skips its exchange (`:2033`), and the NULL group is split
across workers, so each worker emits a partial row. Reproduced against the Release build, with
`l(k INT NOT NULL)` holding 1000 and `r(k INT NOT NULL)` holding 0..39:

| query | W=1 | W=4 |
|---|---|---|
| `SELECT l.k, COUNT(r.k) FROM l RIGHT JOIN r ON l.k = r.k GROUP BY l.k` | `(NULL,40)` | `(NULL,14) (NULL,8) (NULL,9)×2` |
| `SELECT l.k, SUM(r.k) FROM l FULL JOIN r ON l.k = r.k GROUP BY l.k` | `(1000,NULL) (NULL,780)` | `(1000,NULL)` and four partial NULL rows |

The structural path (`SqlProgram`, which the server and runner use) gives the correct rows at W=4: it
claims the right key for RIGHT and nothing for FULL. `TypedPlanCompiler.TryCompileParallel` is public
but in `src` only the benchmarks call it. The fix: the left key for INNER and LEFT, the right key
(offset by the left column count) for RIGHT, no claim for FULL. The comment near `:2097` that says
the aggregate rejects nullable group keys is stale; it accepts them, which is why nothing stops this.
The W=1 ≡ W=N oracle has no typed RIGHT/FULL-join-then-GROUP-BY case.

**Latent hazards: right today, wrong once processes differ.**
- `ParallelSnapshot:115/250` and the other G-by-meaning, local-by-source sites above.
- `RangeRankOp`'s agreement check does not cover `_minRows`, a thread-static compile switch. Processes
  that disagree take different rendezvous and **hang** instead of throwing.
- The thread-static compile-mode switches (22 in `DbspNet.Sql` and more in Core, among them `RangeRankMode`, `PartitionedTopKStateMode`,
  `SignedInputsMode`, `IndexFusionMode`, `StarJoinMode`, `HotKeySplitMode` and others) are read on the
  build thread. Within one process every replica sees the same value. Across processes they must be
  in D13's fingerprint, or exchange order diverges silently.
- The shared-arrangement join (`PlanToCircuit:4452`) builds its right side with no exchange. It is safe
  only because both parallel entry points pass an empty shareable set (`:139/927`); its W > 1 partition
  claim (`:4422`) is dead code. Keep that gate keyed on the parallel path, not on a worker count.
- `GlobalMaxReduction.Reduce` dereferences every slot; a replica that never joined throws a null
  reference instead of a clear error (D13). (Fixed 2026-12-28: it fails the build.)
- `SpineBatchId` is unique per process, not per cluster. It is diagnostic today. If batch ids ever
  become durable, D11's manifest must qualify them by part.
- Diagnostic counters (`RangeRankMode.Built`, `StarJoinMode.Built`, `HotKeySplitMode.Built`) count once
  per local replica, and `HotKeySplitMode.LastHotKey` is last writer wins. Harmless.

**The seam 1 execution context.** What the sites read, collected:

```
ExecutionShape                      // one per process; today { W, [0..W), 0, 1 }
  int  GlobalWorkers                // the 88 G checks, % W, fan-out, manifest W, reshard, public Workers
  IReadOnlyList<int> LocalWorkerIds // global ids hosted here; replica i is LocalWorkerIds[i]
  int  LocalWorkers                 // threads, barriers, hang watch, StepProfiler, pool sizing, the 5 L checks
  int  ProcessId, ProcessCount
  int  OwnerOf(int globalWorker)    // local hand-over or remote send (ingest, exchange, broadcast once per process)

ParallelBuildContext                // one per local replica, replaces (WorkerId, Workers)
  ExecutionShape Shape
  int  GlobalWorkerId               // mailbox coordinate, worker 0, FirstTick, census ids, worker-{g} dirs
  int  LocalIndex                   // _status, _replicas, StepProfiler slots, "first replica built"
  CancellationToken Abort           // later linked to a cluster abort with incarnation (D10)
  NextCoordinator / NextReduction   // unchanged; positional ids, checked by D13
```

Later steps add a transport factory (D4), a collectives API (D8, replacing `Rendezvous`), a coordinator
role (D2) and an incarnation (D10). Seam 1 does not need them.

Where it is created and passed:
1. `DbspNetEngine.DeployAsync` creates it **after** the recorded-W pin (`:157–174`), which is decided in
   global terms, and passes it in place of the bare `workers` at `:203`.
2. `SqlProgram.TryCompileParallel` → `PlanToCircuit.TryCompileProgramParallel` and
   `TypedPlanCompiler.TryCompileParallel` take the shape. Each keeps an `int` overload that builds the
   single-process shape (global = local). `SqlProgram`'s `Rebuild` captures the shape.
3. `ParallelCircuit.Build(shape, configure)` runs the closure once per **local** worker and makes one
   `ParallelBuildContext` each (`ParallelCircuit:168`).
4. `RootCircuit.Build` gives `WorkerProgress` the local index (`RootCircuit:285`) and wraps the context
   in `CircuitBuilder`. `CircuitBuilder` passes the global id to every exchange operator, and the local
   index wherever an operator records into `StepProfiler`.
5. `CompileContext.Workers` reads `builder`'s `Shape.GlobalWorkers` instead of a separate `int`. The
   closures ask the builder for `LocalIndex == 0` instead of counting invocations (`PlanToCircuit:159/961`).
6. `ParallelCircuit` exposes the shape. The driver-side readers (`ParallelIngestor`, `ShardedTableInput`,
   `DisjointOutputGather`, `ParallelProgramOutput`, `ParallelSnapshot`, `ParallelReshard`, `ProgramRunner`)
   read `GlobalWorkers` or `LocalWorkers` by name instead of `Workers` or an array length.

In one process the shape is `{ W, [0..W), 0, 1 }`, so every read returns what it returns today:
seam 1 can land behaviour-neutral under §1.3's gates. Its edits are the 8 non-G checks, the
G-by-meaning sites that read a local length, the split `WorkerId`, and `CompileContext.Workers`. The 88
G checks are not edited.

**Built (2026-12-27).** The audit was refreshed first, at `90444dbb`: the worker-count checks added since `ac06512`
(partition claims of a join, a broadcast join's arrival placement, a semi-join's keys) are all G, and the memory
budget's loops over the replicas are all L. What was built differs from the sketch above in these points:

- The type is `ExecutionShape` with `Workers` (global), `LocalWorkers`, `GlobalId(localIndex)` and
  `LocalIndexOf(worker)`. `ProcessId`, `ProcessCount` and `OwnerOf` wait for the transport that would use them.
- `WorkerIdentity(GlobalId, LocalIndex)` replaces `WorkerId`. An exchange operator takes both: the global id for the
  mailbox, the local index for its `StepProfiler` slot. A `GlobalMaxReduction` has a slot per local worker.
- Both compile contexts read W from the builder. The closures ask it for `IsFirstReplica`.
- `DbspNetEngine` still passes an `int`, which means one process, until there is a cluster spec to make a shape from.
- **A partial shape can be built, but not run.** `RequireWhole` refuses a step, an input push, an output or view read,
  a checkpoint, a restore and a re-shard when this process does not host every worker. Without it, a step would hang
  at the first exchange, and a view read would return one process's share as the whole view.

`ExecutionShapeTests` compiles 12 program shapes and 3 typed ones for W = 4, and for five partial processes of that
cluster, and compares each replica with the whole circuit's replica of the same global id: the operators, and the
worker id and count of each that exchanges. Reading a local count for the global one, or mixing up the two ids, fails
it; 15 such faults, put in one at a time, are all caught.

Still by local index, and left for D10: the workers a hang report lists as abandoned, and the order of the positions
in a memory-budget report. The shard formula still has four copies (D6).

Gates: the full suite passes; Nexmark B/ev at W = 1 is unchanged (at most +0.005 B/ev); the TPC-DI gold gate matches all 48
digests at W = 4. TPC-DI SF=3 batch 1 at W = 12, medians of 11 interleaved runs per arm, before and after: drain
6.54 and 6.41 s, allocation equal, drain plus output 7.67 and 7.63 s. The output write alone was 1.12 and 1.24 s, because
a collection fell inside it in more of the later arm's runs; without the pauses it was 1.08 and 1.12 s, with overlapping
ranges. The forced-spill suite and the mutation scripts were not run locally.

**Seam 2: the exchange contract (2026-12-28).** `LocalExchange<TBatch>` is the one backend: the mailbox grid and barrier
`ExchangeCoordinator` was. All six exchange operators (seven since `GridExchangeOp`), `RangeRankOp` and `GlobalRankStandIn` hold ports;
`ExchangeCoordinator` and `CircuitBuilder.Rendezvous` are gone. The `CircuitBuilder.Exchange*` signatures did not change.
The sites below, as built:

- **Mailbox** (`Publish`, `Wait`, `Read`, `Take`). `Complete` records, and the first `Receive` does what `Wait` did: the
  fault point, the hang watch's record, and the barrier wait that relieves memory pressure. All sources complete at once,
  so in one process nothing is received early. An empty bucket is no longer sent. Since the grid is therefore not
  overwritten each tick, a tick that finds a batch of the last one still there throws.
- **Spilled buckets.** Matched by id. Formats were already interned by that string, so in one process the same buckets
  match as before.
- **Spill divisor.** The four splits take `parts` from the port. Locally it is W.
- **`Rendezvous` collectives.** On the contract, with no API of their own.
- **Release planner.** Exchanges and ports are opaque to it.
- **Partial shapes.** The fan-out is `Workers`, the barrier `LocalWorkers`. Such a barrier would complete an exchange that
  lacks the other processes' rows, so `Complete` refuses a partial shape, behind the refusals seam 1 put in front of a step.

Left for the simulation backend (step 2): a wait abstraction. `WorkerProgress`, `HangWatch.Deadlock` and
`PressureRelief.WaitRelieving` still take a `Barrier`, and a wait for a remote completion needs all three (D5, D10).
The census counts `RangeRankOp`'s sizes and population at 16 bytes a number instead of 8. A restore and a re-shard now
refuse a partial circuit before they read a manifest, so a wrong store cannot hide that error.

Gates, against `main` @ `23908bb5`, on the M4: the default, forced and forced+critical suites pass, and so do the TPC-DI gold
digests at W = 4. Nexmark B/ev at W = 1 is identical on all ten queries. At W = 4 and 12 (`r3par`, 500k events, seven
queries) it is within 0.2%, with the same output digests. TPC-DI SF=3 batch 1 at W = 12, medians of 5 interleaved runs per arm,
before and after: drain 6.75 and 6.77 s (ranges 6.61–6.98 and 6.50–6.91), allocation 30.06 GiB in both, drain plus output
without the output's GC pauses 7.81 and 7.88 s (7.67–8.14 and 7.55–8.03). The mutants are in `tests/mutants/exchange.toml`.

**Step-boundary collectives (2026-12-28).** The sites of the audit's three rows, as built:

- **Step-boundary reduction.** `IStepBoundaryReduction` is `Fold` and `Apply` instead of one `Reduce`; `IGlobalMaxParticipant`
  did not change, as the audit foresaw. `ParallelCircuit.Step` is now `RunTick(go)`, which returns "done", then combine and
  apply. `RunTick` runs on a partial circuit up to its first exchange, which refuses, so tests drive several partial circuits
  as the processes of a cluster; `Step` refuses a partial shape as before. A replica that never joined fails the build, where
  it was a null reference in the first step.
- **Clock.** In "go". `AdvanceTime`, the journal and replay did not change.
- **Counters.** The LATENESS drops ride with "done". The audit listed ingest-error counts as folded over the replicas; they are
  not (D8). Two diagnostics changed at W > 1. `/stats` counts late rows as of the last completed tick, where it could
  include part of a tick that was running or had failed. When two LATENESS columns of a table drop rows in one tick, the log
  and the last error follow the order of the columns, as serial does, not of the workers.
- **Release planner.** The collectives stay opaque to it, and the reader of a sum holds no worker.

Left for the simulation backend (step 2): who sends "go" and "done", and the requests in D8's table. Its processes call
`RunTick`.

Gates, against `main` @ `984bbb6b`, on the M4: the default, forced and forced+critical suites pass. Nexmark B/ev at W = 1 is
identical on all ten queries. At W = 4 and 12 (`r3par`, 500k events, seven queries) it is within 0.03%, with the same digests.
TPC-DI SF=3 batch 1 at W = 12, medians of 5 interleaved runs per arm, before and after: drain 6.35 and 6.30 s (ranges
6.25–6.46 and 6.21–6.55), allocation 30.06 and 30.07 GiB, drain plus output without the output's GC pauses 7.43 and 7.39 s,
the same view digests. The boundary itself, timed alone at W = 12 (`parlat`): 24–27 ns per LATENESS column, where the old
reduction took 14–16, and 36–39 ns with the drop count, which used to be read after the step instead; 0 B. That is 0.1–0.2%
of a one-row tick of 16 µs, below what a run can show: medians over 10 processes per arm of 17.6 and 17.8 µs without LATENESS,
15.7 and 15.9 µs with. The mutants are in `tests/mutants/collectives.toml`.

**Wait points (2026-12-28).** The abstraction that seam 2 left for step 2. `WorkerProgress`, `HangWatch.Deadlock` and
`PressureRelief.WaitRelieving` take a `WaitPoint`: a phase that moves when the waiters are released, a wait, a wait for at most a
slice, and `EndsFromOutside` (D10). `BarrierWait` wraps a `Barrier`, one object per barrier, because the deadlock rule compares
them by reference. The exchange, the phase sync and "done" each have one; the driver still waits at the barrier itself, which
it must be able to remove an abandoned worker from. `ParallelCircuit.Abort` and the thread for one worker of many came with it. No
exchange waits for the outside yet, so `WaitPointTests` uses an operator that waits at a gate the test opens.

Gates, against main (327f9f53): `w1profile` B/ev is identical on all ten queries. `r3par` at W=4 and 12, on q3, q4, q5, q8, q9,
q12, q18, q19 and q20, has the same digests, and B/ev within 0.2%. q4 at W=12 read up to 0.3% either way when it ran after other cases in one
process; in a process of its own it is 1281.82 on both arms (means of 24 runs each). TPC-DI batch 1 (SF=3, W=12, 6 interleaved
runs per arm, native macOS) has a median drain of 6.72 s on main and 6.66 s with the change, and allocates 30.07 GiB on both.
The mutants are in `tests/mutants/waits.toml`.

**Batch codec (2026-12-28).** Every batch an exchange sends can be encoded and decoded to an equal one. In a normal circuit nothing calls
it: an exchange hands over objects.

| exchange | batch | frames | codec |
|---|---|---|---|
| `exchange`, `exchange-step`, `broadcast`, `grid`, `exchange-index`, `exchange-index-step` | a list, a set or a grouped set | rows, weights, hashes | `BucketCodec` |
| `exchange-index-join` | two buckets, either may be missing | a section for each side | `DualBucketCodec` |
| `range-rank-route` | a list of rows with weights | the same as a bucket | `WeightedRowsCodec` |
| `range-rank-samples` | a list of rows | the same, each with weight 1 | `RowsCodec` |
| `range-rank-sizes` | none | only completions | `NoBatchCodec` |

- **Frame.** A 40-byte header (magic, version, type, section, last, length, position, rows, rows before it, the layout's fingerprint),
  the rows as one trace block without its schema message, and an XxHash3 checksum. The first frame also describes the batch: the rows
  its sender counted, and each bucket's kind, whether it was spilled, and its entries. A completion is a frame of its own, with
  the batches and rows sent and the metadata.
- **Spilled buckets.** Their runs are sent one after the other, not merged. Merging narrows each row's total to a long, which can overflow where
  the sum over every source does not (#49). The receiver rebuilds the bucket with the same share of the step chunk.
  Its chunks need not fall where the runs did, so its builder accepts a row's sum however far past a long: another source may cancel it.
- **Grouped buckets.** The key is not sent: the receiver computes it from the row.
- **Repeated rows.** A managed set or grouped set never sends a row twice, so one that does is refused, not summed. A spilled one may (its runs are not merged).
- **Reading a block.** Its layout follows from the schema, the row count, and each column's NULLs and string bytes. The reader takes only those
  from the header, lays the block out again and requires the same header, byte for byte. Then it checks NULL counts, string offsets and
  padding. `TraceBlock.TryParseHeader` trusts its offsets and is not used here.
- **Block code.** `BlockWriter.Write` is split into measuring and writing, so it can write into a frame. Its bytes did not change.
- **Not caught:** a peer that encodes a wrong value, weight or hash under a right checksum.

Speed on one core, on a new capture of §6.3's run (1,093 buckets, 2.34 M rows, the pinned digests), medians of 7 runs with both arms in one process:

| | B/row | encode ns/row | decode ns/row | allocated B/row, encode and decode |
|---|---|---|---|---|
| block, as in §6.3 | 117.4 | 143 | 118 | 240, 509 |
| frames | 117.5 | 80 | 89 | 1, 520 |

Buckets of 64 K rows and more encode at 83 ns/row, against 251 for one large block: §6.3's guess, the large object heap, was right. Decoding includes
every check and rebuilding the bucket, which the block arm does not do; it adopts the hashes sent. `exchangecodec <capture dir> --frames-only` repeats this.

Gates, against main (`ad32311b`), on the M4: the default, forced and forced+critical suites pass. `w1profile` B/ev is identical on all ten queries. `r3par`
at W=4 and 12, on q3, q4, q5, q8, q9, q18 and q20, has the same digests, and B/ev within 0.2%; q3 at W=4 read 0.4% high once, and in
a process of its own is 47.2 on both arms (24 runs each). TPC-DI batch 1 (SF=3, W=12, 14 interleaved runs per arm, native macOS) has a
median drain of 6.79 s on main and 6.75 s with the change, and allocates 30.06 GiB on both. The new tests add about a second to the default suite.
The mutants are in `tests/mutants/batchcodec.toml`; the nightly `corruption` job flips 5,000 bits in frames of random batches.

**Exchange row formats (2026-12-29).** `ExecutionShape` can carry a function that gives each circuit an `IExchangeFactory`, which makes its exchanges. (A program can be rebuilt with its shape, so one factory would serve two circuits.) Such a circuit has
a transport, and each of its exchanges needs a codec:

- **What is sent.** The code that opens an exchange passes an `ExchangePayload`: the kind of batch (a bucket, a pair, rows, rows with weights,
  or nothing) and the streams whose rows are in it. The parameter is required, so a new exchange cannot forget it; without one its
  build is refused.
- **The rows' format.** `Stream.RowFormat`, beside `DeltaFormat`. The compiler sets it at every exchange, on the stream whose rows are sent (on the
  exchange's output, when a filter or projection runs in the sender). It is not set for every plan node, because an exchange may read a stream
  that no node's schema describes: the aggregates of `SELECT COUNT(*)` without GROUP BY, before the row for empty input is added.
- **One stream, two schemas.** Two exchanges can read one stream under schemas that differ in names, nullability or a decimal's precision.
  The first stands, and every process builds in the same order. Schemas that hold different cells, or decimals of different scales, fail the build. A row that is not as wide as its schema
  fails its encoding, where the block writer would lose cells.
- **When.** Some delta formats are attached after the exchange is opened, so a port gets a `CodecSource` and its codec is made when its replica is
  built. All exchanges without one are listed in one `ExchangeFormatException`, with the id, label, view, column and type. The compile
  does not return false for this: a caller would fall back to the serial circuit.
- **Refusals.** Three reasons: the rows' schema has no format (INTERVAL, an untyped NULL, two layouts), the rows are not structural, or nobody gave a
  schema. A test pins which exchanges of a program are refused and for which reason.
- **Without a transport** no stream has a row format, no payload is made, and exchanges are `LocalExchange`.

The contract gained one sentence: one Send is one Receive, and a batch arrives as the kind of bucket it was. Nothing in it changed.

The test backend (`CodecExchange`, test code) is a `LocalExchange` of frames. It encodes in Send, once for each destination of a broadcast or multicast, and
decodes in Receive; a completion crosses as a frame after the batches it counts, and the receiver checks its counts. The
barrier, wait point and abort are the local exchange's. One program with every kind of exchange (26 views; LATENESS, NOW(), range rank,
broadcast, fused, star and hot-key joins, semi and anti joins, pairs over a grid, empty aggregates, deletes, negative weights) runs over it and over `LocalExchange` in seven
layouts and at W=2, 3 and 4. Every worker's delta and view is the same after every tick, in the same order, and a checkpoint is the
same bytes and restores into either. Recursive programs have no parallel circuit, so no exchange.

`DBSPNET_EXCHANGE_CODEC_STATS` does the same to every parallel circuit the test suite compiles through the public SQL entry points; the nightly
`exchange-codec` job runs it (docs/ci.md). In one run of it, circuits sent 897,236 batches (334 MB of frames)
and 3.9 million completions, with no refusal. The suite also passes with the codec and forced spill together.

Gates, against main (`6e9dd139`), on the M4: the default, forced and forced+critical suites pass. `w1profile` B/ev is identical on all ten queries. `r3par`
at W=4 and 12, on q3, q4, q5, q8, q9, q12, q18, q19 and q20, has the same digests, and B/ev within 0.2%; q3 at W=4 read 0.4% high once, and in a
process of its own is 47.2 on both arms (24 runs each). TPC-DI batch 1 (SF=3, W=12, 14 interleaved runs per arm, native macOS) has a
median drain of 6.74 s and allocates 30.11 GiB on both arms. The new tests add about 10 seconds of test time to the default suite; the nightly gains one
job, about as long as the default suite. The mutants are in `tests/mutants/exchangerows.toml`.

**Groups of a cluster (2026-12-29).** Several partial circuits run one program together. In `src`, because step 3 uses it over TCP:

- **`GroupExchanges`**, an `IExchangeFactory`: one group's exchanges, an inbox for each worker and exchange, and the receive thread, which reads a message's
  header and files it. The circuit owns it and disposes it once its workers have stopped. The thread starts when the groups have agreed on
  the plan, so a build that fails leaves none.
- **`IGroupTransport`**: one group's end. `Send` only reads the bytes during the call; `Receive` gives the receive thread the next message. It may deliver late, out of
  order and more than once (since 2026-12-30; before, it had to be ordered and reliable).
- **`GroupMessage`**, what a frame does not say: incarnation, tick, exchange, source, destination (a worker, or the whole group for a broadcast), position, and whether it completes its source, with a version
  and a checksum. The receive thread checks that last one against the frame: a completion damaged into a batch would leave its worker waiting for ever. The position counts what the source sent that group in this tick and exchange, so a completion's own position
  is the number of messages before it. That is enough for the next PR to find a duplicate, a gap or an old message.
- **`ClusterPlacement`** and `ExecutionShape.InCluster`: which group has which workers.
- **`PlanSignature`** and `ParallelCircuit.Admit` (D13). `RunTick` refuses before it. Admit also refuses a signature that is not the group's own, and circuits without a plan fingerprint: nothing else tells
  two filters apart. A cluster does not compile with a compaction strategy of the caller's own, whose configuration cannot be compared.

*Ticks.* A group reports "done" once its workers have received all that was sent them, and no group is told to run t+1 before all have. So a message is of the tick
the group runs or, once that is over, of the next: a peer may be told to go first. `IExchangeFactory.EndTick` marks the change. The driver calls it, because a port
cannot count ticks: a range rank takes samples only in some.

*What `RequireWhole` became.* A group may do its own share; whatever needs the other workers is still refused, in a cluster of one group too, whose circuit may not hold the last
boundary's result between ticks (D8).

| site | in a group | partial, no cluster |
|---|---|---|
| input push (`ShardedInputHandle`, `ShardedTableInput`) | allowed: every group is given every push, and queues its own workers' rows | refused |
| `RunTick` | allowed once admitted | up to the first exchange |
| `Step` | refused: it is its own control plane | refused |
| gathered output, view, row count, per-worker lists of all W | refused; `LocalDeltas` and `LocalViews` are the group's share | refused |
| checkpoint, restore, re-shard | refused until step 5 | refused |
| `ParallelIngestor`, typed output gather | refused; a typed plan has no codec, so none is built | refused |
| `LocalExchange.Complete` | not used | refused |

Every group checks every pushed row, so all count the same ingest errors, and each logs its workers' share of the error rows.

*The harness* (test code: `SimulatedCluster`, `InMemoryNetwork`). A driver thread per group; the network copies header and frame, and nothing else crosses. When a group fails,
every other is aborted with its reason, also one that had finished the tick. After every tick no frame may be held. A tick hangs when no worker reaches another operator for a minute, however long the tick is.

*What is checked.* The 26-view program above, in its seven layouts and seven placements at W = 2, 3 and 4 (one worker per group, uneven, interleaved, one group): each worker's delta and view equals the
whole circuit's after every tick, in the same order. With sources in a random order the rows are the same as sets. Random programs of every family run in a random placement, half of
them with random source orders, against the serial program and the batch oracle. Each kind of plan difference alone is refused and named. Each impossible message, a failed
link, and an operator that fails in any group fail every group, with the reason, and leave no thread, frame or spill file.
A reflection test requires each `[ThreadStatic]` and `AsyncLocal` field of the engine to be compared, or exempt for a stated reason.

Gates, against main (`99c9b404`), on the M4: `w1profile` B/ev is identical on all ten queries. `r3par` at W=4 and 12, on q3, q4, q5, q8, q9, q12, q18, q19 and q20,
has the same digests, and B/ev within 0.2%; q3 and q4 at W=4, in processes of their own (24 runs each), are 47.2 and 1251.0 on both arms. TPC-DI batch 1 (SF=3, W=12, 8 interleaved
runs per arm, native macOS) has a median drain of 6.74 s on main and 6.68 s with the change (ranges 6.51–6.99 and 6.61–6.97), and allocates 30.13 GiB on both.
The default, forced, forced+critical and codec suites pass, and the codec with forced spill. The random programs at nightly size found one bug: the receive thread moved a source's
position on after it had filed the message, by when the tick could be over. The new tests add about 13 seconds of test time to the default suite, and the nightly `random-programs` job gains a fifth shard, for the random programs of a cluster (a minute on the M4; it took shard 1 past 25 minutes on the runners).
Under forced spill the 26-view program takes up to a minute a case on the M4 and four on a loaded runner, which took the forced+critical suite past its 90 minutes, so `ClusterProgramTests` and
`CodecExchangeProgramTests` have `bounded-memory` jobs of their own.
The mutants are in `tests/mutants/cluster.toml`.

**Faults a cluster survives (2026-12-30).** The receive thread puts right what a transport may do to a message, so the workers, the port and the order of delivery
are as before. In this order:

| a message | outcome |
|---|---|
| whose header is damaged | the circuit fails |
| of an older incarnation | ignored, and counted, before anything else of it is read |
| of a newer incarnation | the circuit fails: another cluster has replaced this one |
| of a finished tick | ignored, and counted |
| of a later tick | the circuit fails: no group is told to run t+1 before all are done with t |
| of an exchange, source, destination or kind that cannot be | the circuit fails |
| in a place that is taken | the same content: ignored, and counted; other content: the circuit fails |
| before its turn | held back until the messages before it have come |
| after its source has completed | the circuit fails |

- *Holding back* has no bound of its own: what waits is part of what this tick sends the group, and counts towards the inbox's budget (below). `GroupReceiveCounts` has the number and the
  most at once.
- *The same content* is the destination, the kind, the length and the frame's checksum, kept for each message until the tick ends. A copy whose bytes do not match its checksum
  fails the circuit, since nobody else looks at it. After the tick a copy is ignored unseen.
- *The end of a tick.* A copy can come just as the driver ends the tick. Filed while the positions are cleared, it would be the first message of the next one. So the receive thread files, and the
  driver ends the tick, under one lock of the group. A refusal is recorded under it too, so a tick cannot be reported done between a refusal and the abort.
- *Ignoring a finished tick's message hides no bug.* If it is no copy, a worker here ended the tick without an exchange that its sender takes part in, and that sender still waits.
- *The incarnation* is picked by whoever starts the cluster, the same for every group and higher than any before. Counted by each end for itself, as it was, a build that failed halfway left the groups
  disagreeing for good. Where the number is kept is for step 5.
- *A lost message* is not noticed by the group: its worker waits. The control side finds out (below).

*The faults* (test code: `NetworkFaults`). A hash of the seed and the message's identity says whether it is delayed, copied, or kept for the cluster's next life. A delay counts later messages of the link, and ends early when the
link is idle: the receiver has taken everything, and no worker of the sending group runs. Copies do not end theirs, so some come after their tick.

*What is checked.* The 26-view program with faults, in three placements, one of them spilled and one the second life of a cluster whose first had other rows: each worker's rows equal the whole circuit's, in the same order, and every kind
of fault occurred. Half of the random clusters have faults. When a cluster is disposed, every message that came again and every old one was counted as ignored, and nothing else was. A cluster that outlives its replacement goes on sending to
it, and changes nothing.

Gates, against main (`7b048b97`), on the M4: the default, codec, forced and forced+critical suites pass. The random programs of a cluster pass at `DBSPNET_RANDOM_PROGRAMS=4000` with three seeds. `w1profile` B/ev is identical on
all ten queries. `r3par` at W=4 and 12, on q3, q4, q5, q8, q9, q12, q18, q19 and q20, has the same digests, and B/ev within 0.25%; over three more runs of each, q4's ranges overlap. TPC-DI batch 1 was not run: a circuit that is no group of a cluster runs none of the
changed code. All mutants of `cluster.toml`, `waits.toml`, `exchange.toml` and `hang.toml` are killed; 20 are new.

**The cluster's rule (2026-12-30).** `ClusterWatch.Decide` (`ClusterWatch.cs`) is a pure function from one report of each group to what the control side does next: nothing; have some groups send a
marker and ask again; or fail every group with one `DbspHangException`. The control side asks when a tick takes long. In step 3 the same three go over the control connection.

*A report* (`ParallelCircuit.Report`) is of one moment, taken under the lock that files messages: the group's state, and by other group what was sent to it, what came from it (each message once,
filed or held back), the last marker's total, and the first message that marker shows to be missing.

| state | the group's workers | the rule |
|---|---|---|
| running | one runs, or has yet to begin, or the group has failed and is about to say so | no verdict |
| stuck | all wait, and only for each other | no verdict: the group's own hang watch gives it |
| quiet | all wait, at least one for another group | judged |
| done | finished the tick | what it sent counts; what is sent to it does not, since nothing there can go on |

If all groups are quiet or done, and not all done, a link is *settled* when as many messages came as were sent, or when a marker covers all that were sent and some did not come. While a link is not settled, its
sender is asked for a marker. When all are, no group can ever go on. Something is missing: that message was lost. Nothing is: a deadlock.

- *One round is enough.* The reports are of different moments. But the first group to go on after its own report would need a message sent after its sender's report, so by a group that had gone on
  before it. Mattern's second round is for counts summed over the links, where a message counted only as sent and another counted only as received cancel out. A second round here could be left out without any test
  noticing. `ClusterWatchTests` runs 20,000 random protocols against the rule, and shows rounds in which the sums would have misled it.
- *How often the control side asks changes nothing.* The rule speaks only when nothing can move, and where a tick stops does not depend on who looked when. That is why it waits until every link is settled, names the first loss by exchange, source and
  receiver, and leaves to a group's own watch what that sees.
- *The marker* (`GroupMarker`) goes on the link itself, with a header like any message's, and counts what each worker sent in each exchange of the tick. So the receiver can name the first message missing even if nothing of its source came. It says how
  many messages are on the link, so a message is counted only after `Send` returned, and a group with a running worker sends none. `IGroupTransport` promises that a marker comes, after every message sent before it that ever will. One
  TCP connection gives that; several for one link would each need their own.
- *A group that is done can still fail*: its link fails under a marker, or it refuses a message. Nobody waits for its driver any more, so the control side looks at the faults of the groups that are
  done each time it asks.
- *A receiver that is done* without the exchange its peer waits in left it out: a deadlock, though the messages it was sent late were ignored and count as missing.

*The faults* (test code). A message is lost in every copy. A crash is a process that dies instead of sending a message, or before a tick, after it, or between two: its end of the network sends nothing more and hears nothing. The control
side sees a crash directly; a silent peer is for step 3's heartbeats. What was under way when a cluster ends comes to its next life.

*What is checked.* A lost message in several places, and a link that loses everything, are named exactly, and every group fails with the same exception. A link whose messages come only once a marker is behind them loses nothing. Groups that take
two exchanges in opposite orders are a deadlock, with one worker in each too. Two losses and a slow link give the same verdict when the groups are asked every millisecond and every 300, and under memory pressure. The 26-view program fails by
name when a message of its third tick is lost, and its next life, on the same network, has the rows of the whole circuit from the first tick on. Of the random clusters about one in ten loses a message or a process, and a new one
runs all its ticks again.

Gates, against main (`4a3ce305`), on the M4: the default, codec, forced and forced+critical suites pass. The random programs of a cluster pass at `DBSPNET_RANDOM_PROGRAMS=4000` with three seeds. `w1profile` B/ev is identical on
all ten queries. `r3par` at W=4 and 12, on q3, q4, q5, q8, q9, q12, q18, q19 and q20, has the same digests, and B/ev within 0.2%. TPC-DI batch 1 was not run: the step of a circuit that is no group of a cluster runs none of the
changed code. All mutants of `cluster.toml`, `batchcodec.toml`, `waits.toml`, `exchange.toml` and `hang.toml` are killed; 37 are new. The new tests add a few seconds to the default suite and a minute to each forced one.

**Bounded links and the inbox budget (2026-12-30).** D5's requirement is that receiving always makes progress. It rests on what each thread may wait for:

| waits for | a worker | a link | the disk |
|---|---|---|---|
| a worker, in `Send` | no | yes: the peer's receive thread | no |
| a worker, in `Receive` | its sources | no | yes, to read |
| the receive thread | no | no, except for its next message | yes, to write |
| the control side | no | no | no |

- *Full links make no cycle.* A blocked `Send` waits only for the receive thread at the other end, and that one waits for no worker and no link. So as long as that thread runs, every `Send` returns, and
  the worker counts as running, which it is: it is in no wait point, its group is not quiet, and the rule says nothing. If the thread does not run, its group has failed or its process is gone. The control side learns that
  from the group, not from the rule, and aborts the others.
- *The abort has to end a `Send`*, so `IGroupTransport.Send` takes the circuit's token. Without it the abort would not reach a worker that sends to a group that is gone, and disposing the transport would not help: the
  circuit joins its workers first. After a failure the receive thread goes on taking messages and lets go of them, so its peers' links drain until it is disposed.
- *A marker never waits.* It comes from the control side's thread, and has a method of its own, `SendMarker`. If the link is full, the transport keeps the marker until there is room, behind all that was sent before it.
- *The budget* (`DBSPNET_EXCHANGE_INBOX_MIB`, 256 by default) is one for the group: over all its workers and exchanges, for frames in their turn and held back. A part for each would run out where the skew is while the others' stand empty. It counts the pooled
  buffers, which can be nearly twice as long as their frames. What was filed is never more than the budget. Beside it are the frame in the receive thread's hand, one for each worker that decodes, what the links hold, and a small record of each
  message. The default is above what TPC-DI at SF=3 needs: its largest load on one destination in one exchange-tick is 36 MiB (§6.1), so about 110 MiB for six workers from another six.
- *What goes to the file* is the frame that finds no room. Those that came before it are mostly read before it. The receive thread writes the frame before it takes the group's lock, so neither a report nor the end of a tick waits for the disk; a copy
  that turns out not to be needed lets go of its room. The worker reads it back on its own thread, where it also decodes.
- *The file* (`FrameFile`) is one for the group, appended to, and deleted with the last frame in it. So there is none between ticks, nor after a failure once the circuit is disposed. It is in the spiller's directory, under the same setting, and the next process deletes what
  a dead one left (`SpillDirectory`, now in `DbspNet.Core`). The block spiller itself does not fit: it writes the runs of traces, needs a block cache to be of use, and frees a file whose readers it cannot count only after a garbage collection. A frame's readers
  are known when it is filed. The two are counted apart (`GroupInboxCounts`). The first file of a process deletes what dead ones left before it is
  written, as the first block spill did already. Here the receive thread does that: it took 0.6 s for one directory of 51 MB, and close to 5 s after several crashes. The tick waits for it, once.
- *Checks.* A frame's own checksum is checked when it is decoded, as before. When it is read back, that checksum must also be the one it came with, or a frame from another place in the file would pass.
- *A disk that fails* fails the circuit with an error that says which group, file and message, how many bytes, and why. The receive thread does not keep the frame in memory instead: that would take the bound away
  when it matters. A read that fails is the worker's fault, like a frame it refuses. *A disk that neither answers nor fails* gives no verdict: the message counts as under way.
  Nor does it hold up disposal for more than 10 s, whether it hangs in a write or in closing the file: the thread is then left behind, and if it comes back it lets go of what it has and ends.

*I5.1* (`ClusterInboxTests`; M4, four workers in two groups, links of four messages). 98% of 4 million rows have one key, and are joined and summed by one worker, whose group gets 39 MB from the other. Median of six runs:

| budget | most held | through the file | tick |
|---|---|---|---|
| none | 62.7 MB of buffers | 0 | 2.85 s |
| 4 MiB | 4.2 MB | 36.6 MB in 231 frames | 2.84 s |
| 0 | 0 | 39.3 MB in 265 frames | 2.81 s |

The ranges overlap (2.63 to 3.01 s), so the file costs nothing that shows; it was in the page cache, not on the disk. **The budget bounds the inbox and not the step.** The heap grew by about 920 MiB in all three: the worker makes one delta of all it received,
and decoded rows take far more than their frames. On a skewed bulk load the step's own spill (`DBSPNET_STEP_SPILL_ROWS`) is what bounds memory; the inbox budget sees to it that the network adds only a fixed amount.

*What is checked.* The 26-view program with late, repeated and old messages, with a lost one, and in a second life, over links of two to five messages and with budgets from nothing to 8,000 bytes. Of the random clusters half have links of one to six messages, and
three in four have a budget of 0, 256 or 4,096 bytes; about one in ten of all loses a message or a process and starts again. After each tick no file is left, nor after a cluster that failed, crashed or was disposed, and no group ever held more than its budget. A sender to a group that crashed,
or that no longer receives, is freed by the abort, and is no waiter in any report before it. A full disk, one that breaks, and frames that come back altered, short or in the place of another each fail the tick by name.

Gates, against main (`6acf6e06`), on the M4: the default, codec, forced and forced+critical suites pass. The random programs of a cluster pass at `DBSPNET_RANDOM_PROGRAMS=4000` with three seeds. `w1profile` B/ev is identical on
all ten queries. `r3par` at W=4 and 12, on q3, q4, q5, q8, q9, q12, q18, q19 and q20, gives the same digests, and B/ev within 0.2%. All 270 mutants of the lists `cluster`, `batchcodec`, `waits`, `exchange` and `hang` are killed, 26 of them new.
The new tests add about a second to the default suite, and 4 to 10 s to the 475 s that the cluster's tests take where every operator spills. TPC-DI was not run: a circuit without groups runs none of the changed code.

*What step 2 leaves for step 3:*
- The transport over TCP has to give what `IGroupTransport` asks. `Send` must end with the abort, also halfway through a frame, after which the connection is of no use. A marker must be kept if the socket is full, and go out later without a worker's help.
  It must come after all that was sent before it, which one connection for each pair of processes gives. Its receive side must not wait for one peer while another has something to say.
- A process that is gone or silent is noticed by the control plane (heartbeats), as is a disk that does not answer. Faults of a group that is done with the tick have to be looked for, as the harness does.
- A lower budget under memory pressure, and the inbox in the out-of-memory report. `MemoryPressure` sees these buffers already, since they are managed.
- Whether 256 MiB is right when two processes share a machine, and what the file costs on a disk that has to write it: measured with SF10. Compression, below 10 GbE, makes frames in the inbox and the file smaller too.
- Room in the file is used again only when all of it is free. Credits (D5(b)) would keep it from growing; nothing measured so far asks for them.
- The incarnation needs a durable source (step 5).

**Groups over TCP (2026-12-31).** The first part of step 3: `TcpGroupTransport` gives what `IGroupTransport` asks, over one connection for each pair of groups. The groups still share a process, and the
control side still calls them directly. Nothing in the engine makes one yet, only tests.

What each thread may wait for, instead of the table above:

| thread | waits for |
|---|---|
| a worker, in `Send` | room in the link's queue, or the abort |
| a link's writer, one for each peer | its queue; its connection |
| a link's reader, one for each peer | its connection; then the receive thread, if more than `WaitingBytes` of its messages wait for that |
| the receive thread | the next message from any peer; the disk, to write |
| the control side, in `SendMarker` | nothing |

- *The full links still make no cycle.* A worker waits for the writer, that for the reader at the other end, that for the receive thread, and that for no worker and no link.
- *A queue for each link*, bounded in bytes (4 MiB). `Send` copies the message into it, so the abort ends a wait and never breaks off a message: the connection stays of use. A worker takes its room first and copies then, so one that waits holds no buffer. A message longer than the bound goes into an empty queue. A marker goes in
  whatever is there. The writer puts small messages together, up to 64 KiB, since the connection does not (Nagle's algorithm is off).
- *Whole messages only* reach the receive thread, and a reader reads up to 2 MiB ahead of it. A peer that stops in the middle of a message holds up nobody else's. So for each peer a group holds, outside its inbox budget, up to 4 MiB to send and 2 MiB received, or one longer message
  in their place, and the message being read.
- *What is around a message*: the length of its frame, the same with every bit turned, and its header, which has a checksum. All are checked before a buffer is rented, and that the frame is at most 256 MiB. A sender refuses a longer one. Frames end after about 1 MiB, so that takes a row of such a length: one circuit can move it between workers, a cluster fails by name. The frame's own checksum is checked where it is decoded, as before.
- *A connection that breaks*, closes or carries something else is a `GroupLinkException` with the other group's number, for the receive thread, after all that came before it, and for every worker that sends to it. A write that fails tells only those: the receive thread hears it from the reader, or a goodbye that had already come would pass for a broken link. It does not say which of the two is at fault. The next part's
  control side asks both.
- *Leaving.* A group that is disposed sends what is queued, for at most a second over all its links, and says goodbye. Its peers' receive threads get a `GroupLeftException`. Between two ticks that changes nothing. In a tick it fails the group, also one that has sent all it has to
  and only waits: a group may leave only when all are done. A group is in a tick from the first message it sends in it. If the goodbye comes before that, the first `Send` fails.
- *Who may join.* Any user of the machine can connect to a loopback port. So each end shows, with an HMAC-SHA256 over both ends' random numbers, that it knows the cluster's secret, and never sends it. The first words also say the version, both groups and the incarnation. A connection that fails any of
  this is closed and told nothing, and keeps nobody out: each is heard on a thread of its own, for at most 10 s. No more than 64 beside the cluster's own are heard at once; one more ends the oldest that has yet to prove itself. Once all have joined, the port is closed. The secret keeps strangers out of the cluster; it does not hide or protect what is sent, which
  only root can read on the loopback interface.
- *One host.* It neither listens at nor connects to an address outside the loopback interface, and there is no setting for it: TLS comes with two machines.

*What is checked* (`ClusterTcpTests`). Messages from a byte to 5 MiB from two groups at once; links that are held, cut, reset, cut in the middle of a header and of a frame, and altered; a group that leaves between ticks, in one, and before the next; disposal with full queues; strangers of a dozen
kinds. The 26-view program over it equals the whole circuit after every tick, with the sizes as shipped, and with queues that hold one message, no inbox and connections with 4 KiB buffers. So do the random clusters' programs, a third as many.
A link that stands still for as long as the control side asks 20 times is not taken for a loss.
A mistake the repeated runs found: an end that was disposed just after its last message had gone out took it for unsent, and left without a goodbye.

Gates, against main (`3cb3145f`), on the M4: the default, codec, forced and forced+critical suites pass. The random programs of a cluster pass at `DBSPNET_RANDOM_PROGRAMS=4000` with three seeds, of which over TCP 100 for each family: more would use up the machine's ports, which closed connections
keep for up to a minute. `w1profile` B/ev is identical on all ten queries. `r3par` at W=4 and 12, on q3, q4, q5, q8, q9, q12, q18, q19 and q20, gives the same digests, and B/ev within 0.3%. TPC-DI was not run: a circuit without groups runs none of the changed code. The mutants of `cluster.toml` and
`tcp.toml` are killed; 43 are new. The new tests take about 5 s in the default suite, and four minutes in each forced one, on one thread.

**The control side (2026-12-31).** The second part of step 3. The loop that ran the simulation's ticks is now in the engine, so real processes will run what the simulation tests. The groups still
share a process, and nothing in the engine makes a control side yet, only tests.

- **`ClusterControl`** runs a tick: "go" to every group, reports when it takes long (`ClusterWatch`), "done" from all, the step boundary. It knows only events, not how they come.
- **`GroupAgent`** is a group's side. It has the thread that runs the ticks (the driver), and answers the rest on the thread that brings it.
- **Two ways to join them** (`IGroupLink`, `IControlLink`): direct calls (`DirectControl`), and a connection for each group (`TcpControlServer`, `TcpControlClient`), beside the data links. On that go messages of
  JSON (`ControlMessage`), after their length and the same with every bit turned; at most 16 MiB. Markers stay on the data link, whose messages they count.
- **Who may join** is checked as for the data links, by the same code (`ClusterDoor`): the loopback interface, the secret, the incarnation. The words that prove it are others, so what is said on one kind of connection does not open the other.

| thread | waits for |
|---|---|
| a control connection's writer | its queue, the time of the next heartbeat; its socket |
| a control connection's reader | its socket |
| a group's driver | "go"; its workers |
| the thread that calls `Tick` | what the groups say |

*Whom it blames.* A group's own failure is its word, and stands at once: every other group is stopped with an error that names it (`GroupFailedException`). So is one whose control connection closes, since its process has ended, one that is silent, and one whose
disk does not answer. A group that says only that its link to another broke does not know whose fault it is. The control side then waits up to 5 s for that other one's word, and so on along a chain, where each has its own 5 s. If nothing comes, or the
other says the same of its end, the error names that link, the last of the chain, and both its groups.

A worker's error is the group's word as soon as it happens, though another of its workers is still in a long operator. Only out of memory waits until all have stopped, since its report is over all of them.
If the control side itself cannot send a group its "go", the tick fails as well, and every group is stopped.

*Between two ticks* all this is judged as it comes, and the groups are told; the next tick throws it. A group says at once that it failed after it was done, and again with every heartbeat.
Direct calls have no heartbeats, so nobody looks at the time there: if only one end says that a link broke, the next tick waits for the word and fails.

*Heartbeats* come once a second from each end, also when there is much else to say. 30 s without a word is a failure, for both ends: a group whose control side is gone or silent fails with `ControlLostException`. A group that is slow is never judged, however long it takes.
A stopped process must not take the others for silent when it goes on, so each look at the clock adds 2 s at most (`AwakeClock`). A group that was given up as silent is still told, if it wakes.

*A disk that does not answer.* A heartbeat says how long the oldest disk call of the group's inbox file has run, and on which file (`DiskCalls`). At 60 s the tick fails and names it. **The traces' own spill is not covered**: that would change the step of every circuit, so a spill call that hangs still
gives no verdict. `DBSPNET_STALL_TIMEOUT_SECS` is what there is for that.

*A failed tick* returns once all groups have stopped, or after 10 s. By then they have all been told.

*What is left out.* Pushes are still direct calls: in the next part each process reads the input itself. The comparison of plans came on this connection with the start-up, below. The simulation still gives up a tick that
stands still for a minute; that is the harness's, not the control side's.

*What is checked.* `ClusterControlTests`: a process that ends before, in, after and between ticks, also when its data links break first; one that is silent, one that is slow; a control side that ends, is silent, or stands still for an hour; a link that breaks; a disk that hangs in a write and in a read; what is no message, both
ways; strangers. In each, every other group fails and names the one, and no thread, socket, frame or file is left. The 26-view program, the lost messages, the deadlocks and the crashes run with either control side, and of the random clusters every other one (up to 100 for each family, for the ports) has its control side over TCP.
A mistake they found: on macOS, closing both directions of a connection whose other end has closed does nothing and does not say so. That end then waited out its patience of a second. `ClusterDoor.Close` now closes the sending side first.
The gates found another, which the transport had from its first part on: a connection was made with `ConnectAsync`, whose end needs a thread of the pool. Workers can hold all of those while they wait for each other, and then the hello came 12–14 s late, after the
listener had given up. Links now connect without the pool (`ClusterDoor.Reach`, a connect that does not block, and a poll). `ClusterWithoutPoolTests` takes the whole pool and fails on the old code.

Gates, against main (`f1e93066`), on the M4: the default, codec, forced and forced+critical suites pass. The random programs of a cluster pass at `DBSPNET_RANDOM_PROGRAMS=4000` with three seeds, of which over TCP 100 for each family, as before. `w1profile` B/ev is identical on
all ten queries. `r3par` at W=4 and 12, on q3, q4, q5, q8, q9, q12, q18, q19 and q20, gives the same digests, and B/ev within 0.4% (0.2 bytes, on q3). TPC-DI was not run: a circuit without groups runs none of the changed code on a step. The mutants of `control.toml`, `tcp.toml`, `cluster.toml`, `waits.toml` and
`hang.toml` are killed. The new tests add 3 s to the cluster classes in the default suite, and 75 s to a forced one, nearly all of it for three more runs of the 26-view program.

**How a cluster starts up (2027-01-01).** The first part of step 3's real processes. The control side now brings the groups to their first tick (`ClusterControl.StartUp`), and the simulation starts all its clusters that way, with either control side.

| step | a group says | then | limit |
|---|---|---|---|
| 1 | what its process is (`ClusterBuild`) | compared; all are told to compile | 10 s |
| 2 | what it compiled (`PlanSignature`), and where it listens | compared; all are told the addresses, and a digest of what was agreed | 5 min |
| 3 | that it is connected, and ready | the first tick may run | 40 s |

- **A difference** ends the start with a `PlanDisagreementException` that names the first one, and the groups: "the processes of the cluster are not alike: setting DBSPNET_SIGNED_INPUTS: False in group 0, True in group 2". Nothing was compiled by then, or no group knows where another is.
- **A group that fails, ends, is silent or is late** is named as in a tick, and the others are stopped, also in the middle of connecting. The links' own limit is 30 s, shorter than the third step's, so that a link that cannot be made is named as one. Compiling cannot be interrupted: the error does not wait for it, but whoever disposes the group does.
  An answer after the limit is late, whether or not anybody has looked at the clock since; one that comes before the group was told to go on has failed it too, since it cannot be so.
- **A group checks the digest** against its own plan before it connects, so it does not rely on the control side alone. It also checks that it compiled for itself and not for another group, which no fact that is compared says. If it was stopped while it compiled, so is the circuit it then has.
- **What a process is:** the .NET version, the architecture, the culture, the id of every managed module beside the program (a deterministic build's id is a hash of what was compiled in), and 11 settings. The engine and the program that run are named apart. What these refer to and .NET finds elsewhere, such as another shared framework, is compared too; the core framework goes by its version. The modules are read from the files, since two processes need not have loaded the same ones yet, and a process is refused if it has loaded something else than that, if two builds of one module are beside the program, or if it has loaded one that is used from where .NET does not look: then nobody can say what it will run. All this is looked at again when the program has compiled, and must be the same. What is loaded later still is not looked at. So a program in a single file cannot be in a cluster. Of each entry in the settings' registry it is said in the code whether it is compared or may differ, and why. May differ: memory,
  spilling, time limits, checkpoints and instruments, which change no row. So groups with different memory can run together.
- **Statics.** The simulation's groups share each static by accident, and real processes do not. `PlanAgreementTests` lists every one in the engine that can change, and each is compared or exempt by its own name, with a reason. None was found that could change a row.
- **`RangeRankOp`'s sample** was drawn with a seed that .NET makes anew in every process. All groups read the same samples, so it was never wrong, but the ranges fell differently in each run. It is now the 1,024 rows with the smallest hashes: that depends on the rows alone, not on the process, nor on the order they come in, which a spill can change. So two runs hold each row on the same worker and can be compared worker by worker.

*What is left out.* The simulation compiles on the test's thread beforehand, since the compile switches are its thread's. Real processes, the launcher, the secret's way to them and their input are the next part.

*What is checked.* `ClusterStartUpTests`: the order, with either control side; processes and plans that differ; a group that throws or ends while it compiles or connects; one that is late at each step, and one that speaks out of turn; a cluster or a group that is disposed meanwhile. In each, no thread or socket is left.
`PlanAgreementTests`: every setting, module and static.

Gates, against main (`61565360`), on the M4: the default, codec, forced and forced+critical suites pass. The random programs of a cluster pass at `DBSPNET_RANDOM_PROGRAMS=4000` with three seeds (one run at a time: three at once use up the machine's ports). `w1profile` B/ev is identical on
all ten queries. `r3par` at W=4 and 12, on q3, q4, q5, q8, q9, q12, q18, q19 and q20, gives the same digests, and B/ev within 0.1 bytes. TPC-DI was not run: a circuit without groups runs none of the changed code on a step, but for a range rank's sample. The mutants of `startup.toml` (new, 44),
`control.toml` and `cluster.toml` are killed. The new tests take about 1.5 s.

##### How a cluster runs as processes (2027-01-01)

Step 3c-2. `src/DbspNet.Cluster`, which is not a package and is all internal, runs a cluster as real processes on one host: loopback only, fixed membership. Its parts:

- **`ClusterLauncher`** starts the processes, sees them end, and leaves nothing of them. It has **`ClusterCoordinator`** run the ticks, which has the control side and its connections and knows nothing of processes.
- **`GroupProcess`** is the entry point of one group: `cluster-group`. The launcher starts its own program again with that one word, so a host calls `ClusterProgram.TryRun` first in its `Main`.
- **`ClusterGuard`** (`cluster-guard`) is started first, and outlives the launcher.
- **`IClusterWorkload`** is what the host has the cluster run: it fixes the input (in the launcher), compiles, reads a table for a tick, and takes the output (in a group). This PR's are in the tests. What it does with the output is its own affair, so a large run can keep digests and not files.

*How a group is started.* The command line has nothing but the word. The first line on its standard input is JSON: the group, the placement, the incarnation, the control side's address, the workload and its arguments, the fixed input, the time limits, and the secret, 32 random bytes of this cluster.
`ClusterSecret` prints `***`, and a line that cannot be read is not quoted in the error. A test looks for the secret in the arguments, the environment and everything that is written. Each group can have its own environment variables. That is where its settings come from: a launcher or a group whose settings were set in code (`DbspNetSettings.Configure`) is refused, since the others could not know them, nor the launcher where the group's files are. Both read their settings before any code of the workload runs, so that it cannot set them either. Limits: 30 s to connect, then those of "How a cluster starts up".
A process that ends meanwhile fails the start at once, with its exit code and the last lines of its standard error.

*A tick.* "Go" carries the version of the input, and "done" a `TickReport`: for each table the rows read, the weight of the rows split over the workers and of those kept, and the seconds of ingest, step and output. Before the groups' partials are combined, all must have read the same number and split the same weight, and the kept weights must add up to it. Weights and not rows, since how many equal rows are one by then depends on the group's workers.
A row count that the launcher fixed is checked by each group. This finds a group that read a row more or less, not one that read another row in its place. The cluster's ingest time is the last group's. Its step time is from then until the last group has run the tick: a group that had read early has waited in its step, and that is no time of the step. Each group's clock starts when the "go" reaches it, so the coordinator also gives the whole tick by its own clock.
**Ticks run in the order that was fixed,** and the launcher refuses any other.

*How it ends.*

| what happens | the groups | limit | then |
|---|---|---|---|
| `Stop()` | end their links with a goodbye, and exit with 0 | 30 s | killed, and an error that names the group |
| a group fails, ends or is silent | are told by the control side whose fault it was, exit with 1 | 10 s | killed |
| the launcher ends | see the end of standard input, or of the control connection | 10 s | each kills itself |
| ... and one of them cannot, since it is stopped | | 15 s | the guard kills it |

- **The stop goes over standard input,** and not over the control connection: that one's messages and its shutdown stay as they were. The goodbye is that of the data links.
- **A group that fails does not exit by itself.** Its connection would close, and the control side, which still asks the others, would take that for the reason. It waits to be told, like the others.
- **A process that ends is known twice:** its control connection closes, and the launcher sees the exit. The first reason stands. If that was the connection, the launcher adds the exit code and the last lines.
- **Files.** The launcher gives each group its spill directory's parent explicitly, and deletes `dbspnet-spill-<pid>` once the process is reaped. After a launcher's death the guard does both, and deletes the launcher's own directory too. A directory that is left all the same, since the guard was killed as well, goes when the next process spills there.
- **The guard never kills another process that got the number.** It holds a handle on the process (a pidfd on Linux) while it looks and kills, and knows each by its number and its start time, as the system wrote it down (`/proc/<pid>/stat`, `proc_pidinfo`). .NET's `Process.StartTime` is not used outside Windows, since there it is computed from the clock of now and two processes can see two times. The files of a number that is in use again stay.
- **macOS, found on the way:** `waitid` reports a stopped child even if only ended ones are asked for, so .NET sees no child end while one is stopped. The launcher therefore asks the system which process still runs before it blames one.
- **Ctrl+C** goes to every process of a terminal. The groups and the guard ignore it, so what follows is the launcher's decision.

*What is checked.* `ClusterProcessTests`: the 26 views in three layouts and placements, and six random programs, one of which fails, are worker by worker and row by row what one circuit gives, with every batch between processes going through a file. A process killed before, in and after a tick, between two ticks, and while it compiles; one that hangs, one that is stopped (SIGSTOP);
one that does not end when the cluster stops;
a program that is not there, ends at once, or never connects; another setting, another build of one library, another plan; a group that reads a row less, or loses one; the launcher killed between ticks, in one, and with a group stopped. After each, no process, no listener and no spill file is left. By hand: a program published as a single file is refused.

*What is left out.* A group that reads its input or writes its output for ever has no verdict, as a slow one has none ("The control side"): whoever runs the cluster disposes it, and the group is killed. The guard hears of a group just after that has started: if the launcher dies in between, the group ends by itself, unless it is stopped in that moment too. On macOS there is no handle on a process, so between the guard's look at a start time and its kill
a number could in theory come round again. Nothing watches the guard: if it is killed, and the launcher after it, a group that is stopped stays until it is continued, and then ends by itself. TPC-DI and the run on Windows are in the next section.

Gates, against main (`995b7dcc`), on the M4: the default, codec, forced and forced+critical suites pass. `w1profile` B/ev is identical on all ten queries. `r3par` at W=4 and 12, on q3, q4, q5, q8, q9, q12, q18, q19 and q20, gives the same digests, and B/ev within 0.8 bytes
(0.2%). TPC-DI was not run: a circuit without groups runs none of the changed code on a step. The mutants of `processes.toml` (new, 53), `control.toml`, `startup.toml` and `cluster.toml` are killed. The process tests take 50 s by themselves, one after another. In CI they are 133 of 4,935 test-seconds on x64 and 71 of 2,275 on arm64 (3%), since they mostly wait beside the others.

##### TPC-DI on a cluster, and Windows (2027-01-02)

Step 3c-3, the last part of 3c.

*Windows.* `cluster-windows.yml`, started by hand, runs the cluster's tests there. The Windows code of 3c-2 (start times, kills, the guard, the removal of spill files) passed the first time it ran, and `src` did not change for it. What changed is in the tests: four process tests had returned at once on Windows and
counted as passed, and they now run there (one stops a process with `NtSuspendProcess`, one has `cmd.exe` in place of a shell). One expectation was wrong: when a link is cut, Windows still takes in what was under way, so the send that waits for room can get it, and the next one fails. Everywhere else the waiting one fails.
One test is skipped, and says why: a file's mode, which Windows does not have.

*The workload.* `DeltaProgramWorkload`, in `DbspNet.Benchmarks`, runs a program over Delta tables, and `tpcdicluster <dataRoot> [layout ...]` runs TPC-DI with it: `2x6`, `1x12`, or `12` for one process that is no cluster, each layout in processes of its own. The launcher reads the tables' logs once and fixes the versions, the order and the row counts. Every process reads every file and keeps its own workers' rows.
After each batch each group digests its workers' rows of the 16 written views. A digest is a sum over rows, so the groups' digests add up to the view's. Every layout is compared with the first, and with `tpcdi-gold.json` if the data has that file's row counts; else the command says that it did not. So SF10 as 2 × 6 needs another data path and nothing else. The data is only read: the commits of batches 2 and 3, which the gate moves into the log, are shown in their place.

*Compiled and fed as the engine does it.* The options come from the engine's own code: the same row counts, broadcast joins, dialect and NULL order, and the two views that are computed but not written. On the SF3 data at W=12 the circuit has the same 440 operators in the same order as `DbspNetEngine`'s, with the same fingerprint. Each version of a table is a tick of its own, in the engine's order (20, 9 and 9 ticks). What differs from the gate:

| | the gate | the cluster |
|---|---|---|
| versions | found when a batch begins | fixed before the first tick |
| what is digested | the Delta tables, read back | the rows in the workers' views, with their weights; with `--delta`, tables written by each process and read back |
| output | the changes of a batch | nothing; with `--delta`, each process writes its whole part after every batch |
| a row that is refused | goes to `error_view` | fails the cluster |
| a program that reads `NOW()` | runs | is refused, since nobody has fixed its clock |

*Results.* SF3, batches 1 to 3, as `12`, `1x12`, `2x6`: all 48 view digests are the same and are the gold ones, also with `--delta`. On the M4 Pro (14 cores), ServerGC with as many heaps as workers; three runs of each layout in rotating order, medians and ranges, seconds:

| batch 1 | ingest | step | digests | whole | peak RSS by process |
|---|---|---|---|---|---|
| `12` | 1.66 (1.50–1.67) | 9.02 (8.94–10.89) | 1.34 (0.47–1.64) | 12.2 (11.0–13.9) | 13.0–13.5 GiB |
| `1x12` | 1.30 (1.26–1.49) | 9.84 (9.78–9.92) | 0.59 (0.54–0.65) | 11.8 (11.7–11.9) | 11.8–12.5 GiB |
| `2x6` | 1.67 (1.62–1.73) | 10.30 (10.10–10.74) | 0.88 (0.61–0.95) | 12.9 (12.4–13.3) | 6.6–7.4 GiB each, 13.7–14.1 together |

Batches 2 and 3 have a few hundred rows in 9 ticks each. Their steps are 0.05 to 0.35 s in one process and 0.21 to 0.23 s in `2x6`, about 25 ms a tick.

These times are only informative: the bar is I7.2, at SF10. The median step of `2x6` is 4.7% above that of `1x12`, and its memory 14% above.

*How long reads and writes take, and a limit for one that hangs.* Reading the largest version of a table takes 0.20 to 0.41 s at SF3, and decides a tick's ingest. The digests of a batch take up to 1.6 s. Writing a whole view as a Delta table takes 0.6 s at most in `2x6` and 2.9 s in one process, and all 16 views 2.1 to 6.6 s. By the number of rows, SF10 is 3.3 times that, and SF100 33 times: minutes.
**Recommended: no limit.** One of fixed length has to be far above the slowest honest read, which grows with the data and the disk, and then it finds little; a read or write that fails throws, and that ends the cluster at once. On local files nothing else has been seen. If input comes from a network one day, the limit should be on silence (no batch of rows for some minutes) and not on the whole read, and it belongs with that reader.

*Not in CI.* The gate's job takes 2.5 minutes, of which batch 1 is 56 s, and the process 11.9 GiB of the runner's 15 (10.4 to 13.0 in other nights). On the M4 `2x2` had a 16% longer step than `4` and needed 15.0 GiB in both processes, against 13.3 in one. So a job of its own would take about 3 minutes, and 12 to 15 GiB: it could run out of memory there. At SF3 it would need a larger runner, or less data, which cannot be generated (SF3 is the smallest).

*What is checked.* `ClusterDeltaProgramTests`, over small Delta tables with commits held back as TPC-DI's are: the input, its order and the circuit are the engine's; the command, with its processes, gives in every layout what the engine writes, and changes no file of the data; a wrong digest is found and its column named; other data is not compared, and that is said; a refused row, a version that is gone and a clock are errors; the process of a layout that is no cluster, which has no guard, ends when its launcher does. By hand, in batch 1 of TPC-DI as 2 × 6:
a group killed in a tick, and the launcher killed in one. Each time all processes had ended within 0.2 s and no spill file was left.

Gates, against main (`3ae58c81`), on the M4: the default, codec, forced and forced+critical suites pass, the last two on the branch before its review, which then changed only the benchmarks and their tests. The gold gate matches at W=4, and `w1profile` B/ev is identical on all ten queries.
The mutants of `clusterprogram.toml` (new, 24) are killed. The new tests take 8 of 2,390 test-seconds in CI on arm64, measured before the review added five short ones. The cluster's tests pass on Windows, where the job takes about 5 minutes.

**What step 3 still lacks.**
- **I7.2,** the bar of 5% for 2 × 6 against 1 × 12 on batch 1 at SF10. It needs the SF10 data on the Mac (the command is ready), interleaved runs (on TPC-DI at SF3 the step's noise is ±2.5 s, so at least five per arm), a quiet machine, and a decision on what counts: the step, or ingest as well, since today each process decodes the whole input.
- **Two machines:** I3.3 first. Then addresses other than loopback, which today are refused; a launcher that starts processes on another host, where it cannot see them end, kill them or delete their files, so each host needs a guard of its own; a way to give them the secret, which is a line on standard input now, and TLS if the link needs it; partitioned ingest (D9(b)), or each machine reads and decodes everything; and the same build and the same files on both.
- **Afterwards:** the engine API (step 4), checkpoint and restore (step 5; a cluster that fails starts from nothing), and NOW() and refused rows in this workload, if it is ever more than a benchmark.

**`exchange-transport-probe.yml`** was to stay until this backend exists. It is not replaced yet: `tpcdicluster` measures a whole run and not the transport and the codec by themselves, and I3.3 plans to use the probe's `exchangecodec` arms, split into a sender and a receiver. So it stays until I3.3 is done, or dropped. Its pull-request trigger costs nothing unless one of its own files changes.

**Harnesses (not listed per site).** `DbspNet.Demo` has none. `DbspNet.Benchmarks` has roughly 120–150
uses, mostly command-line `workers` arguments passed into `TryCompileParallel`. Two reach into
shared-memory internals: `GlobalRankStandIn` (an in-process all-gather through `Rendezvous` and a raw
`ExchangeCoordinator`, the `RangeRankOp` shape; D4/D8) and `ParallelLatenessBenchmark:111–114`
(builds a `GlobalMaxReduction` and joins replicas directly; D8). Both must move to whatever replaces
those APIs, or be dropped (`GlobalRankStandIn` moved with seam 2, `ParallelLatenessBenchmark` with the step-boundary
collectives).

**Sites**

A note that starts with `check:` marks one of the 96 checks. Line numbers are at `ac06512`.

#### Core runtime and exchange

| site | class | note |
|---|---|---|
| `Core/Circuit/CircuitBuilder.cs:42` | G | check: `JoinGlobalMax`: `Workers <= 1` → no reduction. |
| `Core/Circuit/CircuitBuilder.cs:48` | S (G) | `NextReduction(() => new GlobalMaxReduction(W)).Join(WorkerId, p)`. D8. |
| `Core/Circuit/CircuitBuilder.cs:214` | G | `FirstTick`: only `WorkerId == 0` emits `first`; must be worker 0 of the cluster, else first-tick rows multiply by process count. |
| `Core/Circuit/CircuitBuilder.cs:271` | G | check: `Exchange`: `Workers <= 1` → identity, no operator. |
| `Core/Circuit/CircuitBuilder.cs:277` | S (G) | `NextCoordinator(() => new ExchangeCoordinator<…>(W, label))` (+5 similar 324, 375, 415, 453, 502): one shared mailbox per exchange. D4 + D13. |
| `Core/Circuit/CircuitBuilder.cs:282` | B | passes `_parallel.WorkerId` into the op (+5 similar 328, 379, 420, 458, 511): one id for mailbox row (global) and profiler slot (local). |
| `Core/Circuit/CircuitBuilder.cs:305` | G | check: `ExchangeStep`: `Workers <= 1` → plain map/filter. |
| `Core/Circuit/CircuitBuilder.cs:341` | G | check: `Rendezvous`: `Workers <= 1` → null (operator runs its serial path). |
| `Core/Circuit/CircuitBuilder.cs:347` | S (G) | `Rendezvous` returns a bare W×W coordinator + id + abort to an operator (RangeRankOp's collectives). D4/D8. |
| `Core/Circuit/CircuitBuilder.cs:369` | G | check: `BroadcastExchange`: `Workers <= 1` → input unchanged. |
| `Core/Circuit/CircuitBuilder.cs:409` | G | check: `ExchangeIndex`: `Workers <= 1` → GroupProject. |
| `Core/Circuit/CircuitBuilder.cs:447` | G | check: `ExchangeIndexStep`: `Workers <= 1` → StepGroupProject. |
| `Core/Circuit/CircuitBuilder.cs:494` | G | check: `ExchangeIndexJoin`: `Workers <= 1` → two GroupProjects. |
| `Core/Circuit/ExchangeCapture.cs:85` | B | `from != Source` with `Source = 0` (+37): capture only worker 0's buckets. Cluster worker 0 or each process's first worker. |
| `Core/Circuit/ExchangeCensus.cs:75` | B | `Measure(coordinator, from, to, …)` → capture keyed by worker ids. |
| `Core/Circuit/ExchangeCensus.cs:159` | B | `BeginCircuit(…, workers, …)` writes `workers=W` into the census file. |
| `Core/Circuit/ExchangeCensus.cs:463` | B | `ExchangeCensusMatrix(workers)`: five W×W arrays (+465–469), dest/src totals (+493–497, 541–548). |
| `Core/Circuit/ExchangeCoordinator.cs:53` | S (G) | `new T[W, W]` mailbox + `new Barrier(W)` (+54): the whole exchange is one shared object. D4/D1. |
| `Core/Circuit/ExchangeCoordinator.cs:55` | B | `ExchangeCensusMatrix(W)`: census grid W×W (see the B-site leans above). |
| `Core/Circuit/ExchangeCoordinator.cs:69` | G | `Workers`: every exchange op reads its fan-out from here (`_workers = coordinator.Workers`). |
| `Core/Circuit/ExchangeCoordinator.cs:72` | S | `Publish(from, to, payload)`: writes an object reference into the shared grid. D4. |
| `Core/Circuit/ExchangeCoordinator.cs:80` | S | `Wait`: barrier over W threads, plus `StepFaults.InExchange`, `WorkerProgress.EnterWait`, `PressureRelief.WaitRelieving`. D4/D1, D5, D10. |
| `Core/Circuit/ExchangeCoordinator.cs:98` | S | `Read(from, to)`: peeks another worker's bucket (used for gather sizing). D4. |
| `Core/Circuit/ExchangeCoordinator.cs:103` | S | `Take(from, to)`: takes ownership of another worker's bucket object and clears the cell. D4 (ownership). |
| `Core/Circuit/Operators/BroadcastExchangeOp.cs:69` | B | census `Measure(_, _worker, -1, shard)` + `Count(_worker, j)` (+75). |
| `Core/Circuit/Operators/BroadcastExchangeOp.cs:70` | S (G) | publish the SAME shard object to all W cells (+72); receivers share one list. D4 (+D7: send once per process). |
| `Core/Circuit/Operators/BroadcastExchangeOp.cs:82` | L | `StepProfiler.Record{Split,Wait,Gather}(_worker, …)` (+91, 122): needs the local index. |
| `Core/Circuit/Operators/BroadcastExchangeOp.cs:86` | S | `Wait`, then `Read` sizing peek over all W sources (+104), then `Take` column (+110). D4. |
| `Core/Circuit/Operators/ExchangeBuckets.cs:53` | G | `SplitSpilling`: `workers = buckets.Length`, `% workers` (+58), `external.NewBuilder(0, workers)` (+59): W-way split; `parts = W` sizes each spilling builder's share of the step chunk. |
| `Core/Circuit/Operators/ExchangeBuckets.cs:90` | G | step split: same pattern (+101, `DeltaSpill.For(format, 0, workers)` +102). |
| `Core/Circuit/Operators/ExchangeBuckets.cs:142` | G | grouped split: same pattern (+148, `DeltaSpillGroups.For(format, workers)` +149). |
| `Core/Circuit/Operators/ExchangeBuckets.cs:192` | G | grouped step split: same pattern (+204, +205). |
| `Core/Circuit/Operators/ExchangeBuckets.cs:246` | S | `GatherGrouped`: adopts other workers' block-backed `BlockedGroups` as a union of their runs (spill files), matched by `ReferenceEquals(g.Format, format)` — needs a format object shared across replicas. D4/D3 (+D5). |
| `Core/Circuit/Operators/ExchangeBuckets.cs:338` | S | `GatherBlocked`: same for `BlockedRows` (+341 `ReferenceEquals(b.Format, blockFormat)`). D4/D3. |
| `Core/Circuit/Operators/ExchangeIndexJoinOp.cs:98` | G | two W-sized bucket arrays, `% workers` per side (+99, 103, 110). |
| `Core/Circuit/Operators/ExchangeIndexJoinOp.cs:119` | S | publish a `DualBucket` per destination (+117 loop), `Wait` (+135), `Take` pairs (+150–152). D4 (paired payload). |
| `Core/Circuit/Operators/ExchangeIndexJoinOp.cs:122` | B | census `Measure(_, _worker, j, …)` ×2 + `Count` (+123, 124). |
| `Core/Circuit/Operators/ExchangeIndexJoinOp.cs:131` | L | `StepProfiler.Record*(_worker, …)` (+140, 178). |
| `Core/Circuit/Operators/ExchangeIndexOp.cs:71` | G | W-sized buckets, `% workers` (+91), `SplitSpilling` (+84). |
| `Core/Circuit/Operators/ExchangeIndexOp.cs:99` | S | `Publish` loop (+97), `Wait` (+114), `Take` column (+133–135). D4. |
| `Core/Circuit/Operators/ExchangeIndexOp.cs:102` | B | census `Count/Measure(_worker, j)`. |
| `Core/Circuit/Operators/ExchangeIndexOp.cs:109` | L | `StepProfiler.Record*(_worker, …)` (+119, 143, 193). |
| `Core/Circuit/Operators/ExchangeIndexStepOp.cs:68` | G | W-sized buckets, `% workers` (+87). |
| `Core/Circuit/Operators/ExchangeIndexStepOp.cs:94` | S | `Publish` loop (+92), `Wait` (+109), `Take` column (+123–125). D4. |
| `Core/Circuit/Operators/ExchangeIndexStepOp.cs:97` | B | census `Count/Measure(_worker, j)`. |
| `Core/Circuit/Operators/ExchangeIndexStepOp.cs:104` | L | `StepProfiler.Record*(_worker, …)` (+114, 134, 174). |
| `Core/Circuit/Operators/ExchangeOp.cs:64` | G | W-sized buckets, `% workers` (+79), `SplitSpilling` (+72). |
| `Core/Circuit/Operators/ExchangeOp.cs:90` | S | `Publish` loop (+88), `Wait` (+105), `Read` sizing peek (+127–129), `Take` column (+134–137). D4. |
| `Core/Circuit/Operators/ExchangeOp.cs:93` | B | census `Count/Measure(_worker, j)`. |
| `Core/Circuit/Operators/ExchangeOp.cs:100` | L | `StepProfiler.Record*(_worker, …)` (+110, 163). |
| `Core/Circuit/Operators/ExchangeStepOp.cs:61` | G | W-sized buckets, `% workers` (+80), `SplitSpilling` step form (+68). |
| `Core/Circuit/Operators/ExchangeStepOp.cs:91` | S | `Publish` loop (+89), `Wait` (+106), `Read` peek (+126–128), `Take` column (+133–136). D4. |
| `Core/Circuit/Operators/ExchangeStepOp.cs:94` | B | census `Count/Measure(_worker, j)`. |
| `Core/Circuit/Operators/ExchangeStepOp.cs:101` | L | `StepProfiler.Record*(_worker, …)` (+111, 162). |
| `Core/Circuit/ParallelBuildContext.cs:46` | S | `NextReduction`: positional shared registry of step-boundary reductions; the i-th call in every replica gets the same object. D8 + D13. |
| `Core/Circuit/ParallelBuildContext.cs:59` | B | `WorkerId`: used both as the global mailbox row/column (exchange ops, worker-0 designation) and as a local array index (`WorkerProgress.Worker` → `_status[]`, `_replicas[]`, `StepProfiler` slots). |
| `Core/Circuit/ParallelBuildContext.cs:62` | G | `Workers`: the W every builder check and every `ExchangeCoordinator(W)` reads. Must be the global count. |
| `Core/Circuit/ParallelBuildContext.cs:68` | S | `Abort`: one `CancellationToken` shared by all replicas and every coordinator; a faulting worker wakes every waiter. D10. |
| `Core/Circuit/ParallelBuildContext.cs:76` | S | `NextCoordinator`: positional shared registry; the first replica creates the coordinator, the rest reuse the same object. D4 + D13. |
| `Core/Circuit/ParallelCircuit.cs:91` | L | `_stepErrors` sized `replicas.Length` (+93 `_status`): per-thread fault slots. |
| `Core/Circuit/ParallelCircuit.cs:96` | L | `progress.Status = _status`: every worker's progress points at one shared status array for the hang watch (in-process only). |
| `Core/Circuit/ParallelCircuit.cs:102` | B | `ExchangeCensus.BeginCircuit(replicas.Length, …, replicas[0].Operators)`: census header `workers=W`; global or local (see the B-site leans above). |
| `Core/Circuit/ParallelCircuit.cs:105` | L | check: `replicas.Length == 1` → no thread, no barrier, inline step. Means "one thread here", so local (a 1-thread process in a W=8 cluster still needs a remote driver). |
| `Core/Circuit/ParallelCircuit.cs:117` | S (L) | `Barrier(replicas.Length + 1)`: "go"/"done" rendezvous between driver and workers (+446 `Dispatch`, +451/466 SignalAndWait). D1/D2. |
| `Core/Circuit/ParallelCircuit.cs:124` | S (L) | workers-only `Barrier(W)` + `WorkerPhaseSync` (+125) for `RunDataParallel` phases. D9. |
| `Core/Circuit/ParallelCircuit.cs:126` | L | one `Thread` per replica (+127–137 loop). Thread count = local workers. |
| `Core/Circuit/ParallelCircuit.cs:164` | S | the shared `CancellationTokenSource abort` created in `Build` and handed to every ctx. D10. |
| `Core/Circuit/ParallelCircuit.cs:166` | S (B) | `Build`: loop builds ALL W replicas in this process, `new ParallelBuildContext(w, workers, coordinators, abort, reductions)` (+168). The seam-1 creation point. D2/D7/D13. |
| `Core/Circuit/ParallelCircuit.cs:176` | B | public `Workers => _replicas.Length`; callers (runner, persistence, server) use it as W. Global or local (see the B-site leans above). |
| `Core/Circuit/ParallelCircuit.cs:192` | S | `Replicas`: hands every replica to persistence for snapshot/restore. D11. |
| `Core/Circuit/ParallelCircuit.cs:207` | L | `TickCount`/`LogicalTime` (+214) read replica 0: local replica 0 suffices (all replicas agree). |
| `Core/Circuit/ParallelCircuit.cs:220` | L | `Progress`: every local worker's position for `/stats`; cluster view needs a gather (D10). |
| `Core/Circuit/ParallelCircuit.cs:238` | L | `ProfileOperators` setter fans out to every replica (+248 `ResetOperatorProfile`). |
| `Core/Circuit/ParallelCircuit.cs:268` | S | `CollectOperatorProfile` sums every replica's profile on the caller thread (+265 per-worker form): a stats collective folded in-process. No D-decision. |
| `Core/Circuit/ParallelCircuit.cs:317` | S | `AdvanceTime`: driver writes the `NOW()` clock into every replica. D8. |
| `Core/Circuit/ParallelCircuit.cs:350` | L | check: `_barrier is null` (= W==1) → step inline. (implicit check) |
| `Core/Circuit/ParallelCircuit.cs:365` | L | `StepProfiler.RecordStep(0, …)` at W==1: slot 0 = local index. |
| `Core/Circuit/ParallelCircuit.cs:380` | L | `ExchangeCensus.EndTick` on the driver reads every coordinator's census (diagnostic, per process). |
| `Core/Circuit/ParallelCircuit.cs:386` | S | `reduction.Reduce()` for every step-boundary reduction, driver thread, workers parked. D8. |
| `Core/Circuit/ParallelCircuit.cs:412` | S | `RunDataParallel(Action<int, IPhaseSync>)`: arbitrary closures run on every worker (ingest/egest). D9. |
| `Core/Circuit/ParallelCircuit.cs:418` | L | check: `_barrier is null` (= W==1) → job inline with `NoopPhaseSync`. (implicit check) |
| `Core/Circuit/ParallelCircuit.cs:425` | B | `job(0, …)`: worker id handed to a data-parallel job; callers use it to address shards (global) and replicas (local). |
| `Core/Circuit/ParallelCircuit.cs:436` | B | `Dispatch(worker => job(worker, _phaseSync))`: same id question at W>1. |
| `Core/Circuit/ParallelCircuit.cs:471` | L | `WaitDone` hang watch: `seen`/`since` sized W, loop over local `_progress`/`_status` (+502–515). |
| `Core/Circuit/ParallelCircuit.cs:563` | S | `_abort.Cancel()` on a detected hang (+752 on a worker fault): releases every waiter in every coordinator. D10. |
| `Core/Circuit/ParallelCircuit.cs:573` | L | `_barrier.RemoveParticipants(abandoned.Count)`: local barrier. |
| `Core/Circuit/ParallelCircuit.cs:584` | L | `StepProfiler.RecordStep(worker, …)`: profiler slot must be the local index. |
| `Core/Circuit/ParallelCircuit.cs:642` | S (B) | `WorkerInput/WorkerOutput(name, worker)` (+651, +697 range check `[0, replicas.Length)`): host addresses any worker's port directly. D9. Id global or local. |
| `Core/Circuit/ParallelCircuit.cs:666` | S (G) | `ShardedInput`: array of every replica's input handle, sized W, split `% W`. D9. |
| `Core/Circuit/ParallelCircuit.cs:684` | S | `ShardedOutput`: array of every replica's output handle. D9. |
| `Core/Circuit/ParallelCircuit.cs:814` | L | `Dispose`: join every local thread, drop replicas (+848). |
| `Core/Circuit/ParallelCircuit.cs:916` | L | `WorkerPhaseSync.Sync`: `_replicas[progress.Worker]` — `WorkerProgress.Worker` used as a LOCAL index. |
| `Core/Circuit/RootCircuit.cs:285` | B | `new WorkerProgress(circuit, parallel?.WorkerId ?? 0)`: the id becomes `WorkerProgress.Worker`, used as local index (status/replicas) and as displayed id (`WorkerPosition`). |
| `Core/Circuit/ShardedInputHandle.cs:36` | G | `Workers => _shards.Length`: the partition count. |
| `Core/Circuit/ShardedInputHandle.cs:42` | S | `Discard` reaches into every replica's input handle. D9. |
| `Core/Circuit/ShardedInputHandle.cs:56` | G | check: `workers == 1` → push whole delta to shard 0. |
| `Core/Circuit/ShardedInputHandle.cs:76` | S (G) | `Push`: split `% W` (+66–70 W builders) and push into each replica's handle (+85). D9. |
| `Core/Circuit/ShardedInputHandle.cs:112` | G | check: `workers == 1 \|\| count < threshold` → serial split. |
| `Core/Circuit/ShardedInputHandle.cs:125` | L | `MaxDegreeOfParallelism = workers` and chunk `count / (workers*4)` (+127): thread-pool sizing borrowed from W; should be local cores/local workers. |
| `Core/Circuit/ShardedInputHandle.cs:133` | G | `PushRows`: `% workers` target per row. |
| `Core/Circuit/ShardedInputHandle.cs:138` | S (G) | `Parallel.For(0, workers, …)` builds each bucket and pushes into `_shards[j]` (+152). D9. |
| `Core/Circuit/ShardedOutputHandle.cs:30` | G | `Workers => _shards.Length`. |
| `Core/Circuit/ShardedOutputHandle.cs:44` | S | `Current` reads every replica's output and sums them (+50). D9. |
| `Core/Circuit/StepBoundaryReduction.cs:39` | S (G) | `GlobalMaxReduction(workers)`: participants array sized W, one slot per replica, all in this process. D8. |
| `Core/Circuit/StepBoundaryReduction.cs:41` | B | `Join(worker, …)`: indexed by `WorkerId`; global if the reduction stays one object per cluster, local if per-process partials (D8(c)). |
| `Core/Circuit/StepBoundaryReduction.cs:52` | S | `Reduce()`: driver reads every replica's local max and writes the global back, no messages. D8. |
| `Core/Circuit/StepProfiler.cs:149` | L | `Workers => _stepTicks.Length`. |
| `Core/Circuit/StepProfiler.cs:155` | L | `Configure(workers)`: six per-worker accumulators (+157–162); process-wide static. |
| `Core/Circuit/StepProfiler.cs:178` | L | `RecordSplit/Wait/Gather/Step(worker)` (+192, 205, 219, 224–234): index = local slot. |
| `Core/Circuit/StepProgress.cs:44` | B | `WorkerPosition.Worker` shown in hang dumps and `/stats`: global id is what an operator wants to read; today it equals the local index. |
| `Core/Circuit/StepProgress.cs:175` | L | `status[Worker]` (+179, 187, 363): `WorkerProgress.Worker` used as index into `ParallelCircuit._status`. Local. |
| `Core/Circuit/StepProgress.cs:320` | S (L) | `HangWatch.Deadlock(WorkerProgress[])`: deadlock = every worker waits, not all at the same barrier; reads every worker's state directly and assumes it sees all participants. D10. |
| `Core/Circuit/StepProgress.cs:376` | L | `Dump`: `W={workers.Length}`. |
| `Core/Circuit/StreamRelease.cs:419` | S | release planner refuses to walk `ParallelBuildContext` / `IStepBoundaryReduction` because they reach other replicas' streams. No D-decision (§1.2 row "StreamRelease"). |
| `Core/Collections/ZSetExternalStore.cs:33` | G | `NewBuilder(capacity, parts)`: `parts` = W from `ExchangeBuckets` (destinations); each builder freezes at 1/parts of the step chunk. Overrides live in `Operators/Stateful/Blocks` . |
| `Core/Configuration/DbspNetSettings.cs:79` | B | `Workers` (`DBSPNET_WORKERS`, +434 validation, +526 registry text "A W recorded in a checkpoint wins"): the one knob; global W or this process's thread count. |

#### SQL compiler

| site | class | note |
|---|---|---|
| `Sql/Compiler/DisjointOutputGather.cs:47` | S (G) | `_handles = new OutputHandle[circuit.Workers]`, filled with `circuit.WorkerOutput(name, w)` for every replica: the driver holds every worker's output port (+48–50) |
| `Sql/Compiler/DisjointOutputGather.cs:61` | S (L) | `RunDataParallel` closure: each worker decodes its own shard into `perWorker[worker]`, a driver-owned array, then the driver concatenates (+56–57 sized `_handles.Length`, +81–90 concat loops) |
| `Sql/Compiler/IngestQuarantine.cs:526` | S (G) | `IngestErrorSink.Push`: the error rows of a quarantined push go into the `error_view` input. In parallel compiles this is a `ShardedInputHandle.Push`/`ShardedTableInput.PushEncoded`, so the driver writes into every replica (wired at TypedPlanCompiler:199 and PlanToCircuit `WireErrorSink`) |
| `Sql/Compiler/IngestQuarantine.cs:562` | S (G) | `PublishLate` calls each registered `Func<long>` drop counter. In a parallel program those are the LATENESS operators of every replica (registered once per replica by PlanToCircuit's build closure), so the driver reads other workers' operator state directly and sums it |
| `Sql/Compiler/ParallelIngestor.cs:75` | B | `_workers = circuit.Workers`. One field serves as both the hash modulus (G, :196) and the `RunDataParallel` chunk count (L, :165) |
| `Sql/Compiler/ParallelIngestor.cs:79` | S (G) | `_handles = new InputHandle[_workers]` from `circuit.WorkerInput(name, w)`: the driver holds every replica's input queue (+80–83). Pushed at :110, :149, :190 |
| `Sql/Compiler/ParallelIngestor.cs:95` | B | check: `_workers == 1 \|\| n < ParallelThreshold` → serial path |
| `Sql/Compiler/ParallelIngestor.cs:129` | G | `PushSerial`: one `ZSetBuilder` bucket per worker (`buckets[workers]`, `perBucket = raw.Count/workers + 1`). This is the exchange fan-out of ingest (+132–136, +144–150 push loop) |
| `Sql/Compiler/ParallelIngestor.cs:162` | S (L) | `RunDataParallel((worker, sync) => …)`: phase 1 writes the shared `encoded/weights/target[n]` arrays, `sync.Sync()` (:175) is a barrier that hands those arrays to every worker, and phase 2 has each worker scan all `n` rows for its own target |
| `Sql/Compiler/ParallelIngestor.cs:165` | L | chunk bounds `lo/hi = n*worker/workers`: the split of encode work among local threads (+166) |
| `Sql/Compiler/ParallelIngestor.cs:178` | G | pre-size `(n / workers) + 1`, the expected share of one destination under the global hash |
| `Sql/Compiler/ParallelIngestor.cs:196` | G | `NonNegativeShard(h) = ((h % _workers) + _workers) % _workers`, i.e. StableHash % W. Callers at :107 (PushOne), :141, :172. Must match `ShardedInputHandle`'s formula (it does: Core ShardedInputHandle.cs:76/133) |
| `Sql/Compiler/ParallelStructuralCompiledQuery.cs:49` | B | public `ParallelStructuralCompiledQuery.Workers => Circuit.Workers` |
| `Sql/Compiler/ParallelStructuralCompiledQuery.cs:84` | S (G) | `Current => _output.Current`: a `ShardedOutputHandle` gather (sum over every replica's output, in Core) |
| `Sql/Compiler/ParallelStructuralCompiledQuery.cs:134` | B | public `ParallelCompiledProgram.Workers => Circuit.Workers` |
| `Sql/Compiler/ParallelStructuralCompiledQuery.cs:166` | L | `UsesClock` inspects `Circuit.Replicas[0].Operators`. Any one local replica works because the replicas are identical |
| `Sql/Compiler/ParallelStructuralCompiledQuery.cs:233` | S (G) | `ShardTraces`: a list of every worker's view `BlockedIndexedTrace`, handed to the runner (Connectors.Abstractions/RunnerProgram.cs:262) for view sinks |
| `Sql/Compiler/ParallelStructuralCompiledQuery.cs:244` | S (G) | `CurrentDelta = _delta.Current`: the `ShardedOutputHandle` gather of the per-tick output delta |
| `Sql/Compiler/ParallelStructuralCompiledQuery.cs:265` | S (G) | check: `RowCount`: `_shards.Count > 1` check, then `RunDataParallel` warms each shard's total in `totals[_shards.Count]`, and the driver sums every shard's `TotalWeightExact`. This is a sum collective folded in-process (+268–277) |
| `Sql/Compiler/ParallelStructuralCompiledQuery.cs:296` | G | check: `_shards.Count == 1` → return the single shard integral as the whole view |
| `Sql/Compiler/ParallelStructuralCompiledQuery.cs:317` | G | check: `EnumerateView`: `_shards.Count == 1` → enumerate the single shard as the whole view |
| `Sql/Compiler/ParallelStructuralCompiledQuery.cs:328` | S (L) | `FormView`: `decoded[_shards.Count]` plus `Parallel.For(0, _shards.Count, …)` read every worker's integral from the driver (thread-pool threads, workers parked), then the driver sums them (+329–339) |
| `Sql/Compiler/ParallelStructuralCompiledQuery.cs:419` | S (G) | `ShardedTableInput` pushes into a `ShardedInputHandle`, which splits by `% W` into every replica's queue (+439 PushEncoded, +468 Discard drops every replica's queue, +561/+637 PushRows, +656) |
| `Sql/Compiler/ParallelStructuralCompiledQuery.cs:525` | L | check: `_handle.Workers == 1 \|\| rowCount < threshold` → serial encode; otherwise `Parallel.ForEach` with `MaxDegreeOfParallelism = _handle.Workers` and chunk `rowCount/(_handle.Workers*4)` (+534, +535). Driver-side encode thread count |
| `Sql/Compiler/ParallelStructuralCompiledQuery.cs:625` | L | check: same in `PushColumns` (+632, +633) |
| `Sql/Compiler/ParallelTypedCompiledQuery.cs:61` | B | public `ParallelTypedCompiledQuery.Workers => Circuit.Workers` |
| `Sql/Compiler/PlanToCircuit.HotKey.cs:119` | G | hot side: `Anywhere` / `OnEveryWorker` placements (broadcast of the hot right group, 116) |
| `Sql/Compiler/PlanToCircuit.HotKey.cs:132` | G | cold side: `WholeRow(key)` placements matching `HotHash` (180) exchanges |
| `Sql/Compiler/PlanToCircuit.HotKey.cs:145` | L | `HotKeySplitMode.Built++` and `LastHotKey = hot` (146): process statics written by every local replica. Diagnostic, last writer wins |
| `Sql/Compiler/PlanToCircuit.StarJoin.cs:215` | G | check: `workers > 1 ? BroadcastExchange(dim) : dim` (alias `workers = ctx.Workers` at 172) |
| `Sql/Compiler/PlanToCircuit.StarJoin.cs:235` | G | check: dimension file reshard: `OnEveryWorker` at W>1 |
| `Sql/Compiler/PlanToCircuit.StarJoin.cs:253` | G | check: fact file reshard: `Anywhere` at W>1 (the fact is never exchanged; linear given the replicated dimensions) |
| `Sql/Compiler/PlanToCircuit.StarJoin.cs:263` | L | `StarJoinMode.Built` incremented per local replica (diagnostic) |
| `Sql/Compiler/PlanToCircuit.StarJoin.cs:341` | G | check: star-join eligibility: at W>1 only if `ShouldBroadcastRight`, at W=1 the same size test without the worker count |
| `Sql/Compiler/PlanToCircuit.cs:121` | B | `TryCompileParallel(plan, int workers…)`, `ThrowIfLessThan(workers,1)`. One int is used both as the replica count to build and as the fan-out/partition count (+103,107,114 overload plumbing) |
| `Sql/Compiler/PlanToCircuit.cs:139` | G | `emptyShareable`: arrangement sharing is off on the parallel path (the shared right side, 4467–4471, has **no exchange**). It is keyed on the path, not on W, so it is correct for any process of a cluster |
| `Sql/Compiler/PlanToCircuit.cs:157` | S (B) | `ParallelCircuit.Build(workers, closure)`: the closure runs W times in one process and the replicas share driver-side collections (`inputSchemas`, `appendOnly`, `late`, `lateNames`, `replica`) |
| `Sql/Compiler/PlanToCircuit.cs:159` | L | `first = replica++ == 0`: the late-port names are registered from the first replica built. This is "first local replica", not global worker 0 (port names are identical on every replica) |
| `Sql/Compiler/PlanToCircuit.cs:169` | G | `new CompileContext(…, workers, …)`: the compiler's W, the source of all 56 checks |
| `Sql/Compiler/PlanToCircuit.cs:189` | G | scan stream claimed `ShardDisjoint` + `WholeRowStreams`: true only because ShardedInput hashes `OfWholeRow % W` over all workers (see the D9 caveat above) |
| `Sql/Compiler/PlanToCircuit.cs:209` | S | `late.AddRange(replicaLate)`: the driver collects every replica's LATENESS sources (feeds 228) |
| `Sql/Compiler/PlanToCircuit.cs:211` | G | `circuit.PartitionFingerprint = StablePartitionHash.Fingerprint`: the snapshot partition fingerprint, which must be identical cluster-wide |
| `Sql/Compiler/PlanToCircuit.cs:218` | S (G) | `ShardedInput(error_view, OfWholeRow)`: splits a pushed Z-set `% W` and writes into every replica's input handle |
| `Sql/Compiler/PlanToCircuit.cs:220` | S | `ShardedOutput` error_view / late ports (+222–226): the driver unions every replica's output |
| `Sql/Compiler/PlanToCircuit.cs:228` | S | `WireErrorSink(…, late)` registers each replica's `Dropped` counter (`Func<long>`) in one driver-side `IngestErrorSink` (`RegisterLate` adds one counter per replica) |
| `Sql/Compiler/PlanToCircuit.cs:233` | S (G) | `ShardedInput(table, OfWholeRow(row, schema))` for every table: ingest splits `% W` into the replica handles |
| `Sql/Compiler/PlanToCircuit.cs:238` | S | `ShardedOutput(ParallelResultPort)`: the query result is the driver's union over replicas |
| `Sql/Compiler/PlanToCircuit.cs:302` | S (G) | `builder.EnforceLateness` / `EnforceLatenessWithLate` (295) on a parallel builder joins `GlobalMaxReduction` (Core CircuitBuilder:42–48). The per-replica `frontiers` (166, 967) stay equal only through the driver fold |
| `Sql/Compiler/PlanToCircuit.cs:305` | G | `IdenticalBlobReshardFile("frontier.bin")`: asserts that every worker's frontier blob is byte-identical, i.e. that the global max was applied everywhere |
| `Sql/Compiler/PlanToCircuit.cs:329` | S | `RegisterTemporalFrontiers` reads `builder.LogicalClock`. Correct only because `ParallelCircuit.AdvanceTime` writes the same clock into every replica (+3040, 3046 in CompileTemporalFilter) |
| `Sql/Compiler/PlanToCircuit.cs:851` | B | `TryCompileProgramParallel(…, int workers…)`, `ThrowIfLessThan` (+832,836,843 overloads). Same as 121 |
| `Sql/Compiler/PlanToCircuit.cs:927` | G | `emptyShareable` on the program path; same as 139 |
| `Sql/Compiler/PlanToCircuit.cs:957` | S (B) | `ParallelCircuit.Build(workers, closure)`; same as 157, plus the shared `reshard`, `viewShards`, `outputSchemas` |
| `Sql/Compiler/PlanToCircuit.cs:961` | L | `reshard.Active = replica++ == 0`: placements are recorded while the first replica is built. Plan-derived, so any process's first local replica gives the same specs |
| `Sql/Compiler/PlanToCircuit.cs:987` | S | `late.AddRange(replicaLate)`; feeds 1104 |
| `Sql/Compiler/PlanToCircuit.cs:1004` | L | `new List<IntegratedViewHandle>(workers)` per output view, capacity W (+1072): the shard list is filled in build order |
| `Sql/Compiler/PlanToCircuit.cs:1008` | S | `shardList.Add(integrated.View)` (+1076): the driver holds a direct handle to every replica's integrated view |
| `Sql/Compiler/PlanToCircuit.cs:1024` | G | `new CompileContext(…, workers, …)` per view |
| `Sql/Compiler/PlanToCircuit.cs:1036` | G | table scans claimed `ShardDisjoint` + `WholeRowStreams`; same as 189 |
| `Sql/Compiler/PlanToCircuit.cs:1081` | G | `PartitionFingerprint`; same as 211 |
| `Sql/Compiler/PlanToCircuit.cs:1091` | S (G) | `ShardedInput(table, OfWholeRow)` for every table (+1098 error_view) |
| `Sql/Compiler/PlanToCircuit.cs:1104` | S | `WireErrorSink(…, late)`: the driver reads every replica's drop counters |
| `Sql/Compiler/PlanToCircuit.cs:1110` | S | `new ParallelProgramOutput(schema, ShardedOutput, viewShards[name], circuit)`: CurrentView, the counts and `ShardTraces` read every replica's integral directly |
| `Sql/Compiler/PlanToCircuit.cs:1193` | G | `ElidedAggregatePlacement`: a `Gathered` upstream gives `OnWorker0`, global worker 0 |
| `Sql/Compiler/PlanToCircuit.cs:1490` | G | check: `ShouldBroadcastRight`: `Workers <= 1` means no broadcast. Picks broadcast versus hash join (used by inner, left and star joins). The size gate is costed for shared memory; a cluster may want its own threshold |
| `Sql/Compiler/PlanToCircuit.cs:1587` | G | `CompileContext.Workers = workers` (decl. 1624; ctor default `workers = 1` at 1576 makes every serial compile W=1) |
| `Sql/Compiler/PlanToCircuit.cs:1645` | G | `GetPartition`/`SetPartition` (1638): `PartitionInfo` means "co-located on one worker under `hash % W`"; only consulted at W>1 |
| `Sql/Compiler/PlanToCircuit.cs:2966` | G | check: DISTINCT: whole-row `CompileExchangedInput` at W>1 |
| `Sql/Compiler/PlanToCircuit.cs:2973` | G | check: DISTINCT reshard `WholeRow(schema)` at W>1 |
| `Sql/Compiler/PlanToCircuit.cs:3018` | G | check: temporal filter over a program view: whole-row re-exchange first |
| `Sql/Compiler/PlanToCircuit.cs:3061` | G | check: temporal filter: pass its partition through, record its reshard placement |
| `Sql/Compiler/PlanToCircuit.cs:3127` | G | `TemporalFilterPlacement`: `Gathered` gives `OnWorker0` |
| `Sql/Compiler/PlanToCircuit.cs:3150` | G | check: global TOP-K: `GatherToWorkerZero` |
| `Sql/Compiler/PlanToCircuit.cs:3160` | G | check: TOP-K reshard `OnWorker0` |
| `Sql/Compiler/PlanToCircuit.cs:3172` | G | `GatherToWorkerZero = Exchange(input, static _ => 0)`: every row goes to worker 0 (Core does `0 % W`), which must be global worker 0 |
| `Sql/Compiler/PlanToCircuit.cs:3186` | G | check: `MarkGathered`: claims the `Gathered` partition (all rows on worker 0) |
| `Sql/Compiler/PlanToCircuit.cs:3220` | G | check: partitioned TOP-K: `exchanges` flag defers compiling the input into the exchange sender |
| `Sql/Compiler/PlanToCircuit.cs:3267` | G | check: partitioned TOP-K: exchange by `OfWholeRow(PartitionOf(row))` plus `Hash` reshard |
| `Sql/Compiler/PlanToCircuit.cs:3274` | G | check: partitioned TOP-K, no PARTITION BY: gather plus `OnWorker0` (3277) |
| `Sql/Compiler/PlanToCircuit.cs:3367` | S (G) | check: global ROW_NUMBER/RANK, W>1: `builder.RangeRank`, which takes three raw `Rendezvous` collectives per instance (sizes all-gather, samples gather, routing) and returns null without a parallel build. Reshard `ToWorker0` + `DroppedReshardFile` splitters (3375–3377) |
| `Sql/Compiler/PlanToCircuit.cs:3378` | L | `Interlocked.Increment(ref RangeRankMode.Built)`: a process-static diagnostic, incremented once per **local** replica (so W× per compile today) |
| `Sql/Compiler/PlanToCircuit.cs:3384` | G | check: partitioned rank: exchange by partition key plus `Hash` reshard |
| `Sql/Compiler/PlanToCircuit.cs:3391` | G | check: unpartitioned rank (range rank off or DENSE_RANK): gather plus `OnWorker0` |
| `Sql/Compiler/PlanToCircuit.cs:3442` | G | check: window aggregate: exchange by PARTITION BY |
| `Sql/Compiler/PlanToCircuit.cs:3449` | G | check: window aggregate, no PARTITION BY: gather plus `OnWorker0` |
| `Sql/Compiler/PlanToCircuit.cs:3611` | G | check: LAG/LEAD (`CompileWindowOffset`): exchange by PARTITION BY |
| `Sql/Compiler/PlanToCircuit.cs:3618` | G | check: LAG/LEAD, no PARTITION BY: gather plus `OnWorker0` |
| `Sql/Compiler/PlanToCircuit.cs:3781` | G | check: linear chain: propagate the partition claim through filters-only chains |
| `Sql/Compiler/PlanToCircuit.cs:3922` | G | check: `FusesExchange`: run the Filter/Project chain inside the exchange sender (bounded-memory §5.55). W>1 only, because the exchange is what gets fused |
| `Sql/Compiler/PlanToCircuit.cs:3991` | G | check: `Debug.Assert(ctx.Workers <= 1)` in `CompileIndexInput`: index fusion that skips the exchange |
| `Sql/Compiler/PlanToCircuit.cs:4217` | G | check: inner join `fuseIndexing = W<=1 && IndexFusionMode`: index directly, with no exchange operator (see the IndexFusionMode finding above) |
| `Sql/Compiler/PlanToCircuit.cs:4263` | G | check: inner join `exchanges = W>1`: `IndexSide` picks `ExchangeIndexFused` or the local `MapFilterGroupProject` |
| `Sql/Compiler/PlanToCircuit.cs:4343` | G | check: cross join with a provably one-row right side: broadcast it |
| `Sql/Compiler/PlanToCircuit.cs:4361` | G | check: `CoalesceJoinExchange`: one `ExchangeIndexJoin` (paired buckets, one barrier) instead of two |
| `Sql/Compiler/PlanToCircuit.cs:4401` | G | check: inner join leftReshard: null / `Anywhere` / `WholeRow(key)` |
| `Sql/Compiler/PlanToCircuit.cs:4403` | G | check: inner join rightReshard: null / `OnEveryWorker` / `WholeRow(key)` |
| `Sql/Compiler/PlanToCircuit.cs:4411` | G | check: inner join output partition claim (left key, or inherited under broadcast) |
| `Sql/Compiler/PlanToCircuit.cs:4422` | G | check: shared-arrangement join output claim. **Dead at W>1** (sharing is empty on both parallel paths) |
| `Sql/Compiler/PlanToCircuit.cs:4590` | G | check: LEFT join hot-key split (bounded-memory §5.49) only at W>1: `CompileHotSplitLeftJoin` (HotKey.cs) emits broadcast plus hashed exchanges unconditionally |
| `Sql/Compiler/PlanToCircuit.cs:4594` | G | check: LEFT join `fuseLeft` when `W<=1 \|\| broadcastRight`: the preserved side is indexed in place with no exchange |
| `Sql/Compiler/PlanToCircuit.cs:4634` | G | check: LEFT join: the input partition inherited by a broadcast output |
| `Sql/Compiler/PlanToCircuit.cs:4698` | G | check: LEFT join leftReshard |
| `Sql/Compiler/PlanToCircuit.cs:4700` | G | check: LEFT join rightReshard |
| `Sql/Compiler/PlanToCircuit.cs:4729` | G | check: LEFT join output partition claim |
| `Sql/Compiler/PlanToCircuit.cs:4826` | G | check: outer join with residual: matched leftReshard |
| `Sql/Compiler/PlanToCircuit.cs:4827` | G | check: outer join with residual: matched rightReshard |
| `Sql/Compiler/PlanToCircuit.cs:4832` | G | check: outer join with residual: `matchedPlace` hash for the anti-join state |
| `Sql/Compiler/PlanToCircuit.cs:4960` | G | check: `UnmatchedPreservedRows`: Distinct reshard `WholeRow(sideSchema)` |
| `Sql/Compiler/PlanToCircuit.cs:5056` | G | check: RIGHT join leftReshard (swapped sides) |
| `Sql/Compiler/PlanToCircuit.cs:5057` | G | check: RIGHT join rightReshard |
| `Sql/Compiler/PlanToCircuit.cs:5070` | G | check: RIGHT join output partition claim |
| `Sql/Compiler/PlanToCircuit.cs:5143` | G | check: FULL join leftReshard |
| `Sql/Compiler/PlanToCircuit.cs:5144` | G | check: FULL join rightReshard |
| `Sql/Compiler/PlanToCircuit.cs:5446` | G | check: semi/anti join `keyPlace` reshard for the Distinct and the join |
| `Sql/Compiler/PlanToCircuit.cs:5505` | G | check: semi-join output partition claim on bare probes |
| `Sql/Compiler/PlanToCircuit.cs:5862` | G | check: aggregate `W<=1 && IndexFusionMode`: index fusion with no exchange |
| `Sql/Compiler/PlanToCircuit.cs:5877` | G | check: aggregate `inputPartition` (default at W<=1) |
| `Sql/Compiler/PlanToCircuit.cs:5936` | G | check: aggregate `needsExchange = W>1 && !IsKeySubset(…)` (exchange elision) |
| `Sql/Compiler/PlanToCircuit.cs:5973` | G | check: aggregate reshard: `WholeRow(groupKey)` or the elided placement |
| `Sql/Compiler/PlanToCircuit.cs:6022` | G | check: aggregate output partition claim (Iota or elided) |
| `Sql/Compiler/PlanToCircuit.cs:6069` | G | check: `WithEmptySetRow`: gather a GROUP-BY-less aggregate to worker 0 |
| `Sql/Compiler/PlanToCircuit.cs:6074` | G | `builder.FirstTick(1L, 0L)`: Core emits `first` only where `WorkerId == 0` (CircuitBuilder:214), so the empty-set row exists once. WorkerId must be the global id |
| `Sql/Compiler/ReshardSpec.cs:25` | G | `ReshardPlacement` kinds: `Hash` (StableHash % W), `Worker0` (:28/:41), `Replicated` "on every worker" (:31/:45), `Gather` to worker 0 (:39/:43). Worker 0 and "every worker" are cluster-wide notions; `ParallelReshard` (Persistence) applies them |
| `Sql/Compiler/SqlProgram.cs:91` | B | `TryCompileParallel(…, int workers, …)` passes `workers` to `PlanToCircuit.TryCompileProgramParallel` (parameter at :80) |
| `Sql/Compiler/SqlProgram.cs:99` | G | `Rebuild` closure captures `workers` and recompiles at the same W for recovery. The persisted hash partition requires the same global W |
| `Sql/Compiler/TypedPlanCompiler.cs:158` | G | `TryCompileParallel(plan, int workers, …)` entry, `ThrowIfLessThan(workers, 1)` (:164) |
| `Sql/Compiler/TypedPlanCompiler.cs:170` | L | `meta` dictionary shared by all replicas' build closures, plus `topNode` taken from the last replica built (:190). This is a per-process build registry, built on one thread |
| `Sql/Compiler/TypedPlanCompiler.cs:185` | B | `ParallelCircuit.Build(workers, builder => …)`. Today W = the number of replicas built here |
| `Sql/Compiler/TypedPlanCompiler.cs:187` | G | `new CompileContext(builder, meta, workers, …)` → `ctx.Workers` drives every exchange-insertion decision below |
| `Sql/Compiler/TypedPlanCompiler.cs:194` | G | `circuit.PartitionFingerprint = StablePartitionHash.Fingerprint`: snapshot partition fingerprint. Every process must agree on it (D11/D13) |
| `Sql/Compiler/TypedPlanCompiler.cs:196` | S (G) | `error_view`: `circuit.ShardedInput(ErrorView.Name, OfWholeRow)` + `circuit.ShardedOutput(":out")`. The driver splits error rows into every replica and gathers them back (+197–202, +237) |
| `Sql/Compiler/TypedPlanCompiler.cs:210` | S (G) | one `ParallelIngestor` per table, built over the whole `ParallelCircuit` (`BuildParallelIngestor` :4686). See ParallelIngestor rows |
| `Sql/Compiler/TypedPlanCompiler.cs:216` | S (G) | `InvokeShardedOutput` + `BuildShardedCurrentZSetGetter` (:217, :4717): the query result is the sum over every replica's output |
| `Sql/Compiler/TypedPlanCompiler.cs:227` | B | check: `workers > 1 && topNode.ShardDisjoint` → use `DisjointOutputGather` (per-worker decode + concat) instead of the summing gather |
| `Sql/Compiler/TypedPlanCompiler.cs:466` | G | `CompileContext.Workers` carrier. The serial constructors pin it to 1 (+483, +497) |
| `Sql/Compiler/TypedPlanCompiler.cs:1171` | G | check: `joinPartition = ctx.Workers > 1 ? leftIndices : null`: join output claims a partition by the left key (the bug above) |
| `Sql/Compiler/TypedPlanCompiler.cs:1363` | G | check: scalar-subquery join: `ctx.Workers > 1` → refuse (it would need a broadcast) |
| `Sql/Compiler/TypedPlanCompiler.cs:1437` | G | check: EXCEPT/Difference: `ctx.Workers > 1` → refuse |
| `Sql/Compiler/TypedPlanCompiler.cs:1468` | G | check: DISTINCT: `ctx.Workers > 1` → whole-row exchange |
| `Sql/Compiler/TypedPlanCompiler.cs:1494` | G | check: global TOP-K: `ctx.Workers > 1` → refuse |
| `Sql/Compiler/TypedPlanCompiler.cs:1600` | G | check: partitioned TOP-K: `ctx.Workers > 1 && PartitionKeys.Count > 0` → exchange by the PARTITION BY key |
| `Sql/Compiler/TypedPlanCompiler.cs:1609` | G | check: partitioned TOP-K without PARTITION BY: `ctx.Workers > 1` → refuse |
| `Sql/Compiler/TypedPlanCompiler.cs:1725` | G | check: window aggregate: `ctx.Workers > 1` → exchange by the partition key |
| `Sql/Compiler/TypedPlanCompiler.cs:1745` | G | check: window aggregate: `ctx.Workers > 1` → record the output partition key |
| `Sql/Compiler/TypedPlanCompiler.cs:1833` | G | check: LAG/LEAD: `ctx.Workers > 1` → exchange by the partition key |
| `Sql/Compiler/TypedPlanCompiler.cs:1850` | G | check: LAG/LEAD: `ctx.Workers > 1` → record the output partition key |
| `Sql/Compiler/TypedPlanCompiler.cs:2033` | G | check: aggregate: `needsExchange = ctx.Workers > 1 && !(inherited partition ⊆ group key)`: exchange elision |
| `Sql/Compiler/TypedPlanCompiler.cs:2105` | G | check: aggregate: `outPartition = ctx.Workers > 1 ? iota : null` |
| `Sql/Compiler/TypedPlanCompiler.cs:2113` | G | check: global aggregate with no GROUP BY: `ctx.Workers > 1` → exchange everything to worker 0 (constant-0 partition, +2115–2119). The empty-set row then relies on Core `FirstTick` firing on WorkerId 0 only |

#### Operators

| site | class | note |
|---|---|---|
| `Core/Operators/Stateful/Blocks/BlockedDeltas.cs:37` | B | `DeltaSpill.Rows(format, capacity, parts)`: chunk = step chunk / `parts`, and `parts` is W from `ExchangeBuckets.cs:59` (`external.NewBuilder(0, workers)`). (+ `:48` `Store`, `:66` `For(…, parts)`, `:622` `NewBuilder(capacity, parts)` override.) |
| `Core/Operators/Stateful/Blocks/BlockedDeltas.cs:351` | B | `SpillFloorDivisor = _parts` (set at `:171`): a split bucket's runs spill at 1/W of the usual floor; read in `DbspNet.Persistence/Blocks/RunSpiller.cs:129`. |
| `Core/Operators/Stateful/Blocks/BlockedDeltas.cs:472` | S (G) | `BlockedRows.Union`: an exchange gather (`ExchangeBuckets.cs:356`) sums the blocked buckets that *other workers* built as the union of their runs (bounded-memory §5.35). Those runs live in the senders' spill files. |
| `Core/Operators/Stateful/Blocks/BlockedDeltas.cs:583` | S | The enumerator takes a `RunFileLease` hold because "an exchange gathers a bucket it has already taken from the mailbox": the receiver keeps the sender's spill files alive (`RunFileLease.cs:66` locks so the hold and release can happen on any worker's thread). |
| `Core/Operators/Stateful/Blocks/BlockedGroups.cs:169` | B | `SpillFloorDivisor = _parts` for indexed buckets (`SpillingGroups`, `:37`). |
| `Core/Operators/Stateful/Blocks/BlockedGroups.cs:277` | S (G) | `BlockedGroups.Union`: the exchange-index gather (`ExchangeBuckets.cs:315`) unions other workers' blocked index buckets by their runs (bounded-memory §5.41). |
| `Core/Operators/Stateful/Blocks/BlockedGroups.cs:870` | B | `DeltaSpillGroups.For(format, parts)`: chunk = step chunk / `parts`, and `parts` is W from `ExchangeBuckets.cs:149,205`. |
| `Core/Operators/Stateful/Blocks/BlockedIndexedTrace.cs:239` | B | `SpillFloorDivisor` property, which carries W/`parts` to the spiller. Same decision as the four rows above. |
| `Core/Operators/Stateful/Blocks/MemoryPressure.cs:61` | L | Process-wide pressure level and `_epoch` (`Current` `:82`, `Epoch` `:86`), shared by every worker of the process; one GC heap. Stays per process (D12). |
| `Core/Operators/Stateful/Blocks/OrderedPartitionStore.cs:808` | L | The write-back budget is checked against `LiveCacheBytes()` (`:75`), which sums every live store in the process (`static Live`, `:64`), so it reads other workers' `_cacheBytes`. Process-shared on purpose; stays per process (D12). |
| `Core/Operators/Stateful/Blocks/PartitionSlicing.cs:33` | G | `Range` slices by the hash's top bits, "not the low ones workers split by": assumes the global partition function uses the low bits (`hash % W`). Affects performance only. |
| `Core/Operators/Stateful/Blocks/PartitionSlicing.cs:36` | G | `Of` mixes the hash because "workers already split by hash % W". Same implicit tie to D6; performance only. |
| `Core/Operators/Stateful/Blocks/PressureRelief.cs:88` | S (L) | `WaitRelieving(Barrier …)`: a worker parked at an exchange barrier spills its own traces and reports to `WorkerProgress` (hang watch). The barrier is an in-process `System.Threading.Barrier`. |
| `Core/Operators/Stateful/LatenessOperator.cs:225` | S | `IGlobalMaxParticipant.TryGetLocalMax` / `AdoptGlobalMax` (`:231`): the driver reads every replica's `_maxSeen` between steps and writes the global max back into each one. Pairs with `GlobalMaxReduction` in Circuit/. |
| `Core/Operators/Stateful/RangeRankOp.cs:109` | G | `_workers = sizes.Workers` (field `:62`): the number of ranges. Must be the global W, so the coordinator must carry the global count. |
| `Core/Operators/Stateful/RangeRankOp.cs:158` | S (G) | Rendezvous 1 (sizes all-gather): the same `mine` `long[]` reference is published to all W destinations (loop `:156`). |
| `Core/Operators/Stateful/RangeRankOp.cs:173` | S (G) | After `_sizes.Wait` (`:170`), peeks every source's array with `Read(src, _worker)` and checks that all replicas agree on the split state (`s[2]`, `s[3]`). |
| `Core/Operators/Stateful/RangeRankOp.cs:187` | G | `oldOffset` = sum of the counts of workers `src < _worker`: range r belongs to worker r, so ranks follow the global worker-id order. |
| `Core/Operators/Stateful/RangeRankOp.cs:197` | S (G) | Rendezvous 2 (samples gather, re-split only): `Publish(Sample(delta))`, then `_samples.Wait` (`:198`). |
| `Core/Operators/Stateful/RangeRankOp.cs:208` | G | `buckets` (and `nets`, `:211`) sized W: route fan-out, one range per worker. |
| `Core/Operators/Stateful/RangeRankOp.cs:234` | S (G) | Rendezvous 3 (route): each destination gets its bucket plus **the same `nets` `Int128[]` reference**; `_route.Wait` at `:249`. |
| `Core/Operators/Stateful/RangeRankOp.cs:263` | S (G) | `_route.Take(src, _worker)` takes ownership of the sender's `List`; each sender's `nets` is folded into `newCounts` (`:250`), so every replica learns every range's count. |
| `Core/Operators/Stateful/RangeRankOp.cs:285` | G | Every replica narrows all W counts and offsets, so an overflow fails all of them alike (a replica that fails alone hangs the others at the next barrier). Needs all W nets. |
| `Core/Operators/Stateful/RangeRankOp.cs:322` | S (G) | `Publish(sample)`: the same sample list reference is broadcast to all W destinations (loop `:320`). |
| `Core/Operators/Stateful/RangeRankOp.cs:340` | G | The reservoir RNG is seeded with `HashCode.Combine(_worker, _rowsAtSplit)`. Worker identity only; any value is correct. (Since 2027-01-01 the seed is the same in every process.) |
| `Core/Operators/Stateful/RangeRankOp.cs:379` | S (G) | `ChooseSplitters` peeks every source's sample with `_samples.Read(src, _worker)`; every replica must compute the same splitters. |
| `Core/Operators/Stateful/RangeRankOp.cs:397` | G | W − 1 weighted quantiles (`next < _workers`, `next * total / _workers`, `:403`): one range per global worker. |
| `Core/Operators/Stateful/RangeRankOp.cs:424` | G | `RangeOf`: the range index is the owning worker id; with no splitters every row goes to range 0 = **worker 0** (worker-0 designation). |
| `Core/Operators/Stateful/RangeRankOp.cs:459` | G | W is written into the checkpoint `range.meta`. |
| `Core/Operators/Stateful/RangeRankOp.cs:480` | G | A missing meta file (after a re-shard) means "every row is on worker 0, one range": relies on the re-shard placing rows on global worker 0. |
| `Core/Operators/Stateful/RangeRankOp.cs:495` | G | Load refuses a checkpoint whose W differs from `_workers`. |
| `Core/Operators/Stateful/StatefulOperators.cs:43` | S | `EnforceLateness` → `builder.JoinGlobalMax(op)`: registers the operator in the step-boundary reduction the driver folds in-process. |
| `Core/Operators/Stateful/StatefulOperators.cs:66` | S | Same, for `EnforceLatenessWithLate` (program path / `error_view`). |
| `Core/Operators/Stateful/StatefulOperators.cs:338` | G | check: `builder.Rendezvous(...) is not { } sizes` → `null` = "not parallel or W ≤ 1": the caller gathers instead. **An indirect `Workers <= 1` check.** |
| `Core/Operators/Stateful/StatefulOperators.cs:348` | G | `sizes.Worker` (the replica's worker id, used as the range owner) and `sizes.Abort` (the shared abort token) passed to `RangeRankOp`. |

#### Checkpoint and restore

| site | class | note |
|---|---|---|
| `Persistence/Blocks/ViewArrow.cs:53` | S (B) | `TryBuild(schema, shards)`: one trace per worker, all read by the driver to build one Arrow output. D9. |
| `Persistence/CheckpointVerifier.cs:214` | G | `worker_manifests.Count != manifest.Workers`. |
| `Persistence/CheckpointVerifier.cs:223` | G | Count of `worker-*` dirs vs `manifest.Workers`. |
| `Persistence/CheckpointVerifier.cs:229` | G | Verify loop over `manifest.Workers` worker dirs. |
| `Persistence/ParallelReshard.cs:67` | G | `EnsurePartitionHash` before reshard. |
| `Persistence/ParallelReshard.cs:68` | G | `oldW = manifest.Workers`, `newW = program.Workers` (+:69); newW must be global. |
| `Persistence/ParallelReshard.cs:70` | G | `oldW == newW` → nothing to do (W equality check). |
| `Persistence/ParallelReshard.cs:77` | L | `program.Circuit.Replicas[0]` used only as plan/codec/placement descriptor; any local replica would do (needs ≥1 local replica). |
| `Persistence/ParallelReshard.cs:79` | G | Read+tick-check every OLD worker's manifest (+:127 `oldFiles = new SnapshotFiles[oldW]`, :214 parses `worker-{w}` from paths). Offline; reads all parts from one store. |
| `Persistence/ParallelReshard.cs:133` | G | `newFiles` sized newW; per-new-worker manifests cloned from worker 0's (+:156–165, `workerChecksums = new string[newW]`). |
| `Persistence/ParallelReshard.cs:179` | G | Rewritten `parallel.json` with `newW` + fingerprint. |
| `Persistence/ParallelReshard.cs:199` | G | `Bucket(hash, workers) = ((hash % W)+W)%W` — same formula as ExchangeOp/ShardedInputHandle/ParallelIngestor (checked, consistent). |
| `Persistence/ParallelReshard.cs:238` | G | `CheckFilesCovered` loops old workers. |
| `Persistence/ParallelReshard.cs:269` | G | `NewBuckets(newW, …)` + loops over old/new workers in each file kind (+:272,310,334,337,369,423,426,455). |
| `Persistence/ParallelReshard.cs:387` | G | `IdenticalBlobReshardFile`: asserts every old worker holds identical bytes (LATENESS global maxSeen, i.e. D8 result replicated) and copies to every new worker. |
| `Persistence/ParallelReshard.cs:481` | G | `Skip`: Replicated state must have equal entry counts on every worker; keeps worker 0's. |
| `Persistence/ParallelReshard.cs:509` | G | `Targets` Hash: self-check `Bucket(hash, oldW) == w`, target `Bucket(hash, newW)`. |
| `Persistence/ParallelReshard.cs:522` | G | `Worker0` / `Gather` placement → new worker 0 (cluster-global worker 0). |
| `Persistence/ParallelReshard.cs:534` | G | `Replicated` → `Enumerable.Range(0, newW)`. |
| `Persistence/ParallelReshard.cs:539` | G | `Linear` → `Bucket(entry.GetHashCode(), newW)` (any placement is correct for linear state). |
| `Persistence/ParallelSnapshot.cs:80` | S (B) | `WriteAsync` takes the whole `ParallelCircuit` and snapshots every replica from one process (`circuit.Replicas`). D11. |
| `Persistence/ParallelSnapshot.cs:90` | S (L) | One `Runs.CheckpointSession` shared by all W replicas' concurrent writes; `Commit()` at :125 restarts every replica's change tracking. D11. |
| `Persistence/ParallelSnapshot.cs:91` | B | Task array sized `replicas.Count`, each writes `WorkerDir(snapName, w)` (+:92–98): loop is local, but `w` names the directory and must be the global worker id. |
| `Persistence/ParallelSnapshot.cs:115` | G | `parallel.json` `workers` = `replicas.Count` — records the LOCAL count as W; must be global W. |
| `Persistence/ParallelSnapshot.cs:116` | G | `circuit.PartitionFingerprint` written to the manifest; global (D6/D13). |
| `Persistence/ParallelSnapshot.cs:124` | S | One `current.txt` pointer swap commits "all W workers" (comment :123); single writer. D11. |
| `Persistence/ParallelSnapshot.cs:176` | G | `RecordedWorkersAsync` returns `manifest.Workers` (1 for serial); deploy pins/reshards on it. |
| `Persistence/ParallelSnapshot.cs:236` | G | Serial-snapshot refusal message quotes `circuit.Workers`. |
| `Persistence/ParallelSnapshot.cs:248` | G | `EnsurePartitionHash(current, circuit.PartitionFingerprint)`. |
| `Persistence/ParallelSnapshot.cs:250` | G | `manifest.Workers != replicas.Count` — compares recorded global W to the LOCAL replica count; must compare to global W. |
| `Persistence/ParallelSnapshot.cs:259` | B | Validate loop over `replicas.Count`, `WorkerDir(current, w)`, `WorkerChecksum(current, w)` (+:260–271): local loop, global `w` in names. |
| `Persistence/ParallelSnapshot.cs:283` | L | `perReplica = DefaultRestoreParallelism / replicas.Count` — share of this process's decode parallelism; must stay local. |
| `Persistence/ParallelSnapshot.cs:284` | B | Restore tasks sized `replicas.Count` reading `WorkerDir(current, w)` (+:285–292): as :91. |
| `Persistence/ParallelSnapshot.cs:344` | G | `WorkerDir` = `snap/worker-{w}`: on-disk name = global worker id. |
| `Persistence/ParallelSnapshot.cs:355` | G | Manifest record field `workers` (W). Format must also name each process's part (D11). |
| `Persistence/ParallelSnapshot.cs:363` | G | `WorkerChecksum(w)` indexes `worker_manifests` by global w. |
| `Persistence/Runs/RunSweep.cs:40` | S (L) | Sweep spares runs pinned via `RunPins.In(fs)` — a process-static `ConditionalWeakTable` keyed by store identity, covering all replicas' lazy cold sources. D11 (no specific clause). |
| `Persistence/Snapshot.cs:487` | G | Serial restore refuses a parallel snapshot, quoting `p.Workers`. |

#### Server and runner

| site | class | note |
|---|---|---|
| `Arrow/ArrowExtensions.cs:330` | S | Sharded `PushArrow` → `ShardedTableInput.PushColumnBlocks` (+:397 public overload); decode closures run on pool threads, rows split across replicas by whole-row hash. D9. |
| `Connectors.Abstractions/ICheckpointStore.cs:42` | S | `IParallelCheckpointStore.SaveAsync/TryRestoreAsync(ParallelCircuit)` (+:46; impl :131/:139; called via RunnerProgram.cs:157,160 and ProgramRunner.cs:359,637). D11. |
| `Connectors.Abstractions/ICheckpointStore.cs:114` | G | `RecordedWorkersAsync`. |
| `Connectors.Abstractions/ICheckpointStore.cs:120` | G | `ReshardAsync(program)` to program's W. |
| `Connectors.Abstractions/ProgramRunner.cs:98` | S | One `TickJournal` (tick, connector, offset, clock) written by the driver (+:140, :644–687). D9/D11/D2. |
| `Connectors.Abstractions/ProgramRunner.cs:191` | G | `Workers => ParallelProgram?.Workers ?? 1`; reported W. |
| `Connectors.Abstractions/ProgramRunner.cs:200` | S (B) | `Progress` = `parallel.Circuit.Progress`: driver reads every replica's position (read by DbspNetEngine.cs:490). D10. |
| `Connectors.Abstractions/ProgramRunner.cs:409` | S | `RecoverAsync`: dispose all replicas, recompile, restore, replay. D10. |
| `Connectors.Abstractions/ProgramRunner.cs:487` | S | `AdvanceClock` writes `NOW()` into every replica (+:888, :932; RunnerProgram.cs:180). D8. |
| `Connectors.Abstractions/ProgramRunner.cs:493` | S | `Step()` drives all replicas from one thread (+:540, :807, :908; RunnerProgram.cs:174). D1/D2. |
| `Connectors.Abstractions/ProgramRunner.cs:1096` | S | Full write from `output.ViewTraces` = every replica's view trace (→ ViewArrow.cs:53). D9. |
| `Connectors.Abstractions/ProgramRunner.cs:1198` | S (B) | Profile report gets `Workers` + `CollectOperatorProfilePerWorker()` (every replica's operator stats; RunnerProgram.cs:197; consumed by `AppendWorkerBalance` :1444–1540). |
| `Connectors.Abstractions/ProgramRunner.cs:1306` | B | check: `workers > 1` → "operator times are summed over workers" (W-check). |
| `Connectors.Abstractions/RunnerProgram.cs:149` | S (L) | `IngestErrors => program.ErrorSink`: one sink fed by all replicas' ingest. Process-wide state, gathered. |
| `Connectors.Abstractions/RunnerProgram.cs:151` | L | `Dispose` releases this process's worker threads. |
| `Connectors.Abstractions/RunnerProgram.cs:164` | S | `ShardedInput`: driver pushes Arrow into `ShardedTableInput`, which splits into every replica's handle (+:224; callers ProgramRunner.cs:522,766,776). D9. |
| `Connectors.Abstractions/RunnerProgram.cs:184` | S | `ViewRowCounts` → `ParallelProgramOutput.RowCount`; first read runs a job on the workers (caller DbspNetEngine.cs:484 /stats). D9. |
| `Connectors.Abstractions/RunnerProgram.cs:254` | S | `ParallelOutput`: `CurrentView` = sum of W replica integrals, `LastDelta` gathered, `EnumerateView`, `ViewTraces` (+:258,260,262; callers ProgramRunner.cs:593,1029,1035,1053,1124). D9. |
| `Server/DbspNetEngine.cs:86` | B | `_workers` from ctor / `DbspNetSettings.Validate().Workers` (:65, `DBSPNET_WORKERS`); copied at :157. The configured W — cluster total or this process? |
| `Server/DbspNetEngine.cs:161` | G | `recorded != workers` (checkpoint pins W). |
| `Server/DbspNetEngine.cs:163` | G | check: `recorded > 1 && workers > 1` → reshard, else pin to recorded (W-check, 2 comparisons). |
| `Server/DbspNetEngine.cs:173` | G | `workers = recorded`. |
| `Server/DbspNetEngine.cs:182` | G | check: `workers > 1 && _broadcastMaxRows > 0` → read input row counts (W-check). |
| `Server/DbspNetEngine.cs:185` | G | check: `workers > 1` → choose broadcast joins (W-check). |
| `Server/DbspNetEngine.cs:201` | G | check: `workers > 1` → `TryCompileParallel` (W-check: "do we need exchanges at all"). |
| `Server/DbspNetEngine.cs:203` | B | `TryCompileParallel(…, workers, …)`: one int serves as partition modulus AND replicas built in this process. Seam-1 creation point. |
| `Server/DbspNetEngine.cs:268` | G | `checkpoint.ReshardAsync(parallel)` + log `parallel.Workers` (:270). |
| `Server/DbspNetEngine.cs:311` | L | Dispose previous program's W worker threads. |
| `Server/DbspNetEngine.cs:316` | G | `runner.Workers` → `DeployResult.Workers`. |
| `Server/DbspNetEngine.cs:491` | L | `ParallelCircuit.AbandonedWorkers` — process-wide static counter. |
| `Server/ProgramSpec.cs:62` | G | `DeployResult.Workers` ("replica count the program runs on"). |
| `Server/ProgramSpec.cs:92` | B | `EngineStats.Progress` (one `WorkerPosition` per worker) + `AbandonedWorkers` (L). |
