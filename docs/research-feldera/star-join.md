# Feldera's star join: what it is, what it requires

Answers `docs/research-shared-arrangements-delta-joins.md` §6 Q3. Read 2026-11-27 at Feldera
`78afc9077` (MIT): `sql-to-dbsp-compiler/.../visitors/outer/CreateStarJoins.java`,
`RemoveStarJoins.java`, `CircuitOptimizer.java`, `expansion/StarJoinDeltaExpansion.java`, and
`crates/dbsp/src/operator/dynamic/multijoin/star_join.rs`. Our words throughout; no code copied.
`docs/design-bounded-memory.md` §5.48.2 reached the same reading for the LEFT-join case.

## What it is

- **One n-ary inner join over a common key.** `DBSPStarJoinOperator` / `DBSPStarJoinIndexOperator`
  take k indexed inputs that all share **one key type and one key value per match**, plus one
  closure that builds the output from the k matched values.
- **The runtime is a delta join.** `dyn_star_join` builds, per input, a sharded integrated trace
  and a *delayed* copy of it, then one path per input i: Δᵢ × (delayed traces of inputs before i) ×
  (current traces of inputs after i). The paths are summed (`apply_n` merge). That is the
  telescoping rule in our §4 with the old/new versions mirrored: ours takes inputs before i at the
  new version, theirs at the old. Both are exact. `StarJoinDeltaExpansion` spells out the expansion:
  ΔA·B·C + A·ΔB·C + A·B·ΔC.
- **No intermediate join result is ever kept**: k input traces (plus their delayed views), nothing
  else.
- Each input can be **saturated** (`dyn_saturate`, `SaturatingCursor`): a missing key matches a
  stand-in NULL row. That is how the runtime could express LEFT semantics, but the compiler pass
  below only matches inner stream joins.

## What the compiler requires (`CreateStarJoins`)

It runs once, early, before incrementalization (`CircuitOptimizer` pass list, right after
`MergeSums`; disabled by program metadata `noStarJoins`, in which case `RemoveStarJoins` lowers star
joins back to binary trees). It finds maximal trees of `DBSPStreamJoinOperator` /
`DBSPStreamJoinIndexOperator` (a `MapIndex` right after a join counts as a join-index) where, for
each child join feeding its parent:

1. the child's output has **fan-out 1** (not shared with another consumer);
2. the child's **key type equals the parent's** key type; and
3. the key the child join-index emits is **the identity of its own input key** (checked by
   substituting "no expression" for the value fields and asking whether the key-to-key function
   reduces to the identity).

So every join in the tree joins on **the same key**: the classic "aggregates of one entity, joined
back by that entity's id" shape (`combineAggregateList` produces it), or k tables all keyed by one
id. A **snowflake**, where a fact joins dimension A on `a_id` and then dimension B on `b_id`, fails
condition 3 at the second join and stays a binary tree. It is **inner-only** (stream joins, not
left/outer joins) and does not reorder.

## What it means for us

- Feldera has **no general delta join**. It does not plan a fact-to-many-dimensions join on
  different keys as a delta join. On those shapes it keeps intermediate join traces exactly as we
  do (`BalancedJoins` only rebalances the binary tree).
- Interaction with `ShareIndexes`: none needed. Each star input is its own sharded trace, so the
  star needs no new arrangements. That is why it is always profitable, and why it is limited to one
  key.
- On ivm-bench batch-1 (Phase 0 census): **1 of 7** n-way inner regions is one-key
  (`fact_cash_transactions`, k = 3, 0.04 GiB of intermediates after the Phase 0 correction). The prize, `fact_holdings` and
  `trades_history`, consists of snowflakes on different keys, which Feldera also keeps as binary
  trees. A delta join there would go beyond Feldera parity.
