# Design: split the SQL front end into its own assembly

Status: **plan only, nothing built.** Measured against the tree at `088f3d5`.

The aim is to cut `DbspNet.Sql` into two assemblies: a SQL front end that does not reference the
DBSP runtime, and a compiler that lowers its plans to circuits. The motivation is reuse: a .NET
library roughly in Calcite's role that DbspNet and other projects could both build on. Phases 0–3
are a mechanical refactor worth doing on their own. Phase 4 is the part that would turn the result
into a general library, and it should wait until a second consumer exists.

## 0. TL;DR

- **About 22.7k lines in 41 files move**: `Parser/`, `TypeSystem/`, `Expressions/`, `Plan/` and
  `Optimizer/`. `Compiler/` (21.7k lines, 42 files) stays as `DbspNet.Sql`.
- **Ten coupling points tie the front end to the runtime or the compiler** (§4). Every one has a
  local fix, so the first phase is untangling them in place, before creating any new project.
- **Two landmines** (§5). Moving `Utf8String` and the other cell types to a new assembly changes
  the circuit fingerprint persisted in snapshots, because generic type arguments in
  `Type.FullName` carry assembly names. And `SqlCellHash` must keep hashing exactly as the runtime
  does, so it moves to the compiler side rather than staying in the front end.
- **The stream-release attribute becomes unnecessary, not broken.** `StreamRelease` already treats
  types in any assembly that does not reference `DbspNet.Core` as unable to hold a stream (§5.3).
- **Namespaces stay as they are** in phases 0–3. Renaming them for a reusable library is a phase 4
  decision.

## 1. Why now

`docs/design-layering-review.md` §1 called `DbspNet.Sql` "four layers in a trench coat": parser,
resolver and plan, optimizer, and two compilers in one 36k-line assembly. Its §7 noted that
`TypeSystem` was trivially extractable, but withdrew the extraction as churn "until §1's
decomposition is actually on the table". A reusable front end puts it on the table.

There is a second reason that has nothing to do with reuse. Today nothing in the build stops the
optimizer from calling into the compiler, and two places already do (§4, items 7 and 8). An assembly
boundary turns that rule from a convention into a compile error.

## 2. Background: what a shared, Calcite-like library would need

This section records the reasoning behind the split, so later phases can be judged against it.

### 2.1 What DbspNet already has that carries over

| Area | Lines | Files that reference the runtime or the compiler |
|:--|--:|--:|
| Parser | 3.7k | 0 |
| Expressions | 7.0k | 3 (helpers on the typed expression compiler, which is moving too) |
| Type system | 1.2k | 2 |
| Logical plan + resolver | 7.7k | 3 |
| Optimizer | 3.1k | 2 |
| Compiler (plan to circuit) | 21.7k | 30, by design |

The front end touches the runtime and the compiler in only a handful of places (§4 lists them).
Most of what people reuse Calcite for, a parser, a validator, a relational algebra and a set of
rewrite rules, already exists here in a form close to separable.

### 2.2 What doesn't carry over as-is

- **The plan language is shaped by DBSP.** There is a `TopKPlan` but no standalone Sort, no Values
  node and no Correlate (lateral join). The window operators are barriers the optimizer never
  pushes across. A traditional engine needs the missing nodes. DbspNet would then reject or rewrite
  the ones it cannot maintain incrementally.
- **Some soundness checks assume Z-set semantics.** Rows in DBSP carry weights that can be negative.
  `Optimizer/PlanWeightPositivity.cs` and the linearity gates on aggregate narrowing
  (`NarrowAggregateInput`, `NonLinearNarrowingMode`) exist because some rewrites are valid only
  while weights stay positive. A shared rule library needs each engine to declare which semantic
  properties it guarantees, so a rule knows whether it may fire.
- **There is no rule framework.** `PlanOptimizer` is hand-written switch passes run to a fixpoint.
  That suits one engine. Several engines want declarative rules and rule sets each can configure.
- **There is no cost model, no statistics and no physical properties** such as ordering and
  distribution. A traditional engine needs all three, and its cost model counts rows. DbspNet needs
  a different cost model, one that ranks plans by retained state (`docs/research-calcite-rules.md`
  §2).
- **Function binding and code generation are fused.** `IScalarFunction`
  (`Expressions/ScalarFunctionRegistry.cs`) carries both `Resolve`, the type rule, and
  `BuildStructural`/`BuildTyped`, which emit LINQ expression trees. Another engine would want the
  signatures without DbspNet's code generation.

### 2.3 The layers

1. **SQL front end:** parser, dialect handling, name resolution, type system, catalog interfaces.
   Fully shared.
2. **Logical algebra and rule machinery**, plus rewrites that don't depend on the engine: filter
   pushdown, projection merging, constant folding, decorrelation, CSE. Shared, with soundness gated
   on the semantic properties each engine declares.
3. **Cost model and physical planning.** Pluggable, because a batch engine counts rows while
   DbspNet counts retained state.
4. **Lowering to an engine.** Always engine-specific. DbspNet's `PlanToCircuit` and
   `TypedPlanCompiler` live here.

Calcite is built the same way: a shared core, with costs, physical traits ("conventions") and code
generation plugged in per engine. Most of what Calcite's users actually reuse is layers 1 and 2.

### 2.4 One codebase or two?

One codebase for layers 1 and 2. But don't build a general framework before a second engine needs
it. Much of Calcite's notorious complexity is the cost of abstractions built for every possible
consumer. A real second engine pushes the design in a concrete direction; guessing at generality now
would slow DbspNet's own optimizer work.

That is why this plan stops at phase 3, which is cheap and keeps the option open: the front end in
its own assembly, still in this repo, with the project reference enforcing the boundary. Publish it
as a separate package (beside `Clast.DatabaseDecimal`, say) only once a second consumer exists.

### 2.5 Substrait

[Substrait](https://substrait.io) is an open, cross-language specification for relational query
plans. DuckDB, DataFusion and Calcite (through `substrait-java`) can read or write it. A logical plan
that converts to and from Substrait could exchange plans with those systems. Its catalog of node
types is also a useful checklist for what a traditional engine's plan language needs (§2.2). This is
a phase 4 consideration; nothing in phases 0–3 depends on it.

## 3. Scope

**Moves to the new assembly** (provisional name `DbspNet.Sql.Frontend`, §7):

| Folder | Files | Lines | Notes |
|:--|--:|--:|:--|
| `Parser/` (incl. `Ast/`) | 5 | 3,651 | No dependencies on DbspNet |
| `TypeSystem/` | 9 | 1,230 | Except `SqlCellHash.cs`, which moves to the compiler (§4, item 3) |
| `Expressions/` | 12 | 7,022 | Includes the two expression compilers; they don't use the runtime (§6.4) |
| `Plan/` | 7 | 7,728 | `StreamFree.cs` is deleted (§5.3) |
| `Optimizer/` | 8 | 3,102 | |

**Stays in `DbspNet.Sql`:** `Compiler/`, plus `SqlCellHash.cs` and the moved compiler-side pieces
named in §4.

**Dependencies after the split:**

```
DbspNet.Sql.Frontend   → Clast.DatabaseDecimal, System.IO.Hashing (if still needed)
DbspNet.Core           → (unchanged)
DbspNet.Sql            → DbspNet.Sql.Frontend, DbspNet.Core
Arrow, Persistence, Connectors, Server, Benchmarks, Tests → DbspNet.Sql (front end arrives transitively)
```

The rule to enforce: **`DbspNet.Sql.Frontend` references no `DbspNet.*` assembly.**

## 4. Coupling inventory

These are every reference from the five moving folders to `DbspNet.Core` or `DbspNet.Sql.Compiler`
that is code rather than a doc comment. File and line numbers are as of `088f3d5`.

| # | Where | What it uses | Fix |
|--:|:--|:--|:--|
| 1 | `TypeSystem/Utf8String.cs:26,30` | Implements `DbspNet.Core.Collections.IManagedSize` so the runtime's state-size estimator can measure VARCHAR cells | §4.1 |
| 2 | `Plan/StreamFree.cs:8` | Applies the runtime's internal `StreamFreeNamespaceAttribute` to `DbspNet.Sql.Plan` | Delete it; §5.3 |
| 3 | `TypeSystem/SqlCellHash.cs:5,32,43–58,76,83` | `StructuralRowHash.Cell` and `NullSeed` from Core, partly through reflection | Move the file to `Compiler/`; its only callers are `TypedPlanCompiler` and `TypedRowEmitter` |
| 4 | `Plan/LogicalPlan.cs:4`, `Plan/Resolver.cs:6`, `Optimizer/RankTopK.cs:4` | `RankFunction` (declared in Core's `PartitionedTopKOp.cs:15`) and `OffsetKind` (`PartitionedOffsetOp.cs:10`) | §4.2 |
| 5 | `Plan/Resolver.cs:1908` | `ExpressionCompiler.CompileScalar` to evaluate a column's constant DEFAULT at resolve time | None while `Expressions/` moves too. Phase 4 replaces it with a constant folder (§6.4) |
| 6 | `Expressions/JsonExtractStringFunction.cs:50`, `StrptimeFunction.cs:35`, `TypedBuiltinScalarFunctions.cs` | `TypedExpressionCompiler` helpers | None: same folder, moves together |
| 7 | `Optimizer/RankTopK.cs:194` | `PlanToCircuit.CountReferences` (`Compiler/PlanToCircuit.cs:2068`) | Move `CountReferences` into the front end as a plan utility (`Plan/PlanReferences.cs`); `PlanToCircuit` calls it there |
| 8 | `Optimizer/PlanColumnLiveness.cs:43` | `ProgramView`, a `record (string ViewName, LogicalPlan Query, bool IsOutput)` declared in `Compiler/CompiledProgram.cs:70` | Move the record into `Plan/`. It's a plan-level concept and has no compiler dependency |
| 9 | `PlanColumnLiveness.cs:5`, `RankTopK.cs:5` | `using DbspNet.Sql.Compiler;` | Removed once items 7 and 8 are fixed |
| 10 | Two `<see cref>` doc comments naming compiler types | Doc comments only | Change them to `<c>`. Doc-file generation is off, so they don't break the build today, but they would point at a type the front end can no longer see |

### 4.1 `Utf8String` and `IManagedSize`

Core's `ManagedSize.Value` (`DbspNet.Core/Collections/IManagedSize.cs`) switches on a cell's runtime
type, and `IManagedSize` is how a cell type it can't name reports its size. It is used for the
bounded-memory state accounting, sampled through `MeanRow` (32 rows), so it is not on a hot path.
`Utf8String` is the only implementation outside Core.

Options:

- **(Recommended) A registration hook in Core.** Add something like
  `ManagedSize.RegisterExternal(Type, Func<object, int>)`, consulted in the default arm of the
  switch. `DbspNet.Sql`, which references both assemblies, registers `Utf8String` from a module
  initializer. `Utf8String` keeps a public `ManagedBytes` property and loses the interface.
- **A tiny leaf assembly** holding `IManagedSize`, referenced by both Core and the front end. Clean
  and cost-free at runtime, but it makes a reusable library carry a DbspNet-specific dependency.
- **Do nothing.** VARCHAR cells fall back to the flat 24-byte estimate. Rejected: it silently skews
  bounded-memory accounting on string-heavy state.

### 4.2 `RankFunction` and `OffsetKind`

The plan records use the runtime's enums directly. Core can't reference the front end, so the fix is
plan-level enums in the front end (`Plan/` already declares `AggregateKind` this way), with a
one-line mapping in the compiler where it builds `PartitionedTopKOp` and `PartitionedOffsetOp`. Give
the new enums the same members and order, so the mapping is a cast guarded by a test asserting the
members match.

## 5. Landmines

### 5.1 The circuit fingerprint

`Persistence/SnapshotManifest.cs:116` (`ComputeCircuitFingerprint`) hashes each operator's
`Type.FullName`. For a generic type, `FullName` includes each type argument's **assembly-qualified**
name. So a typed operator over `Utf8String`, `Date32` or another front-end cell type currently hashes
`…, DbspNet.Sql, Version=…`. After the move it hashes `…, DbspNet.Sql.Frontend, …`, so every existing
snapshot of such a circuit fails its fingerprint check on restore. `TypedRowEmitter.cs:204` builds
emitted row-type names from column `FullName`s the same way. `Nullable<Date32>` is generic too, so it
picks up the assembly name.

Decide in phase 0 which fix to take (§7, decision 3):

- **(Recommended) Make the fingerprint independent of assembly names.** Hash a normalized type name
  with assembly qualifiers stripped, and accept the old form on read through the existing
  `IFingerprintAlias` / `useAliases` compatibility path, so snapshots written before the change still
  restore. This also protects against any future assembly move.
- **Accept the break**, bump the snapshot format version, and say so in the commit. Reasonable if
  nobody holds snapshots that must survive. Check the ivm-bench machines first.

Whichever is chosen, phase 0 records fingerprints for a fixed set of circuits so phase 2 can prove
the outcome is the intended one.

### 5.2 Hash agreement

`SqlCellHash` must produce exactly the hashes `StructuralRowHash` does. The typed and structural
paths have to agree for exchange partitioning and for the rows they share. That is why item 3 in §4
moves it to the compiler, beside the code that needs the agreement, instead of copying the hash into
the front end.

### 5.3 Stream release

`DbspNet.Core/Circuit/StreamRelease.cs:457` already rules that a type from an assembly that does not
reference Core can reach a stream only through its generic type arguments (`SeesStreams`, line 398).
After the split, the front end is such an assembly, so its plan types are covered without the
attribute, and `Plan/StreamFree.cs` can be deleted. The current attribute also covers only
`DbspNet.Sql.Plan`, so this widens coverage to the whole front end, which is correct: none of it can
name a stream.

Verify, don't assume. Run the stream-release tests with the attribute removed. Also check that no
front-end type holds `object`-typed or delegate-typed fields that reach compiled closures. The walk
treats those conservatively, but the assembly rule skips the walk entirely.

### 5.4 Internals

The moving folders declare about 242 `internal` members, and the compiler, Persistence, Connectors,
Benchmarks (for example `CalciteRuleCensus`) and Tests use them. Phase 2 gives the front end the same
`InternalsVisibleTo` list `DbspNet.Sql` has now, plus `DbspNet.Sql` itself. This changes no
visibility rules. Settling the front end's real public surface is a phase 4 job, and it matters only
once there is an outside consumer. `docs/design-layering-review.md` §2 explains why blanket
`InternalsVisibleTo` is not a real boundary.

### 5.5 Reflection

`TypedPlanCompiler` finds builder methods by reflection (see the memory note on typed-compiler
reflection), and `SqlCellHash` reflects on `StructuralRowHash.Cell`. Both look up methods through
`typeof(...)` and `nameof`, not type-name strings. A grep for `Type.GetType("` and `Assembly.Load`
found nothing that resolves a type by name, so an assembly move shouldn't break them. The full test
suite in phase 2 confirms it.

### 5.6 Build hygiene

Incremental builds of `Sql.dll` have been unreliable before. Do a clean rebuild before trusting any
test run in phases 1–3, and especially before any mutation check.

## 6. Plan

Each phase leaves the build green, the full test suite passing, and no behavior change. Commit each
phase, and inside phase 1 commit each coupling fix separately.

### 6.0 Phase 0: baseline

1. Clean build, full test run. Record the pass count.
2. Record circuit fingerprints for a fixed corpus: the Nexmark queries that compile, the fraud view,
   plus one typed circuit with VARCHAR and nullable DATE columns. Add this as a test that pins
   either "unchanged" or "changed exactly as intended", depending on §5.1.
3. Take decision 3 in §7 (the fingerprint).

### 6.1 Phase 1: untangle in place

Still one assembly. Fix §4 items 1–4 and 7–10 in the current tree:

1. Move `SqlCellHash.cs` to `Compiler/` (item 3).
2. Add plan-level `RankFunction` and `OffsetKind` with the compiler-side mapping and the
   member-match test (item 4, §4.2).
3. Move `CountReferences` into `Plan/PlanReferences.cs` (item 7), and `ProgramView` into `Plan/`
   (item 8). Drop the `using DbspNet.Sql.Compiler;` lines (item 9).
4. Add the `ManagedSize` registration hook and register `Utf8String` (item 1, §4.1).
5. Rewrite the two doc-comment crefs (item 10).
6. If §5.1 chose normalization, land the fingerprint change here, with its compatibility read path,
   while it can still be tested against the old assembly layout.

**Done when** this command over the five folders prints nothing except
`Plan/StreamFree.cs`:

```
grep -rlE "DbspNet\.Core|DbspNet\.Sql\.Compiler|PlanToCircuit|TypedPlanCompiler|ProgramView" \
  src/DbspNet.Sql/{Parser,TypeSystem,Expressions,Plan,Optimizer}
```

(`ProgramView` will legitimately reappear in `Plan/` after step 3; exclude its own file.)

### 6.2 Phase 2: create the assembly

1. Add `src/DbspNet.Sql.Frontend/DbspNet.Sql.Frontend.csproj`, referencing `Clast.DatabaseDecimal`
   and whatever else the moved files actually need, with the `InternalsVisibleTo` list from §5.4.
   Add it to `dbspnet.slnx`.
2. `git mv` the five folders. Keep the namespaces (`DbspNet.Sql.Parser`, `DbspNet.Sql.Plan`, …). An
   assembly needn't match its namespaces, and keeping them means no `using` churn across the repo.
3. `DbspNet.Sql` references `DbspNet.Sql.Frontend`. Delete `Plan/StreamFree.cs` (§5.3).
4. Clean rebuild, full tests. Pass count must equal phase 0's. Fingerprint test must show the outcome
   chosen in §5.1.
5. Run a short benchmark sanity check (`nexmark` q4 W=1, the fraud view) to confirm no regression.
   None is expected: the code is identical and the JIT doesn't care which assembly a method is in.
   Cross-assembly inlining of small members, such as `Utf8String`'s comparers, works normally.

### 6.3 Phase 3: enforce the boundary

1. Add a test asserting `typeof(LogicalPlan).Assembly.GetReferencedAssemblies()` contains no name
   starting with `DbspNet.`. The project reference already makes a violation fail to compile. The
   test guards against someone adding a reference to make one compile.
2. Update `docs/design-layering-review.md` §1's assembly table and §7's note, and the front end's
   class comments (for example `PlanOptimizer`'s header, which also has stale claims about
   `Compile` not invoking it).

### 6.4 Phase 4: toward a reusable library (deferred; gated on a second consumer)

Not part of this plan's commitment. Listed so phases 0–3 don't close these doors:

- **Separate binding from code generation.** Split `IScalarFunction` into a signature/type rule
  (front end) and an implementation that emits expression trees (compiler or engine). Move
  `ExpressionCompiler` and `TypedExpressionCompiler` out of the front end. Replace the resolver's
  DEFAULT evaluation (§4, item 5) with a front-end constant folder, which is also the missing
  `REDUCE_EXPRESSIONS` rule (35 sites in `docs/calcite-rule-census.md`).
- **Engine semantics as a declared contract** (§2.2): Z-set vs bag semantics, which node types an
  engine supports, and whether weights can be negative, consulted by the rules.
- **A rule framework** to replace the hand-written passes, and a pluggable cost model (§2.3, layer 3).
- **The missing traditional nodes:** Sort, Values, Correlate.
- **Substrait conversion** (§2.5).
- **Naming and packaging:** namespaces, package name, a real public surface in place of
  `InternalsVisibleTo`.

## 7. Decisions to take

1. **Assembly name.** `DbspNet.Sql.Frontend` is provisional and honest about where it lives today. A
   `Clast.*` name signals reuse but is premature before phase 4. Recommendation: the provisional
   name; rename at packaging time.
2. **Namespaces.** Unchanged through phase 3 (§6.2, step 2).
3. **The fingerprint** (§5.1). Recommendation: normalize, with the alias read path.
4. **`IManagedSize`** (§4.1). Recommendation: the registration hook.
5. **Whether `Expressions/` moves whole.** Recommendation: yes for phase 2. It has no runtime
   dependency, and the resolver needs it until phase 4 adds a constant folder.

## 8. Non-goals

- No change to optimizer behavior, plan shapes, or the compiler's output.
- No new public API, and no change to who can see what (§5.4).
- No splitting of `Compiler/` itself (the typed and structural paths). That is a separate question
  (`docs/design-layering-review.md` §6).
