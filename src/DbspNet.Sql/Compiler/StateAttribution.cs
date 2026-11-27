// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Diagnostics;
using System.Globalization;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Text;
using DbspNet.Core.Circuit;
using DbspNet.Sql.Optimizer;
using DbspNet.Sql.Plan;
using JoinType = DbspNet.Sql.Parser.Ast.JoinType;

namespace DbspNet.Sql.Compiler;

/// <summary>
/// Measurement-only state census for docs/research-shared-arrangements-delta-joins.md §5 Phase 0:
/// where a compiled program's retained state lives (input arrangement / intermediate join trace /
/// aggregate / …, per view), how much of it is the same relation arranged by the same key more than
/// once, and the program's join shapes (n-way inner regions, delta-join-free sites, blockers).
/// </summary>
/// <remarks>
/// Off unless <c>DBSPNET_STATE_ATTRIBUTION=1</c>: then <see cref="PlanToCircuit"/> tags every
/// operator with the plan node it compiled and keeps each view's optimized plan, and
/// <see cref="Report(RootCircuit)"/> (called by the batch profiler) walks the state. With it unset
/// the compile path is a static-readonly check per plan node and nothing is recorded.
/// </remarks>
internal static class StateAttribution
{
    internal static readonly bool Enabled =
        Environment.GetEnvironmentVariable("DBSPNET_STATE_ATTRIBUTION") is "1" or "true" or "TRUE";

    /// <summary>Capture view plans without the env var (the rule census compiles a spec without
    /// running it). Thread-static: set around one compile.</summary>
    [ThreadStatic]
    internal static bool ForceCapture;

    internal static bool Tagging => Enabled || ForceCapture;

    internal static bool Capturing => Enabled || ForceCapture;

    internal sealed record CapturedView(string Name, LogicalPlan Plan, bool Inline);

    private static readonly ConditionalWeakTable<RootCircuit, List<CapturedView>> Captures = new();

    internal static void Attach(RootCircuit circuit, List<CapturedView> views) => Captures.AddOrUpdate(circuit, views);

    internal static IReadOnlyList<CapturedView>? ViewsOf(RootCircuit circuit) =>
        Captures.TryGetValue(circuit, out var v) ? v : null;

    internal const string InputArrangement = "input arrangement";
    internal const string IntermediateJoin = "intermediate join trace";

    // ---------------------------------------------------------------- program model

    /// <summary>Relation identity across the whole program: structurally-equal subtrees of any view
    /// intern to one instance (<see cref="PlanCse"/>'s comparer), numbered R0, R1, ….</summary>
    internal sealed class Model
    {
        private readonly Dictionary<LogicalPlan, LogicalPlan> _interner = PlanCse.NewInterner();
        private readonly Dictionary<LogicalPlan, LogicalPlan> _memo = new(ReferenceEqualityComparer.Instance);
        private readonly Dictionary<LogicalPlan, int> _ids = new(ReferenceEqualityComparer.Instance);

        public Model(IEnumerable<CapturedView> views)
        {
            foreach (var v in views)
            {
                (v.Inline ? Inline : Views)[v.Name] = v.Plan;
            }
        }

        public Dictionary<string, LogicalPlan> Inline { get; } = new(StringComparer.Ordinal);

        public Dictionary<string, LogicalPlan> Views { get; } = new(StringComparer.Ordinal);

        public string Id(LogicalPlan plan)
        {
            if (!_memo.TryGetValue(plan, out var canonical))
            {
                canonical = PlanCse.Canonicalize(plan, _interner);
                _memo[plan] = canonical;
            }

            if (!_ids.TryGetValue(canonical, out var n))
            {
                n = _ids.Count;
                _ids[canonical] = n;
            }

            return "R" + n.ToString(CultureInfo.InvariantCulture);
        }

        /// <summary>Strips projections, filters, temporal filters, inlined views and CTE scans
        /// (what a lifted filter / widened index would share through), mapping
        /// <paramref name="cols"/> through each projection; null cols once a key is computed.</summary>
        public (LogicalPlan Base, int[]? Cols) Strip(LogicalPlan p, int[]? cols)
        {
            for (var guard = 0; guard < 10_000; guard++)
            {
                switch (p)
                {
                    case ProjectPlan pr:
                        if (cols is not null)
                        {
                            var mapped = new int[cols.Length];
                            var ok = true;
                            for (var i = 0; i < cols.Length && ok; i++)
                            {
                                if (cols[i] < pr.Projections.Count && pr.Projections[cols[i]].Expression is ResolvedColumn rc)
                                {
                                    mapped[i] = rc.Index;
                                }
                                else
                                {
                                    ok = false;
                                }
                            }

                            cols = ok ? mapped : null;
                        }

                        p = pr.Input;
                        continue;
                    case FilterPlan f:
                        p = f.Input;
                        continue;
                    case TemporalFilterPlan tf:
                        p = tf.Input;
                        continue;
                    case ScanPlan s when Inline.TryGetValue(s.TableName, out var inlined):
                        p = inlined;
                        continue;
                    case CteScanPlan c:
                        p = c.Cte.Plan;
                        continue;
                    default:
                        return (p, cols);
                }
            }

            return (p, cols);
        }

        /// <summary>A side whose base is a join is an intermediate join result; anything else
        /// (a table, a view, an aggregate) is an input arrangement.</summary>
        public string RoleOf(LogicalPlan side) => Strip(side, null).Base is JoinPlan ? IntermediateJoin : InputArrangement;

        /// <summary>The side reads a (non-inlined) view whose own top is a join: an input here, but
        /// a join result one view up — what a cross-view delta join would flatten through.</summary>
        public bool OverJoinView(LogicalPlan side) =>
            Strip(side, null).Base is ScanPlan s && Views.TryGetValue(s.TableName, out var v) && Strip(v, null).Base is JoinPlan;

        public string Describe(LogicalPlan p, int depth = 0)
        {
            var (b, _) = Strip(p, null);
            if (depth > 2)
            {
                return "…";
            }

            var text = b switch
            {
                ScanPlan s => (Views.ContainsKey(s.TableName) ? "view " : "") + s.TableName,
                JoinPlan j => $"[{Describe(j.Left, depth + 1)} {JoinGlyph(j.JoinType)} {Describe(j.Right, depth + 1)}]",
                AggregatePlan a => $"agg({Describe(a.Input, depth + 1)})",
                SemiJoinPlan sj => $"{(sj.IsAnti ? "anti" : "semi")}({Describe(sj.Input, depth + 1)})",
                _ => b.GetType().Name.Replace("Plan", "", StringComparison.Ordinal)
                     + (Children(b).FirstOrDefault() is { } c ? $"({Describe(c, depth + 1)})" : ""),
            };
            return text.Length > 110 ? text[..107] + "…" : text;
        }
    }

    private static string JoinGlyph(JoinType t) => t switch
    {
        JoinType.Inner => "⋈",
        JoinType.LeftOuter => "⟕",
        JoinType.RightOuter => "⟖",
        JoinType.FullOuter => "⟗",
        _ => t.ToString(),
    };

    /// <summary>Every child plan of a node (CTE bodies included), by reflection over its
    /// LogicalPlan-typed properties so new node kinds are not silently skipped.</summary>
    internal static IEnumerable<LogicalPlan> Children(LogicalPlan p)
    {
        if (p is CteScanPlan c)
        {
            yield return c.Cte.Plan;
            yield break;
        }

        foreach (var prop in p.GetType().GetProperties(BindingFlags.Instance | BindingFlags.Public))
        {
            if (typeof(LogicalPlan).IsAssignableFrom(prop.PropertyType))
            {
                if (prop.GetValue(p) is LogicalPlan child)
                {
                    yield return child;
                }
            }
            else if (typeof(IEnumerable<LogicalPlan>).IsAssignableFrom(prop.PropertyType)
                     && prop.GetValue(p) is IEnumerable<LogicalPlan> list)
            {
                foreach (var child in list)
                {
                    yield return child;
                }
            }
        }
    }

    // ---------------------------------------------------------------- arrangement sites (static)

    /// <summary>One side of one join as the compiler arranges it: the relation (exact, and with
    /// filters/projections stripped) and the key columns.</summary>
    internal sealed record ArrangementSite(
        string View, LogicalPlan Join, string Side, LogicalPlan Relation, string Role,
        string ExactId, string ExactKey, string BaseId, string? BaseKey, JoinType? JoinType, bool OverJoinView);

    private static string KeyText(int[] cols) => string.Join(",", cols);

    private static string KeyText(IEnumerable<int> cols) => string.Join(",", cols.Order());

    internal static IEnumerable<ArrangementSite> SitesOf(Model m, string view, LogicalPlan node)
    {
        switch (node)
        {
            case JoinPlan j:
            {
                var left = j.EquiKeys.Select(k => k.LeftIndex).ToArray();
                var right = j.EquiKeys.Select(k => k.RightIndex).ToArray();
                yield return Site(m, view, j, "left", j.Left, left, j.JoinType);
                yield return Site(m, view, j, "right", j.Right, right, j.JoinType);
                break;
            }

            case SemiJoinPlan sj:
            {
                var outer = sj.EquiKeys.Select(k => k.OuterKey is ResolvedColumn rc ? rc.Index : -1).ToArray();
                var inner = sj.EquiKeys.Select(k => k.InnerColumnIndex).ToArray();
                if (outer.All(i => i >= 0))
                {
                    yield return Site(m, view, sj, "left", sj.Input, outer, null);
                }

                yield return Site(m, view, sj, "right", sj.Subquery, inner, null);
                break;
            }
        }
    }

    private static ArrangementSite Site(Model m, string view, LogicalPlan join, string side, LogicalPlan rel, int[] cols, JoinType? type)
    {
        var (b, baseCols) = m.Strip(rel, cols);
        return new ArrangementSite(
            view, join, side, rel, m.RoleOf(rel), m.Id(rel), KeyText(cols), m.Id(b),
            baseCols is null ? null : KeyText(baseCols), type, m.OverJoinView(rel));
    }

    /// <summary>Every plan node of each non-inlined view, inlined views expanded in place (as the
    /// compiler compiles them), each node once per view by reference.</summary>
    internal static IEnumerable<(string View, LogicalPlan Node)> Nodes(Model m)
    {
        foreach (var (view, plan) in m.Views)
        {
            var seen = new HashSet<LogicalPlan>(ReferenceEqualityComparer.Instance);
            var stack = new Stack<LogicalPlan>();
            stack.Push(plan);
            while (stack.Count > 0)
            {
                var p = stack.Pop();
                if (!seen.Add(p))
                {
                    continue;
                }

                yield return (view, p);
                if (p is ScanPlan s && m.Inline.TryGetValue(s.TableName, out var inlined))
                {
                    stack.Push(inlined);
                }

                foreach (var c in Children(p))
                {
                    stack.Push(c);
                }
            }
        }
    }

    // ---------------------------------------------------------------- the runtime report

    private sealed record PartRow(
        int Op, string OpName, string View, string Role, string Part, long Bytes, long Rows,
        ArrangementSite? Site, long Objects = 0, IReadOnlyList<TypeShare>? Types = null);

    /// <summary>The state attribution section of the batch profile, or null when the program was
    /// not compiled with attribution on.</summary>
    internal static string? Report(RootCircuit circuit)
    {
        if (ViewsOf(circuit) is not { } views)
        {
            return null;
        }

        var sb = new StringBuilder();
        var m = new Model(views);
        sb.AppendLine();
        sb.AppendLine("===== STATE ATTRIBUTION (DBSPNET_STATE_ATTRIBUTION) =====");

        GC.Collect(2, GCCollectionMode.Forced, blocking: true, compacting: true);
        GC.WaitForPendingFinalizers();
        GC.Collect(2, GCCollectionMode.Forced, blocking: true, compacting: true);
        var info = GC.GetGCMemoryInfo();
        var live = info.HeapSizeBytes - info.FragmentedBytes;

        var sw = Stopwatch.StartNew();
        var footprints = circuit.CollectStateFootprint(byType: true);
        sw.Stop();

        var rows = new List<PartRow>();
        var ops = circuit.Operators;
        foreach (var fp in footprints)
        {
            var tag = circuit.OperatorTag(fp.Index);
            var view = fp.Label ?? "(unlabeled)";
            foreach (var part in fp.Parts)
            {
                var (role, site) = Classify(m, view, fp, tag, part.Part);
                rows.Add(new PartRow(fp.Index, fp.Name, view, role, part.Part, part.Bytes, part.Rows, site, part.Objects, part.Types));
            }
        }

        var total = rows.Sum(r => r.Bytes);
        sb.AppendLine(Inv($"live managed heap after a compacting full GC {Gib(live)} GiB; operator state walked {Gib(total)} GiB ({Pct(total, live)} of live) in {footprints.Count} stateful operators, {sw.Elapsed.TotalSeconds:F1} s"));
        sb.AppendLine("bytes = runtime object sizes (MethodTable base + components) over each operator field's object graph, first visitor wins");

        sb.AppendLine();
        sb.AppendLine("-- by role (program) --");
        foreach (var g in rows.GroupBy(r => r.Role).OrderByDescending(g => g.Sum(r => r.Bytes)))
        {
            var b = g.Sum(r => r.Bytes);
            var rowCount = g.Where(r => r.Rows >= 0).Sum(r => r.Rows);
            sb.AppendLine(Inv($"  {g.Key,-26} {Gib(b),8} GiB ({Pct(b, total),6})  parts {g.Count(),4}  entries {rowCount,14:N0}"));
        }

        sb.AppendLine();
        sb.AppendLine("-- by view (top 25 by bytes; GiB by role) --");
        var roleOrder = rows.GroupBy(r => r.Role).OrderByDescending(g => g.Sum(r => r.Bytes)).Select(g => g.Key).Take(6).ToList();
        sb.AppendLine("  " + "view".PadRight(44) + "   total  " + string.Join("  ", roleOrder.Select(r => Abbrev(r).PadLeft(8))));
        foreach (var g in rows.GroupBy(r => r.View).OrderByDescending(g => g.Sum(r => r.Bytes)).Take(25))
        {
            var cells = roleOrder.Select(role => Gib(g.Where(r => r.Role == role).Sum(r => r.Bytes)).PadLeft(8));
            sb.AppendLine(Inv($"  {Trunc(g.Key, 44),-44} {Gib(g.Sum(r => r.Bytes)),7}  {string.Join("  ", cells)}"));
        }

        sb.AppendLine();
        sb.AppendLine("-- top 40 parts --");
        foreach (var r in rows.OrderByDescending(r => r.Bytes).Take(40))
        {
            var rel = r.Site is { } s ? $"{s.ExactId} key({s.ExactKey}) {m.Describe(s.Relation)}" : "";
            sb.AppendLine(Inv($"  [{r.Op,4}] {Gib(r.Bytes),7} GiB  {r.Rows,12:N0} rows {r.Objects,12:N0} objs  {Trunc(r.OpName, 22),-22} {Trunc(r.Part, 14),-14} {Abbrev(r.Role),-8} {Trunc(r.View, 34),-34} {rel}"));
        }

        AppendTypeBreakdown(sb, rows, total);
        AppendDuplicates(sb, m, rows, total, exact: true);
        AppendDuplicates(sb, m, rows, total, exact: false);

        sb.AppendLine();
        sb.Append(JoinShapeCensus(m, circuit, maxExamples: 12));
        AppendRegionPricing(sb, m, circuit, rows, total);
        AppendCrossViewCse(sb, m, circuit, rows, total);
        sb.AppendLine("===== END STATE ATTRIBUTION =====");
        return sb.ToString();
    }

    // What the objects per entry are, by role and for the largest intermediate join traces. First
    // visitor wins, so a type counted under a downstream trace is held by that trace alone: boxed
    // cells and strings there are copies (or values computed by the join), not shared references.
    private static void AppendTypeBreakdown(StringBuilder sb, List<PartRow> rows, long total)
    {
        sb.AppendLine();
        sb.AppendLine("-- by runtime type, per role (objs/entry over parts that report entries) --");
        foreach (var g in rows.GroupBy(r => r.Role).OrderByDescending(g => g.Sum(r => r.Bytes)).Take(5))
        {
            var bytes = g.Sum(r => r.Bytes);
            var counted = g.Where(r => r.Rows > 0).ToList();
            var entries = counted.Sum(r => r.Rows);
            var objs = counted.Sum(r => r.Objects);
            sb.AppendLine(Inv($"  {g.Key} — {Gib(bytes)} GiB, {PerEntry(objs, entries)} objs/entry, {PerEntry(counted.Sum(r => r.Bytes), entries)} B/entry"));
            AppendTypes(sb, g.SelectMany(r => r.Types ?? []), counted.SelectMany(r => r.Types ?? []), entries, bytes, 10);
        }

        sb.AppendLine();
        sb.AppendLine("-- largest intermediate join traces, by runtime type --");
        foreach (var r in rows.Where(r => r.Role == IntermediateJoin).OrderByDescending(r => r.Bytes).Take(8))
        {
            sb.AppendLine(Inv($"  [{r.Op,4}] {Trunc(r.View, 34)} {r.OpName}.{r.Part}: {Gib(r.Bytes)} GiB ({Pct(r.Bytes, total)}), {r.Rows:N0} entries, {PerEntry(r.Objects, r.Rows)} objs/entry, {PerEntry(r.Bytes, r.Rows)} B/entry"));
            AppendTypes(sb, r.Types ?? [], r.Rows > 0 ? r.Types ?? [] : [], r.Rows, r.Bytes, 8);
        }
    }

    private static void AppendTypes(StringBuilder sb, IEnumerable<TypeShare> all, IEnumerable<TypeShare> counted, long entries, long bytes, int top)
    {
        var perEntry = counted.GroupBy(t => t.Type).ToDictionary(g => g.Key, g => g.Sum(t => t.Objects), StringComparer.Ordinal);
        foreach (var t in all.GroupBy(t => t.Type)
                     .Select(g => (Type: g.Key, Bytes: g.Sum(t => t.Bytes), Objects: g.Sum(t => t.Objects)))
                     .OrderByDescending(t => t.Bytes).Take(top))
        {
            sb.AppendLine(Inv($"      {Trunc(t.Type, 60),-60} {Gib(t.Bytes),8} GiB ({Pct(t.Bytes, bytes),6})  {t.Objects,14:N0} objs  {PerEntry(perEntry.GetValueOrDefault(t.Type), entries),7}/entry"));
        }
    }

    private static string PerEntry(long n, long entries) =>
        entries <= 0 ? "—" : (n / (double)entries).ToString("F2", CultureInfo.InvariantCulture);

    /// <summary>A join compiled under its consumer's projection (the §5.47 fold, the star join)
    /// carries the projection's tag: see through it to the join.</summary>
    private static object? ResolveTag(Model m, object? tag, string opName) =>
        tag is ProjectPlan or FilterPlan && opName.Contains("Join", StringComparison.Ordinal)
        && m.Strip((LogicalPlan)tag, null).Base is JoinPlan j
            ? j
            : tag;

    /// <summary>An aggregate's input trace is its input arranged by the group key: an arrangement
    /// a join on the same key could share (paper §5.3), so it joins the duplicate grouping.</summary>
    private static ArrangementSite? AggregateSite(Model m, string view, AggregatePlan a)
    {
        var cols = a.GroupKeys.Select(k => k is ResolvedColumn rc ? rc.Index : -1).ToArray();
        return cols.Length == 0 || cols.Any(c => c < 0) ? null : Site(m, view, a, "input", a.Input, cols, null) with { Role = "aggregate" };
    }

    // Per flattened region: the bytes of its intermediate join traces (what a delta join keeps none
    // of), of its input arrangements, and an estimate of the arrangements a delta join would add —
    // each missing (relation, key) priced at the largest existing arrangement of the same relation
    // under any key (same rows, possibly other columns), or unpriced when the relation has none.
    private static void AppendRegionPricing(StringBuilder sb, Model m, RootCircuit circuit, List<PartRow> rows, long total)
    {
        var census = Census(m, circuit, maxExamples: 0);
        var byJoin = rows.Where(r => r.Site is not null && r.Site.Join is JoinPlan)
            .ToLookup(r => r.Site!.Join, ReferenceEqualityComparer.Instance);
        var byRelation = rows.Where(r => r.Site is not null).ToLookup(r => r.Site!.ExactId);
        var byBase = rows.Where(r => r.Site is not null).ToLookup(r => r.Site!.BaseId);

        sb.AppendLine();
        sb.AppendLine("-- flattened join regions, priced (runtime bytes) --");
        sb.AppendLine("  kind  k  view                         interm GiB  input GiB  new-arr GiB (unpriced)  net GiB  flags");
        long sumInterm = 0, sumInput = 0, sumNew = 0, freeInterm = 0, sumIntermOuter = 0;
        var innerMembers = new HashSet<LogicalPlan>(
            census.Regions.Where(r => r.Kind == "inner").SelectMany(r => r.Region.Members), ReferenceEqualityComparer.Instance);
        foreach (var r in census.Regions.OrderBy(r => r.Kind).ThenByDescending(r => r.Region.Members.Sum(j => byJoin[j].Where(p => p.Role == IntermediateJoin).Sum(p => p.Bytes))))
        {
            // An outer region's own joins only: an n-way inner region inside it is priced as inner.
            var parts = r.Region.Members.Where(j => r.Kind == "inner" || !innerMembers.Contains(j)).SelectMany(j => byJoin[j]).ToList();
            var interm = parts.Where(p => p.Role == IntermediateJoin).Sum(p => p.Bytes);
            var input = parts.Where(p => p.Role == InputArrangement).Sum(p => p.Bytes);
            long added = 0;
            var unpriced = 0;
            foreach (var (leaf, _) in r.Missing)
            {
                var id = m.Id(leaf);
                var baseId = m.Id(m.Strip(leaf, null).Base);
                var candidates = byRelation[id].Concat(byBase[baseId]).ToList();
                if (candidates.Count == 0)
                {
                    unpriced++;
                }
                else
                {
                    added += candidates.Max(p => p.Bytes);
                }
            }

            if (r.Kind == "inner")
            {
                sumInterm += interm;
                sumInput += input;
                sumNew += added;
                freeInterm += r.DeltaFree ? interm : 0;
            }
            else
            {
                sumIntermOuter += interm;
            }

            var flags = (r.Residual ? "residual " : "") + (r.Computed ? "computed-key " : "") + (r.Kind == "inner" && r.DeltaFree ? "DELTA-FREE" : "");
            sb.AppendLine(Inv($"  {r.Kind,-5} {r.Region.Leaves.Count,2} {Trunc(r.View, 28),-28} {Gib(interm),10} {Gib(input),10} {Gib(added),12} ({unpriced})   {(r.Kind == "inner" ? Gib(interm - added) : "—"),8}  {flags}"));
        }

        sb.AppendLine(Inv($"  n-way inner regions: intermediates {Gib(sumInterm)} GiB ({Pct(sumInterm, total)} of state), their input arrangements {Gib(sumInput)} GiB, delta-join new arrangements ≈{Gib(sumNew)} GiB → net ≈{Gib(sumInterm - sumNew)} GiB ({Pct(sumInterm - sumNew, total)}); at delta-free sites only {Gib(freeInterm)} GiB"));
        sb.AppendLine(Inv($"  intermediates inside regions that are n-way only through an outer join: {Gib(sumIntermOuter)} GiB ({Pct(sumIntermOuter, total)})"));
        var allInterm = rows.Where(r => r.Role == IntermediateJoin).Sum(r => r.Bytes);
        sb.AppendLine(Inv($"  all intermediate join traces {Gib(allInterm)} GiB; outside any priced region {Gib(allInterm - sumInterm - sumIntermOuter)} GiB"));
    }

    private static bool IsStateful(LogicalPlan p) => p is JoinPlan or SemiJoinPlan or AggregatePlan or DistinctPlan
        or DifferencePlan or TopKPlan or PartitionedTopKPlan or PartitionedRankPlan or WindowAggregatePlan or WindowOffsetPlan;

    // docs/design-cross-view-cse.md §7.1–7.2, in the same pass: stateful subexpressions that intern
    // to one instance across ≥2 views (after per-view optimization; inlined views expanded), and the
    // state and batch allocation of every copy but the costliest — the ceiling a cross-view hoist
    // could remove. Each operator is charged to the innermost plan node it was compiled under, so
    // nested shared nodes are not double counted.
    private static void AppendCrossViewCse(StringBuilder sb, Model m, RootCircuit circuit, List<PartRow> rows, long total)
    {
        var viewsOf = new Dictionary<string, HashSet<string>>(StringComparer.Ordinal);
        var kindOf = new Dictionary<string, LogicalPlan>(StringComparer.Ordinal);
        foreach (var (view, node) in Nodes(m))
        {
            if (!IsStateful(node))
            {
                continue;
            }

            var id = m.Id(node);
            if (!viewsOf.TryGetValue(id, out var set))
            {
                viewsOf[id] = set = new HashSet<string>(StringComparer.Ordinal);
                kindOf[id] = node;
            }

            set.Add(view);
        }

        var shared = viewsOf.Where(kv => kv.Value.Count >= 2).ToDictionary(kv => kv.Key, kv => kv.Value, StringComparer.Ordinal);
        var alloc = circuit.CollectOperatorProfile().ToDictionary(o => o.Index, o => o.AllocBytes);
        var bytesByOp = rows.GroupBy(r => r.Op).ToDictionary(g => g.Key, g => g.Sum(r => r.Bytes));
        var cost = new Dictionary<(string Id, string View), (long State, long Alloc)>();
        for (var i = 0; i < circuit.Operators.Count; i++)
        {
            var name = circuit.Operators[i] is IIntrospectable named ? named.MetricName : circuit.Operators[i].GetType().Name;
            if (ResolveTag(m, circuit.OperatorTag(i), name) is not LogicalPlan tag || circuit.OperatorLabel(i) is not { } view)
            {
                continue;
            }

            var id = m.Id(tag);
            if (!shared.ContainsKey(id))
            {
                continue;
            }

            var c = cost.GetValueOrDefault((id, view));
            cost[(id, view)] = (c.State + bytesByOp.GetValueOrDefault(i), c.Alloc + alloc.GetValueOrDefault(i));
        }

        long savState = 0, savAlloc = 0;
        var lines = new List<(long Alloc, string Text)>();
        foreach (var (id, views) in shared)
        {
            var copies = views.Select(v => cost.GetValueOrDefault((id, v))).OrderByDescending(c => c.Alloc + c.State).ToList();
            var st = copies.Skip(1).Sum(c => c.State);
            var al = copies.Skip(1).Sum(c => c.Alloc);
            savState += st;
            savAlloc += al;
            lines.Add((al + st, Inv($"  x{views.Count} {kindOf[id].GetType().Name.Replace("Plan", "", StringComparison.Ordinal),-16} state {Gib(st),6} GiB  alloc {Gib(al),6} GiB  {m.Describe(kindOf[id])}  [{string.Join(", ", views.Order(StringComparer.Ordinal).Take(4))}{(views.Count > 4 ? ", …" : "")}]")));
        }

        var totalAlloc = alloc.Values.Sum();
        sb.AppendLine();
        sb.AppendLine("-- cross-view CSE census (design-cross-view-cse.md §7; post-optimize plans, inlined views expanded) --");
        sb.AppendLine(Inv($"  stateful subexpressions: {viewsOf.Count} distinct, {shared.Count} referenced by >=2 views ({string.Join(", ", shared.GroupBy(kv => kindOf[kv.Key].GetType().Name.Replace("Plan", "", StringComparison.Ordinal)).Select(g => $"{g.Key} {g.Count()}"))})"));
        sb.AppendLine(Inv($"  every copy but the costliest: state {Gib(savState)} GiB ({Pct(savState, total)} of walked state), batch allocation {Gib(savAlloc)} GiB ({Pct(savAlloc, totalAlloc)} of operator allocation)"));
        foreach (var (_, text) in lines.OrderByDescending(l => l.Alloc).Take(12))
        {
            sb.AppendLine(text);
        }
    }

    private static (string Role, ArrangementSite? Site) Classify(Model m, string view, OperatorFootprint fp, object? tag, string part)
    {
        if (part == "(self)")
        {
            return ("operator objects", null);
        }

        var lower = part.ToLowerInvariant();
        var side = lower.Contains("left", StringComparison.Ordinal) || lower.Contains("fact", StringComparison.Ordinal) ? "left"
            : lower.Contains("right", StringComparison.Ordinal) ? "right"
            : null;
        if (fp.Name == "Arrange")
        {
            side = "right";
        }

        tag = ResolveTag(m, tag, fp.Name);
        switch (tag)
        {
            case JoinPlan or SemiJoinPlan when side is not null:
            {
                var site = SitesOf(m, view, (LogicalPlan)tag).FirstOrDefault(s => s.Side == side);
                return site is null ? ("join (other)", null) : (site.Role, site);
            }

            case JoinPlan or SemiJoinPlan:
                return ("join (other)", null);
            case AggregatePlan a when part == "_trace":
                return ("aggregate", AggregateSite(m, view, a));
            case AggregatePlan:
                return ("aggregate", null);
            case DistinctPlan or DifferencePlan:
                return ("distinct", null);
            case TopKPlan or PartitionedTopKPlan:
                return ("top-k", null);
            case WindowAggregatePlan or WindowOffsetPlan or PartitionedRankPlan:
                return ("window", null);
            case null when fp.Name == "IntegratedView":
                return ("output view", null);
            case null:
                return ("other (untagged)", null);
            default:
                return ("other (" + tag.GetType().Name.Replace("Plan", "", StringComparison.Ordinal) + ")", null);
        }
    }

    private static void AppendDuplicates(StringBuilder sb, Model m, List<PartRow> rows, long total, bool exact)
    {
        var arranged = rows.Where(r => r.Site is not null && (r.Role is InputArrangement or IntermediateJoin or "aggregate")).ToList();
        var groups = arranged
            .Where(r => exact || r.Site!.BaseKey is not null)
            .GroupBy(r => exact ? (r.Site!.ExactId, r.Site.ExactKey) : (r.Site!.BaseId, r.Site.BaseKey!))
            .Where(g => g.Count() >= 2)
            .Select(g =>
            {
                var bytes = g.Sum(r => r.Bytes);
                var savable = bytes - g.Max(r => r.Bytes);
                var cross = g.Select(r => r.View).Distinct().Count() > 1;
                return (Key: g.Key, Rows: g.ToList(), Bytes: bytes, Savable: savable, Cross: cross);
            })
            .OrderByDescending(g => g.Savable)
            .ToList();

        var inputBytes = arranged.Where(r => r.Role == InputArrangement).Sum(r => r.Bytes);
        sb.AppendLine();
        sb.AppendLine(exact
            ? "-- duplicated arrangements, EXACT (same relation subtree, same key; what sharing as compiled could merge) --"
            : "-- duplicated arrangements, BASE (filters/projections/inlined views stripped, key traced to base columns; the bound with lifting/widening) --");
        var dupBytes = groups.Sum(g => g.Bytes);
        var savableAll = groups.Sum(g => g.Savable);
        var savableIntra = groups.Where(g => !g.Cross).Sum(g => g.Savable);
        var savableCross = groups.Where(g => g.Cross).Sum(g => g.Savable);
        var savableInput = groups.Sum(g => g.Rows.Where(r => r.Role == InputArrangement).Sum(r => r.Bytes)
            - (g.Rows.Any(r => r.Role == InputArrangement) ? g.Rows.Where(r => r.Role == InputArrangement).Max(r => r.Bytes) : 0));
        sb.AppendLine(Inv($"  groups {groups.Count} ({groups.Count(g => !g.Cross)} intra-view, {groups.Count(g => g.Cross)} cross-view), parts {groups.Sum(g => g.Rows.Count)}"));
        sb.AppendLine(Inv($"  bytes in duplicated groups {Gib(dupBytes)} GiB; SAVABLE (all copies but the largest) {Gib(savableAll)} GiB = {Pct(savableAll, total)} of walked state, {Pct(savableInput, inputBytes)} of input-arrangement state"));
        sb.AppendLine(Inv($"    of which intra-view {Gib(savableIntra)} GiB ({Pct(savableIntra, total)}), cross-view {Gib(savableCross)} GiB ({Pct(savableCross, total)})"));
        foreach (var g in groups.Take(15))
        {
            var first = g.Rows[0].Site!;
            sb.AppendLine(Inv($"  {(g.Cross ? "cross" : "intra"),-5} x{g.Rows.Count} savable {Gib(g.Savable),6} GiB  key({(exact ? first.ExactKey : first.BaseKey)}) {m.Describe(first.Relation)}"));
            foreach (var r in g.Rows.OrderByDescending(r => r.Bytes).Take(6))
            {
                sb.AppendLine(Inv($"        [{r.Op,4}] {Gib(r.Bytes),6} GiB {r.Site!.Side,-5} {Abbrev(r.Role),-8} {r.View}"));
            }
        }
    }

    // ---------------------------------------------------------------- join-shape census

    internal sealed record CensusCounts(
        int Joins, int InnerJoins, int OuterJoins, int SemiJoins,
        int InnerRegions, int BinaryInnerRegions, int NWayInner,
        int NWayWithResidual, int NWayComputedKey, int NWayLatenessMismatch,
        int DeltaFreeExact, int DeltaFreeBase, int DeltaFreeWithAggIndex, int NWaySingleKey,
        int AnyRegionsNWay, int NWayOnlyThroughOuter, int NWayWithOuterMember,
        int ShareableExactGroups, int ShareableExactIntra, int ShareableExactCross,
        int ShareableBaseGroups, int ShareableBaseIntra, int ShareableBaseCross,
        IReadOnlyList<string> Examples,
        IReadOnlyList<RegionInfo> Regions);

    /// <summary>One flattened join region: an n-way inner region (<c>inner</c>), or a k≥3 region
    /// that is n-way only when flattened through its outer joins (<c>outer</c>). Missing lists the
    /// arrangements a delta join over an inner region would have to build.</summary>
    internal sealed record RegionInfo(
        string View, string Kind, Region Region, bool Residual, bool Computed, bool DeltaFree,
        IReadOnlyList<(LogicalPlan Leaf, string Key)> Missing);

    /// <summary>The join-shape census as text (NWAY_INNER_JOIN, DELTA_JOIN_FREE,
    /// SHAREABLE_ARRANGEMENT and blockers); <paramref name="circuit"/>, when given, supplies each
    /// join's runtime GC frontier for the LATENESS-mismatch blocker.</summary>
    internal static string JoinShapeCensus(Model m, RootCircuit? circuit, int maxExamples)
    {
        var c = Census(m, circuit, maxExamples);
        var sb = new StringBuilder();
        sb.AppendLine("-- join-shape census (static, over the compiled views; inlined views expanded) --");
        sb.AppendLine(Inv($"  joins {c.Joins}: inner {c.InnerJoins}, outer {c.OuterJoins}; semi/anti {c.SemiJoins}"));
        sb.AppendLine(Inv($"  inner regions (binary trees flattened through projections/filters) {c.InnerRegions}: binary {c.BinaryInnerRegions}, NWAY_INNER_JOIN (k>=3) {c.NWayInner}"));
        sb.AppendLine(Inv($"    of the n-way: with a residual {c.NWayWithResidual}, a computed (non-column) key {c.NWayComputedKey}, mixed LATENESS frontiers {c.NWayLatenessMismatch}"));
        sb.AppendLine(Inv($"    all inputs on ONE key (the only shape Feldera's CreateStarJoins collapses): {c.NWaySingleKey}"));
        sb.AppendLine(Inv($"    DELTA_JOIN_FREE (every probe arrangement already built somewhere): exact {c.DeltaFreeExact}, with filter lifting {c.DeltaFreeBase}, also counting aggregate outputs by group key {c.DeltaFreeWithAggIndex}"));
        sb.AppendLine(Inv($"  regions flattened through outer joins too: k>=3 {c.AnyRegionsNWay}, of which containing an outer join {c.NWayWithOuterMember}, n-way ONLY through an outer join (blocked by outer) {c.NWayOnlyThroughOuter}"));
        sb.AppendLine(Inv($"  SHAREABLE_ARRANGEMENT (relation x key with >=2 join-side readers): exact {c.ShareableExactGroups} ({c.ShareableExactIntra} intra, {c.ShareableExactCross} cross), base {c.ShareableBaseGroups} ({c.ShareableBaseIntra} intra, {c.ShareableBaseCross} cross)"));
        foreach (var e in c.Examples)
        {
            sb.AppendLine("    " + e);
        }

        return sb.ToString();
    }

    internal static CensusCounts Census(Model m, RootCircuit? circuit, int maxExamples)
    {
        var nodes = Nodes(m).ToList();
        var joins = nodes.Where(n => n.Node is JoinPlan).ToList();
        var semis = nodes.Count(n => n.Node is SemiJoinPlan);
        var sites = nodes.SelectMany(n => SitesOf(m, n.View, n.Node)).ToList();
        var examples = new List<string>();
        var regionInfos = new List<RegionInfo>();

        // Runtime GC frontier per join plan node, when a circuit is at hand.
        Dictionary<LogicalPlan, bool>? hasFrontier = null;
        if (circuit is not null)
        {
            hasFrontier = new(ReferenceEqualityComparer.Instance);
            foreach (var stat in circuit.CollectStats())
            {
                if (ResolveTag(m, circuit.OperatorTag(stat.Index), stat.Name) is JoinPlan j)
                {
                    hasFrontier[j] = (hasFrontier.TryGetValue(j, out var f) && f) || stat.GcFrontier is not null;
                }
            }
        }

        // Existing arrangements, exact and base, with the joins that build them.
        var exactArr = sites.ToLookup(s => (s.ExactId, s.ExactKey));
        var baseArr = sites.Where(s => s.BaseKey is not null).ToLookup(s => (s.BaseId, s.BaseKey!));

        // Inner regions: inner joins reached through projections/filters from an inner parent are
        // members of that parent's region.
        var innerJoins = joins.Where(j => ((JoinPlan)j.Node).JoinType == JoinType.Inner).ToList();
        var innerMember = new HashSet<LogicalPlan>(ReferenceEqualityComparer.Instance);
        foreach (var (_, node) in innerJoins)
        {
            var j = (JoinPlan)node;
            foreach (var side in new[] { j.Left, j.Right })
            {
                if (m.Strip(side, null).Base is JoinPlan { JoinType: JoinType.Inner } child)
                {
                    innerMember.Add(child);
                }
            }
        }

        int regions = 0, binary = 0, nway = 0, withResidual = 0, computedKey = 0, latenessMismatch = 0;
        int freeExact = 0, freeBase = 0, freeAgg = 0, singleKey = 0;
        foreach (var (view, node) in innerJoins)
        {
            if (innerMember.Contains(node))
            {
                continue;
            }

            regions++;
            var region = Flatten(m, (JoinPlan)node, includeOuter: false);
            if (region.Leaves.Count < 3)
            {
                binary++;
                continue;
            }

            nway++;
            var residual = region.Members.Any(j => j.Residual is not null);
            withResidual += residual ? 1 : 0;
            if (hasFrontier is not null)
            {
                var states = region.Members.Select(j => hasFrontier.TryGetValue(j, out var f) && f).Distinct().Count();
                latenessMismatch += states > 1 ? 1 : 0;
            }

            var (required, computed) = RequiredArrangements(m, region);
            var oneKey = SingleKey(m, region);
            singleKey += oneKey ? 1 : 0;
            computedKey += computed ? 1 : 0;
            bool exactOk = !computed, baseOk = !computed, aggOk = !computed;
            var missing = new List<string>();
            var missingSites = new List<(LogicalPlan Leaf, string Key)>();
            foreach (var (leaf, cols) in required)
            {
                var leafSide = region.Leaves[leaf];
                var key = KeyText(cols);
                var hasExact = exactArr.Contains((m.Id(leafSide), key));
                var (b, bc) = m.Strip(leafSide, cols.ToArray());
                var hasBase = hasExact || (bc is not null && baseArr.Contains((m.Id(b), KeyText(bc))));
                var aggIndex = b is AggregatePlan a && bc is not null && a.GroupKeys.Count > 0
                               && bc.Order().SequenceEqual(Enumerable.Range(0, a.GroupKeys.Count));
                exactOk &= hasExact;
                baseOk &= hasBase;
                aggOk &= hasBase || aggIndex;
                if (!hasBase)
                {
                    missing.Add($"{m.Describe(leafSide)} by ({key})");
                    missingSites.Add((leafSide, key));
                }
            }

            regionInfos.Add(new RegionInfo(view, "inner", region, residual, computed, baseOk, missingSites));

            freeExact += exactOk ? 1 : 0;
            freeBase += baseOk ? 1 : 0;
            freeAgg += aggOk ? 1 : 0;
            if (examples.Count < maxExamples)
            {
                examples.Add($"NWAY k={region.Leaves.Count} {view}: {string.Join(" ⋈ ", region.Leaves.Select(l => m.Describe(l)))}"
                    + $"{(residual ? " [residual]" : "")}{(computed ? " [computed key]" : "")}{(oneKey ? " [one key]" : "")} delta-free: {(baseOk ? "yes" : "no")}"
                    + (missing.Count > 0 ? $" (new: {string.Join("; ", missing.Take(3))}{(missing.Count > 3 ? "; …" : "")})" : ""));
            }
        }

        // Regions flattened through outer joins as well: n-way shapes an outer join splits.
        var anyMember = new HashSet<LogicalPlan>(ReferenceEqualityComparer.Instance);
        foreach (var (_, node) in joins)
        {
            var j = (JoinPlan)node;
            foreach (var side in new[] { j.Left, j.Right })
            {
                if (m.Strip(side, null).Base is JoinPlan child)
                {
                    anyMember.Add(child);
                }
            }
        }

        int anyNway = 0, withOuter = 0, onlyThroughOuter = 0;
        foreach (var (view, node) in joins)
        {
            if (anyMember.Contains(node))
            {
                continue;
            }

            var region = Flatten(m, (JoinPlan)node, includeOuter: true);
            if (region.Leaves.Count < 3)
            {
                continue;
            }

            anyNway++;
            var outer = region.Members.Count(j => j.JoinType != JoinType.Inner);
            if (outer == 0)
            {
                continue;
            }

            withOuter++;
            regionInfos.Add(new RegionInfo(view, "outer", region, region.Members.Any(j => j.Residual is not null), false, false, []));
            // The largest pure-inner sub-region inside: does the n-way shape survive without the outer joins?
            var innerMax = region.Members.Where(j => j.JoinType == JoinType.Inner)
                .Select(j => Flatten(m, j, includeOuter: false).Leaves.Count).DefaultIfEmpty(0).Max();
            if (innerMax < 3)
            {
                onlyThroughOuter++;
                if (examples.Count < maxExamples * 2)
                {
                    examples.Add($"OUTER-BLOCKED k={region.Leaves.Count} ({outer} outer) {view}: {Trunc(string.Join(" , ", region.Leaves.Select(l => m.Describe(l))), 240)}");
                }
            }
        }

        // Shareable arrangements (static): relation × key with ≥2 join-side readers.
        static (int Groups, int Intra, int Cross) Shareable(IEnumerable<IGrouping<(string, string), ArrangementSite>> groups)
        {
            var multi = groups.Where(g => g.Count() >= 2).ToList();
            var cross = multi.Count(g => g.Select(s => s.View).Distinct().Count() > 1);
            return (multi.Count, multi.Count - cross, cross);
        }

        var se = Shareable(sites.GroupBy(s => (s.ExactId, s.ExactKey)));
        var sbase = Shareable(sites.Where(s => s.BaseKey is not null).GroupBy(s => (s.BaseId, s.BaseKey!)));

        return new CensusCounts(
            joins.Count, innerJoins.Count, joins.Count - innerJoins.Count, semis,
            regions, binary, nway, withResidual, computedKey, latenessMismatch,
            freeExact, freeBase, freeAgg, singleKey, anyNway, onlyThroughOuter, withOuter,
            se.Groups, se.Intra, se.Cross, sbase.Groups, sbase.Intra, sbase.Cross, examples, regionInfos);
    }

    internal sealed record Region(List<JoinPlan> Members, List<LogicalPlan> Leaves);

    internal static Region Flatten(Model m, JoinPlan root, bool includeOuter)
    {
        var region = new Region([], []);
        Visit(root);
        return region;

        void Visit(JoinPlan j)
        {
            region.Members.Add(j);
            foreach (var side in new[] { j.Left, j.Right })
            {
                if (m.Strip(side, null).Base is JoinPlan child && (includeOuter || child.JoinType == JoinType.Inner)
                    && (includeOuter || j.JoinType == JoinType.Inner))
                {
                    Visit(child);
                }
                else
                {
                    region.Leaves.Add(side);
                }
            }
        }
    }

    /// <summary>The arrangements a delta join over <paramref name="region"/> probes: for each leaf
    /// and each other leaf it is equated with, the leaf's columns in those equalities. Computed is
    /// true when some key column does not trace to a leaf column (an expression key).</summary>
    /// <summary>True when every equality of the region falls in ONE equivalence class of
    /// (leaf, column) pairs — all inputs joined on the same key, the only shape Feldera's
    /// <c>CreateStarJoins</c> collapses into a star join.</summary>
    private static bool SingleKey(Model m, Region region)
    {
        var parent = new Dictionary<(int, int), (int, int)>();
        (int, int) Find((int, int) x)
        {
            while (parent.TryGetValue(x, out var p) && p != x)
            {
                x = p;
            }

            return x;
        }

        var pairs = Equalities(m, region, out var computed);
        if (computed || pairs.Count == 0)
        {
            return false;
        }

        foreach (var (a, b) in pairs)
        {
            parent.TryAdd(a, a);
            parent.TryAdd(b, b);
            parent[Find(a)] = Find(b);
        }

        return parent.Keys.Select(Find).Distinct().Count() == 1;
    }

    private static List<((int, int) A, (int, int) B)> Equalities(Model m, Region region, out bool computed)
    {
        var (_, c, pairs) = RequiredArrangementsCore(m, region);
        computed = c;
        return pairs;
    }

    private static (List<(int Leaf, SortedSet<int> Cols)> Required, bool Computed) RequiredArrangements(Model m, Region region)
    {
        var (required, computed, _) = RequiredArrangementsCore(m, region);
        return (required, computed);
    }

    private static (List<(int Leaf, SortedSet<int> Cols)> Required, bool Computed, List<((int, int) A, (int, int) B)> Pairs) RequiredArrangementsCore(Model m, Region region)
    {
        var pairs = new List<((int, int) A, (int, int) B)>();
        var leafIndex = new Dictionary<LogicalPlan, int>(ReferenceEqualityComparer.Instance);
        for (var i = 0; i < region.Leaves.Count; i++)
        {
            leafIndex.TryAdd(region.Leaves[i], i);
        }

        var members = new HashSet<LogicalPlan>(region.Members, ReferenceEqualityComparer.Instance);
        var computed = false;
        var byPair = new Dictionary<(int Leaf, int Other), SortedSet<int>>();
        foreach (var j in region.Members)
        {
            foreach (var eq in j.EquiKeys)
            {
                var a = Trace(j.Left, eq.LeftIndex);
                var b = Trace(j.Right, eq.RightIndex);
                if (a is null || b is null)
                {
                    computed = true;
                    continue;
                }

                if (a.Value.Leaf == b.Value.Leaf)
                {
                    continue;
                }

                Add(a.Value.Leaf, b.Value.Leaf, a.Value.Col);
                Add(b.Value.Leaf, a.Value.Leaf, b.Value.Col);
                pairs.Add((a.Value, b.Value));
            }
        }

        return (byPair.Select(kv => (kv.Key.Leaf, kv.Value)).ToList(), computed, pairs);

        void Add(int leaf, int other, int col)
        {
            if (!byPair.TryGetValue((leaf, other), out var set))
            {
                byPair[(leaf, other)] = set = [];
            }

            set.Add(col);
        }

        (int Leaf, int Col)? Trace(LogicalPlan node, int col)
        {
            for (var guard = 0; guard < 10_000; guard++)
            {
                if (leafIndex.TryGetValue(node, out var leaf))
                {
                    return (leaf, col);
                }

                switch (node)
                {
                    case ProjectPlan pr:
                        if (col >= pr.Projections.Count || pr.Projections[col].Expression is not ResolvedColumn rc)
                        {
                            return null;
                        }

                        col = rc.Index;
                        node = pr.Input;
                        continue;
                    case FilterPlan f:
                        node = f.Input;
                        continue;
                    case TemporalFilterPlan tf:
                        node = tf.Input;
                        continue;
                    case ScanPlan s when m.Inline.TryGetValue(s.TableName, out var inlined):
                        node = inlined;
                        continue;
                    case CteScanPlan c:
                        node = c.Cte.Plan;
                        continue;
                    case JoinPlan j when members.Contains(j):
                        var leftCount = j.Left.Schema.Count;
                        if (col < leftCount)
                        {
                            node = j.Left;
                        }
                        else
                        {
                            col -= leftCount;
                            node = j.Right;
                        }

                        continue;
                    default:
                        return null;
                }
            }

            return null;
        }
    }

    // ---------------------------------------------------------------- formatting

    private static string Inv(FormattableString s) => FormattableString.Invariant(s);

    private static string Gib(long bytes) => (bytes / (1024.0 * 1024.0 * 1024.0)).ToString("F3", CultureInfo.InvariantCulture);

    private static string Pct(long part, long whole) =>
        whole > 0 ? (100.0 * part / whole).ToString("F1", CultureInfo.InvariantCulture) + "%" : "—";

    private static string Trunc(string s, int n) => s.Length <= n ? s : s[..(n - 1)] + "…";

    private static string Abbrev(string role) => role switch
    {
        InputArrangement => "input",
        IntermediateJoin => "interm",
        "operator objects" => "opobj",
        "output view" => "outview",
        _ => Trunc(role, 8),
    };
}
