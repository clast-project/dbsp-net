// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Collections.Concurrent;
using System.Linq.Expressions;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using DbspNet.Core.Operators.Stateful;
using DbspNet.Core.Operators.Stateful.Blocks;

namespace DbspNet.Core.Circuit;

/// <summary>
/// One part of a stateful operator's retained managed memory, measured by
/// <see cref="RootCircuit.CollectStateFootprint"/>: the object graph reachable from one of the
/// operator's own instance fields (<paramref name="Part"/> is the field name, <c>(self)</c> the
/// operator object itself).
/// </summary>
/// <param name="Part">The operator field the bytes hang off (a join's <c>_left</c> / <c>_right</c> trace).</param>
/// <param name="Bytes">Managed bytes reachable from the field and not already counted by an
/// earlier part or operator (first visitor wins, so physically shared objects count once).</param>
/// <param name="Objects">Objects in that graph.</param>
/// <param name="Rows">Entries the part holds, when it is a trace type that can say
/// (<see cref="BlockedIndexedTrace.Entries"/>); otherwise −1.</param>
/// <param name="Types">When asked for, the same bytes and objects split by runtime type, largest
/// first. A downstream part only owns objects no earlier operator reached, so a boxed cell or
/// string listed under an intermediate join trace is one the trace holds its own copy of, not one
/// it shares with an upstream trace.</param>
public readonly record struct StatePart(string Part, long Bytes, long Objects, long Rows, IReadOnlyList<TypeShare>? Types = null);

/// <summary>One runtime type's share of a <see cref="StatePart"/>.</summary>
public readonly record struct TypeShare(string Type, long Bytes, long Objects);

/// <summary>One stateful operator's footprint; see <see cref="RootCircuit.CollectStateFootprint"/>.</summary>
public readonly record struct OperatorFootprint(
    int Index, string Name, string? Label, long RetainedRows, IReadOnlyList<StatePart> Parts)
{
    public long Bytes => Parts.Sum(p => p.Bytes);
}

/// <summary>
/// Measurement-only deep size of operator state (docs/research-shared-arrangements-delta-joins.md
/// §5 Phase 0). Walks the object graph from each stateful operator's instance fields, summing each
/// object's size as the runtime lays it out (the CoreCLR MethodTable base and component sizes,
/// aligned to 8). It does not follow streams, delegates, other operators, frontiers or reflection
/// objects, so a join's bytes are its traces and not the circuit it is wired into. Slow (reflection
/// plan per type, a visited set over every object) and allocation-heavy: call it once, after a
/// batch, never on a measured path.
/// </summary>
internal static class StateFootprint
{
    private static readonly ConcurrentDictionary<Type, Action<object, Stack<object>>?> Pushers = new();
    private static readonly ConcurrentDictionary<Type, bool> Skip = new();
    private static readonly ConcurrentDictionary<Type, FieldInfo[]> TopFields = new();

    public static List<OperatorFootprint> Collect(IReadOnlyList<IOperator> operators, Func<int, string?> label, bool byType = false)
    {
        var types = byType ? new Dictionary<Type, (long Bytes, long Objects)>() : null;
        var visited = new HashSet<object>(ReferenceEqualityComparer.Instance);
        var stack = new Stack<object>();
        var result = new List<OperatorFootprint>();
        for (var i = 0; i < operators.Count; i++)
        {
            var op = operators[i];
            if (op is not IIntrospectable m)
            {
                continue;
            }

            var parts = new List<StatePart>();
            visited.Add(op);
            var self = ShallowSize(op);
            parts.Add(new StatePart("(self)", self, 1, -1, byType ? [new TypeShare(TypeName(op.GetType()), self, 1)] : null));
            foreach (var f in FieldsOf(op.GetType()))
            {
                var value = f.GetValue(op);
                if (value is null || SkipType(value.GetType()))
                {
                    continue;
                }

                types?.Clear();
                var (bytes, objects) = Walk(value, visited, stack, types);
                if (bytes > 0)
                {
                    parts.Add(new StatePart(f.Name, bytes, objects, RowsOf(value), types is null ? null : Shares(types)));
                }
            }

            result.Add(new OperatorFootprint(i, m.MetricName, label(i), m.RetainedRows, parts));
        }

        return result;
    }

    private static readonly ConcurrentDictionary<Type, PropertyInfo?> EntriesProperty = new();

    // Entries of a trace part: a BlockedIndexedTrace's, or any part type with an `Entries` count
    // (BlockedGroupTrace, the window stores); −1 when the part cannot say.
    private static long RowsOf(object value)
    {
        if (value is BlockedIndexedTrace t)
        {
            return t.Entries;
        }

        if (value is BlockedGroupTrace g)
        {
            return g.Trace.Entries;
        }

        var p = EntriesProperty.GetOrAdd(value.GetType(), static type => type.GetProperty(
            "Entries", BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic) is { } prop
            && (prop.PropertyType == typeof(long) || prop.PropertyType == typeof(int)) && prop.GetIndexParameters().Length == 0
                ? prop : null);
        return p?.GetValue(value) switch
        {
            long l => l,
            int n => n,
            _ => -1,
        };
    }

    private static List<TypeShare> Shares(Dictionary<Type, (long Bytes, long Objects)> types) =>
        [.. types.Select(kv => new TypeShare(TypeName(kv.Key), kv.Value.Bytes, kv.Value.Objects)).OrderByDescending(t => t.Bytes)];

    // A short readable name: generic arguments by their own short names, no namespaces.
    private static string TypeName(Type t)
    {
        if (t.IsArray)
        {
            return TypeName(t.GetElementType()!) + "[]";
        }

        if (!t.IsGenericType)
        {
            return t.DeclaringType is { } d && t.IsNested ? TypeName(d) + "+" + t.Name : t.Name;
        }

        var name = t.Name;
        var tick = name.IndexOf('`', StringComparison.Ordinal);
        var head = (t.IsNested && t.DeclaringType is { } outer ? outer.Name.Split('`')[0] + "+" : "") + (tick < 0 ? name : name[..tick]);
        return head + "<" + string.Join(",", t.GetGenericArguments().Select(TypeName)) + ">";
    }

    private static (long Bytes, long Objects) Walk(object root, HashSet<object> visited, Stack<object> stack, Dictionary<Type, (long Bytes, long Objects)>? types)
    {
        long bytes = 0, objects = 0;
        stack.Push(root);
        while (stack.Count > 0)
        {
            var o = stack.Pop();
            if (!visited.Add(o))
            {
                continue;
            }

            var type = o.GetType();
            if (SkipType(type))
            {
                continue;
            }

            var size = ShallowSize(o);
            bytes += size;
            objects++;
            if (types is not null)
            {
                ref var slot = ref CollectionsMarshal.GetValueRefOrAddDefault(types, type, out _);
                slot = (slot.Bytes + size, slot.Objects + 1);
            }
            if (type.IsArray)
            {
                PushArray((Array)o, type, stack);
            }
            else if (Pusher(type) is { } push)
            {
                push(o, stack);
            }
        }

        return (bytes, objects);
    }

    private static void PushArray(Array array, Type type, Stack<object> stack)
    {
        var element = type.GetElementType()!;
        if (!element.IsValueType)
        {
            foreach (var e in Unsafe.As<object?[]>(array))
            {
                if (e is not null)
                {
                    stack.Push(e);
                }
            }

            return;
        }

        if (!ContainsReferences(element) || array.Rank != 1)
        {
            return;
        }

        // An array of structs with references (a dictionary's entries): box each element and push
        // its fields. Boxing is fine here; this only runs in a census.
        if (Pusher(element) is not { } push)
        {
            return;
        }

        for (var i = 0; i < array.Length; i++)
        {
            if (array.GetValue(i) is { } boxed)
            {
                push(boxed, stack);
            }
        }
    }

    private static bool SkipType(Type type) => Skip.GetOrAdd(type, static t =>
        typeof(Delegate).IsAssignableFrom(t)
        || typeof(MemberInfo).IsAssignableFrom(t)
        || typeof(IOperator).IsAssignableFrom(t)
        || typeof(IFrontier).IsAssignableFrom(t)
        || typeof(RootCircuit).IsAssignableFrom(t)
        || typeof(CircuitBuilder).IsAssignableFrom(t)
        || typeof(Thread).IsAssignableFrom(t)
        || typeof(Task).IsAssignableFrom(t)
        || t.IsPointer
        || (t.IsGenericType && t.GetGenericTypeDefinition() == typeof(Stream<>)));

    private static bool ContainsReferences(Type t) =>
        (bool)typeof(RuntimeHelpers).GetMethod(nameof(RuntimeHelpers.IsReferenceOrContainsReferences))!
            .MakeGenericMethod(t).Invoke(null, null)!;

    private static FieldInfo[] FieldsOf(Type type) => TopFields.GetOrAdd(type, static t =>
    {
        var fields = new List<FieldInfo>();
        for (var c = t; c is not null && c != typeof(object); c = c.BaseType)
        {
            fields.AddRange(c.GetFields(BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.DeclaredOnly)
                .Where(f => !f.FieldType.IsPointer && !f.FieldType.IsByRefLike
                            && (!f.FieldType.IsValueType || ContainsReferences(f.FieldType))));
        }

        return [.. fields];
    });

    // A compiled pusher for a type's reference fields (recursing into inline struct fields), so a
    // census over millions of objects is not millions of FieldInfo.GetValue calls. Null when the type
    // holds no references.
    private static Action<object, Stack<object>>? Pusher(Type type) => Pushers.GetOrAdd(type, static t =>
    {
        var obj = Expression.Parameter(typeof(object), "o");
        var stack = Expression.Parameter(typeof(Stack<object>), "s");
        var push = typeof(Stack<object>).GetMethod(nameof(Stack<object>.Push))!;
        var body = new List<Expression>();
        var typed = Expression.Variable(t, "t");
        body.Add(Expression.Assign(typed, t.IsValueType ? Expression.Unbox(obj, t) : Expression.Convert(obj, t)));
        AddFields(typed, t, body, stack, push, depth: 0);
        if (body.Count == 1)
        {
            return null;
        }

        var block = Expression.Block([typed], body);
        try
        {
            return Expression.Lambda<Action<object, Stack<object>>>(block, obj, stack).Compile();
        }
        catch (Exception)
        {
            // A type the expression compiler cannot read (inaccessible layout): count it shallow.
            return null;
        }
    });

    private static void AddFields(Expression instance, Type type, List<Expression> body, ParameterExpression stack, MethodInfo push, int depth)
    {
        if (depth > 8)
        {
            return;
        }

        for (var c = type; c is not null && c != typeof(object) && c != typeof(ValueType); c = c.BaseType)
        {
            foreach (var f in c.GetFields(BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.DeclaredOnly))
            {
                var ft = f.FieldType;
                if (ft.IsPointer || ft.IsByRefLike || ft == typeof(IntPtr) || ft == typeof(UIntPtr))
                {
                    continue;
                }

                if (ft.IsValueType)
                {
                    if (!ft.IsPrimitive && !ft.IsEnum && ContainsReferences(ft))
                    {
                        AddFields(Expression.Field(instance, f), ft, body, stack, push, depth + 1);
                    }

                    continue;
                }

                if (typeof(Delegate).IsAssignableFrom(ft) || typeof(MemberInfo).IsAssignableFrom(ft))
                {
                    continue;
                }

                var value = Expression.Variable(typeof(object), "v");
                body.Add(Expression.Block(
                    [value],
                    Expression.Assign(value, Expression.Convert(Expression.Field(instance, f), typeof(object))),
                    Expression.IfThen(
                        Expression.NotEqual(value, Expression.Constant(null)),
                        Expression.Call(stack, push, value))));
            }
        }
    }

    // The runtime's own size for the object: MethodTable base size plus component size × length for
    // arrays and strings (CoreCLR layout: flags at +0, low 16 bits the component size when the high
    // bit is set; base size at +4), aligned to 8.
    internal static long ShallowSize(object o)
    {
        var mt = o.GetType().TypeHandle.Value;
        var flags = (uint)Marshal.ReadInt32(mt, 0);
        long size = (uint)Marshal.ReadInt32(mt, 4);
        if ((flags & 0x80000000u) != 0)
        {
            var component = flags & 0xFFFF;
            long length = o switch
            {
                string s => s.Length,
                Array a => a.LongLength,
                _ => 0,
            };
            size += component * length;
        }

        return (size + 7) & ~7L;
    }
}
