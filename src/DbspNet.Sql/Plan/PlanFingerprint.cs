// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Collections;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Globalization;
using System.IO.Hashing;
using System.Linq;
using System.Reflection;
using System.Text;
using DbspNet.Sql.Compiler;
using DbspNet.Sql.Optimizer;
using DbspNet.Sql.TypeSystem;

namespace DbspNet.Sql.Plan;

/// <summary>
/// The fingerprint of a whole optimized plan: every node with its predicates, projections, constants,
/// keys, aggregate arguments, padding values, column names and types (docs/persistence.md, "Format
/// compatibility"). A snapshot records it, and a restore into a circuit compiled from another plan is
/// refused. The operator-type fingerprint beside it cannot tell <c>g = 1</c> from <c>g = 2</c>.
/// </summary>
/// <remarks>
/// <para><b>What counts.</b> Everything in the plan, in the order the plan has it, conjuncts included:
/// nothing is normalized, so two plans are never wrongly called equal. The names that only guide name
/// lookup do not count, since a resolved plan refers to columns by position: a column's or projection's
/// <c>Qualifier</c> (the table alias) and a CTE's name.</para>
/// <para><b>Nothing can be left out by accident.</b> The nodes are walked by reflection, each public
/// property by name, so a field added to a plan or expression record is part of the fingerprint from
/// the day it is added. A property whose type the walk does not know throws, in any test that compiles
/// such a plan. One marked <see cref="FingerprintedWhenSetAttribute"/> is left out while it is null or false, so the
/// plans that do not use it keep the fingerprint from before it.</para>
/// <para><b>Stable.</b> The text hashed holds only type and property names, invariant-culture values and
/// ordinal-sorted keys, so it is the same in every process and on every platform. It is taken before
/// the plan is lowered, so it does not depend on the worker count. Renaming a plan record or property
/// changes it: the checkpoint corpus fails then.</para>
/// </remarks>
internal static class PlanFingerprint
{
    private static readonly ConcurrentDictionary<Type, PropertyInfo[]> Properties = new();

    /// <summary>The fingerprint of a single query's plan, as it is given to the compiler.</summary>
    public static string OfQuery(LogicalPlan plan)
    {
        ArgumentNullException.ThrowIfNull(plan);
        return Hash(Describe(plan));
    }

    /// <summary>The fingerprint of a program: its tables, and each compiled view's optimized plan in
    /// dependency order. The serial and the parallel compile pass the same views.</summary>
    public static string OfProgram(
        IEnumerable<CreateTablePlan> tables, IEnumerable<(ProgramView View, LogicalPlan Optimized)> views, bool errorViewOutput)
    {
        ArgumentNullException.ThrowIfNull(tables);
        ArgumentNullException.ThrowIfNull(views);
        var writer = new Writer();
        foreach (var table in tables)
        {
            writer.Value(table);
        }

        foreach (var (view, optimized) in views)
        {
            writer.View(view.ViewName, view.IsOutput, optimized);
        }

        writer.Value(errorViewOutput);
        return Hash(writer.ToString());
    }

    /// <summary>The text <see cref="OfQuery"/> hashes (tests).</summary>
    internal static string Describe(LogicalPlan plan)
    {
        var writer = new Writer();
        writer.Value(plan);
        return writer.ToString();
    }

    private static string Hash(string text) =>
        XxHash3.HashToUInt64(Encoding.UTF8.GetBytes(text)).ToString("x16", CultureInfo.InvariantCulture);

    internal static PropertyInfo[] PropertiesOf(Type type) => Properties.GetOrAdd(type, static t =>
    [
        .. t.GetProperties(BindingFlags.Public | BindingFlags.Instance)
            .Where(static p => p.GetIndexParameters().Length == 0 && p.Name != nameof(ProjectionItem.Qualifier))
            .OrderBy(static p => p.Name, StringComparer.Ordinal),
    ]);

    private sealed class Writer
    {
        private readonly StringBuilder _text = new();

        // A plan node or CTE met before is written as a reference to it: a shared node once, and the
        // reference a recursive CTE's step makes to itself ends there.
        private readonly Dictionary<object, int> _seen = new(ReferenceEqualityComparer.Instance);

        public override string ToString() => _text.ToString();

        public void View(string name, bool isOutput, LogicalPlan plan)
        {
            _text.Append("view(");
            Value(name);
            Value(isOutput);
            Value(plan);
            _text.Append(')');
        }

        public void Value(object? value)
        {
            switch (value)
            {
                case null:
                    _text.Append("null;");
                    break;
                case bool b:
                    _text.Append(b ? "true;" : "false;");
                    break;

                // Length first, so no text can be taken for the structure around it.
                case string s:
                    _text.Append('s').Append(s.Length.ToString(CultureInfo.InvariantCulture)).Append(':').Append(s).Append(';');
                    break;
                case Utf8String u:
                    _text.Append('u').Append(Convert.ToHexString(u.Span)).Append(';');
                    break;

                // By bits: -0.0 and 0.0, and NaN payloads, are different constants.
                case double d:
                    _text.Append("f64:").Append(BitConverter.DoubleToInt64Bits(d).ToString("x16", CultureInfo.InvariantCulture)).Append(';');
                    break;
                case float f:
                    _text.Append("f32:").Append(BitConverter.SingleToInt32Bits(f).ToString("x8", CultureInfo.InvariantCulture)).Append(';');
                    break;
                case SqlType type:
                    _text.Append("type:").Append(type.Display).Append(';');
                    break;
                case Schema schema:
                    Items("schema", schema.Columns);
                    break;
                case CteRef cte:
                    Cte(cte);
                    break;
                case LogicalPlan plan:
                    if (!Again(plan))
                    {
                        Record(plan);
                    }

                    break;
                case IReadOnlyDictionary<int, long> map:
                    _text.Append("map(");
                    foreach (var (key, bound) in map.OrderBy(static e => e.Key))
                    {
                        Value(key);
                        Value(bound);
                    }

                    _text.Append(')');
                    break;
                case IEnumerable items:
                    Items("list", items);
                    break;
                default:
                    if (value.GetType() is { IsPrimitive: false, IsEnum: false } t && t.Namespace == typeof(LogicalPlan).Namespace)
                    {
                        Record(value);
                    }
                    else
                    {
                        Scalar(value);
                    }

                    break;
            }
        }

        // A CTE's body as the compiler builds it: it optimizes the body where it meets the reference.
        private void Cte(CteRef cte)
        {
            if (!Again(cte))
            {
                _text.Append("cte(");
                Value(PlanOptimizer.OptimizeCteBody(cte.Plan));
                _text.Append(')');
            }
        }

        // Whether value was written before (then a reference to it is written now).
        private bool Again(object value)
        {
            if (_seen.TryGetValue(value, out var id))
            {
                _text.Append('#').Append(id.ToString(CultureInfo.InvariantCulture)).Append(';');
                return true;
            }

            _seen.Add(value, _seen.Count);
            return false;
        }

        private void Items(string kind, IEnumerable items)
        {
            _text.Append(kind).Append('(');
            foreach (var item in items)
            {
                Value(item);
            }

            _text.Append(')');
        }

        private void Record(object node)
        {
            var type = node.GetType();
            _text.Append(type.Name).Append('{');
            foreach (var property in PropertiesOf(type))
            {
                var value = property.GetValue(node);
                if (EarlierPlans.Omits(type, property.Name, value)
                    || (value is null or false && property.IsDefined(typeof(FingerprintedWhenSetAttribute))))
                {
                    continue;
                }

                _text.Append(property.Name).Append('=');
                Value(value);
            }

            _text.Append('}');
        }

        // A constant: an integer, a decimal, an enum member or a temporal value. Its type is written
        // too: 1 and 1L are different constants.
        private void Scalar(object value)
        {
            var type = value.GetType();
            var text = value switch
            {
                Enum e => e.ToString(),
                Date32 d => d.Days.ToString(CultureInfo.InvariantCulture),
                Time64 t => t.Microseconds.ToString(CultureInfo.InvariantCulture),
                Timestamp t => t.Microseconds.ToString(CultureInfo.InvariantCulture),
                Interval i => string.Create(CultureInfo.InvariantCulture, $"{i.Months}/{i.Micros}"),
                Clast.DatabaseDecimal.Values.Decimal128 d => d.ToString(),
                IFormattable f when type.Namespace == "System" => f.ToString(null, CultureInfo.InvariantCulture),
                _ => throw new NotSupportedException(
                    $"a plan holds a {type}, which {nameof(PlanFingerprint)} does not know how to write"),
            };
            _text.Append(type.Name).Append(':').Append(text).Append(';');
        }
    }
}

/// <summary>
/// A property that a plan record gained when snapshots of the record existed: <see cref="PlanFingerprint"/> writes it
/// only when it is set, by name, so null or false is the plan of before and any other value is another plan.
/// </summary>
[AttributeUsage(AttributeTargets.Property)]
internal sealed class FingerprintedWhenSetAttribute : Attribute;
