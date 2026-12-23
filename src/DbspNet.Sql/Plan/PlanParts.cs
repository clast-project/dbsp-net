// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Collections;
using System.Collections.Generic;
using DbspNet.Sql.Optimizer;
using DbspNet.Sql.Parser.Ast;

namespace DbspNet.Sql.Plan;

/// <summary>
/// Every record a plan or a parsed statement is made of, for the checks that ask whether a program uses
/// a construct (docs/persistence.md, "Migrating to the next release"). Walked by reflection over the
/// properties <see cref="PlanFingerprint"/> covers, so a new kind of node cannot be missed. A CTE's body
/// is walked as the compiler builds it, optimized.
/// </summary>
internal static class PlanParts
{
    public static IEnumerable<object> Of(object root)
    {
        var seen = new HashSet<object>(ReferenceEqualityComparer.Instance);
        var pending = new Stack<object?>();
        pending.Push(root);
        while (pending.TryPop(out var value))
        {
            switch (value)
            {
                case null or string:
                    break;
                case CteRef cte:
                    if (seen.Add(cte))
                    {
                        pending.Push(PlanOptimizer.OptimizeCteBody(cte.Plan));
                    }

                    break;
                case IEnumerable items:
                    foreach (var item in items)
                    {
                        pending.Push(item);
                    }

                    break;
                default:
                    var type = value.GetType();
                    if (type.IsValueType
                        || (type.Namespace != typeof(LogicalPlan).Namespace && type.Namespace != typeof(SqlNode).Namespace)
                        || !seen.Add(value))
                    {
                        break;
                    }

                    yield return value;
                    foreach (var property in PlanFingerprint.PropertiesOf(type))
                    {
                        pending.Push(property.GetValue(value));
                    }

                    break;
            }
        }
    }
}
