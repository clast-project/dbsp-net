// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Collections.Generic;

namespace DbspNet.Sql.Plan;

/// <summary>
/// Limits a walk that counts references to two visits of each plan node, by reference. A plan is a
/// DAG (<see cref="SingleRowGuard"/> uses the subquery it guards twice, and
/// <see cref="Optimizer.PlanCse"/> shares equal subtrees), so a walk down every path takes time
/// exponential in the nesting depth (issue #129). Two visits are enough to tell one reference from
/// several, which is all the callers ask: a node with more than one path to it is visited twice, and
/// so is everything below it. A count is exact when no shared node is above it, else at least 2.
/// </summary>
internal sealed class SharedNodeVisits
{
    private readonly Dictionary<LogicalPlan, int> _visits = new(ReferenceEqualityComparer.Instance);

    /// <summary>Record a visit to <paramref name="node"/>; false from the third on.</summary>
    public bool Enter(LogicalPlan node)
    {
        var n = _visits.GetValueOrDefault(node);
        _visits[node] = n + 1;
        return n < 2;
    }
}
