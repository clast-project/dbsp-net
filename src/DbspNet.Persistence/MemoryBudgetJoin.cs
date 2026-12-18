// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Core.Circuit;

namespace DbspNet.Persistence;

// docs/design-memory-limits.md, D1/D3: after a join of concurrent saves or loads failed, an out-of-memory in
// any of them is what must surface, whichever task's exception the await happened to rethrow.
internal static class MemoryBudgetJoin
{
    public static bool AnyOutOfMemory(IReadOnlyList<Task> tasks)
    {
        for (var i = 0; i < tasks.Count; i++)
        {
            if (tasks[i].IsFaulted && MemoryBudget.FindOutOfMemory(tasks[i].Exception) is not null)
            {
                return true;
            }
        }

        return false;
    }

    public static void RethrowOutOfMemory(IReadOnlyList<Task> tasks) => MemoryBudget.RethrowOutOfMemory(tasks);

    // One task: no array to allocate while an out-of-memory is being handled.
    public static bool AnyOutOfMemory(Task task) =>
        task.IsFaulted && MemoryBudget.FindOutOfMemory(task.Exception) is not null;

    public static void RethrowOutOfMemory(Task task) => MemoryBudget.RethrowOutOfMemory(task);
}
