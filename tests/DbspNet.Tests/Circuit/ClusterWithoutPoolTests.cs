// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Core.Circuit;
using Xunit;

namespace DbspNet.Tests.Circuit;

/// <summary>The thread pool is the process's: no other test runs beside one that takes all of it.</summary>
[CollectionDefinition(nameof(ClusterWithoutPoolTests), DisableParallelization = true)]
public sealed class ClusterWithoutPoolCollection
{
}

/// <summary>What joins a cluster's processes does not need the thread pool: workers may hold all its threads (docs/design-distributed.md, "The control side").</summary>
[Collection(nameof(ClusterWithoutPoolTests))]
public class ClusterWithoutPoolTests
{
    [Fact]
    public void GroupsConnect_WhileEveryPoolThreadIsTaken()
    {
        ThreadPool.GetMaxThreads(out var workers, out var ports);
        ThreadPool.GetMinThreads(out var least, out _);
        using var release = new ManualResetEvent(false);
        using var allDone = new CountdownEvent(1);
        Assert.True(ThreadPool.SetMaxThreads(least, ports));
        try
        {
            for (var i = 0; i < least; i++)
            {
                allDone.AddCount();
                ThreadPool.UnsafeQueueUserWorkItem(
                    _ =>
                    {
                        release.WaitOne();
                        allDone.Signal();
                    },
                    null);
            }

            // The test host has some of them itself.
            Assert.True(SpinWait.SpinUntil(
                () =>
                {
                    ThreadPool.GetAvailableThreads(out var free, out _);
                    return free <= 0;
                },
                HangGuard.Timeout));

            using var server = new TcpControlServer(1, 1, TcpNetwork.Secret);
            using var client = new TcpControlClient(0, 1, TcpNetwork.Secret);
            Exception? refused = null;
            Exception? failed = null;
            var accepts = new Thread(() => refused = Record.Exception(() => server.Accept(TimeSpan.FromSeconds(5))));
            var connects = new Thread(() => failed = Record.Exception(() => client.Connect(server.Address, TimeSpan.FromSeconds(5))));
            accepts.Start();
            connects.Start();
            Assert.True(accepts.Join(HangGuard.Timeout));
            var late = !connects.Join(TimeSpan.FromSeconds(10));
            release.Set(); // also ends a connection that waits for the pool
            Assert.True(connects.Join(HangGuard.Timeout));
            Assert.Equal((null, null, false), (refused, failed, late));
        }
        finally
        {
            release.Set();
            var restored = ThreadPool.SetMaxThreads(workers, ports); // first: other tests need it, whatever became of this one
            allDone.Signal();
            Assert.True(allDone.Wait(HangGuard.Timeout));
            Assert.True(restored);
        }
    }
}
