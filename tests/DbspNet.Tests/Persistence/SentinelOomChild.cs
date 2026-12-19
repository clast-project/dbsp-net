// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Core.Operators.Stateful.Blocks;

namespace DbspNet.Tests.Persistence;

/// <summary>
/// #92: the real pressure sentinel's re-arm, failing, in a process of its own (`sentinel-oom-child`). The
/// child starts the monitor, swaps its factory for one that throws <see cref="OutOfMemoryException"/>, and
/// collects until the real finalizer has hit that failure <see cref="Failures"/> times and measured as many
/// more. An exception escaping the finalizer aborts the child (exit 134); a finalizer that stopped going
/// through the factory never calls it (exit 3).
/// </summary>
internal static class SentinelOomChild
{
    public const int Failures = 3;

    public static int Run()
    {
        if (!MemoryPressure.Monitoring)
        {
            Console.Error.WriteLine("monitor off: run with DBSPNET_PRESSURE unset or on");
            return 2;
        }

        // Wait for the monitor's first measurement, so the sentinel is the real one and armed.
        for (var i = 0; i < 50 && Interlocked.Read(ref MemoryPressure.Samples) == 0; i++)
        {
            Collect();
        }

        var calls = 0;
        var before = Interlocked.Read(ref MemoryPressure.Samples);
#pragma warning disable CA2201 // the exception a failed allocation throws
        MemoryPressure.SentinelFactory = () =>
        {
            Interlocked.Increment(ref calls);
            throw new OutOfMemoryException();
        };
#pragma warning restore CA2201

        for (var i = 0; i < 100 && (Volatile.Read(ref calls) < Failures
            || Interlocked.Read(ref MemoryPressure.Samples) - before < Failures); i++)
        {
            Collect();
        }

        var samples = Interlocked.Read(ref MemoryPressure.Samples) - before;
        Console.Out.WriteLine($"factory failures {calls}, samples since {samples}");
        return calls >= Failures && samples >= Failures ? 0 : 3;
    }

    private static void Collect()
    {
        GC.Collect(GC.MaxGeneration, GCCollectionMode.Forced, blocking: true);
        GC.WaitForPendingFinalizers();
    }
}
