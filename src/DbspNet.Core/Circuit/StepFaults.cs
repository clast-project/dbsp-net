// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
namespace DbspNet.Core.Circuit;

/// <summary>Where <see cref="StepFaults.Hook"/> is called inside a step.</summary>
internal enum StepFaultPoint
{
    /// <summary>Before an operator steps.</summary>
    BeforeOperator,

    /// <summary>Inside an exchange, after this worker published its buckets and before it waits for
    /// its peers'.</summary>
    InExchange,

    /// <summary>Inside a data-parallel job's phase sync, before this worker waits for its peers. The
    /// operator index is -1.</summary>
    InPhaseSync,

    /// <summary>Inside a barrier wait, in the pressure relief run between wait slices (a spill), before
    /// it freezes anything. The operator index is the exchange's, or -1 at "done" (the step has
    /// ended).</summary>
    InRelief,
}

/// <summary>
/// Fault injection for the fail-stop tests (docs/design-robustness.md, Phase 3): every step calls
/// <see cref="Hook"/> before each operator, and every exchange between publishing and waiting, with
/// the circuit (a replica, for a parallel program) and the operator's index. A test throws from it, or
/// blocks in it (a stuck worker, for the hang watch), or throws <see cref="SkipRest"/> (a worker that
/// skips a rendezvous its peers wait at: a deadlock).
/// </summary>
/// <remarks>Not a setting: nothing outside a test sets it, and when it is null (always, in
/// production) each operator pays one static read.</remarks>
internal static class StepFaults
{
    /// <summary>Called at each fault point; null: nothing.</summary>
    internal static volatile Action<RootCircuit, int, StepFaultPoint>? Hook;

    [ThreadStatic]
    private static RootCircuit? _circuit;

    [ThreadStatic]
    private static int _op;

    internal static void BeforeOperator(RootCircuit circuit, int op)
    {
        if (Hook is { } hook)
        {
            _circuit = circuit;
            _op = op;
            hook(circuit, op, StepFaultPoint.BeforeOperator);
        }
    }

    /// <summary>After a step: forget the circuit, so the hook keeps no circuit alive.</summary>
    internal static void EndStep()
    {
        _circuit = null;
    }

    /// <summary>
    /// Thrown by a hook: the worker leaves its step or job here as if it had finished it, so its peers
    /// wait at a rendezvous it never reaches (docs/design-robustness.md, Phase 3, "Hang detection"). The
    /// parallel driver takes it as a finished job, not a fault.
    /// </summary>
    internal sealed class SkipRest : Exception
    {
        public SkipRest()
            : base("test: skip the rest of this worker's step")
        {
        }
    }

    internal static void InPhaseSync(RootCircuit circuit)
    {
        if (Hook is { } hook)
        {
            hook(circuit, -1, StepFaultPoint.InPhaseSync);
        }
    }

    internal static void InRelief(RootCircuit circuit, int op)
    {
        if (Hook is { } hook)
        {
            hook(circuit, op, StepFaultPoint.InRelief);
        }
    }

    internal static void InExchange()
    {
        if (Hook is { } hook && _circuit is { } circuit)
        {
            hook(circuit, _op, StepFaultPoint.InExchange);
        }
    }
}
