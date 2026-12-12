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
}

/// <summary>
/// Fault injection for the fail-stop tests (docs/design-robustness.md, Phase 3): every step calls
/// <see cref="Hook"/> before each operator, and every exchange between publishing and waiting, with
/// the circuit (a replica, for a parallel program) and the operator's index. A test throws from it.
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

    internal static void InExchange()
    {
        if (Hook is { } hook && _circuit is { } circuit)
        {
            hook(circuit, _op, StepFaultPoint.InExchange);
        }
    }
}
