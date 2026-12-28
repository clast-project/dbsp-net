// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Runtime.ExceptionServices;
using DbspNet.Core.Circuit;

namespace DbspNet.Sql.Compiler;

/// <summary>
/// A step of a parallel query or program fails as the serial step does (docs/design-data-errors.md,
/// "Parallel steps"). <see cref="ParallelCircuit.Step"/> gathers its workers' failures into an
/// <see cref="AggregateException"/>, worker by worker; the serial circuit raises the one exception it
/// meets. So the step raises the first worker's failure itself, with that worker's stack. A hang, which
/// a serial step cannot have, and a step whose workers were only cancelled keep the aggregate. At
/// <c>W == 1</c> the circuit steps inline and raises what its replica raised, as the serial step does, so
/// nothing is unwrapped there: an <see cref="AggregateException"/> an operator raises itself (a failed
/// background read it waited on) keeps its type, message and inner exceptions.
/// </summary>
internal static class ParallelStepErrors
{
    internal static void Step(ParallelCircuit circuit)
    {
        try
        {
            circuit.Step();
        }
        catch (AggregateException e) when (circuit.Shape.LocalWorkers > 1 && e.InnerExceptions is [var first, ..] && first is not (DbspHangException or OperationCanceledException))
        {
            ExceptionDispatchInfo.Throw(first);
        }
    }
}
