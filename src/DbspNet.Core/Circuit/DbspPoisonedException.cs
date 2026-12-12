// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
namespace DbspNet.Core.Circuit;

/// <summary>
/// Thrown by every step, checkpoint and batch call on a circuit or runner whose step failed
/// (docs/design-robustness.md, Phase 3, "Fail-stop plus restore"): the step left operator state
/// partly updated, so nothing may run on it or persist it. The host recovers by restoring from the
/// last checkpoint (<c>ProgramRunner.RecoverAsync</c>, or a new runner). <see cref="Exception.InnerException"/>
/// is the original fault.
/// </summary>
public sealed class DbspPoisonedException : InvalidOperationException
{
    public DbspPoisonedException()
        : base("The circuit faulted on a previous step.")
    {
    }

    public DbspPoisonedException(string message)
        : base(message)
    {
    }

    public DbspPoisonedException(string message, Exception? innerException)
        : base(message, innerException)
    {
    }

    /// <summary>The message for a call refused after <paramref name="fault"/>, at <paramref name="what"/>.</summary>
    public static DbspPoisonedException After(string what, Exception fault) =>
        new($"{what} faulted on a previous step ({fault.GetType().Name}: {fault.Message}) and is poisoned: its state is "
            + "partly updated. Recover it from the last checkpoint (ProgramRunner.RecoverAsync, or a new runner).", fault);
}
