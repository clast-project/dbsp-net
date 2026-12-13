// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
namespace DbspNet.Core.Circuit;

/// <summary>
/// Handle used by callers to read values from a circuit output stream. After
/// <see cref="RootCircuit.Step"/>, <see cref="Current"/> exposes the value
/// emitted during that tick.
/// </summary>
public sealed class OutputHandle<T> : IDetachablePort
{
    private Stream<T>? _stream;

    internal OutputHandle(Stream<T> stream)
    {
        _stream = stream;
        ((IReleasableStream)stream).Pinned = true; // read after the step
    }

    /// <summary>The value emitted on this output during the most recent step.</summary>
    public T Current => (_stream ?? throw Detached()).Current;

    void IDetachablePort.Detach() => _stream = null;

    private static ObjectDisposedException Detached() =>
        new(nameof(OutputHandle<T>), "its parallel program was disposed with an abandoned worker");
}
