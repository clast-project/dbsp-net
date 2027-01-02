// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.Text;
using DbspNet.Core.Circuit;

namespace DbspNet.Cluster;

/// <summary>How a process of the cluster ended.</summary>
internal sealed class ProcessEndedException(string message) : IOException(message);

/// <summary>A process that the launcher started, and reaps.</summary>
/// <remarks>It has threads of its own, which wait for its end, its output and its input, so that whoever asks or tells it something does not, and none of them needs the pool, which workers may hold.</remarks>
internal sealed class ChildProcess : IDisposable
{
    private const int TailLines = 20;
    private const int LineChars = 1000;

    private readonly Process _process;
    private readonly string _name;
    private readonly Queue<string> _tail = new(); // its own lock
    private readonly BlockingCollection<string> _said = [];
    private readonly ManualResetEventSlim _ended = new();
    private readonly Thread[] _threads;

    /// <param name="heard">Given each line that it writes to either output; on two threads.</param>
    /// <param name="ended">Told once it has ended; on a thread of its own.</param>
    internal ChildProcess(string name, ProcessStartInfo start, Action<string>? heard, Action<ChildProcess>? ended)
    {
        _name = name;
        StartInfo = start;
        start.RedirectStandardInput = start.RedirectStandardOutput = start.RedirectStandardError = true;
        start.StandardInputEncoding = start.StandardOutputEncoding = start.StandardErrorEncoding = new UTF8Encoding(encoderShouldEmitUTF8Identifier: false);
        try
        {
            _process = Process.Start(start) ?? throw new InvalidOperationException("nothing was started");
        }
        catch (Exception e)
        {
            throw new ProcessEndedException($"its process could not be started: {e.Message}");
        }

        Pid = _process.Id;
        Identity = ProcessIdentity.Of(Pid);
        var errors = new Thread(() => Hear(_process.StandardError, line =>
        {
            lock (_tail)
            {
                _tail.Enqueue(line.Length > LineChars ? line[..LineChars] + "…" : line);
                if (_tail.Count > TailLines)
                {
                    _tail.Dequeue();
                }
            }

            Pass(line);
        }));
        _threads =
        [
            errors,
            new Thread(() => Hear(_process.StandardOutput, line =>
            {
                FirstLine.TrySetResult(line);
                Pass(line);
            })),
            new Thread(Tell),
            new Thread(() =>
            {
                _process.WaitForExit();
                ExitCode = _process.ExitCode;
                _said.CompleteAdding();
                errors.Join(TimeSpan.FromSeconds(1)); // what it wrote last may be why
                _ended.Set();
                ended?.Invoke(this);
            }),
        ];
        void Pass(string line)
        {
            try
            {
                if (HearingFailure is null)
                {
                    heard?.Invoke(line);
                }
            }
            catch (Exception e)
            {
                HearingFailure = e; // and read on, or the process waits for room in the pipe
            }
        }

        foreach (var thread in _threads)
        {
            (thread.IsBackground, thread.Name) = (true, "DbspCluster-" + name);
            thread.Start();
        }
    }

    internal ProcessStartInfo StartInfo { get; }

    internal int Pid { get; }

    /// <summary>Null if it had ended before anyone could look.</summary>
    internal ProcessIdentity? Identity { get; }

    /// <summary>What it writes first to its standard output.</summary>
    internal TaskCompletionSource<string> FirstLine { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>What whoever was given its lines threw; that one was given no more.</summary>
    internal Exception? HearingFailure { get; private set; }

    /// <summary>Once it has ended.</summary>
    internal int ExitCode { get; private set; }

    /// <summary>How it ended, with the last it wrote to its standard error.</summary>
    internal ProcessEndedException HowItEnded()
    {
        string[] tail;
        lock (_tail)
        {
            tail = [.. _tail];
        }

        var signal = !OperatingSystem.IsWindows() && ExitCode is > 128 and < 128 + 65 ? $" (signal {ExitCode - 128})" : "";
        return new(string.Create(CultureInfo.InvariantCulture, $"its process {Pid} ended with exit code {ExitCode}{signal}; ")
            + (tail.Length == 0 ? "it wrote nothing to its standard error" : "the last it wrote to its standard error: " + string.Join("\n", tail)));
    }

    /// <summary>A line for its standard input. Does not wait for it to be read. One that it has ended before is dropped.</summary>
    internal void Say(string line)
    {
        try
        {
            _said.Add(line);
        }
        catch (InvalidOperationException)
        {
            // It has ended.
        }
    }

    /// <summary>After what was said, its standard input ends.</summary>
    internal void CloseInput() => _said.CompleteAdding();

    /// <summary>Wait until it has ended and been reaped.</summary>
    internal bool Ended(TimeSpan patience) => _ended.Wait(patience);

    /// <summary>Wait until it runs no more. Asks the system: on macOS .NET sees no process end as long as another of its children is stopped (<c>waitid</c> gives it that one, over and over).</summary>
    internal bool Stopped(TimeSpan patience)
    {
        var limit = new Deadline(patience);
        while (Identity is { Runs: true })
        {
            if (limit.Over)
            {
                return false;
            }

            Ended(TimeSpan.FromMilliseconds(20));
        }

        return true;
    }

    internal void Kill()
    {
        try
        {
            _process.Kill();
        }
        catch (Exception e) when (e is InvalidOperationException or System.ComponentModel.Win32Exception)
        {
            // It has ended, or is about to.
        }
    }

    private void Tell()
    {
        try
        {
            using var input = _process.StandardInput; // the process's own Dispose leaves it open
            foreach (var line in _said.GetConsumingEnumerable())
            {
                input.Write(line + "\n");
                input.Flush();
            }
        }
        catch (Exception e) when (e is IOException or ObjectDisposedException or InvalidOperationException)
        {
            // It reads no more.
        }
    }

    private static void Hear(StreamReader from, Action<string> line)
    {
        try
        {
            while (from.ReadLine() is { } text)
            {
                line(text);
            }
        }
        catch (Exception e) when (e is IOException or ObjectDisposedException)
        {
        }
    }

    /// <summary>Once it has ended. Does not wait for its output if another process holds that, such as one that it started.</summary>
    public void Dispose()
    {
        var limit = new Deadline(TimeSpan.FromSeconds(1));
        foreach (var thread in _threads)
        {
            if (thread != Thread.CurrentThread)
            {
                thread.Join(limit.Left);
            }
        }

        _process.Dispose(); // not the streams of a thread that still reads: closing one waits for that read, and so for whoever holds the other end
    }

    public override string ToString() => $"{_name} (process {Pid})";
}
