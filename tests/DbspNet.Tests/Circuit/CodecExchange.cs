// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using System.Collections.Concurrent;
using System.Globalization;
using DbspNet.Core.Circuit;

namespace DbspNet.Tests.Circuit;

/// <summary>What went through the codec exchanges that share it, so a run is known not to have bypassed them.</summary>
internal sealed class CodecStats
{
    /// <summary>The whole test process's, under <c>DBSPNET_EXCHANGE_CODEC_STATS</c>.</summary>
    public static CodecStats Suite { get; } = new();

    public long Circuits;
    public long Frames;
    public long Bytes;

    /// <summary>Completions decoded, by exchange label.</summary>
    public ConcurrentDictionary<string, long> CompletionsOf { get; } = new();

    public long Completions => CompletionsOf.Values.Sum();

    /// <summary>Batches decoded, by exchange label and by how each of their buckets was held.</summary>
    public ConcurrentDictionary<(string Label, string Kind), long> Batches { get; } = new();

    public long BatchCount => Batches.Values.Sum();

    public void Append(string path)
    {
        var lines = string.Create(CultureInfo.InvariantCulture,
            $"codec circuits {Circuits} batches {BatchCount} frames {Frames} bytes {Bytes} completions {Completions}\n")
            + string.Concat(Batches.OrderBy(b => b.Key).Select(b => string.Create(CultureInfo.InvariantCulture, $"  {b.Key.Label} {b.Key.Kind} {b.Value}\n")));
        try
        {
            File.AppendAllText(path, lines);
        }
        catch (IOException)
        {
            // Another process of the run is writing: its line does as well, and an exit handler must not change the exit code.
        }
    }
}

/// <summary>
/// The exchange backend of the codec tests (docs/design-distributed.md, D14): a <see cref="LocalExchange{TBatch}"/> of frames.
/// The sender's worker encodes in Send, the receiver's decodes in Receive, and a completion crosses as a frame of
/// its own, after the batches it counts. Whoever holds a frame owns its buffer: the receiver returns it once decoded. A
/// broadcast is encoded for each destination, so no buffer is shared. The barrier, the wait point and the abort are the local
/// exchange's.
/// </summary>
internal sealed class CodecExchanges(CodecStats stats) : IExchangeFactory
{
    private int _created;

    /// <summary>Called on the worker's thread before each encode and decode (a test makes one fail).</summary>
    public Action<string, WorkerIdentity, bool>? Before { get; init; }

    public IExchangeBackend<TBatch> Create<TBatch>(ExecutionShape shape, int id, string label)
    {
        if (id != _created++)
        {
            throw new InvalidOperationException($"exchange {id} created as number {_created - 1}: a factory serves one circuit");
        }

        if (id == 0)
        {
            Interlocked.Increment(ref stats.Circuits);
        }

        return new CodecExchange<TBatch>(shape, label, stats, Before);
    }

    public void Dispose()
    {
    }
}

internal sealed class CodecExchange<TBatch>(ExecutionShape shape, string label, CodecStats stats, Action<string, WorkerIdentity, bool>? before)
    : IExchangeBackend<TBatch>
{
    // One batch's frames, or a completion's one.
    private readonly LocalExchange<List<ExchangeFrame>> _frames = new(shape, label);

    public int Id
    {
        get => _frames.Id;
        set => _frames.Id = value;
    }

    public string Label => label;

    public ExchangeCensusMatrix? Census => _frames.Census;

    public ExchangePort<TBatch> OpenPort(WorkerIdentity worker, CodecSource<TBatch>? codec, CancellationToken abort) =>
        new Port(this, worker, codec ?? throw new ArgumentNullException(nameof(codec)), _frames.OpenPort(worker, codec: null, abort));

    // Undelivered frames are left to the collector: an abandoned worker may still read one.
    public void Dispose() => _frames.Dispose();

    private sealed class Port(CodecExchange<TBatch> exchange, WorkerIdentity worker, CodecSource<TBatch> codec, ExchangePort<List<ExchangeFrame>> frames)
        : ExchangePort<TBatch>(exchange, worker, frames.Workers)
    {
        private readonly (long Batches, long Rows)[] _sent = new (long, long)[frames.Workers];
        private readonly (long Batches, long Rows)[] _received = new (long, long)[frames.Workers];
        private readonly ExchangeCompletion?[] _completed = new ExchangeCompletion?[frames.Workers];

        internal override int HeldBuckets => frames.HeldBuckets;

        internal override void Send(int destination, TBatch batch, long rows)
        {
            exchange.Before(Worker, decoding: false);
            var message = new List<ExchangeFrame>();
            try
            {
                codec.Codec.Encode(batch, rows, message.Add);
                frames.Send(destination, message, 0);
            }
            catch
            {
                Return(message);
                throw;
            }

            _sent[destination].Batches++;
            _sent[destination].Rows += rows;
        }

        internal override void Multicast(ReadOnlySpan<int> destinations, TBatch batch, long rows)
        {
            foreach (var j in destinations)
            {
                Send(j, batch, rows);
            }
        }

        internal override void Broadcast(TBatch batch, long rows)
        {
            for (var j = 0; j < Workers; j++)
            {
                Send(j, batch, rows);
            }
        }

        internal override void Complete(Int128[]? metadata = null)
        {
            for (var j = 0; j < Workers; j++)
            {
                frames.Send(j, [new ExchangeCompletion(_sent[j].Batches, _sent[j].Rows, metadata).Encode()], 0);
            }

            frames.Complete();
            Array.Clear(_sent);
            Array.Clear(_received);
            Array.Clear(_completed);
        }

        internal override void Await() => frames.Await();

        internal override bool Receive(out int source, out TBatch batch)
        {
            while (frames.Receive(out source, out var message))
            {
                try
                {
                    if ((FrameType)message[0].Memory.Span[5] == FrameType.Completion)
                    {
                        Complete(source, message);
                        continue;
                    }

                    if (_completed[source] is not null)
                    {
                        throw new ExchangeFrameException(codec.Exchange, "a batch after its source completed");
                    }

                    exchange.Before(Worker, decoding: true);
                    batch = Decode(source, message);
                    return true;
                }
                finally
                {
                    Return(message);
                }
            }

            for (var j = 0; j < Workers; j++)
            {
                if (_completed[j] is null)
                {
                    throw new ExchangeFrameException(codec.Exchange, $"worker {j} never completed");
                }
            }

            batch = default!;
            return false;
        }

        private TBatch Decode(int source, List<ExchangeFrame> message)
        {
            var kind = Kinds(message[0]);
            var decoder = codec.Codec.NewDecoder();
            var whole = false;
            foreach (var frame in message)
            {
                whole = decoder.Add(frame.Memory);
                Interlocked.Add(ref exchange.Stats.Bytes, frame.Memory.Length);
            }

            if (!whole)
            {
                throw new ExchangeFrameException(codec.Exchange, "a batch without its last frame");
            }

            var batch = decoder.Finish(out var rows);
            _received[source].Batches++;
            _received[source].Rows += rows;
            Interlocked.Add(ref exchange.Stats.Frames, message.Count);
            exchange.Stats.Batches.AddOrUpdate((exchange.Label, kind), 1, static (_, n) => n + 1);
            return batch;
        }

        private void Complete(int source, List<ExchangeFrame> message)
        {
            var completion = ExchangeCompletion.Decode(codec.Exchange, message[0].Memory);
            if ((completion.Batches, completion.Rows) != _received[source])
            {
                throw new ExchangeFrameException(codec.Exchange,
                    $"worker {source} completed with {completion.Batches} batches and {completion.Rows} rows, where {_received[source]} came");
            }

            _completed[source] = completion;
            exchange.Stats.CompletionsOf.AddOrUpdate(exchange.Label, 1, static (_, n) => n + 1);
        }

        internal override long ReceivedRows
        {
            get
            {
                _ = frames.ReceivedRows; // throws unless everything was received
                return _completed.Sum(c => c!.Value.Rows);
            }
        }

        internal override Int128[]? Metadata(int source)
        {
            _ = frames.Metadata(source);
            return _completed[source]!.Value.Metadata;
        }

        private static void Return(List<ExchangeFrame> message)
        {
            foreach (var frame in message)
            {
                frame.Dispose();
            }
        }

        // The buckets' kinds, from the description a batch's first frame starts with (SectionCodec).
        private static string Kinds(ExchangeFrame first)
        {
            var description = first.Memory.Span[(ExchangeFrames.HeaderBytes + 8)..];
            static string One(ReadOnlySpan<byte> d) => (BucketKind)d[0] + (d[1] == 1 ? "-spilled" : "");
            return typeof(TBatch).Name.StartsWith("DualBucket", StringComparison.Ordinal)
                ? One(description) + "+" + One(description[24..])
                : One(description);
        }
    }

    private CodecStats Stats => stats;

    private void Before(WorkerIdentity worker, bool decoding) => before?.Invoke(label, worker, decoding);
}
