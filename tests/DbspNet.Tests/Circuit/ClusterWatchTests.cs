// Copyright (c) clast-project. All rights reserved.
// Licensed under the MIT License. See LICENSE in the project root for license information.
using DbspNet.Core.Circuit;
using Xunit;
using static DbspNet.Core.Circuit.GroupState;

namespace DbspNet.Tests.Circuit;

/// <summary>The cluster's deadlock rule by itself (docs/design-distributed.md, D10): what it says of every kind of report, and that it is
/// right about any run, from one round of them.</summary>
public class ClusterWatchTests
{
    // The first message of each link that is missing, so that each can be told from the others.
    private static MissingMessage Missing(int from, int to) => new(10 - from, "x", (10 * from) + to, 3);

    /// <summary>Links are "from>to sent/received" and, if the receiver has a marker, "/marked".</summary>
    private static ClusterFinding Decide(GroupState[] groups, string links)
    {
        var n = groups.Length;
        var reports = groups.Select(s => new GroupReport(s, new long[n], new long[n], new long[n], new MissingMessage?[n], [])).ToArray();
        foreach (var link in links.Split(' ', StringSplitOptions.RemoveEmptyEntries))
        {
            var (from, to) = (link[0] - '0', link[2] - '0');
            var counts = link[4..].Split('/').Select(long.Parse).ToArray();
            reports[from].Sent[to] = counts[0];
            reports[to].Received[from] = counts[1];
            if (counts.Length > 2)
            {
                reports[to].Marked[from] = counts[2];
                reports[to].Missing[from] = counts[1] < counts[2] ? Missing(from, to) : null;
            }
        }

        return ClusterWatch.Decide(7, reports);
    }

    public static TheoryData<string, string, string> Cases => new()
    {
        // Somebody can go on, or fails by itself.
        { "Quiet Running", "0>1:4/4 1>0:4/4", "nothing" },
        { "Running Quiet", "0>1:4/4 1>0:4/2/4", "nothing" },
        { "Quiet Stuck", "0>1:4/4 1>0:4/4", "nothing" },
        { "Stuck Quiet Quiet", "0>1:4/2/4", "nothing" },
        { "Done Running", "", "nothing" },
        { "Done Done", "", "nothing" },

        // Nothing is on its way.
        { "Quiet Quiet", "0>1:4/4 1>0:5/5", "deadlock" },
        { "Quiet Quiet", "", "deadlock" },
        { "Done Quiet", "0>1:4/4 1>0:4/4", "deadlock" },
        { "Quiet Done Quiet", "0>2:1/1 2>0:3/3", "deadlock" },

        // A group that is done takes nothing more: what came too late for it was not lost.
        { "Quiet Done", "0>1:4/2 1>0:4/4", "deadlock" },
        { "Quiet Done", "0>1:4/2/4 1>0:4/4", "deadlock" },
        { "Quiet Done", "0>1:4/2/4 1>0:4/3/4", "lost 1>0" },

        // It may only be slow.
        { "Quiet Quiet", "0>1:4/2", "ask 0>1" },
        { "Quiet Quiet", "0>1:4/2 1>0:4/0", "ask 0>1 1>0" },
        { "Quiet Done", "1>0:4/3", "ask 1>0" },
        { "Quiet Quiet", "0>1:4/2/3", "ask 0>1" }, // the fourth was sent after the marker
        { "Quiet Quiet", "0>1:4/3/3", "ask 0>1" },
        { "Quiet Quiet", "0>1:3/4", "ask 0>1" },   // it was sent after its sender's report

        // The totals agree, 5 sent and 5 received, and the links do not. One round of totals would call it a deadlock.
        { "Quiet Quiet", "0>1:3/2 1>0:2/3", "ask 0>1 1>0" },
        { "Quiet Quiet Quiet", "0>1:3/2 1>2:2/2 2>0:4/5", "ask 0>1 2>0" },

        // Nothing sent before the marker can still come.
        { "Quiet Quiet", "0>1:4/2/4 1>0:1/1", "lost 0>1" },
        { "Quiet Quiet", "0>1:4/4/4 1>0:1/0/1", "lost 1>0" },

        // One link has lost something, and another may bring what makes its group go on: which loss is named must not depend on that.
        { "Quiet Quiet", "0>1:4/2/4 1>0:4/2", "ask 1>0" },
        { "Quiet Quiet Quiet", "0>1:4/2/4 1>2:4/2/3", "ask 1>2" },

        // The lowest exchange, then source, then receiver. Exchanges fall as the senders rise here.
        { "Quiet Quiet", "0>1:4/2/4 1>0:4/2/4", "lost 1>0" },
        { "Quiet Quiet Quiet", "2>1:4/2/4 0>1:4/2/4 1>2:4/2/4 2>0:4/2/4", "lost 2>0" },
    };

    [Theory]
    [MemberData(nameof(Cases))]
    public void TheRule_SaysWhatTheReportsShow(string groups, string links, string expected)
    {
        var found = Decide([.. groups.Split(' ').Select(Enum.Parse<GroupState>)], links);
        var said = found.Verdict?.Message is not { } verdict
            ? found.Unsettled.Count == 0 ? "nothing" : "ask " + string.Join(" ", found.Unsettled.Order().Select(l => $"{l.From}>{l.To}"))
            : verdict.Contains("(a deadlock)", StringComparison.Ordinal) ? "deadlock" : "lost";
        if (expected.StartsWith("lost ", StringComparison.Ordinal))
        {
            var (from, to) = (expected[5] - '0', expected[7] - '0');
            var m = Missing(from, to);
            Assert.Equal(
                $"Tick 7 of the cluster hung: a message from group {from} to group {to} was lost: message 3 of worker {m.Source} in exchange {m.Exchange} (x).",
                found.Verdict!.Message);
            return;
        }

        Assert.Equal(expected, said);
    }

    [Fact]
    public void LossesOfOneExchange_AreNamedBySourceThenReceiver()
    {
        GroupReport Of(params MissingMessage?[] missing) =>
            new(Quiet, [1, 1, 1], [0, 0, 0], [1, 1, 1], missing, []);
        var found = ClusterWatch.Decide(1, [
            Of(null, new(4, "x", 9, 0), new(4, "x", 8, 1)),
            Of(new(4, "x", 7, 2), null, new(4, "x", 8, 0)),
            Of(new(4, "x", 7, 3), new(4, "x", 9, 0), null),
        ]);
        Assert.Contains("from group 0 to group 1 was lost: message 2 of worker 7", found.Verdict!.Message, StringComparison.Ordinal);
    }

    /// <summary>
    /// Runs of a made-up protocol, in which a group that takes a message may send some more, on links that change the order and lose some, but bring
    /// a marker after what was sent before it. The groups report one after another, at any moment. Whenever the rule gives a verdict, no group can
    /// go on, nothing is on its way, and it is a loss if and only if something was lost; and it always gives one in the end.
    /// </summary>
    [Fact]
    public void OneRoundOfReports_IsEnough_ButNotOfTotals()
    {
        var (deadlocks, losses, misledByTotals) = (0, 0, 0);
        for (var seed = 0; seed < 20_000; seed++)
        {
            var run = new Run(seed);
            ClusterFinding found;
            var rounds = 0;
            do
            {
                Assert.True(++rounds < 10_000, $"seed {seed}: no verdict");
                var reports = run.Round();
                found = ClusterWatch.Decide(1, reports);
                if (reports.All(r => r.State != Running) && !run.Over && reports.Sum(r => r.Sent.Sum()) == reports.Sum(r => r.Received.Sum()))
                {
                    misledByTotals++;
                }

                foreach (var (from, to) in found.Unsettled)
                {
                    run.Mark(from, to);
                }
            }
            while (found.Verdict is null);

            Assert.True(run.Over, $"seed {seed}: a verdict, and the run goes on");
            var lost = !found.Verdict.Message.Contains("(a deadlock)", StringComparison.Ordinal);
            Assert.Equal(run.Lost, lost);
            _ = lost ? losses++ : deadlocks++;
        }

        Assert.True(deadlocks > 1000 && losses > 1000 && misledByTotals > 10, $"{deadlocks} deadlocks, {losses} losses, {misledByTotals} rounds whose totals mislead");
    }

    private sealed class Run
    {
        private readonly Random _rng;
        private readonly int _n;
        private readonly int _done;       // this group is done from the start, or -1
        private readonly int[] _toSend;   // by group: what it will send before it waits again
        private readonly long[,] _sent;
        private readonly long[,] _received;
        private readonly long[,] _marked;
        private readonly List<long>[,] _links; // 0: a message; else a marker of so many
        private readonly bool _loses;
        private int _budget;

        public Run(int seed)
        {
            _rng = new Random(seed);
            _n = _rng.Next(2, 5);
            _done = _n > 2 && _rng.Next(3) == 0 ? _rng.Next(_n) : -1;
            _loses = _rng.Next(2) == 0;
            _budget = _rng.Next(3, 15);
            _toSend = [.. Enumerable.Range(0, _n).Select(g => g == _done ? 0 : _rng.Next(3))];
            (_sent, _received, _marked) = (new long[_n, _n], new long[_n, _n], new long[_n, _n]);
            _links = new List<long>[_n, _n];
            foreach (var (i, j) in Pairs())
            {
                _links[i, j] = [];
            }
        }

        /// <summary>A message that some group still waits for is gone.</summary>
        public bool Lost { get; private set; }

        /// <summary>No group can go on.</summary>
        public bool Over => _toSend.All(s => s == 0) && Pairs().All(p => p.To == _done || !_links[p.From, p.To].Contains(0));

        private IEnumerable<(int From, int To)> Pairs() =>
            from i in Enumerable.Range(0, _n) from j in Enumerable.Range(0, _n) where i != j select (i, j);

        public void Mark(int from, int to)
        {
            if (_toSend[from] == 0)
            {
                _links[from, to].Add(_sent[from, to]);
            }
        }

        public GroupReport[] Round()
        {
            var reports = new GroupReport[_n];
            var order = Enumerable.Range(0, _n).ToArray();
            _rng.Shuffle(order);
            foreach (var g in order)
            {
                for (var steps = _rng.Next(6); steps > 0; steps--)
                {
                    Step();
                }

                var others = Enumerable.Range(0, _n);
                reports[g] = new GroupReport(
                    g == _done ? Done : _toSend[g] > 0 ? Running : Quiet,
                    [.. others.Select(o => _sent[g, o])],
                    [.. others.Select(o => _received[o, g])],
                    [.. others.Select(o => _marked[o, g])],
                    [.. others.Select(o => _marked[o, g] > _received[o, g] ? Missing(o, g) : null)],
                    []);
            }

            return reports;
        }

        // Some group sends, or some message or marker comes.
        private void Step()
        {
            var senders = Enumerable.Range(0, _n).Where(g => _toSend[g] > 0).ToArray();
            var links = Pairs().Where(p => _links[p.From, p.To].Count > 0).ToArray();
            if (senders.Length + links.Length == 0)
            {
                return;
            }

            var pick = _rng.Next(senders.Length + links.Length);
            if (pick < senders.Length)
            {
                var from = senders[pick];
                var to = _rng.Next(_n - 1);
                to += to >= from ? 1 : 0;
                _toSend[from]--;
                _sent[from, to]++;
                if (_loses && _rng.Next(8) == 0)
                {
                    Lost |= to != _done;
                }
                else
                {
                    _links[from, to].Add(0);
                }

                return;
            }

            var (i, j) = links[pick - senders.Length];
            var link = _links[i, j];
            var marker = link.FindIndex(e => e != 0);
            var at = marker < 0 ? _rng.Next(link.Count) : marker == 0 ? 0 : _rng.Next(marker);
            var what = link[at];
            link.RemoveAt(at);
            if (what != 0)
            {
                _marked[i, j] = what;
            }
            else if (j != _done)
            {
                _received[i, j]++;
                if (_budget > 0)
                {
                    _budget--;
                    _toSend[j] += _rng.Next(3);
                }
            }
        }
    }

    // ---- a group's state ----

    [Fact]
    public void AGroupsState_IsWhatItsWorkersCanStillDo()
    {
        WorkerProgress[] Workers(int n) => [.. Enumerable.Range(0, n).Select(w => new WorkerProgress(RootCircuit.Build(_ => { }), new WorkerIdentity(w, w)))];
        var outside = new WaitPointTests.Gate(outside: true);
        var inside = new WaitPointTests.Gate(outside: false);
        var done = new WaitPointTests.Gate(outside: false);

        var two = Workers(2);
        Assert.Equal(Running, GroupReport.StateOf(two));
        two[0].EnterWait(WorkerState.AtExchange, outside);
        Assert.Equal(Running, GroupReport.StateOf(two));
        two[1].EnterWait(WorkerState.AtExchange, inside);
        Assert.Equal(Quiet, GroupReport.StateOf(two)); // the second waits for the first
        two[1].ExitWait();
        two[1].EnterWait(WorkerState.AtDone, done);
        Assert.Equal(Quiet, GroupReport.StateOf(two));
        two[0].ExitWait();
        two[0].EnterWait(WorkerState.AtExchange, inside);
        Assert.Equal(Stuck, GroupReport.StateOf(two));
        two[0].ExitWait();
        two[0].EnterWait(WorkerState.AtDone, done);
        Assert.Equal(Running, GroupReport.StateOf(two)); // about to end the tick

        var one = Workers(1);
        one[0].EnterWait(WorkerState.AtExchange, outside);
        Assert.Equal(Quiet, GroupReport.StateOf(one));

        // Released, though its thread has yet to run.
        outside.Open();
        Assert.Equal(Running, GroupReport.StateOf(one));
    }

    [Theory]
    [InlineData("moves")]
    [InlineData("released")]
    [InlineData("failed")]
    public void AWorkerThatChangesBetweenTheReads_IsNotWaiting(string how)
    {
        var workers = Enumerable.Range(0, 2).Select(w => new WorkerProgress(RootCircuit.Build(_ => { }), new WorkerIdentity(w, w))).ToArray();
        var status = new int[2];
        var gate = new WaitPointTests.Gate(outside: true);
        foreach (var w in workers)
        {
            w.Status = status;
            w.EnterWait(WorkerState.AtExchange, gate);
        }

        Assert.Equal(Quiet, GroupReport.StateOf(workers));
        Assert.Equal(Running, GroupReport.StateOf(workers, () =>
        {
            switch (how)
            {
                case "moves":
                    workers[0].ExitWait();
                    workers[0].EnterWait(WorkerState.AtExchange, gate);
                    break;
                case "released":
                    gate.Open();
                    break;
                default:
                    status[1] = WorkerProgress.Failed;
                    break;
            }
        }));
    }

    // ---- the marker ----

    [Fact]
    public void AMarker_IsReadAsItWasWritten_OrRefused()
    {
        foreach (var marker in new[] { new GroupMarker(0, []), new GroupMarker(long.MaxValue, [(3, 1, 70_000), (3, 2, 1), (int.MaxValue, 0, int.MaxValue)]) })
        {
            var bytes = marker.Encode();
            var read = GroupMarker.Decode(bytes);
            Assert.Equal(marker.Total, read.Total);
            Assert.Equal(marker.Tick, read.Tick);
            for (var i = 0; i < bytes.Length; i++)
            {
                var bad = bytes.ToArray();
                bad[i] ^= 1;
                Assert.Throws<InvalidDataException>(() => GroupMarker.Decode(bad));
                Assert.Throws<InvalidDataException>(() => GroupMarker.Decode(bytes.AsSpan(0, i)));
            }
        }

        // The checksum is right, and the rest is not.
        foreach (var (at, value) in new[] { (0, 1), (4, 1), (4, -1), (4, int.MaxValue) })
        {
            var bytes = new GroupMarker(5, []).Encode();
            System.Buffers.Binary.BinaryPrimitives.WriteInt32LittleEndian(bytes.AsSpan(at), value);
            System.Buffers.Binary.BinaryPrimitives.WriteUInt64LittleEndian(bytes.AsSpan(bytes.Length - 8), DbspNet.Core.IO.ContentChecksum.Of(bytes.AsSpan(0, bytes.Length - 8)));
            Assert.Throws<InvalidDataException>(() => GroupMarker.Decode(bytes));
        }

        var header = GroupMessage.Marker(3, 4, 5);
        Assert.True(header.IsMarker);
        var written = new byte[GroupMessage.Bytes];
        header.Write(written);
        Assert.Equal(header, GroupMessage.Read(written));
    }
}
