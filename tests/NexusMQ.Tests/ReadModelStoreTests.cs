using NexusMQ.Core;
using NexusMQ.Core.Persistence;

namespace NexusMQ.Tests;

/// <summary>
/// The copy a follower or standby answers stale reads from (<see cref="ReadModelStore"/>) must count exactly what the leader
/// counts, whatever changes it applied and whenever its index was built. Here a broker writes through the store the way a
/// leader's changes reach a follower, and the copy's answers are compared with the broker's own.
/// </summary>
public sealed class ReadModelStoreTests : IDisposable
{
    private readonly string _dir = Path.Combine(Path.GetTempPath(), "nexusmq-copy-" + Guid.NewGuid().ToString("N"));
    private readonly List<IDisposable> _stores = [];

    /// <summary>A follower's store: durable (the in-memory store keeps nothing, so there would be no copy).</summary>
    private ReadModelStore NewCopy()
    {
        var store = new ReadModelStore(new FileMessageStore(Path.Combine(_dir, _stores.Count.ToString())));
        _stores.Add(store);
        return store;
    }

    public void Dispose()
    {
        foreach (var s in _stores) s.Dispose();
        try { Directory.Delete(_dir, true); } catch { }
    }
    private static OutgoingMessage Msg(int i, DateTimeOffset? at = null) => new() { MessageId = $"m{i}", Body = [(byte)i], ScheduledEnqueueTimeUtc = at };

    /// <summary>What the copy can know: locked messages count as active, and locks/totals are the leader's.</summary>
    private static object Comparable(EntityStats s, bool fromLeader) => new
    {
        s.Path, s.Kind,
        Active = fromLeader ? s.Active + s.Locked : s.Active,
        s.Scheduled, s.Deferred, s.DeadLetter
    };

    private static void AssertSame(Broker leader, ReadModelStore copy)
    {
        Assert.Equal(leader.GetStats().Select(s => Comparable(s, true)), copy.GetStats().Select(s => Comparable(s, false)));
    }

    private static async Task Workload(Broker b, ManualTimeProvider time, int round)
    {
        var o = round * 100;
        b.Send("orders", [.. Enumerable.Range(o, 10).Select(i => Msg(i))]);
        b.Send("orders", [Msg(o + 50, time.GetUtcNow().AddMinutes(5))]);           // scheduled
        b.Send("events", [.. Enumerable.Range(o + 20, 4).Select(i => Msg(i))]);     // to both subscriptions
        var got = await b.ReceiveAsync("orders", 5, TimeSpan.Zero);
        b.Complete("orders", got[0].LockToken!.Value);                              // removed
        b.Defer("orders", got[1].LockToken!.Value);                                 // deferred
        b.DeadLetter("orders", got[2].LockToken!.Value, "bad", null);               // to orders/$deadletter
        b.Abandon("orders", got[3].LockToken!.Value);                               // active again
        // got[4] stays locked: the copy sees it as active
        var sub = await b.ReceiveAsync("events/subscriptions/billing", 2, TimeSpan.Zero);
        b.DeadLetter("events/subscriptions/billing", sub[0].LockToken!.Value, "bad", null);
        b.Complete("events/subscriptions/billing", sub[1].LockToken!.Value);
    }

    private static Broker NewBroker(IMessageStore store, ManualTimeProvider time)
    {
        var b = new Broker(store, new BrokerOptions { SweepInterval = null }, time);
        b.CreateQueue("orders");
        b.CreateTopic("events");
        b.CreateSubscription("events", "billing");
        b.CreateSubscription("events", "shipping");
        return b;
    }

    [Fact]
    public async Task The_copy_counts_what_the_leader_counts_before_and_after_its_index_is_built()
    {
        var time = new ManualTimeProvider(DateTimeOffset.UtcNow);
        var copy = NewCopy();
        using var leader = NewBroker(copy, time);

        await Workload(leader, time, 0);
        Assert.False(copy.IndexBuilt);
        AssertSame(leader, copy);              // built now, from what is stored
        Assert.True(copy.IndexBuilt);

        await Workload(leader, time, 1);       // kept up to date by each applied change from here on
        time.Advance(TimeSpan.FromMinutes(6));
        leader.Sweep();                        // scheduled messages become active
        leader.ResubmitDeadLetters("orders");
        leader.Purge("events/subscriptions/shipping");
        AssertSame(leader, copy);

        leader.DeleteSubscription("events", "billing");
        leader.CreateSubscription("events", "billing");   // same name again: must start empty, not with the old counts
        leader.DeleteQueue("orders");
        leader.CreateQueue("orders");
        leader.CreateQueue("later");
        leader.Send("later", [Msg(900)]);
        AssertSame(leader, copy);
    }

    [Fact]
    public async Task Peek_on_the_copy_matches_the_leader()
    {
        var time = new ManualTimeProvider(DateTimeOffset.UtcNow);
        var copy = NewCopy();
        using var leader = NewBroker(copy, time);
        await Workload(leader, time, 0);

        foreach (var path in new[] { "orders", "orders/$deadletter", "events/subscriptions/billing", "events/subscriptions/billing/$deadletter" })
            Assert.Equal(leader.Peek(path, 0, 100).Select(m => (m.SequenceNumber, m.MessageId)),
                         copy.Peek(path, 0, 100).Select(m => (m.SequenceNumber, m.MessageId)));
        Assert.Equal(leader.Peek("orders", 3, 2).Select(m => m.SequenceNumber), copy.Peek("orders", 3, 2).Select(m => m.SequenceNumber));
        var missing = Assert.Throws<NexusException>(() => copy.Peek("nope", 0, 10));
        Assert.Equal(NexusErrorCode.EntityNotFound, missing.Code);
    }

    /// <summary>A store whose reads take a while, so writes certainly arrive while the index is being built.</summary>
    private sealed class SlowReads(IMessageStore inner) : IMessageStore
    {
        public IEnumerable<BrokerMessage> Load(string entityPath) { var all = inner.Load(entityPath).ToList(); Thread.Sleep(20); return all; }
        public void Put(string entityPath, BrokerMessage message) => inner.Put(entityPath, message);
        public void Remove(string entityPath, long sequenceNumber) => inner.Remove(entityPath, sequenceNumber);
        public void DeleteEntity(string entityPath) => inner.DeleteEntity(entityPath);
        public bool NeedsCompaction(string entityPath) => inner.NeedsCompaction(entityPath);
        public void Compact(string entityPath, IEnumerable<BrokerMessage> liveMessages) => inner.Compact(entityPath, liveMessages);
        public void SaveTopology(TopologySnapshot topology) => inner.SaveTopology(topology);
        public TopologySnapshot? LoadTopology() => inner.LoadTopology();
        public IEnumerable<string> ListEntities() => inner.ListEntities();
        public void Clear() => inner.Clear();
        public void Dispose() => inner.Dispose();
    }

    [Fact]
    public async Task Changes_applied_while_the_index_is_built_are_not_lost()
    {
        var copy = new ReadModelStore(new SlowReads(new FileMessageStore(Path.Combine(_dir, "slow"))));
        _stores.Add(copy);
        copy.SaveTopology(new TopologySnapshot { Queues = [new QueueDefinition { Name = "q", Options = new QueueOptions() }] });
        for (var round = 0; round < 5; round++)
        {
            copy.Reset();
            var writers = Enumerable.Range(0, 4).Select(w => Task.Run(() =>
            {
                for (var i = 0; i < 2_000; i++)
                {
                    var seq = round * 100_000_000L + w * 1_000_000L + i;
                    copy.Put("q", new BrokerMessage { SequenceNumber = seq, State = MessageState.Active });
                    if (i % 2 == 1) copy.Remove("q", seq - 1); // every second one removed again
                }
            })).ToArray();
            Thread.Sleep(2);
            _ = copy.GetStats();  // builds the index while the writers are still writing (reads are slow)
            await Task.WhenAll(writers);
            Assert.Equal((round + 1) * 4 * 1_000, copy.GetStats().Single().Active); // that index missed nothing
        }
    }
}
