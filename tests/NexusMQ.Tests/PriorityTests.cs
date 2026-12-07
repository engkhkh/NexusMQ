using System.Text;
using NexusMQ.Core;
using NexusMQ.Core.Persistence;

namespace NexusMQ.Tests;

/// <summary>Message priorities (QueueOptions.MaxPriority, like RabbitMQ's x-max-priority).</summary>
public class PriorityTests
{
    private readonly ManualTimeProvider _time = new();
    private Broker New(IMessageStore? store = null) => new(store, new BrokerOptions { SweepInterval = null }, _time);
    private static OutgoingMessage M(string body, int priority = 0, string? session = null) =>
        new() { Body = Encoding.UTF8.GetBytes(body), Priority = priority, SessionId = session };
    private static string Text(BrokerMessage m) => Encoding.UTF8.GetString(m.Body);

    private static List<string> ReceiveAll(Broker b, string path, int max = 100) =>
        b.GetEntity(path).TryReceive(max, ReceiveMode.ReceiveAndDelete).Messages.Select(r => Text(r.Message)).ToList();

    [Fact]
    public void Higher_priorities_first_and_fifo_within_a_priority()
    {
        using var b = New();
        b.CreateQueue("jobs", new QueueOptions { MaxPriority = 10 });
        b.Send("jobs", [M("a", 0), M("b", 5), M("c", 0), M("d", 9), M("e", 5)]);
        Assert.Equal(["d", "b", "e", "a", "c"], ReceiveAll(b, "jobs"));
    }

    [Fact]
    public void Without_max_priority_the_queue_stays_fifo_and_keeps_the_priority()
    {
        using var b = New();
        b.CreateQueue("plain");
        b.Send("plain", [M("a", 0), M("b", 9), M("c", 3)]);
        Assert.Equal([0, 9, 3], b.Peek("plain", 0, 10).Select(m => m.Priority));
        Assert.Equal(["a", "b", "c"], ReceiveAll(b, "plain"));
    }

    [Fact]
    public void Priorities_above_the_maximum_count_as_the_maximum()
    {
        using var b = New();
        b.CreateQueue("jobs", new QueueOptions { MaxPriority = 3 });
        b.Send("jobs", [M("low", 1), M("three", 3), M("hundred", 100), M("negative", -5)]);
        Assert.Equal(["three", "hundred", "low", "negative"], ReceiveAll(b, "jobs"));
    }

    [Fact]
    public void An_abandoned_message_goes_back_to_its_place_by_priority()
    {
        using var b = New();
        b.CreateQueue("jobs", new QueueOptions { MaxPriority = 5 });
        b.Send("jobs", [M("urgent", 5)]);
        var first = b.GetEntity("jobs").TryReceive(1, ReceiveMode.PeekLock).Messages.Single();
        b.Send("jobs", [M("normal-1", 1), M("normal-2", 1)]);
        b.Abandon("jobs", first.LockToken!.Value);
        Assert.Equal(["urgent", "normal-1", "normal-2"], ReceiveAll(b, "jobs"));
    }

    [Fact]
    public void Turning_priorities_on_reorders_messages_already_waiting()
    {
        using var b = New();
        b.CreateQueue("jobs");
        b.Send("jobs", [M("a", 1), M("b", 7), M("c", 4)]);
        b.CreateQueue("jobs", new QueueOptions { MaxPriority = 10 }); // update the queue's options
        Assert.Equal(["b", "c", "a"], ReceiveAll(b, "jobs"));
    }

    [Fact]
    public async Task Sessions_stay_in_order_and_the_highest_priority_picks_the_session()
    {
        using var b = New();
        b.CreateQueue("chat", new QueueOptions { MaxPriority = 10, RequiresSession = true });
        b.Send("chat", [M("s1-first", 0, "s1"), M("s2-first", 1, "s2"), M("s1-second", 9, "s1"), M("s3", 5, "s3")]);
        var e = b.GetEntity("chat");
        var (session, _) = e.TryAcceptSession(null);
        Assert.Equal("s1", session!.SessionId);                               // holds the priority-9 message
        var got = await e.ReceiveFromSessionAsync("s1", session.SessionLockToken, 10, TimeSpan.Zero, ReceiveMode.ReceiveAndDelete);
        Assert.Equal(["s1-first", "s1-second"], got.Select(r => Text(r.Message))); // FIFO inside the session
        var (next, _) = e.TryAcceptSession(null);
        Assert.Equal("s3", next!.SessionId);                                  // priority 5 before s2's 1
    }

    [Fact]
    public void Subscriptions_have_their_own_priorities_and_sql_sees_sys_priority()
    {
        using var b = New();
        b.CreateTopic("events");
        b.CreateSubscription("events", "fast", new QueueOptions { MaxPriority = 10 });
        b.CreateSubscription("events", "fifo");
        b.CreateSubscription("events", "only-high", rules: [new SubscriptionRule { Name = "high", SqlFilter = "sys.Priority >= 5" }]);
        b.Send("events", [M("p1", 1), M("p8", 8), M("p5", 5)]);
        Assert.Equal(["p8", "p5", "p1"], ReceiveAll(b, "events/subscriptions/fast"));
        Assert.Equal(["p1", "p8", "p5"], ReceiveAll(b, "events/subscriptions/fifo"));
        Assert.Equal(["p8", "p5"], ReceiveAll(b, "events/subscriptions/only-high"));
    }

    [Fact]
    public void Max_priority_is_checked()
    {
        using var b = New();
        Assert.Equal(NexusErrorCode.BadRequest, Assert.Throws<NexusException>(() => b.CreateQueue("q", new QueueOptions { MaxPriority = 256 })).Code);
        Assert.Equal(NexusErrorCode.BadRequest, Assert.Throws<NexusException>(() => b.CreateQueue("q", new QueueOptions { MaxPriority = -1 })).Code);
    }

    [Fact]
    public void Priorities_survive_a_restart_and_dead_letters_stay_fifo()
    {
        var dir = Path.Combine(Path.GetTempPath(), "nexusmq-prio-" + Guid.NewGuid().ToString("N"));
        try
        {
            using (var b = New(new FileMessageStore(dir)))
            {
                b.CreateQueue("jobs", new QueueOptions { MaxPriority = 10, MaxDeliveryCount = 1 });
                b.Send("jobs", [M("a", 1), M("b", 8), M("c", 3)]);
            }
            using var again = New(new FileMessageStore(dir));
            Assert.Equal([1, 8, 3], again.Peek("jobs", 0, 10).Select(m => m.Priority)); // kept on disk (peek is in sequence order)
            var e = again.GetEntity("jobs");
            foreach (var r in e.TryReceive(3, ReceiveMode.PeekLock).Messages) again.Abandon("jobs", r.LockToken!.Value); // over MaxDeliveryCount
            Assert.Equal(["b", "c", "a"], again.Peek("jobs/$deadletter", 0, 10).Select(Text)); // moved in delivery order
            Assert.Equal(["b", "c", "a"], ReceiveAll(again, "jobs/$deadletter"));          // and the DLQ itself is FIFO
        }
        finally { try { Directory.Delete(dir, true); } catch (IOException) { } }
    }
}
