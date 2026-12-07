using System.Text;
using NexusMQ.AspNetCore;
using NexusMQ.Core;
using NexusMQ.Core.Persistence;

namespace NexusMQ.Tests;

/// <summary>Queue limits: bytes as well as messages, the three overflow policies, size tracking, stats and metrics.</summary>
public class CapacityTests
{
    private readonly ManualTimeProvider _time = new();
    private Broker New(IMessageStore? store = null) => new(store, new BrokerOptions { SweepInterval = null }, _time);
    private static OutgoingMessage M(string body) => new() { Body = Encoding.UTF8.GetBytes(body) };
    private static OutgoingMessage Bytes(int n, string tag = "") => new() { Body = Encoding.UTF8.GetBytes(tag.PadRight(n, '.')) };
    private static string Text(BrokerMessage m) => Encoding.UTF8.GetString(m.Body!);

    [Fact]
    public void Size_in_bytes_follows_every_way_in_and_out()
    {
        using var b = New();
        b.CreateQueue("q", new QueueOptions { MaxDeliveryCount = 1 });
        var e = b.GetEntity("q");
        b.Send("q", [Bytes(100), Bytes(200), Bytes(300), Bytes(400), Bytes(50)]);
        b.Send("q", [new OutgoingMessage { Body = new byte[70], ScheduledEnqueueTimeUtc = _time.GetUtcNow().AddHours(1) }]);
        Assert.Equal(1120, e.SizeBytes);

        var got = e.TryReceive(4, ReceiveMode.PeekLock).Messages;               // locked still count
        Assert.Equal(1120, e.SizeBytes);
        e.Complete(got[0].LockToken!.Value);                                      // -100
        e.Defer(got[1].LockToken!.Value);                                         // deferred still counts
        e.Abandon(got[2].LockToken!.Value);                                       // MaxDeliveryCount 1: dead-lettered, -300
        b.DeadLetter("q", got[3].LockToken!.Value, "x", null);                    // -400
        Assert.Equal(320, e.SizeBytes);
        Assert.Equal(700, b.GetEntity("q/$deadletter").SizeBytes);

        Assert.True(e.CancelScheduled(e.Peek(0, 100).Single(m => m.State == MessageState.Scheduled).SequenceNumber)); // -70
        Assert.Equal(250, e.SizeBytes);
        b.ResendMessage("q/$deadletter", b.Peek("q/$deadletter", 0, 10)[0].SequenceNumber);                            // +300 back
        Assert.Equal(550, e.SizeBytes);
        Assert.Equal(400, b.GetEntity("q/$deadletter").SizeBytes);
        b.Purge("q");
        Assert.Equal(0, e.SizeBytes);
    }

    [Fact]
    public void A_byte_limit_refuses_by_default_and_names_the_limit()
    {
        using var b = New();
        b.CreateQueue("q", new QueueOptions { MaxSizeInBytes = 1000 });
        b.Send("q", [Bytes(600), Bytes(400)]);
        var ex = Assert.Throws<NexusException>(() => b.Send("q", [Bytes(1)]));
        Assert.Equal(NexusErrorCode.QuotaExceeded, ex.Code);
        Assert.Contains("1000/1000 bytes", ex.Message);
        var tooBig = Assert.Throws<NexusException>(() => b.Send("q", [Bytes(1001)]));
        Assert.Contains("larger than", tooBig.Message);

        var s = b.GetStats().Single();
        Assert.Equal((1000L, 1000L, 1.0, "RejectNew"), (s.SizeBytes, s.MaxSizeInBytes, s.FillRatio, s.Overflow));
        Assert.Equal(2, b.Metrics.OverflowTotals[("q", "rejected")]);
        Assert.Equal(2, b.Peek("q", 0, 10).Count); // nothing lost
    }

    [Fact]
    public void Drop_oldest_makes_room_by_deleting_waiting_messages_only()
    {
        using var b = New();
        b.CreateQueue("ticks", new QueueOptions { MaxSizeInMessages = 3, Overflow = OverflowPolicy.DropOldest });
        b.Send("ticks", [M("t1"), M("t2"), M("t3")]);
        var held = b.GetEntity("ticks").TryReceive(1, ReceiveMode.PeekLock).Messages.Single(); // t1 locked: never evicted
        b.Send("ticks", [M("t4"), M("t5")]);
        Assert.Equal(["t1", "t4", "t5"], b.Peek("ticks", 0, 10).Select(Text).Order());
        Assert.Equal(2, b.Metrics.OverflowTotals[("ticks", "dropped")]);
        Assert.Equal(0, b.GetStats().Single().DeadLetter);

        // Only locked messages left to evict: refused, and nothing changed.
        b.CreateQueue("busy", new QueueOptions { MaxSizeInMessages = 1, Overflow = OverflowPolicy.DropOldest });
        b.Send("busy", [M("b1")]);
        b.GetEntity("busy").TryReceive(1, ReceiveMode.PeekLock);
        var ex = Assert.Throws<NexusException>(() => b.Send("busy", [M("b2")]));
        Assert.Contains("no waiting messages", ex.Message);
        Assert.Equal(["b1"], b.Peek("busy", 0, 10).Select(Text));
        Assert.NotNull(held);
    }

    [Fact]
    public void Drop_oldest_by_bytes_drops_as_many_as_needed()
    {
        using var b = New();
        b.CreateQueue("q", new QueueOptions { MaxSizeInBytes = 1000, Overflow = OverflowPolicy.DropOldest });
        b.Send("q", [Bytes(300, "a"), Bytes(300, "b"), Bytes(300, "c")]);
        b.Send("q", [Bytes(700, "big")]); // needs 600 more bytes: a and b go
        Assert.Equal(["big", "c"], b.Peek("q", 0, 10).Select(m => Text(m).TrimEnd('.')).Order());
        Assert.Equal(1000, b.GetEntity("q").SizeBytes);
    }

    [Fact]
    public void Dead_letter_oldest_moves_them_with_a_reason()
    {
        using var b = New();
        b.CreateQueue("jobs", new QueueOptions { MaxSizeInMessages = 2, Overflow = OverflowPolicy.DeadLetterOldest });
        b.Send("jobs", [M("j1"), M("j2"), M("j3"), M("j4")]);
        Assert.Equal(["j3", "j4"], b.Peek("jobs", 0, 10).Select(Text));
        var dead = b.Peek("jobs/$deadletter", 0, 10);
        Assert.Equal(["j1", "j2"], dead.Select(Text));
        Assert.All(dead, m => Assert.Equal("MaxSizeExceeded", m.DeadLetterReason));
        Assert.Equal(2, b.Metrics.OverflowTotals[("jobs", "deadlettered")]);
        Assert.Equal(2, b.Metrics.DeadLetteredByReason[("jobs", "MaxSizeExceeded")]);
        Assert.Equal("MaxSizeExceeded", Assert.Single(b.DeadLetterGroups("jobs")).Reason);
    }

    [Fact]
    public void Dead_lettering_that_forwards_back_into_the_full_entity_does_not_deadlock()
    {
        using var b = New();
        b.CreateQueue("spill");
        b.CreateQueue("a", new QueueOptions { MaxSizeInMessages = 1, Overflow = OverflowPolicy.DeadLetterOldest, ForwardDeadLetteredMessagesTo = "spill" });
        b.CreateQueue("spill", new QueueOptions { MaxSizeInMessages = 1, Overflow = OverflowPolicy.DeadLetterOldest, ForwardDeadLetteredMessagesTo = "a" });
        var run = Task.Run(() => { for (var i = 0; i < 20; i++) b.Send("a", [M($"m{i}")]); });
        Assert.True(run.Wait(TimeSpan.FromSeconds(10)), "deadlock");
        Assert.Equal(["m19"], b.Peek("a", 0, 10).Select(Text));
    }

    [Fact]
    public void Sizes_survive_a_restart_and_options_are_validated()
    {
        var dir = Path.Combine(Path.GetTempPath(), "nexusmq-capacity-" + Guid.NewGuid().ToString("N"));
        try
        {
            using (var store = new FileMessageStore(dir))
            using (var b = New(store))
            {
                b.CreateQueue("q", new QueueOptions { MaxSizeInBytes = 500, Overflow = OverflowPolicy.DropOldest });
                b.Send("q", [Bytes(200), Bytes(200)]);
            }
            using (var store = new FileMessageStore(dir))
            using (var b = New(store))
            {
                var s = b.GetStats().Single();
                Assert.Equal((400L, 0.8, "DropOldest"), (s.SizeBytes, s.FillRatio, s.Overflow));
                b.Send("q", [Bytes(200)]);
                Assert.Equal(2, b.Peek("q", 0, 10).Count);
            }
        }
        finally { try { Directory.Delete(dir, true); } catch { } }

        using var b2 = New();
        Assert.Throws<NexusException>(() => b2.CreateQueue("bad", new QueueOptions { MaxSizeInBytes = -1 }));
        Assert.Throws<NexusException>(() => b2.CreateQueue("bad", new QueueOptions { Overflow = (OverflowPolicy)9 }));
    }

    [Fact]
    public void Subscriptions_have_their_own_limits()
    {
        using var b = New();
        b.CreateTopic("prices");
        b.CreateSubscription("prices", "screen", options: new QueueOptions { MaxSizeInMessages = 2, Overflow = OverflowPolicy.DropOldest });
        b.CreateSubscription("prices", "archive");
        b.Send("prices", [M("p1"), M("p2"), M("p3"), M("p4")]);
        Assert.Equal(["p3", "p4"], b.Peek("prices/subscriptions/screen", 0, 10).Select(Text));
        Assert.Equal(4, b.Peek("prices/subscriptions/archive", 0, 10).Count);
    }

    [Fact]
    public void Metrics_show_size_limits_fill_and_overflow()
    {
        using var b = New();
        b.CreateQueue("q", new QueueOptions { MaxSizeInMessages = 4, MaxSizeInBytes = 10_000, Overflow = OverflowPolicy.DropOldest });
        b.CreateQueue("free");
        b.Send("q", [Bytes(100), Bytes(100), Bytes(100), Bytes(100), Bytes(100)]);
        var text = PrometheusExporter.Render(b);
        Assert.Contains("nexusmq_entity_size_bytes{entity=\"q\",kind=\"queue\"} 400", text);
        Assert.Contains("nexusmq_entity_max_messages{entity=\"q\",kind=\"queue\"} 4", text);
        Assert.Contains("nexusmq_entity_max_bytes{entity=\"q\",kind=\"queue\"} 10000", text);
        Assert.Contains("nexusmq_entity_fill_ratio{entity=\"q\",kind=\"queue\"} 1", text);
        Assert.Contains("nexusmq_entity_fill_ratio{entity=\"free\",kind=\"queue\"} 0", text);
        Assert.Contains("nexusmq_messages_overflowed_total{entity=\"q\",action=\"dropped\"} 1", text);
    }
}
