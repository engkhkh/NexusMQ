using System.Text;
using NexusMQ.AspNetCore;
using NexusMQ.Core;
using NexusMQ.Core.Persistence;

namespace NexusMQ.Tests;

/// <summary>Retries with back-off: failed messages wait before they are delivered again.</summary>
public class RetryTests
{
    private readonly ManualTimeProvider _time = new();
    private Broker New(IMessageStore? store = null) => new(store, new BrokerOptions { SweepInterval = null }, _time);
    private static OutgoingMessage M(string body) => new() { Body = Encoding.UTF8.GetBytes(body) };

    private static ReceivedMessage? Take(MessageEntity e) => e.TryReceive(1, ReceiveMode.PeekLock).Messages.SingleOrDefault();

    private void Pass(Broker b, TimeSpan by)
    {
        _time.Advance(by);
        foreach (var e in b.GetStats()) b.GetEntity(e.Path).Sweep();
    }

    [Fact]
    public void Without_a_retry_delay_an_abandoned_message_comes_straight_back()
    {
        using var b = New();
        b.CreateQueue("q");
        b.Send("q", [M("a")]);
        var e = b.GetEntity("q");
        e.Abandon(Take(e)!.LockToken!.Value);
        Assert.NotNull(Take(e));
        Assert.Equal(0, b.GetStats().Single().Retrying);
    }

    [Fact]
    public void A_fixed_delay_holds_the_message_back_until_it_has_passed()
    {
        using var b = New();
        b.CreateQueue("q", new QueueOptions { RetryDelay = TimeSpan.FromSeconds(5), RetryBackoff = RetryBackoffKind.Fixed });
        b.Send("q", [M("a")]);
        var e = b.GetEntity("q");
        e.Abandon(Take(e)!.LockToken!.Value);

        var s = b.GetStats().Single();
        Assert.Equal((0, 1), (s.Active, s.Retrying));
        Assert.Null(Take(e));
        var peeked = Assert.Single(b.Peek("q", 0, 10));
        Assert.Equal(_time.GetUtcNow().AddSeconds(5), peeked.RetryAfterUtc);
        Assert.Equal(MessageState.Active, peeked.State);

        Pass(b, TimeSpan.FromSeconds(4.9));
        Assert.Null(Take(e));
        Pass(b, TimeSpan.FromSeconds(0.1));
        var again = Take(e);
        Assert.NotNull(again);
        Assert.Equal(2, again!.Message.DeliveryCount);
        Assert.Null(again.Message.RetryAfterUtc);

        e.Abandon(again.LockToken!.Value); // Fixed: 5 s again, not 10
        Assert.Equal(_time.GetUtcNow().AddSeconds(5), b.Peek("q", 0, 1)[0].RetryAfterUtc);
    }

    [Theory]
    [InlineData(1, 1)]
    [InlineData(2, 2)]
    [InlineData(3, 4)]
    [InlineData(4, 8)]
    [InlineData(8, 60)] // 128 s, capped at MaxRetryDelay
    [InlineData(200, 60)] // no overflow
    public void Exponential_back_off_doubles_up_to_the_cap(int failures, int seconds)
    {
        using var b = New();
        b.CreateQueue("q", new QueueOptions { RetryDelay = TimeSpan.FromSeconds(1), MaxRetryDelay = TimeSpan.FromMinutes(1) });
        Assert.Equal(TimeSpan.FromSeconds(seconds), b.GetEntity("q").RetryDelayFor(failures));
    }

    [Fact]
    public void Exponential_back_off_through_real_deliveries_then_dead_letter_without_waiting()
    {
        using var b = New();
        b.CreateQueue("q", new QueueOptions { RetryDelay = TimeSpan.FromSeconds(2), MaxDeliveryCount = 4 });
        b.Send("q", [M("a")]);
        var e = b.GetEntity("q");
        foreach (var wait in new[] { 2, 4, 8 })
        {
            var m = Take(e)!;
            e.Abandon(m.LockToken!.Value);
            Assert.Equal(_time.GetUtcNow().AddSeconds(wait), b.Peek("q", 0, 1)[0].RetryAfterUtc);
            Pass(b, TimeSpan.FromSeconds(wait));
        }
        e.Abandon(Take(e)!.LockToken!.Value); // 4th failure = MaxDeliveryCount: straight to the dead-letter queue
        Assert.Empty(b.Peek("q", 0, 10));
        Assert.Equal("MaxDeliveryCountExceeded", Assert.Single(b.Peek("q/$deadletter", 0, 10)).DeadLetterReason);
        Assert.Equal(3, b.Metrics.Totals[("retry_delayed", "q")]);
    }

    [Fact]
    public void An_expired_lock_counts_as_a_failure_and_waits_too()
    {
        using var b = New();
        b.CreateQueue("q", new QueueOptions { RetryDelay = TimeSpan.FromSeconds(10), LockDuration = TimeSpan.FromSeconds(30) });
        b.Send("q", [M("a")]);
        var e = b.GetEntity("q");
        Assert.NotNull(Take(e));
        Pass(b, TimeSpan.FromSeconds(31)); // the consumer crashed: lock expires
        Assert.Equal(1, b.GetStats().Single().Retrying);
        Assert.Null(Take(e));
        Pass(b, TimeSpan.FromSeconds(10));
        Assert.NotNull(Take(e));
    }

    [Fact]
    public void A_receiver_can_choose_the_delay_or_ask_for_none()
    {
        using var b = New();
        b.CreateQueue("q", new QueueOptions { RetryDelay = TimeSpan.FromMinutes(5) });
        b.CreateQueue("plain");
        b.Send("q", [M("a"), M("b")]);
        b.Send("plain", [M("c")]);
        var e = b.GetEntity("q");

        e.Abandon(Take(e)!.LockToken!.Value, retryAfter: TimeSpan.FromSeconds(30)); // "the service said: try in 30 s"
        e.Abandon(Take(e)!.LockToken!.Value, retryAfter: TimeSpan.Zero);             // at once despite the entity's 5 minutes
        Assert.Equal("b", Encoding.UTF8.GetString(Take(e)!.Message.Body!));
        Assert.Equal(_time.GetUtcNow().AddSeconds(30), b.Peek("q", 0, 10).Single(m => m.RetryAfterUtc is not null).RetryAfterUtc);

        var p = b.GetEntity("plain");
        p.Abandon(Take(p)!.LockToken!.Value, retryAfter: TimeSpan.FromSeconds(3)); // works without an entity delay too
        Assert.Equal(1, b.GetStats().Single(s => s.Path == "plain").Retrying);

        var token = Take(p);
        Assert.Null(token);
        Pass(b, TimeSpan.FromSeconds(3));
        var last = Take(p)!;
        Assert.Throws<NexusException>(() => p.Abandon(last.LockToken!.Value, retryAfter: TimeSpan.FromDays(8)));
        Assert.Throws<NexusException>(() => p.Abandon(last.LockToken!.Value, retryAfter: TimeSpan.FromSeconds(-1)));
    }

    [Fact]
    public void Sessions_refuse_retry_delays_because_order_would_break()
    {
        using var b = New();
        var ex = Assert.Throws<NexusException>(() => b.CreateQueue("s", new QueueOptions { RequiresSession = true, RetryDelay = TimeSpan.FromSeconds(1) }));
        Assert.Contains("session", ex.Message);
        b.CreateQueue("s", new QueueOptions { RequiresSession = true });
        b.Send("s", [new OutgoingMessage { Body = [1], SessionId = "a" }]);
        var e = b.GetEntity("s");
        var session = e.TryAcceptSession(null).Session!;
        var m = e.ReceiveFromSessionAsync("a", session.SessionLockToken, 1, TimeSpan.Zero, ReceiveMode.PeekLock).Result.Single();
        Assert.Throws<NexusException>(() => e.Abandon(m.LockToken!.Value, retryAfter: TimeSpan.FromSeconds(5)));
        e.Abandon(m.LockToken!.Value, retryAfter: TimeSpan.Zero); // "at once" is fine
    }

    [Fact]
    public void Options_are_validated()
    {
        using var b = New();
        Assert.Throws<NexusException>(() => b.CreateQueue("x", new QueueOptions { RetryDelay = TimeSpan.FromSeconds(-1) }));
        Assert.Throws<NexusException>(() => b.CreateQueue("x", new QueueOptions { RetryDelay = TimeSpan.FromDays(2) }));
        Assert.Throws<NexusException>(() => b.CreateQueue("x", new QueueOptions { MaxRetryDelay = TimeSpan.FromDays(8) }));
        Assert.Throws<NexusException>(() => b.CreateQueue("x", new QueueOptions { RetryBackoff = (RetryBackoffKind)7 }));
    }

    [Fact]
    public void Jitter_makes_delays_up_to_a_fifth_shorter()
    {
        using var b = New();
        b.CreateQueue("q", new QueueOptions { RetryDelay = TimeSpan.FromSeconds(10), RetryBackoff = RetryBackoffKind.Fixed, RetryJitter = true });
        var delays = Enumerable.Range(0, 200).Select(_ => b.GetEntity("q").RetryDelayFor(1)).ToList();
        Assert.All(delays, d => Assert.InRange(d, TimeSpan.FromSeconds(8), TimeSpan.FromSeconds(10)));
        Assert.True(delays.Distinct().Count() > 50, "jitter should spread the delays");
    }

    [Fact]
    public void A_message_that_expires_while_waiting_is_expired_on_time()
    {
        using var b = New();
        b.CreateQueue("q", new QueueOptions { RetryDelay = TimeSpan.FromMinutes(5) });
        b.Send("q", [new OutgoingMessage { Body = [1], TimeToLive = TimeSpan.FromMinutes(1) }]);
        var e = b.GetEntity("q");
        e.Abandon(Take(e)!.LockToken!.Value);
        Pass(b, TimeSpan.FromMinutes(1.5));
        Assert.Empty(b.Peek("q", 0, 10));
        Assert.Equal("TTLExpiredException", Assert.Single(b.Peek("q/$deadletter", 0, 10)).DeadLetterReason);
    }

    [Fact]
    public void Waiting_messages_survive_a_restart_count_towards_limits_and_can_be_deleted_or_purged()
    {
        var dir = Path.Combine(Path.GetTempPath(), "nexusmq-retry-" + Guid.NewGuid().ToString("N"));
        try
        {
            DateTimeOffset due;
            using (var store = new FileMessageStore(dir))
            using (var b = New(store))
            {
                b.CreateQueue("q", new QueueOptions { RetryDelay = TimeSpan.FromSeconds(30), MaxSizeInMessages = 2 });
                b.Send("q", [M("a"), M("b")]);
                var e = b.GetEntity("q");
                e.Abandon(Take(e)!.LockToken!.Value);
                due = b.Peek("q", 0, 10).Single(m => m.RetryAfterUtc is not null).RetryAfterUtc!.Value;
                Assert.Throws<NexusException>(() => b.Send("q", [M("c")])); // the waiting one still takes room
            }
            using (var store = new FileMessageStore(dir))
            using (var b = New(store))
            {
                var e = b.GetEntity("q");
                Assert.Equal((1, 1), (b.GetStats().Single().Active, b.GetStats().Single().Retrying));
                Assert.Equal(due, b.Peek("q", 0, 10).Single(m => m.RetryAfterUtc is not null).RetryAfterUtc);
                Assert.Equal("b", Encoding.UTF8.GetString(Take(e)!.Message.Body!)); // only the one not waiting
                Pass(b, TimeSpan.FromSeconds(30));
                Assert.Equal("a", Encoding.UTF8.GetString(Take(e)!.Message.Body!));
            }
        }
        finally { try { Directory.Delete(dir, true); } catch { } }

        using var b2 = New();
        b2.CreateQueue("q", new QueueOptions { RetryDelay = TimeSpan.FromMinutes(1) });
        b2.Send("q", [M("a"), M("b"), M("c")]);
        var q = b2.GetEntity("q");
        var first = Take(q)!;
        q.Abandon(first.LockToken!.Value);
        b2.DeleteMessage("q", first.Message.SequenceNumber);
        q.Abandon(Take(q)!.LockToken!.Value);
        Assert.Equal(2, b2.Purge("q"));
        Assert.Equal(0, b2.GetStats().Single().Retrying);
    }

    [Fact]
    public void A_backup_restores_waiting_messages_as_deliverable()
    {
        using var b = New();
        b.CreateQueue("q", new QueueOptions { RetryDelay = TimeSpan.FromHours(1) });
        b.Send("q", [M("a")]);
        var e = b.GetEntity("q");
        e.Abandon(Take(e)!.LockToken!.Value);
        var exported = e.Export().Single(x => x.Path == "q").Messages;
        Assert.NotNull(exported.Single().RetryAfterUtc);

        using var target = New();
        target.CreateQueue("q");
        target.ImportMessages("q", exported);
        Assert.NotNull(Take(target.GetEntity("q")));
    }

    [Fact]
    public void Metrics_show_waiting_messages()
    {
        using var b = New();
        b.CreateQueue("q", new QueueOptions { RetryDelay = TimeSpan.FromSeconds(5) });
        b.Send("q", [M("a"), M("b")]);
        var e = b.GetEntity("q");
        e.Abandon(Take(e)!.LockToken!.Value);
        var text = PrometheusExporter.Render(b);
        Assert.Contains("nexusmq_entity_retrying_messages{entity=\"q\",kind=\"queue\"} 1", text);
        Assert.Contains("nexusmq_messages_retry_delayed_total{entity=\"q\"} 1", text);
        Assert.Contains("nexusmq_entity_active_messages{entity=\"q\",kind=\"queue\"} 1", text);
    }
}
