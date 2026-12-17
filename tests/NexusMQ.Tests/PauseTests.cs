using System.Text;
using NexusMQ.AspNetCore;
using NexusMQ.Core;
using NexusMQ.Core.Persistence;

namespace NexusMQ.Tests;

/// <summary>Pausing entities: sends refused, receives held, consumers kept, and only Pause/Resume change it.</summary>
public class PauseTests
{
    private readonly ManualTimeProvider _time = new();
    private Broker New(IMessageStore? store = null, TimeProvider? time = null) => new(store, new BrokerOptions { SweepInterval = null }, time ?? _time);
    private static OutgoingMessage M(string body) => new() { Body = Encoding.UTF8.GetBytes(body) };
    private static ReceivedMessage? Take(Broker b, string path) => b.GetEntity(path).TryReceive(1, ReceiveMode.PeekLock).Messages.SingleOrDefault();
    private static string Body(ReceivedMessage m) => Encoding.UTF8.GetString(m.Message.Body!);

    [Fact]
    public void Paused_receives_keep_accepting_and_deliver_nothing_until_resumed()
    {
        using var b = New();
        b.CreateQueue("q");
        b.Send("q", [M("a")]);
        var held = Take(b, "q")!;                         // handed out before the pause
        var s = b.Pause("q", send: false, receive: true, reason: "billing DB repair");
        Assert.Equal((EntityStatus.ReceiveDisabled, "billing DB repair", _time.GetUtcNow()), (s.Status, s.StatusReason, s.StatusChangedUtc));

        b.Send("q", [M("b"), M("c")]);                    // producers carry on
        Assert.Null(Take(b, "q"));
        b.Complete("q", held.LockToken!.Value);           // what consumers already hold can be settled
        Assert.Equal(2, b.GetStats().Single().Active);

        var r = b.Resume("q");
        Assert.Equal((EntityStatus.Active, null), (r.Status, r.StatusReason));
        Assert.Equal("b", Body(Take(b, "q")!));
    }

    [Fact]
    public void An_abandoned_message_waits_while_receives_are_paused()
    {
        using var b = New();
        b.CreateQueue("q");
        b.Send("q", [M("a")]);
        var m = Take(b, "q")!;
        b.Pause("q", false, true);
        b.Abandon("q", m.LockToken!.Value);
        Assert.Null(Take(b, "q"));
        b.Resume("q");
        Assert.Equal(2, Take(b, "q")!.Message.DeliveryCount);
    }

    [Fact]
    public async Task A_waiting_receiver_gets_the_messages_as_soon_as_receives_resume()
    {
        using var b = New(time: TimeProvider.System);
        b.CreateQueue("q");
        b.Pause("q", false, true);
        b.Send("q", [M("a")]);
        var waiting = b.ReceiveAsync("q", 1, TimeSpan.FromSeconds(20), ReceiveMode.PeekLock);
        await Task.Delay(200);
        Assert.False(waiting.IsCompleted);
        var watch = System.Diagnostics.Stopwatch.StartNew();
        b.Resume("q");
        var got = await waiting.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal("a", Body(Assert.Single(got)));
        Assert.True(watch.ElapsedMilliseconds < 1000, $"took {watch.ElapsedMilliseconds} ms");
    }

    [Fact]
    public void Paused_sends_are_refused_everywhere_but_consumers_keep_draining()
    {
        using var b = New();
        b.CreateQueue("q");
        b.CreateQueue("inbox", new QueueOptions { ForwardTo = "q" });
        b.CreateExchange("x", ExchangeType.Fanout);
        b.Bind(new BindingDefinition { Exchange = "x", Destination = "q" });
        b.Send("q", [M("a")]);
        b.Pause("q", send: true, receive: false, reason: "migrating");

        var ex = Assert.Throws<NexusException>(() => b.Send("q", [M("b")]));
        Assert.Equal(NexusErrorCode.EntityDisabled, ex.Code);
        Assert.Contains("migrating", ex.Message);
        Assert.Equal(NexusErrorCode.EntityDisabled, Assert.Throws<NexusException>(() => b.Send("exchanges/x", [M("c")])).Code);
        Assert.Equal(NexusErrorCode.EntityDisabled, Assert.Throws<NexusException>(() => b.Send("inbox", [M("d")])).Code);

        Assert.Equal("a", Body(Take(b, "q")!));            // consumers still receive
        b.Resume("q", send: true, receive: false);
        b.Send("q", [M("e")]);
        Assert.Equal("e", Body(Take(b, "q")!));
    }

    [Fact]
    public void Dead_letters_and_expiry_still_work_while_paused()
    {
        using var b = New();
        b.CreateQueue("q", new QueueOptions { MaxDeliveryCount = 1 });
        b.Send("q", [M("poison"), new OutgoingMessage { Body = [1], TimeToLive = TimeSpan.FromMinutes(1) }]);
        var m = Take(b, "q")!;
        b.Pause("q", true, true);
        b.Abandon("q", m.LockToken!.Value);               // to the dead-letter queue, which is never paused
        _time.Advance(TimeSpan.FromMinutes(2));
        b.Sweep();                                        // the waiting one expires on time
        Assert.Equal(2, b.Peek("q/$deadletter", 0, 10).Count);
        Assert.NotNull(Take(b, "q/$deadletter"));          // and can be read while the entity is paused
        Assert.Equal(NexusErrorCode.BadRequest, Assert.Throws<NexusException>(() => b.Pause("q/$deadletter", false, true)).Code);
    }

    [Fact]
    public void Pauses_add_up_and_resumes_take_away()
    {
        using var b = New();
        b.CreateQueue("q");
        Assert.Equal(EntityStatus.SendDisabled, b.Pause("q", true, false, "first").Status);
        var since = _time.GetUtcNow();
        _time.Advance(TimeSpan.FromMinutes(1));
        var both = b.Pause("q", false, true);
        Assert.Equal((EntityStatus.Disabled, "first"), (both.Status, both.StatusReason)); // the reason is kept unless a new one is given
        Assert.Equal(_time.GetUtcNow(), both.StatusChangedUtc);
        _time.Advance(TimeSpan.FromMinutes(1));
        Assert.Equal(_time.GetUtcNow().AddMinutes(-1), b.Pause("q", true, true).StatusChangedUtc); // unchanged status: same time
        Assert.Equal(EntityStatus.ReceiveDisabled, b.Resume("q", send: true, receive: false).Status);
        Assert.Equal(EntityStatus.Active, b.Resume("q", send: false, receive: true).Status);
        Assert.True(since < b.GetStats().Single().StatusChangedUtc);

        Assert.Equal(NexusErrorCode.BadRequest, Assert.Throws<NexusException>(() => b.Pause("q", false, false)).Code);
        Assert.Equal(NexusErrorCode.BadRequest, Assert.Throws<NexusException>(() => b.Pause("q", true, true, new string('x', 201))).Code);
        Assert.Equal(NexusErrorCode.EntityNotFound, Assert.Throws<NexusException>(() => b.Pause("nope", true, true)).Code);
        Assert.Equal(NexusErrorCode.BadRequest, Assert.Throws<NexusException>(() => b.CreateQueue("bad", new QueueOptions { Status = (EntityStatus)9 })).Code);
    }

    [Fact]
    public void Subscriptions_pause_receives_and_keep_getting_the_topics_copies()
    {
        using var b = New();
        b.CreateTopic("t");
        b.CreateSubscription("t", "slow");
        b.CreateSubscription("t", "fast");
        Assert.Equal(NexusErrorCode.BadRequest, Assert.Throws<NexusException>(() => b.Pause("t/subscriptions/slow", true, false)).Code);
        Assert.Equal(EntityStatus.ReceiveDisabled, b.Pause("t/subscriptions/slow", false, true).Status);

        b.Send("t", [M("e1")]);
        Assert.Null(Take(b, "t/subscriptions/slow"));
        Assert.Equal("e1", Body(Take(b, "t/subscriptions/fast")!));
        Assert.Equal(EntityStatus.ReceiveDisabled, b.GetTopology().Topics.Single().Subscriptions.Single(s => s.Name == "slow").Options.Status);
        b.Resume("t/subscriptions/slow");
        Assert.Equal("e1", Body(Take(b, "t/subscriptions/slow")!));
        Assert.Equal(NexusErrorCode.BadRequest, Assert.Throws<NexusException>(() =>
            b.CreateSubscription("t", "new", new QueueOptions { Status = EntityStatus.SendDisabled })).Code);
    }

    [Fact]
    public void Declaring_an_entity_again_does_not_resume_it()
    {
        using var b = New();
        b.CreateQueue("q");
        b.Pause("q", true, true, "incident 42");
        b.CreateQueue("q", new QueueOptions { MaxDeliveryCount = 3 });   // an app starting up
        var o = b.GetTopology().Queues.Single().Options;
        Assert.Equal((3, EntityStatus.Disabled, "incident 42"), (o.MaxDeliveryCount, o.Status, o.StatusReason));

        b.CreateTopic("t");
        b.CreateSubscription("t", "s");
        b.Pause("t/subscriptions/s", false, true);
        b.CreateSubscription("t", "s", new QueueOptions { LockDuration = TimeSpan.FromSeconds(9) });
        Assert.Equal(EntityStatus.ReceiveDisabled, b.GetStats().Single(s => s.Path == "t/subscriptions/s").Status);

        var mine = new QueueOptions();                         // the caller's object is not changed
        b.CreateQueue("q", mine);
        Assert.Equal(EntityStatus.Active, mine.Status);
    }

    [Fact]
    public void Sessions_are_not_handed_out_while_receives_are_paused()
    {
        using var b = New();
        b.CreateQueue("s", new QueueOptions { RequiresSession = true });
        b.Send("s", [new OutgoingMessage { Body = [1], SessionId = "a" }]);
        b.Pause("s", false, true);
        var e = b.GetEntity("s");
        Assert.Null(e.TryAcceptSession(null).Session);
        b.Resume("s");
        Assert.Equal("a", e.TryAcceptSession(null).Session!.SessionId);
    }

    [Fact]
    public void The_pause_survives_a_restart_and_a_follower_copy_reports_it()
    {
        var dir = Path.Combine(Path.GetTempPath(), "nexusmq-pause-" + Guid.NewGuid().ToString("N"));
        try
        {
            using (var store = new FileMessageStore(dir))
            using (var b = New(store))
            {
                b.CreateQueue("q");
                b.Send("q", [M("a")]);
                b.Pause("q", false, true, "after restart too");
            }
            using (var store = new FileMessageStore(dir))
            {
                var copy = new ReadModelStore(store).GetStats().Single();
                Assert.Equal((EntityStatus.ReceiveDisabled, "after restart too", 1), (copy.Status, copy.StatusReason, copy.Active));
                using var b = New(store);
                Assert.Null(Take(b, "q"));
                b.Resume("q");
                Assert.Equal("a", Body(Take(b, "q")!));
            }
        }
        finally { try { Directory.Delete(dir, true); } catch { } }
    }

    [Fact]
    public void Metrics_show_what_is_paused_and_since_when()
    {
        using var b = New();
        b.CreateQueue("q");
        b.CreateQueue("r");
        b.Pause("q", true, false);
        var text = PrometheusExporter.Render(b);
        Assert.Contains("nexusmq_entity_send_paused{entity=\"q\",kind=\"queue\"} 1", text);
        Assert.Contains("nexusmq_entity_receive_paused{entity=\"q\",kind=\"queue\"} 0", text);
        Assert.Contains($"nexusmq_entity_paused_since_timestamp_seconds{{entity=\"q\",kind=\"queue\"}} {_time.GetUtcNow().ToUnixTimeSeconds()}", text);
        Assert.Contains("nexusmq_entity_paused_since_timestamp_seconds{entity=\"r\",kind=\"queue\"} 0", text);
        b.Resume("q");
        Assert.Contains("nexusmq_entity_paused_since_timestamp_seconds{entity=\"q\",kind=\"queue\"} 0", PrometheusExporter.Render(b));
    }
}
