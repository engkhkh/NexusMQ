using System.Text;
using NexusMQ.Core;
using NexusMQ.Core.Persistence;

namespace NexusMQ.Tests;

/// <summary>Scheduled messages: listing by due time, rescheduling one or every match, cancelling.</summary>
public class ScheduledTests
{
    private readonly ManualTimeProvider _time = new();
    private Broker New(IMessageStore? store = null) => new(store, new BrokerOptions { SweepInterval = null }, _time);
    private DateTimeOffset In(TimeSpan t) => _time.GetUtcNow() + t;
    private OutgoingMessage At(string body, TimeSpan inT, string? customer = null) => new()
    {
        Body = Encoding.UTF8.GetBytes(body), ScheduledEnqueueTimeUtc = In(inT),
        ApplicationProperties = customer is null ? null : new() { ["customerId"] = customer }
    };
    private static string? Take(Broker b, string path) =>
        b.GetEntity(path).TryReceive(1, ReceiveMode.PeekLock).Messages.SingleOrDefault() is { } r ? Encoding.UTF8.GetString(r.Message.Body!) : null;
    private void Pass(Broker b, TimeSpan by) { _time.Advance(by); b.GetEntity("q").Sweep(); }

    [Fact]
    public void Lists_by_due_time_not_by_arrival()
    {
        using var b = New();
        b.CreateQueue("q");
        b.Send("q", [At("late", TimeSpan.FromHours(3)), At("soon", TimeSpan.FromMinutes(5)), At("mid", TimeSpan.FromHours(1))]);
        b.Send("q", [new OutgoingMessage { Body = [1] }]);                                   // not scheduled
        var o = b.GetScheduled("q");
        Assert.Equal(3, o.Count);
        Assert.Equal(["soon", "mid", "late"], o.Messages.Select(m => Encoding.UTF8.GetString(m.Body!)));
        Assert.Equal((In(TimeSpan.FromMinutes(5)), In(TimeSpan.FromHours(3))), (o.NextUtc!.Value, o.LastUtc!.Value));
        Assert.Single(b.GetScheduled("q", max: 1).Messages);
        Assert.Equal(NexusErrorCode.BadRequest, Assert.Throws<NexusException>(() => b.GetScheduled("q", max: 0)).Code);
        b.CreateQueue("empty");
        var none = b.GetScheduled("empty");
        Assert.Equal((0, (DateTimeOffset?)null, (DateTimeOffset?)null), (none.Count, none.NextUtc, none.LastUtc));
    }

    [Fact]
    public void Rescheduling_later_holds_it_back_and_moves_its_expiry()
    {
        using var b = New();
        b.CreateQueue("q");
        b.Send("q", [new OutgoingMessage { Body = Encoding.UTF8.GetBytes("x"), ScheduledEnqueueTimeUtc = In(TimeSpan.FromMinutes(10)), TimeToLive = TimeSpan.FromMinutes(30) }]);
        var m = b.Reschedule("q", 1, In(TimeSpan.FromHours(2)));
        Assert.Equal((MessageState.Scheduled, In(TimeSpan.FromHours(2)), In(TimeSpan.FromHours(2.5))), (m.State, m.ScheduledEnqueueTimeUtc!.Value, m.ExpiresAtUtc!.Value));

        Pass(b, TimeSpan.FromMinutes(15));                                                   // the old time passes
        Assert.Null(Take(b, "q"));
        Pass(b, TimeSpan.FromHours(2));                                                      // the new one
        Assert.Equal("x", Take(b, "q"));                                                     // and it has not expired
    }

    [Fact]
    public async Task Rescheduling_to_now_delivers_at_once_and_wakes_a_waiting_receiver()
    {
        using var b = new Broker(null, new BrokerOptions { SweepInterval = null }, TimeProvider.System);
        b.CreateQueue("q");
        b.Send("q", [new OutgoingMessage { Body = Encoding.UTF8.GetBytes("x"), ScheduledEnqueueTimeUtc = DateTimeOffset.UtcNow.AddDays(1) }]);
        var waiting = b.ReceiveAsync("q", 1, TimeSpan.FromSeconds(20), ReceiveMode.PeekLock);
        await Task.Delay(200);
        Assert.False(waiting.IsCompleted);
        Assert.Equal(MessageState.Active, b.Reschedule("q", 1, DateTimeOffset.UtcNow.AddMinutes(-1)).State);
        Assert.Single(await waiting.WaitAsync(TimeSpan.FromSeconds(3)));
        Assert.Equal(0, b.GetScheduled("q").Count);
    }

    [Fact]
    public void Only_scheduled_messages_can_be_rescheduled()
    {
        using var b = New();
        b.CreateQueue("q");
        b.Send("q", [new OutgoingMessage { Body = [1] }, At("s", TimeSpan.FromHours(1))]);
        Assert.Contains("is not scheduled (it is Active)", Assert.Throws<NexusException>(() => b.Reschedule("q", 1, In(TimeSpan.FromHours(1)))).Message);
        Assert.Equal(NexusErrorCode.MessageNotFound, Assert.Throws<NexusException>(() => b.Reschedule("q", 99, In(TimeSpan.FromHours(1)))).Code);
        Assert.Equal(NexusErrorCode.BadRequest, Assert.Throws<NexusException>(() => b.Reschedule("q", 2, In(TimeSpan.FromDays(4000)))).Code);
        Assert.True(b.CancelScheduled("q", 2));
        Assert.Equal(0, b.GetScheduled("q").Count);
    }

    [Fact]
    public void A_new_time_survives_a_restart()
    {
        var dir = Path.Combine(Path.GetTempPath(), "nexusmq-sched-" + Guid.NewGuid().ToString("N"));
        try
        {
            using (var store = new FileMessageStore(dir))
            using (var b = New(store))
            {
                b.CreateQueue("q");
                b.Send("q", [At("x", TimeSpan.FromMinutes(5))]);
                b.Reschedule("q", 1, In(TimeSpan.FromHours(6)));
            }
            using (var store = new FileMessageStore(dir))
            using (var b = New(store))
                Assert.Equal(In(TimeSpan.FromHours(6)), b.GetScheduled("q").NextUtc);
        }
        finally { try { Directory.Delete(dir, true); } catch { } }
    }

    [Fact]
    public void Every_scheduled_match_can_be_moved_to_a_time_or_by_a_shift()
    {
        using var b = New();
        b.CreateQueue("q");
        b.Send("q", [At("a1", TimeSpan.FromHours(1), "A"), At("a2", TimeSpan.FromHours(2), "A"), At("b1", TimeSpan.FromHours(1), "B")]);
        b.Send("q", [new OutgoingMessage { Body = Encoding.UTF8.GetBytes("a-now"), ApplicationProperties = new() { ["customerId"] = "A" } }]);

        var dry = b.ApplyToMatching("q", "customerId = 'A'", BulkAction.Reschedule, shiftBy: TimeSpan.FromHours(1), dryRun: true);
        Assert.Equal((2, 2), (dry.Matched, dry.Done));                              // the active "A" message does not match
        Assert.Equal(In(TimeSpan.FromHours(1)), b.GetScheduled("q").NextUtc);         // dry run changed nothing

        b.ApplyToMatching("q", "customerId = 'A'", BulkAction.Reschedule, shiftBy: TimeSpan.FromHours(1), upTo: dry.UpTo);
        var times = b.GetScheduled("q").Messages.ToDictionary(m => Encoding.UTF8.GetString(m.Body!), m => m.ScheduledEnqueueTimeUtc!.Value);
        Assert.Equal((In(TimeSpan.FromHours(2)), In(TimeSpan.FromHours(3)), In(TimeSpan.FromHours(1))), (times["a1"], times["a2"], times["b1"]));

        var all = b.ApplyToMatching("q", "sys.State = 'Scheduled'", BulkAction.Reschedule, rescheduleAt: In(TimeSpan.FromDays(1)));
        Assert.Equal(3, all.Done);
        Assert.Equal((In(TimeSpan.FromDays(1)), In(TimeSpan.FromDays(1))), (b.GetScheduled("q").NextUtc!.Value, b.GetScheduled("q").LastUtc!.Value));

        var earlier = b.ApplyToMatching("q", "customerId = 'B'", BulkAction.Reschedule, shiftBy: TimeSpan.FromDays(-2)); // into the past
        Assert.Equal(1, earlier.Done);
        Assert.Equal("b1", Take(b, "q"));                                                   // delivered in sequence order:
        Assert.Equal("a-now", Take(b, "q"));                                                // b1 was sent before a-now
    }

    [Fact]
    public void Bulk_reschedule_requests_are_checked_first()
    {
        using var b = New();
        b.CreateQueue("q");
        b.Send("q", [At("a", TimeSpan.FromHours(1), "A")]);
        NexusErrorCode Code(Action a) => Assert.Throws<NexusException>(a).Code;
        Assert.Equal(NexusErrorCode.BadRequest, Code(() => b.ApplyToMatching("q", "customerId = 'A'", BulkAction.Reschedule)));
        Assert.Equal(NexusErrorCode.BadRequest, Code(() => b.ApplyToMatching("q", "customerId = 'A'", BulkAction.Reschedule, rescheduleAt: In(TimeSpan.FromHours(1)), shiftBy: TimeSpan.FromHours(1))));
        Assert.Equal(NexusErrorCode.BadRequest, Code(() => b.ApplyToMatching("q", " ", BulkAction.Reschedule, shiftBy: TimeSpan.FromHours(1))));
        Assert.Equal(NexusErrorCode.BadRequest, Code(() => b.ApplyToMatching("q", "customerId = 'A'", BulkAction.Reschedule, to: "q", shiftBy: TimeSpan.FromHours(1))));
        Assert.Equal(NexusErrorCode.BadRequest, Code(() => b.ApplyToMatching("q", "customerId = 'A'", BulkAction.Delete, shiftBy: TimeSpan.FromHours(1))));
        Assert.Equal(NexusErrorCode.BadRequest, Code(() => b.ApplyToMatching("q", "customerId = 'A'", BulkAction.Reschedule, rescheduleAt: In(TimeSpan.FromDays(5000)))));
        Assert.Equal(In(TimeSpan.FromHours(1)), b.GetScheduled("q").NextUtc);
    }
}
