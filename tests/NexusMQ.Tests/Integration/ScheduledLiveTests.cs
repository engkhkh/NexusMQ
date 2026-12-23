using NexusMQ.Client;

namespace NexusMQ.Tests.Integration;

/// <summary>Scheduled messages over HTTP: listing, rescheduling (also on a subscription), bulk shifts and rights.</summary>
public sealed class ScheduledLiveTests : IAsyncDisposable
{
    private readonly LiveServer _server = LiveServer.Start(o => o.ApiKey = "master");
    public ValueTask DisposeAsync() => _server.DisposeAsync();

    [Fact]
    public async Task List_reschedule_and_deliver_now()
    {
        await using var c = new NexusClient(_server.Url, "master");
        await c.Admin.CreateTopicAsync("reminders");
        await c.Admin.CreateSubscriptionAsync("reminders", "mail");
        var topic = c.CreateSender("reminders");
        var now = DateTimeOffset.UtcNow;
        await topic.ScheduleMessageAsync(new NexusMessage("tomorrow"), now.AddDays(1));
        await topic.ScheduleMessageAsync(new NexusMessage("in an hour"), now.AddHours(1));

        var sub = c.CreateSender("reminders/subscriptions/mail");
        var o = await sub.GetScheduledMessagesAsync();
        Assert.Equal(2, o.Count);
        Assert.Equal(["in an hour", "tomorrow"], o.Messages.Select(m => m.BodyAsString));
        Assert.Equal(NexusMessageState.Scheduled, o.Messages[0].State);

        var later = await sub.RescheduleMessageAsync(o.Messages[0].SequenceNumber, now.AddDays(2));
        Assert.Equal(now.AddDays(2), later.ScheduledEnqueueTimeUtc!.Value, TimeSpan.FromMilliseconds(1));
        Assert.Equal("tomorrow", (await sub.GetScheduledMessagesAsync(1)).Messages.Single().BodyAsString);

        var nowNow = await sub.RescheduleMessageAsync(o.Messages[1].SequenceNumber, DateTimeOffset.UtcNow);
        Assert.Equal(NexusMessageState.Active, nowNow.State);
        var got = await c.CreateReceiver("reminders/subscriptions/mail").ReceiveMessagesAsync(1, TimeSpan.FromSeconds(3));
        Assert.Equal("tomorrow", Assert.Single(got).BodyAsString);

        var bad = await Assert.ThrowsAsync<NexusClientException>(() => sub.RescheduleMessageAsync(got[0].SequenceNumber, now.AddDays(1)));
        Assert.Equal(400, bad.StatusCode);
    }

    [Fact]
    public async Task Shift_every_match_and_needed_rights()
    {
        await using var c = new NexusClient(_server.Url, "master");
        await c.Admin.CreateQueueAsync("jobs");
        var s = c.CreateSender("jobs");
        var due = DateTimeOffset.UtcNow.AddHours(1);
        for (var i = 0; i < 4; i++)
            await s.ScheduleMessageAsync(new NexusMessage($"j{i}") { ApplicationProperties = { ["tenant"] = i < 3 ? "acme" : "other" } }, due);

        var dry = await c.Admin.RescheduleMatchingAsync("jobs", "tenant = 'acme'", shiftBy: TimeSpan.FromMinutes(-30), dryRun: true);
        Assert.Equal((3, true), (dry.Done, dry.DryRun));
        var r = await c.Admin.RescheduleMatchingAsync("jobs", "tenant = 'acme'", shiftBy: TimeSpan.FromMinutes(-30), upTo: dry.UpTo);
        Assert.Equal(3, r.Done);
        var o = await s.GetScheduledMessagesAsync();
        Assert.Equal(due.AddMinutes(-30), o.NextUtc!.Value, TimeSpan.FromMilliseconds(1));
        Assert.Equal(due, o.LastUtc!.Value, TimeSpan.FromMilliseconds(1));

        var listen = await c.Admin.CreateKeyAsync("viewer", NexusKeyRights.Listen, ["jobs"]);
        var send = await c.Admin.CreateKeyAsync("producer", NexusKeyRights.Send, ["jobs"]);
        await using var viewer = new NexusClient(_server.Url, listen.Secret);
        await using var producer = new NexusClient(_server.Url, send.Secret);
        Assert.Equal(4, (await viewer.CreateSender("jobs").GetScheduledMessagesAsync()).Count);
        var seq = o.Messages[0].SequenceNumber;
        Assert.Equal(403, (await Assert.ThrowsAsync<NexusClientException>(() => viewer.CreateSender("jobs").RescheduleMessageAsync(seq, due))).StatusCode);
        Assert.Equal(403, (await Assert.ThrowsAsync<NexusClientException>(() => producer.CreateSender("jobs").GetScheduledMessagesAsync())).StatusCode);
        await producer.CreateSender("jobs").RescheduleMessageAsync(seq, due.AddHours(1));
        Assert.Equal(403, (await Assert.ThrowsAsync<NexusClientException>(() =>
            producer.Admin.RescheduleMatchingAsync("jobs", "tenant = 'acme'", shiftBy: TimeSpan.FromMinutes(5)))).StatusCode); // bulk needs Manage
    }
}
