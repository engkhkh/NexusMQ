using System.Collections.Concurrent;
using NexusMQ.Client;

namespace NexusMQ.Tests.Integration;

/// <summary>Archive and replay over HTTP, with a processor doing the work.</summary>
public sealed class ArchiveLiveTests : IAsyncDisposable
{
    private readonly LiveServer _server = LiveServer.Start(o => o.ApiKey = "master");
    public ValueTask DisposeAsync() => _server.DisposeAsync();

    [Fact]
    public async Task Processed_messages_are_archived_and_replayed_to_the_same_processor()
    {
        await using var c = new NexusClient(_server.Url, "master");
        await c.Admin.CreateQueueAsync("orders");
        await c.Admin.SetArchiveAsync("orders", new NexusArchiveOptions { Retention = TimeSpan.FromDays(2) });
        var seen = new ConcurrentQueue<NexusReceivedMessage>();
        await using var p = c.CreateProcessor("orders");
        p.ProcessMessageAsync += a => { seen.Enqueue(a.Message); return Task.CompletedTask; };
        p.ProcessErrorAsync += _ => Task.CompletedTask;
        await p.StartProcessingAsync();

        var sender = c.CreateSender("orders");
        for (var i = 0; i < 6; i++)
            await sender.SendMessageAsync(new NexusMessage($"o{i}") { ApplicationProperties = { ["region"] = i % 2 == 0 ? "eu" : "us" } });
        await WaitUntil(async () => (await c.Admin.GetArchiveAsync("orders")).Count == 6);

        var summary = await c.Admin.GetArchiveAsync("orders");
        Assert.Equal((true, TimeSpan.FromDays(2), 6), (summary.Archiving, summary.Retention!.Value, summary.Count));
        Assert.Equal(6, (await c.Admin.GetStatsAsync()).Single(s => s.Path == "orders").Archived);
        var archived = await c.CreateReceiver("orders/$archive").SearchMessagesAsync("region = 'eu'");
        Assert.Equal(3, archived.Messages.Count);
        Assert.All(archived.Messages, m => Assert.NotNull(m.ArchivedAtUtc));
        Assert.Equal(400, (await Assert.ThrowsAsync<NexusClientException>(() =>
            c.CreateReceiver("orders/$archive").ReceiveMessagesAsync(1, TimeSpan.FromMilliseconds(100)))).StatusCode);

        var dry = await c.Admin.ReplayAsync("orders", filter: "region = 'eu'", dryRun: true);
        Assert.Equal(3, dry.Done);
        var r = await c.Admin.ReplayAsync("orders", filter: "region = 'eu'", upTo: dry.UpTo);
        Assert.Equal(3, r.Done);
        await WaitUntil(() => Task.FromResult(seen.Count == 9));
        var replays = seen.Where(m => m.ApplicationProperties.GetValueOrDefault("nexusmq-replayed") == "true").ToList();
        Assert.Equal(["o0", "o2", "o4"], replays.Select(m => m.BodyAsString));
        Assert.All(replays, m => Assert.Equal(1, m.DeliveryCount));
        await WaitUntil(async () => (await c.Admin.GetArchiveAsync("orders")).Count == 9);   // replays are archived too when done
    }

    [Fact]
    public async Task Time_ranges_destinations_and_rights()
    {
        await using var c = new NexusClient(_server.Url, "master");
        foreach (var q in new[] { "events", "rebuild", "payroll" }) await c.Admin.CreateQueueAsync(q);
        await c.Admin.SetArchiveAsync("events", new NexusArchiveOptions());
        var r = c.CreateReceiver("events");
        await c.CreateSender("events").SendMessageAsync(new NexusMessage("old"));
        await r.CompleteMessageAsync((await r.ReceiveMessagesAsync(1, TimeSpan.FromSeconds(2)))[0]);
        await Task.Delay(1100);
        var cut = DateTimeOffset.UtcNow;
        await c.CreateSender("events").SendMessageAsync(new NexusMessage("new"));
        await r.CompleteMessageAsync((await r.ReceiveMessagesAsync(1, TimeSpan.FromSeconds(2)))[0]);

        Assert.Equal(1, (await c.Admin.ReplayAsync("events", from: cut, to: "rebuild")).Done);
        Assert.Equal("new", Assert.Single(await c.CreateReceiver("rebuild").PeekMessagesAsync(10)).BodyAsString);
        Assert.Equal(1, (await c.Admin.ReplayAsync("events", until: cut, dryRun: true)).Matched);

        var listen = await c.Admin.CreateKeyAsync("analyst", NexusKeyRights.Listen, ["events", "events/$archive"]);
        var ops = await c.Admin.CreateKeyAsync("ops", NexusKeyRights.Manage | NexusKeyRights.Listen, ["events", "rebuild"]);
        await using var analyst = new NexusClient(_server.Url, listen.Secret);
        await using var op = new NexusClient(_server.Url, ops.Secret);
        Assert.Equal(2, (await analyst.Admin.GetArchiveAsync("events")).Count);
        Assert.Equal(2, (await analyst.CreateReceiver("events/$archive").PeekMessagesAsync(10)).Count);
        Assert.Equal(403, (await Assert.ThrowsAsync<NexusClientException>(() => analyst.Admin.ReplayAsync("events", dryRun: true))).StatusCode);
        Assert.Equal(403, (await Assert.ThrowsAsync<NexusClientException>(() => op.Admin.ReplayAsync("events", to: "payroll"))).StatusCode);
        Assert.Equal(2, (await op.Admin.ReplayAsync("events", to: "rebuild")).Done);
        Assert.Equal(400, (await Assert.ThrowsAsync<NexusClientException>(() => c.Admin.SetArchiveAsync("events", new NexusArchiveOptions { Retention = TimeSpan.FromSeconds(5) }))).StatusCode);

        await c.Admin.RemoveArchiveAsync("events");
        Assert.False((await c.Admin.GetArchiveAsync("events")).Archiving);
        Assert.Equal(2, (await c.Admin.GetArchiveAsync("events")).Count);
    }

    private static async Task WaitUntil(Func<Task<bool>> condition, int seconds = 15)
    {
        var until = DateTime.UtcNow.AddSeconds(seconds);
        while (DateTime.UtcNow < until) { if (await condition()) return; await Task.Delay(100); }
        Assert.True(await condition(), "timed out");
    }
}
