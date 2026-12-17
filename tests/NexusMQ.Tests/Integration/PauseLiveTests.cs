using System.Collections.Concurrent;
using NexusMQ.Client;

namespace NexusMQ.Tests.Integration;

/// <summary>Pausing over HTTP and WebSocket: rights, refused sends, idle consumers that continue on resume, audit and the doctor.</summary>
public sealed class PauseLiveTests : IAsyncDisposable
{
    private readonly LiveServer _server = LiveServer.Start(o => o.ApiKey = "master");
    public ValueTask DisposeAsync() => _server.DisposeAsync();

    [Fact]
    public async Task Pause_needs_manage_refuses_sends_and_shows_everywhere()
    {
        await using var c = new NexusClient(_server.Url, "master");
        await c.Admin.CreateQueueAsync("orders");
        var listen = await c.Admin.CreateKeyAsync("worker", NexusKeyRights.Listen | NexusKeyRights.Send, ["orders"]);
        await using (var w = new NexusClient(_server.Url, listen.Secret))
            Assert.Equal(403, (await Assert.ThrowsAsync<NexusClientException>(() => w.Admin.PauseAsync("orders"))).StatusCode);

        var s = await c.Admin.PauseAsync("orders", NexusPause.Sends, "moving to the new database");
        Assert.Equal((NexusEntityStatus.SendDisabled, "moving to the new database", true, false), (s.Status, s.StatusReason, s.SendPaused, s.ReceivePaused));
        Assert.NotNull(s.StatusChangedUtc);

        var ex = await Assert.ThrowsAsync<NexusClientException>(() => c.CreateSender("orders").SendMessageAsync(new NexusMessage("x")));
        Assert.Equal(("EntityDisabled", 409), (ex.Code, ex.StatusCode));
        Assert.Contains("moving to the new database", ex.Message);

        var stats = (await c.Admin.GetStatsAsync()).Single(x => x.Path == "orders");
        Assert.Equal(NexusEntityStatus.SendDisabled, stats.Status);
        Assert.Contains("nexusmq_entity_send_paused{entity=\"orders\",kind=\"queue\"} 1", await c.Admin.GetMetricsTextAsync());
        Assert.Contains(await c.Admin.GetAuditAsync(), e => e.Action.Contains("/pause/") && e.Target == "orders" && e.Actor == "master");

        var finding = Assert.Single((await NexusDoctor.CheckAsync([_server.Url], "master")).Findings, f => f.Check == "paused");
        Assert.Equal(DoctorSeverity.Info, finding.Severity);
        Assert.Contains("orders has been paused for sends (new messages are refused)", finding.Message);
        Assert.Contains("moving to the new database", finding.Message);
        Assert.EndsWith("#nexusmqentitypaused", finding.Runbook);

        Assert.Equal(400, (await Assert.ThrowsAsync<NexusClientException>(() => c.Admin.PauseAsync("orders/$deadletter"))).StatusCode);
        Assert.Equal(404, (await Assert.ThrowsAsync<NexusClientException>(() => c.Admin.PauseAsync("nothing"))).StatusCode);

        Assert.Equal(NexusEntityStatus.Active, (await c.Admin.ResumeAsync("orders")).Status);
        await c.CreateSender("orders").SendMessageAsync(new NexusMessage("ok"));
        Assert.DoesNotContain((await NexusDoctor.CheckAsync([_server.Url], "master")).Findings, f => f.Check == "paused");
    }

    [Theory]
    [InlineData(NexusTransport.WebSocket)]
    [InlineData(NexusTransport.LongPolling)]
    public async Task A_connected_processor_idles_while_paused_and_continues_on_resume(NexusTransport transport)
    {
        await using var c = new NexusClient(_server.Url, "master", new NexusClientOptions { ClientName = "billing-worker" });
        await c.Admin.CreateQueueAsync("jobs");
        var got = new ConcurrentQueue<string>();
        var errors = new ConcurrentQueue<Exception>();
        await using var p = c.CreateProcessor("jobs", new NexusProcessorOptions { Transport = transport });
        p.ProcessMessageAsync += a => { got.Enqueue(a.Message.BodyAsString); return Task.CompletedTask; };
        p.ProcessErrorAsync += a => { errors.Enqueue(a.Exception); return Task.CompletedTask; };
        await p.StartProcessingAsync();

        await c.CreateSender("jobs").SendMessageAsync(new NexusMessage("before"));
        await WaitUntil(() => got.Count == 1);
        await c.Admin.PauseAsync("jobs", NexusPause.Receives, "downstream maintenance");
        for (var i = 0; i < 5; i++) await c.CreateSender("jobs").SendMessageAsync(new NexusMessage($"held{i}"));
        await Task.Delay(1500);
        Assert.Single(got);
        Assert.Equal(5, (await c.Admin.GetStatsAsync()).Single(x => x.Path == "jobs").Active);

        // Still a consumer, and the doctor does not call it "no consumer"
        Assert.Contains((await c.Admin.GetConsumersAsync()).Consumers, x => x.Entity == "jobs" && x.Client == "billing-worker");
        var findings = (await NexusDoctor.CheckAsync([_server.Url], "master")).Findings;
        Assert.Contains(findings, f => f.Check == "paused" && f.Message.Contains("5 message(s) waiting, none delivered"));
        Assert.DoesNotContain(findings, f => f.Check == "consumers");

        var watch = System.Diagnostics.Stopwatch.StartNew();
        await c.Admin.ResumeAsync("jobs");
        await WaitUntil(() => got.Count == 6);
        Assert.True(watch.ElapsedMilliseconds < 3000, $"resumed delivery took {watch.ElapsedMilliseconds} ms");
        Assert.Empty(errors);
    }

    [Fact]
    public async Task A_subscription_pauses_receives_and_its_topic_keeps_working()
    {
        await using var c = new NexusClient(_server.Url, "master");
        await c.Admin.CreateTopicAsync("events");
        await c.Admin.CreateSubscriptionAsync("events", "audit");
        var s = await c.Admin.PauseAsync("events/subscriptions/audit");    // "all" = receives for a subscription
        Assert.Equal(NexusEntityStatus.ReceiveDisabled, s.Status);
        Assert.Equal(400, (await Assert.ThrowsAsync<NexusClientException>(() => c.Admin.PauseAsync("events/subscriptions/audit", NexusPause.Sends))).StatusCode);
        await c.CreateSender("events").SendMessageAsync(new NexusMessage("e"));
        var r = c.CreateReceiver("events/subscriptions/audit");
        Assert.Empty(await r.ReceiveMessagesAsync(1, TimeSpan.FromMilliseconds(300)));
        await c.Admin.CreateSubscriptionAsync("events", "audit");             // an app declaring it again
        Assert.Equal(NexusEntityStatus.ReceiveDisabled, (await c.Admin.GetStatsAsync()).Single(x => x.Path == "events/subscriptions/audit").Status);
        await c.Admin.ResumeAsync("events/subscriptions/audit");
        Assert.Single(await r.ReceiveMessagesAsync(1, TimeSpan.FromSeconds(3)));
    }

    private static async Task WaitUntil(Func<bool> condition)
    {
        var until = DateTime.UtcNow.AddSeconds(10);
        while (!condition() && DateTime.UtcNow < until) await Task.Delay(50);
        Assert.True(condition());
    }
}
