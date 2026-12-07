using NexusMQ.Client;

namespace NexusMQ.Tests.Integration;

/// <summary>Queue limits over HTTP: options round-trip, refusal as 429, overflow policies, stats, metrics and the doctor.</summary>
public sealed class CapacityLiveTests : IAsyncDisposable
{
    private readonly LiveServer _server = LiveServer.Start(o => o.ApiKey = "master");
    public ValueTask DisposeAsync() => _server.DisposeAsync();

    [Fact]
    public async Task A_full_queue_refuses_with_quota_exceeded_and_reports_its_fill()
    {
        await using var c = new NexusClient(_server.Url, "master");
        await c.Admin.CreateQueueAsync("orders", new NexusQueueOptions { MaxSizeInMessages = 10, MaxSizeInBytes = 4096 });
        var sender = c.CreateSender("orders");
        await sender.SendMessagesAsync(Enumerable.Range(0, 3).Select(_ => new NexusMessage(new byte[1000])));

        var s = (await c.Admin.GetStatsAsync()).Single(x => x.Path == "orders");
        Assert.Equal((3000L, 10, 4096L, "RejectNew"), (s.SizeBytes, s.MaxSizeInMessages, s.MaxSizeInBytes, s.Overflow));
        Assert.Equal(0.7324, s.FillRatio, 3);

        var ex = await Assert.ThrowsAsync<NexusClientException>(() => sender.SendMessageAsync(new NexusMessage(new byte[2000])));
        Assert.Equal(("QuotaExceeded", 429), (ex.Code, ex.StatusCode));
        Assert.Contains("is full", ex.Message);
        Assert.Equal(3, (await c.CreateReceiver("orders").PeekMessagesAsync(10)).Count);

        var metrics = await c.Admin.GetMetricsTextAsync();
        Assert.Contains("nexusmq_entity_size_bytes{entity=\"orders\",kind=\"queue\"} 3000", metrics);
        Assert.Contains("nexusmq_messages_overflowed_total{entity=\"orders\",action=\"rejected\"} 1", metrics);

        var report = await NexusDoctor.CheckAsync([_server.Url], "master");
        Assert.DoesNotContain(report.Findings, f => f.Check == "capacity");               // 73%: fine
        await sender.SendMessageAsync(new NexusMessage(new byte[600]));                    // 3600 bytes: 88%
        report = await NexusDoctor.CheckAsync([_server.Url], "master");
        var finding = Assert.Single(report.Findings, f => f.Check == "capacity");
        Assert.Equal(DoctorSeverity.Warning, finding.Severity);
        Assert.Contains("orders is 88% full (4 of 10 messages, 3,600 of 4,096 bytes)", finding.Message);
        Assert.EndsWith("#nexusmqentitynearlyfull", finding.Runbook);
    }

    [Fact]
    public async Task Overflow_policies_round_trip_and_make_room()
    {
        await using var c = new NexusClient(_server.Url, "master");
        await c.Admin.CreateQueueAsync("ticks", new NexusQueueOptions { MaxSizeInMessages = 3, Overflow = NexusOverflowPolicy.DropOldest });
        await c.Admin.CreateQueueAsync("jobs", new NexusQueueOptions { MaxSizeInMessages = 2, Overflow = NexusOverflowPolicy.DeadLetterOldest });
        await c.CreateSender("ticks").SendMessagesAsync(Enumerable.Range(1, 5).Select(i => new NexusMessage($"t{i}")));
        await c.CreateSender("jobs").SendMessagesAsync(Enumerable.Range(1, 4).Select(i => new NexusMessage($"j{i}")));

        Assert.Equal(["t3", "t4", "t5"], (await c.CreateReceiver("ticks").PeekMessagesAsync(10)).Select(m => m.BodyAsString));
        Assert.Equal(["j3", "j4"], (await c.CreateReceiver("jobs").PeekMessagesAsync(10)).Select(m => m.BodyAsString));
        var dead = await c.CreateReceiver("jobs/$deadletter").PeekMessagesAsync(10);
        Assert.All(dead, m => Assert.Equal("MaxSizeExceeded", m.DeadLetterReason));

        var stats = await c.Admin.GetStatsAsync();
        Assert.Equal("DropOldest", stats.Single(s => s.Path == "ticks").Overflow);
        Assert.Equal(1.0, stats.Single(s => s.Path == "jobs").FillRatio);
        var report = await NexusDoctor.CheckAsync([_server.Url], "master");
        Assert.Contains(report.Findings, f => f.Check == "capacity" && f.Severity == DoctorSeverity.Error && f.Message.Contains("moved to the dead-letter queue"));

        var bad = await Assert.ThrowsAsync<NexusClientException>(() => c.Admin.CreateQueueAsync("bad", new NexusQueueOptions { MaxSizeInBytes = -5 }));
        Assert.Equal(400, bad.StatusCode);
    }
}
