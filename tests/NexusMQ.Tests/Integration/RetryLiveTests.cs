using System.Collections.Concurrent;
using System.Diagnostics;
using NexusMQ.Client;

namespace NexusMQ.Tests.Integration;

/// <summary>Retries with back-off over HTTP and WebSocket: options round-trip, explicit delays, the entity policy and stats.</summary>
public sealed class RetryLiveTests : IAsyncDisposable
{
    private readonly LiveServer _server = LiveServer.Start(o => o.ApiKey = "master");
    public ValueTask DisposeAsync() => _server.DisposeAsync();

    [Fact]
    public async Task Options_round_trip_and_a_receiver_can_abandon_with_a_delay()
    {
        await using var c = new NexusClient(_server.Url, "master");
        await c.Admin.CreateQueueAsync("orders", new NexusQueueOptions
        {
            RetryDelay = TimeSpan.FromSeconds(30), RetryBackoff = NexusRetryBackoff.Fixed, MaxRetryDelay = TimeSpan.FromMinutes(2), RetryJitter = true
        });
        var topology = await c.Admin.GetTopologyAsync();
        var o = topology.GetProperty("queues").EnumerateArray().Single(q => q.GetProperty("name").GetString() == "orders").GetProperty("options");
        Assert.Equal(("00:00:30", "Fixed", "00:02:00", true),
            (o.GetProperty("retryDelay").GetString(), o.GetProperty("retryBackoff").ToString(), o.GetProperty("maxRetryDelay").GetString(), o.GetProperty("retryJitter").GetBoolean()));

        await c.CreateSender("orders").SendMessageAsync(new NexusMessage("a"));
        var receiver = c.CreateReceiver("orders");
        var m = Assert.Single(await receiver.ReceiveMessagesAsync(1, TimeSpan.FromSeconds(2)));
        var before = DateTimeOffset.UtcNow;
        await receiver.AbandonMessageAsync(m, TimeSpan.FromSeconds(1));

        var peeked = Assert.Single(await receiver.PeekMessagesAsync(10));
        Assert.InRange(peeked.RetryAfterUtc!.Value, before.AddMilliseconds(500), before.AddSeconds(2));
        Assert.Equal(1, (await c.Admin.GetStatsAsync()).Single(s => s.Path == "orders").Retrying);
        Assert.Empty(await receiver.ReceiveMessagesAsync(1, TimeSpan.FromMilliseconds(200)));

        var again = Assert.Single(await receiver.ReceiveMessagesAsync(1, TimeSpan.FromSeconds(5))); // the sweep brings it back
        Assert.Equal(2, again.DeliveryCount);
        await receiver.CompleteMessageAsync(again);

        var metrics = await c.Admin.GetMetricsTextAsync();
        Assert.Contains("nexusmq_messages_retry_delayed_total{entity=\"orders\"} 1", metrics);

        var bad = await Assert.ThrowsAsync<NexusClientException>(() => c.Admin.CreateQueueAsync("bad", new NexusQueueOptions { RequiresSession = true, RetryDelay = TimeSpan.FromSeconds(1) }));
        Assert.Equal(400, bad.StatusCode);
    }

    [Theory]
    [InlineData(NexusTransport.WebSocket)]
    [InlineData(NexusTransport.LongPolling)]
    public async Task A_failing_handler_backs_off_by_the_entity_policy(NexusTransport transport)
    {
        await using var c = new NexusClient(_server.Url, "master");
        await c.Admin.CreateQueueAsync("jobs", new NexusQueueOptions { RetryDelay = TimeSpan.FromMilliseconds(400), MaxDeliveryCount = 10 });
        await c.CreateSender("jobs").SendMessageAsync(new NexusMessage("flaky"));

        var seen = new ConcurrentQueue<(int Delivery, long Ms)>();
        var watch = Stopwatch.StartNew();
        var done = new TaskCompletionSource();
        await using var p = c.CreateProcessor("jobs", new NexusProcessorOptions { Transport = transport, MaxConcurrentCalls = 1 });
        p.ProcessMessageAsync += a =>
        {
            seen.Enqueue((a.Message.DeliveryCount, watch.ElapsedMilliseconds));
            if (a.Message.DeliveryCount < 3) throw new InvalidOperationException("downstream is down");
            done.TrySetResult();
            return Task.CompletedTask;
        };
        p.ProcessErrorAsync += _ => Task.CompletedTask;
        await p.StartProcessingAsync();
        await done.Task.WaitAsync(TimeSpan.FromSeconds(20));

        var list = seen.ToList();
        Assert.Equal([1, 2, 3], list.Select(x => x.Delivery));
        Assert.True(list[1].Ms - list[0].Ms >= 380, $"first retry after {list[1].Ms - list[0].Ms} ms");
        Assert.True(list[2].Ms - list[1].Ms >= 780, $"second retry after {list[2].Ms - list[1].Ms} ms (doubled)");
    }

    [Theory]
    [InlineData(NexusTransport.WebSocket)]
    [InlineData(NexusTransport.LongPolling)]
    public async Task A_handler_can_ask_for_its_own_delay(NexusTransport transport)
    {
        await using var c = new NexusClient(_server.Url, "master");
        await c.Admin.CreateQueueAsync("calls");
        await c.CreateSender("calls").SendMessageAsync(new NexusMessage("x"));

        var times = new ConcurrentQueue<long>();
        var watch = Stopwatch.StartNew();
        var done = new TaskCompletionSource();
        await using var p = c.CreateProcessor("calls", new NexusProcessorOptions { Transport = transport, AutoCompleteMessages = false });
        p.ProcessMessageAsync += async a =>
        {
            times.Enqueue(watch.ElapsedMilliseconds);
            if (a.Message.DeliveryCount == 1) { await a.AbandonMessageAsync(TimeSpan.FromMilliseconds(700)); return; } // "429, retry after 0.7 s"
            await a.CompleteMessageAsync();
            done.TrySetResult();
        };
        p.ProcessErrorAsync += _ => Task.CompletedTask;
        await p.StartProcessingAsync();
        await done.Task.WaitAsync(TimeSpan.FromSeconds(20));
        var t = times.ToList();
        Assert.Equal(2, t.Count);
        Assert.True(t[1] - t[0] >= 680, $"came back after {t[1] - t[0]} ms");
    }
}
