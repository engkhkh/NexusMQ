using NexusMQ.Client;

namespace NexusMQ.Tests.Integration;

/// <summary>Consumers over HTTP: processors (push) and receivers (pull), client names, rights, metrics and the doctor.</summary>
public sealed class ConsumerLiveTests : IAsyncDisposable
{
    private readonly LiveServer _server = LiveServer.Start(o => { o.ApiKey = "master"; o.ConsumerActivityWindow = TimeSpan.FromSeconds(3); });
    public ValueTask DisposeAsync() => _server.DisposeAsync();

    private static async Task<T> Eventually<T>(Func<Task<T>> get, Func<T, bool> ok, int seconds = 10)
    {
        var until = DateTime.UtcNow.AddSeconds(seconds);
        while (true)
        {
            var v = await get();
            if (ok(v) || DateTime.UtcNow > until) return v;
            await Task.Delay(100);
        }
    }

    [Fact]
    public async Task A_processor_shows_as_a_push_consumer_with_its_name_key_and_messages_in_flight()
    {
        await using var admin = new NexusClient(_server.Url, "master", new NexusClientOptions { ClientName = "admin-tool" });
        await admin.Admin.CreateQueueAsync("orders");
        var key = await admin.Admin.CreateKeyAsync("order-worker", NexusKeyRights.Listen, ["orders"]);

        await using var worker = new NexusClient(_server.Url, key.Secret, new NexusClientOptions { ClientName = "OrderApi@WEB-01 (é)" });
        var release = new TaskCompletionSource();
        var started = new TaskCompletionSource();
        await using var p = worker.CreateProcessor("orders", new NexusProcessorOptions { MaxConcurrentCalls = 1, PrefetchCount = 5 });
        p.ProcessMessageAsync += async _ => { started.TrySetResult(); await release.Task; };
        p.ProcessErrorAsync += _ => Task.CompletedTask;
        await p.StartProcessingAsync();
        await admin.CreateSender("orders").SendMessagesAsync(Enumerable.Range(0, 3).Select(i => new NexusMessage($"o{i}")));
        await started.Task.WaitAsync(TimeSpan.FromSeconds(10));

        var report = await Eventually(() => admin.Admin.GetConsumersAsync("orders"), r => r.Consumers.Any(c => c.InFlight == 3));
        var c = Assert.Single(report.Consumers);
        Assert.Equal(("orders", "push", "order-worker", "OrderApi@WEB-01 (é)"), (c.Entity, c.Kind, c.Key, c.Client));
        Assert.Equal((5, 3, 3L), (c.Prefetch, c.InFlight, c.Delivered));
        Assert.NotNull(c.RemoteIp);
        Assert.Equal(1, Assert.Single(report.Entities).Push);

        var metrics = await admin.Admin.GetMetricsTextAsync();
        Assert.Contains("nexusmq_entity_consumers{entity=\"orders\",kind=\"queue\",via=\"push\"} 1", metrics);

        release.SetResult();
        await p.StopProcessingAsync();
        var after = await Eventually(() => admin.Admin.GetConsumersAsync("orders"), r => r.Consumers.Count == 0);
        Assert.Empty(after.Consumers); // gone with its subscription
    }

    [Fact]
    public async Task A_receiver_counts_while_it_waits_and_for_the_window_after()
    {
        await using var c = new NexusClient(_server.Url, "master", new NexusClientOptions { ClientName = "poller" });
        await c.Admin.CreateQueueAsync("jobs");
        var waiting = c.CreateReceiver("jobs").ReceiveMessagesAsync(1, TimeSpan.FromSeconds(2));

        var during = await Eventually(() => c.Admin.GetConsumersAsync("jobs"), r => r.Consumers.Any(x => x.Waiting == 1));
        var pull = Assert.Single(during.Consumers);
        Assert.Equal(("pull", "poller", "master", 1), (pull.Kind, pull.Client, pull.Key, pull.Waiting));
        Assert.Null(pull.Prefetch);
        Assert.Empty(await waiting);

        var after = await c.Admin.GetConsumersAsync("jobs");
        Assert.Equal(0, Assert.Single(after.Consumers).Waiting); // still counts: received within the window
        await c.CreateSender("jobs").SendMessageAsync(new NexusMessage("j"));
        var gone = await Eventually(() => c.Admin.GetConsumersAsync("jobs"), r => r.Consumers.Count == 0, seconds: 8);
        Assert.Empty(gone.Consumers);
        Assert.Equal((1, 0), (gone.Entities.Single().Active, gone.Entities.Single().Consumers));
        Assert.Single(gone.Unconsumed);
    }

    [Fact]
    public async Task Rights_entities_and_the_doctor()
    {
        await using var admin = new NexusClient(_server.Url, "master");
        await admin.Admin.CreateQueueAsync("waiting");
        await admin.Admin.CreateQueueAsync("served");
        await admin.CreateSender("waiting").SendMessagesAsync([new NexusMessage("w1"), new NexusMessage("w2")]);

        var monitorOne = await admin.Admin.CreateKeyAsync("mon-served", NexusKeyRights.Monitor, ["served"]);
        await using var mon = new NexusClient(_server.Url, monitorOne.Secret);
        Assert.Empty((await mon.Admin.GetConsumersAsync("served")).Consumers);
        Assert.Equal(403, (await Assert.ThrowsAsync<NexusClientException>(() => mon.Admin.GetConsumersAsync())).StatusCode);
        Assert.Equal(403, (await Assert.ThrowsAsync<NexusClientException>(() => mon.Admin.GetConsumersAsync("waiting"))).StatusCode);
        Assert.Equal(404, (await Assert.ThrowsAsync<NexusClientException>(() => admin.Admin.GetConsumersAsync("nope"))).StatusCode);

        var report = await NexusDoctor.CheckAsync([_server.Url], "master");
        var finding = Assert.Single(report.Findings, f => f.Check == "consumers");
        Assert.Equal(DoctorSeverity.Info, finding.Severity);
        Assert.Contains("waiting has 2 message(s) waiting and no consumer", finding.Message);
        Assert.EndsWith("#nexusmqnoconsumers", finding.Runbook);
    }
}
