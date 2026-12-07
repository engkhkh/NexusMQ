using NexusMQ.Client;

namespace NexusMQ.Tests.Integration;

/// <summary>Priorities through the client: binary and JSON sends, pull, push and the CLI-visible fields.</summary>
public sealed class PriorityLiveTests : IAsyncDisposable
{
    private readonly LiveServer _server = LiveServer.Start(o => o.ApiKey = "master");
    public ValueTask DisposeAsync() => _server.DisposeAsync();

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Sends_keep_the_priority_and_receives_come_highest_first(bool binary)
    {
        await using var c = new NexusClient(_server.Url, "master", new NexusClientOptions { BinaryBodies = binary });
        await c.Admin.CreateQueueAsync("jobs", new NexusQueueOptions { MaxPriority = 9 });
        await c.CreateSender("jobs").SendMessagesAsync([
            new NexusMessage("low") { Priority = 1 }, new NexusMessage("none"), new NexusMessage("high") { Priority = 9 },
            new NexusMessage("mid") { Priority = 5 }]);
        var queue = (await c.Admin.GetTopologyAsync()).GetProperty("queues").EnumerateArray().Single(q => q.GetProperty("name").GetString() == "jobs");
        Assert.Equal(9, queue.GetProperty("options").GetProperty("maxPriority").GetInt32());
        var peeked = await c.CreateReceiver("jobs").PeekMessagesAsync(10);
        Assert.Equal([1, 0, 9, 5], peeked.Select(m => m.Priority));

        var got = await c.CreateReceiver("jobs").ReceiveMessagesAsync(10, TimeSpan.FromSeconds(1));
        Assert.Equal(["high", "mid", "low", "none"], got.Select(m => m.BodyAsString));
        Assert.Equal([9, 5, 1, 0], got.Select(m => m.Priority));
    }

    [Fact]
    public async Task A_processor_gets_them_in_priority_order_over_push()
    {
        await using var c = new NexusClient(_server.Url, "master");
        await c.Admin.CreateQueueAsync("push", new NexusQueueOptions { MaxPriority = 3 });
        await c.CreateSender("push").SendMessagesAsync(Enumerable.Range(0, 12).Select(i => new NexusMessage($"m{i}") { Priority = i % 4 }));

        var order = new List<int>();
        var done = new TaskCompletionSource();
        await using var p = c.CreateProcessor("push", new NexusProcessorOptions { MaxConcurrentCalls = 1, PrefetchCount = 1 });
        p.ProcessMessageAsync += a => { lock (order) { order.Add(a.Message.Priority); if (order.Count == 12) done.TrySetResult(); } return Task.CompletedTask; };
        p.ProcessErrorAsync += _ => Task.CompletedTask;
        await p.StartProcessingAsync();
        await done.Task.WaitAsync(TimeSpan.FromSeconds(15));
        Assert.Equal([3, 3, 3, 2, 2, 2, 1, 1, 1, 0, 0, 0], order);
    }
}
