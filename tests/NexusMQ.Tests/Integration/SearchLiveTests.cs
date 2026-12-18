using NexusMQ.Client;

namespace NexusMQ.Tests.Integration;

/// <summary>Searching over HTTP: filters with quotes, % and Arabic text, paging, rights and errors.</summary>
public sealed class SearchLiveTests : IAsyncDisposable
{
    private readonly LiveServer _server = LiveServer.Start(o => o.ApiKey = "master");
    public ValueTask DisposeAsync() => _server.DisposeAsync();

    [Fact]
    public async Task Finds_messages_across_pages_with_any_text_in_the_filter()
    {
        await using var c = new NexusClient(_server.Url, "master");
        await c.Admin.CreateQueueAsync("orders");
        var sender = c.CreateSender("orders");
        await sender.SendMessagesAsync(Enumerable.Range(1, 2_200).Select(i => new NexusMessage($"{{\"n\":{i}}}")
        {
            ApplicationProperties = { ["customer"] = i % 100 == 0 ? "O'Brien & Sons 100%" : "عميل " + (i % 3) }
        }));

        var r = c.CreateReceiver("orders");
        var page = await r.SearchMessagesAsync("customer = 'O''Brien & Sons 100%'", maxMessages: 5);
        Assert.Equal(5, page.Messages.Count);
        Assert.Equal(500, page.Scanned);
        Assert.Equal(501, page.NextFromSequence);
        Assert.All(page.Messages, m => Assert.Equal(m.SequenceNumber, long.Parse(m.BodyAsString[5..^1])));

        var all = new List<long>();
        await foreach (var m in r.SearchAllMessagesAsync("customer LIKE 'O''Brien%'")) all.Add(m.SequenceNumber);
        Assert.Equal(Enumerable.Range(1, 22).Select(i => (long)i * 100), all);

        Assert.Equal(726, (await r.SearchMessagesAsync("customer = 'عميل 1'", 1000)).Messages.Count); // 734 with i % 3 == 1, less 8 multiples of 100
        Assert.Single((await r.SearchMessagesAsync("sys.Body LIKE '%\"n\":1234}%'")).Messages);
        Assert.Equal(2_200, (await c.Admin.GetStatsAsync()).Single(s => s.Path == "orders").Active); // nothing locked or taken

        var bad = await Assert.ThrowsAsync<NexusClientException>(() => r.SearchMessagesAsync("customer = "));
        Assert.Equal(("BadRequest", 400), (bad.Code, bad.StatusCode));
    }

    [Fact]
    public async Task Searching_needs_listen_on_the_entity()
    {
        await using var c = new NexusClient(_server.Url, "master");
        await c.Admin.CreateQueueAsync("orders");
        await c.Admin.CreateQueueAsync("payroll");
        var key = await c.Admin.CreateKeyAsync("support", NexusKeyRights.Listen, ["orders", "orders/$deadletter"]);
        await using var support = new NexusClient(_server.Url, key.Secret);
        Assert.Empty((await support.CreateReceiver("orders").SearchMessagesAsync("a = 1")).Messages);
        Assert.Empty((await support.CreateReceiver("orders/$deadletter").SearchMessagesAsync("a = 1")).Messages);
        Assert.Equal(403, (await Assert.ThrowsAsync<NexusClientException>(() => support.CreateReceiver("payroll").SearchMessagesAsync("a = 1"))).StatusCode);
    }
}
