using NexusMQ.Client;

namespace NexusMQ.Tests.Integration;

/// <summary>Bulk actions over HTTP: dry run then upTo, rights on the entity and the destination, audit.</summary>
public sealed class BulkLiveTests : IAsyncDisposable
{
    private readonly LiveServer _server = LiveServer.Start(o => o.ApiKey = "master");
    public ValueTask DisposeAsync() => _server.DisposeAsync();

    [Fact]
    public async Task Dry_run_then_act_on_exactly_what_was_counted()
    {
        await using var c = new NexusClient(_server.Url, "master");
        await c.Admin.CreateQueueAsync("orders");
        await c.Admin.CreateQueueAsync("review");
        var sender = c.CreateSender("orders");
        await sender.SendMessagesAsync(Enumerable.Range(1, 50).Select(i =>
            new NexusMessage($"o{i}") { ApplicationProperties = { ["region"] = i % 5 == 0 ? "O'Hare & co" : "eu" } }));

        var dry = await c.Admin.ApplyToMatchingAsync("orders", "region = 'O''Hare & co'", NexusBulkAction.Move, to: "review", dryRun: true);
        Assert.Equal((true, 10, 10, 50L), (dry.DryRun, dry.Matched, dry.Done, dry.UpTo!.Value));
        await sender.SendMessageAsync(new NexusMessage("late") { ApplicationProperties = { ["region"] = "O'Hare & co" } });

        var r = await c.Admin.ApplyToMatchingAsync("orders", "region = 'O''Hare & co'", NexusBulkAction.Move, to: "review", upTo: dry.UpTo);
        Assert.Equal((NexusBulkAction.Move, 10, 0), (r.Action, r.Done, r.Failed));
        var stats = await c.Admin.GetStatsAsync();
        Assert.Equal((41, 10), (stats.Single(s => s.Path == "orders").Active, stats.Single(s => s.Path == "review").Active));
        Assert.Contains(await c.Admin.GetAuditAsync(), e => e.Action.Contains("/messages/bulk/") && e.Target == "orders");

        var del = await c.Admin.ApplyToMatchingAsync("review", "sys.Body LIKE 'o1%'", NexusBulkAction.Delete);
        Assert.Equal(2, del.Done);   // o10 and o15 (review holds o5, o10 ... o50)
        var bad = await Assert.ThrowsAsync<NexusClientException>(() => c.Admin.ApplyToMatchingAsync("orders", "region = 'eu'", NexusBulkAction.Move));
        Assert.Equal(400, bad.StatusCode);
    }

    [Fact]
    public async Task Needs_manage_on_the_entity_and_on_the_destination()
    {
        await using var c = new NexusClient(_server.Url, "master");
        foreach (var q in new[] { "orders", "archive", "payroll" }) await c.Admin.CreateQueueAsync(q);
        await c.CreateSender("orders").SendMessageAsync(new NexusMessage("x") { ApplicationProperties = { ["k"] = "1" } });
        var listen = await c.Admin.CreateKeyAsync("reader", NexusKeyRights.Listen, ["orders"]);
        var ops = await c.Admin.CreateKeyAsync("ops", NexusKeyRights.Manage | NexusKeyRights.Listen, ["orders", "archive"]);
        await using var reader = new NexusClient(_server.Url, listen.Secret);
        await using var op = new NexusClient(_server.Url, ops.Secret);

        Assert.Equal(403, (await Assert.ThrowsAsync<NexusClientException>(() =>
            reader.Admin.ApplyToMatchingAsync("orders", "k = '1'", NexusBulkAction.Delete, dryRun: true))).StatusCode);
        Assert.Equal(403, (await Assert.ThrowsAsync<NexusClientException>(() =>
            op.Admin.ApplyToMatchingAsync("orders", "k = '1'", NexusBulkAction.Move, to: "payroll"))).StatusCode);
        Assert.Equal(1, (await op.Admin.ApplyToMatchingAsync("orders", "k = '1'", NexusBulkAction.Move, to: "archive")).Done);
    }
}
