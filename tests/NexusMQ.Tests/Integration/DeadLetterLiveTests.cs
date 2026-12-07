using NexusMQ.Client;

namespace NexusMQ.Tests.Integration;

/// <summary>Dead-letter groups over HTTP: listing, resend/delete with dry runs, rights, audit and metrics.</summary>
public sealed class DeadLetterLiveTests : IAsyncDisposable
{
    private readonly LiveServer _server = LiveServer.Start(o => o.ApiKey = "master");
    public ValueTask DisposeAsync() => _server.DisposeAsync();

    private static async Task Fail(NexusClient c, string path, int n, string reason, Func<int, string> description)
    {
        var r = c.CreateReceiver(path);
        var got = new List<NexusReceivedMessage>();
        while (got.Count < n) got.AddRange(await r.ReceiveMessagesAsync(n - got.Count, TimeSpan.FromSeconds(2)));
        for (var i = 0; i < got.Count; i++) await r.DeadLetterMessageAsync(got[i], reason, description(i));
    }

    [Fact]
    public async Task Groups_can_be_listed_resent_and_deleted()
    {
        await using var c = new NexusClient(_server.Url, "master");
        await c.Admin.CreateQueueAsync("orders");
        await c.CreateSender("orders").SendMessagesAsync(Enumerable.Range(0, 9).Select(i => new NexusMessage($"o{i}")));
        await Fail(c, "orders", 5, "ValidationFailed", i => $"Order {1000 + i} has no customer");
        await Fail(c, "orders", 4, "Timeout", i => $"Payment service took {i * 7} ms too long");

        var groups = await c.Admin.GetDeadLetterGroupsAsync("orders");
        Assert.Equal(2, groups.Count);
        var validation = groups[0];
        Assert.Equal(("ValidationFailed", 5, "Order <n> has no customer"), (validation.Reason, validation.Count, validation.ErrorPattern));
        Assert.Equal(["orders"], validation.Sources);
        Assert.True(validation.LastUtc >= validation.FirstUtc);
        Assert.True(validation.LastUtc > DateTimeOffset.UtcNow.AddMinutes(-1));

        var dry = await c.Admin.ResendDeadLetterGroupAsync("orders", validation.Id, validation.MaxSequenceNumber, dryRun: true);
        Assert.Equal((true, 5, 5), (dry.DryRun, dry.Matched, dry.Done));
        Assert.Empty(await c.CreateReceiver("orders").PeekMessagesAsync(10));

        var resent = await c.Admin.ResendDeadLetterGroupAsync("orders", validation.Id, validation.MaxSequenceNumber);
        Assert.Equal(5, resent.Done);
        var back = await c.CreateReceiver("orders").PeekMessagesAsync(10);
        Assert.Equal(5, back.Count);
        Assert.All(back, m => Assert.Null(m.DeadLetterReason));

        var timeout = (await c.Admin.GetDeadLetterGroupsAsync("orders/$deadletter")).Single();
        Assert.Equal(4, (await c.Admin.DeleteDeadLetterGroupAsync("orders", timeout.Id)).Done);
        Assert.Empty(await c.Admin.GetDeadLetterGroupsAsync("orders"));

        // Group actions are management actions: they show up in the audit log (dry runs too).
        var audit = await c.Admin.GetAuditAsync(50);
        Assert.Contains(audit, e => e.Action.Contains("deadletters/resend") && e.Result == "ok");
        Assert.Contains(audit, e => e.Action.Contains("deadletters/delete") && e.Result == "ok");

        var metrics = await c.Admin.GetMetricsTextAsync();
        Assert.Contains("nexusmq_messages_deadlettered_by_reason_total{entity=\"orders\",reason=\"ValidationFailed\"} 5", metrics);
        Assert.Contains("nexusmq_messages_deadlettered_by_reason_total{entity=\"orders\",reason=\"Timeout\"} 4", metrics);
    }

    [Fact]
    public async Task Listening_keys_may_look_but_only_managers_may_act()
    {
        await using var admin = new NexusClient(_server.Url, "master");
        await admin.Admin.CreateQueueAsync("jobs");
        await admin.CreateSender("jobs").SendMessagesAsync([new NexusMessage("j")]);
        await Fail(admin, "jobs", 1, "Bug", _ => "boom");
        var listen = await admin.Admin.CreateKeyAsync("worker", NexusKeyRights.Listen, ["jobs"]);
        var other = await admin.Admin.CreateKeyAsync("other-manager", NexusKeyRights.Manage, ["elsewhere"]);

        await using var worker = new NexusClient(_server.Url, listen.Secret);
        var id = (await worker.Admin.GetDeadLetterGroupsAsync("jobs")).Single().Id;
        var denied = await Assert.ThrowsAsync<NexusClientException>(() => worker.Admin.ResendDeadLetterGroupAsync("jobs", id));
        Assert.Equal(403, denied.StatusCode);

        await using var stranger = new NexusClient(_server.Url, other.Secret);
        Assert.Equal(403, (await Assert.ThrowsAsync<NexusClientException>(() => stranger.Admin.DeleteDeadLetterGroupAsync("jobs", id))).StatusCode);
        Assert.Equal(403, (await Assert.ThrowsAsync<NexusClientException>(() => stranger.Admin.GetDeadLetterGroupsAsync("jobs"))).StatusCode);

        Assert.Equal(1, (await admin.Admin.ResendDeadLetterGroupAsync("jobs", id)).Done);
    }

    [Fact]
    public async Task A_missing_entity_is_a_404()
    {
        await using var c = new NexusClient(_server.Url, "master");
        var ex = await Assert.ThrowsAsync<NexusClientException>(() => c.Admin.GetDeadLetterGroupsAsync("nope"));
        Assert.Equal(404, ex.StatusCode);
    }
}
