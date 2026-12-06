using NexusMQ.AspNetCore;
using NexusMQ.Client;

namespace NexusMQ.Tests.Integration;

/// <summary>Backup from one real server, restore into another, through the client library (what the CLI does).</summary>
public sealed class BackupLiveTests : IAsyncDisposable
{
    private readonly LiveServer _source = LiveServer.Start(o => o.ApiKey = "master");
    private readonly LiveServer _target = LiveServer.Start(o => o.ApiKey = "master");

    public async ValueTask DisposeAsync()
    {
        await _source.DisposeAsync();
        await _target.DisposeAsync();
    }

    private static async Task Populate(NexusClient c)
    {
        await c.Admin.CreateQueueAsync("orders", new NexusQueueOptions { MaxDeliveryCount = 1 });
        await c.Admin.CreateTopicAsync("events");
        await c.Admin.CreateSubscriptionAsync("events", "all");
        for (var i = 0; i < 1200; i++) await c.CreateSender("orders").SendMessageAsync(new NexusMessage($"order {i}") { Subject = "order" });
        await c.CreateSender("events").SendMessageAsync(new NexusMessage("evt"));
        var receiver = c.CreateReceiver("orders");
        var m = (await receiver.ReceiveMessagesAsync(1))[0];
        await receiver.DeadLetterMessageAsync(m, "Invalid", "no customer");
    }

    [Fact]
    public async Task A_backup_restored_into_an_empty_server_has_everything_and_runtime_keys_still_work()
    {
        await using var src = new NexusClient(_source.Url, "master");
        await Populate(src);
        var app = await src.Admin.CreateKeyAsync("app", NexusKeyRights.Send, ["orders"]);

        using var file = new MemoryStream();
        var summary = await src.Admin.BackupAsync(file);
        Assert.Equal((1, 1, 1, 1200L, 1L, 1), (summary.Queues, summary.Topics, summary.Subscriptions, summary.Messages, summary.DeadLetters, summary.Keys));
        Assert.Equal(0x1f, file.ToArray()[0]); // gzipped

        await using var dst = new NexusClient(_target.Url, "master");
        file.Position = 0;
        var dry = await dst.Admin.RestoreAsync(file, dryRun: true);
        Assert.True(dry.DryRun);
        Assert.Empty(await dst.Admin.GetStatsAsync()); // nothing changed

        file.Position = 0;
        var r = await dst.Admin.RestoreAsync(file);
        Assert.Equal(1199, r.Restored["orders"]); // sent in batches of 500
        Assert.Equal(1, r.Restored["orders/$deadletter"]);
        Assert.Equal(1, r.KeysAdded);

        var stats = await dst.Admin.GetStatsAsync();
        Assert.Equal((1199, 1), (stats.Single(s => s.Path == "orders").Active, stats.Single(s => s.Path == "orders").DeadLetter));
        Assert.Equal(1, stats.Single(s => s.Path == "events/subscriptions/all").Active);
        var dead = Assert.Single(await dst.CreateReceiver("orders/$deadletter").PeekMessagesAsync(5));
        Assert.Equal(("order 0", "Invalid", "order"), (dead.BodyAsString, dead.DeadLetterReason, dead.Subject));

        // The application's key was restored as its hash: the same secret works on the new server.
        await using var asApp = new NexusClient(_target.Url, app.Secret);
        await asApp.CreateSender("orders").SendMessageAsync(new NexusMessage("from the app"));

        // A second restore would duplicate everything: refused unless merging.
        file.Position = 0;
        var ex = await Assert.ThrowsAsync<NexusClientException>(() => dst.Admin.RestoreAsync(file));
        Assert.Equal(409, ex.StatusCode);
        Assert.Contains("orders", ex.Message);
        file.Position = 0;
        var merged = await dst.Admin.RestoreAsync(file, merge: true);
        Assert.Equal(0, merged.KeysAdded);
        Assert.Equal(1, merged.KeysSkipped);
        Assert.Equal(1199 * 2 + 1, (await dst.Admin.GetStatsAsync()).Single(s => s.Path == "orders").Active);
    }

    [Fact]
    public async Task Backup_and_restore_need_a_broker_wide_manage_key_and_are_audited()
    {
        await using var admin = new NexusClient(_source.Url, "master");
        await admin.Admin.CreateQueueAsync("orders");
        var monitor = await admin.Admin.CreateKeyAsync("prom", NexusKeyRights.Monitor);
        await using var asMonitor = new NexusClient(_source.Url, monitor.Secret);
        var ex = await Assert.ThrowsAsync<NexusClientException>(() => asMonitor.Admin.BackupAsync(new MemoryStream()));
        Assert.Equal(403, ex.StatusCode);

        await admin.Admin.BackupAsync(new MemoryStream());
        var audit = await admin.Admin.GetAuditAsync(20);
        Assert.Contains(audit, e => e.Action == "GET /backup" && e.Result == "ok" && e.Actor == "master");
        Assert.Contains(audit, e => e.Action == "GET /backup" && e.Result == "denied" && e.Actor == "prom");
    }

    [Fact]
    public void Not_a_backup_is_refused_before_anything_is_sent()
    {
        var ex = Assert.Throws<InvalidDataException>(() => NexusBackups.Inspect(new MemoryStream("{\"hello\":1}"u8.ToArray())));
        Assert.Contains("not a NexusMQ backup", ex.Message);
    }
}
