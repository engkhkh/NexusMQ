using NexusMQ.Client;

namespace NexusMQ.Tests.Integration;

/// <summary>Scheduled backups on a single real server (NexusMQ:Backup).</summary>
public sealed class BackupScheduleTests : IAsyncDisposable
{
    private readonly string _folder = Path.Combine(Path.GetTempPath(), "nexusmq-sched-" + Guid.NewGuid().ToString("N"));
    private readonly List<LiveServer> _servers = [];

    private LiveServer Start(TimeSpan? every, int keep = 3)
    {
        var s = LiveServer.Start(o =>
        {
            o.ApiKey = "master";
            o.Backup.Every = every;
            o.Backup.Folder = _folder;
            o.Backup.Keep = keep;
        });
        _servers.Add(s);
        return s;
    }

    public async ValueTask DisposeAsync()
    {
        foreach (var s in _servers) await s.DisposeAsync();
        try { Directory.Delete(_folder, recursive: true); } catch (IOException) { }
    }

    [Fact]
    public async Task Backups_are_written_on_schedule_old_ones_pruned_and_they_restore()
    {
        var server = Start(TimeSpan.FromSeconds(1), keep: 3);
        await using var c = new NexusClient(server.Url, "master");
        await c.Admin.CreateQueueAsync("orders");
        await c.CreateSender("orders").SendMessageAsync(new NexusMessage("o1"));

        // Wait until the first file has been pruned: more than Keep backups were written.
        var until = DateTime.UtcNow.AddSeconds(30);
        string? firstFile = null;
        NexusBackupStatus st;
        while (true)
        {
            await Task.Delay(250);
            st = await c.Admin.GetBackupStatusAsync();
            firstFile ??= st.Files.LastOrDefault()?.Name;
            if (firstFile is not null && st.Files.All(f => f.Name != firstFile) || DateTime.UtcNow > until) break;
        }
        Assert.DoesNotContain(st.Files, f => f.Name == firstFile);
        Assert.True(st.Enabled);
        Assert.Equal(0, st.Failures);
        Assert.Equal(3, st.Files.Count);                                                       // pruned to Keep
        Assert.Equal(3, Directory.GetFiles(_folder, "nexusmq-backup-server-*.json.gz").Length);
        Assert.Empty(Directory.GetFiles(_folder, "*.partial"));
        Assert.Equal(st.Files[0].Name, st.LastFile);

        // The newest scheduled file restores into a fresh server.
        var target = Start(every: null);
        await using var t = new NexusClient(target.Url, "master");
        await using (var file = File.OpenRead(Path.Combine(_folder, st.Files[0].Name)))
            await t.Admin.RestoreAsync(file);
        Assert.Equal("o1", Assert.Single(await t.CreateReceiver("orders").PeekMessagesAsync(5)).BodyAsString);
    }

    [Fact]
    public async Task Off_by_default_backup_now_still_works_and_needs_manage()
    {
        var server = Start(every: null);
        await using var c = new NexusClient(server.Url, "master");
        var st = await c.Admin.GetBackupStatusAsync();
        Assert.False(st.Enabled);
        Assert.Empty(st.Files);
        Assert.DoesNotContain("nexusmq_backup_", await new HttpClient().GetStringAsync(server.Url + "/api/metrics?apiKey=master"));

        var monitor = await c.Admin.CreateKeyAsync("mon", NexusKeyRights.Monitor);
        await using var asMonitor = new NexusClient(server.Url, monitor.Secret);
        Assert.False((await asMonitor.Admin.GetBackupStatusAsync()).Enabled);              // Monitor may look
        var ex = await Assert.ThrowsAsync<NexusClientException>(() => asMonitor.Admin.BackupNowAsync());
        Assert.Equal(403, ex.StatusCode);                                                   // but not take one

        var f = await c.Admin.BackupNowAsync();
        Assert.True(File.Exists(Path.Combine(_folder, f.Name)));
        Assert.Equal(f.Name, (await c.Admin.GetBackupStatusAsync()).LastFile);
    }

    [Fact]
    public async Task After_a_restart_the_schedule_follows_the_newest_file()
    {
        var first = Start(TimeSpan.FromHours(1));
        await using (var c = new NexusClient(first.Url, "master")) await c.Admin.BackupNowAsync();
        await first.DisposeAsync();
        _servers.Remove(first);

        var second = Start(TimeSpan.FromHours(1));
        await using var c2 = new NexusClient(second.Url, "master");
        var st = await c2.Admin.GetBackupStatusAsync();
        Assert.Single(st.Files);                      // no extra backup just because it restarted
        Assert.True(st.NextDueUtc > DateTimeOffset.UtcNow.AddMinutes(55), $"next due {st.NextDueUtc}");
    }
}
