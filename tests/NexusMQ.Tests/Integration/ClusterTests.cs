using System.Text.Json;
using System.Collections.Concurrent;
using NexusMQ.AspNetCore;
using NexusMQ.Client;
using NexusMQ.Core.Cluster;

namespace NexusMQ.Tests.Integration;

/// <summary>Three real servers forming a Raft cluster.</summary>
public sealed class ClusterTests : IDisposable
{
    private readonly string _root = Path.Combine(Path.GetTempPath(), "nexusmq-cluster-" + Guid.NewGuid().ToString("N"));
    private readonly Dictionary<string, int> _ports = new() { ["a"] = LiveServer.FreePort(), ["b"] = LiveServer.FreePort(), ["c"] = LiveServer.FreePort() };
    private readonly Dictionary<string, LiveServer?> _servers = new();

    public ClusterTests()
    {
        foreach (var id in _ports.Keys) Start(id);
    }

    private string Url(string id) => $"http://localhost:{_ports[id]}";
    private string AllUrls => string.Join(",", _ports.Keys.Select(Url));

    private void Start(string id) => _servers[id] = LiveServer.Start(o =>
    {
        o.ApiKey = "master";
        o.Durable = true;
        o.DataDirectory = Path.Combine(_root, id);
        o.Cluster.NodeId = id;
        o.Cluster.Secret = "cluster-secret";
        o.Cluster.ElectionTimeoutMs = 400;
        o.Cluster.HeartbeatMs = 80;
        o.Cluster.Nodes = _ports.Select(kv => new ClusterMember { Id = kv.Key, Url = Url(kv.Key) }).ToList();
        o.Cluster.Transport = _transport;
        // Kill() stands for a crash in these tests, so no hand-over on the way down unless a test asks for it.
        o.Cluster.TransferLeadershipOnShutdown = _handOverOnShutdown;
        o.Backup.Every = _backupEvery;
    }, port: _ports[id]);
    private TimeSpan? _backupEvery;
    private string _transport = "WebSocket";
    private bool _handOverOnShutdown;

    private async Task RestartAll(string transport, bool handOver)
    {
        foreach (var id in _ports.Keys.ToList()) Kill(id);
        (_transport, _handOverOnShutdown) = (transport, handOver);
        foreach (var id in _ports.Keys.ToList()) Start(id);
        await LeaderId();
    }

    private void StartJoiner(string id, int port)
    {
        _ports[id] = port;
        _servers[id] = LiveServer.Start(o =>
        {
            o.ApiKey = "master";
            o.Durable = true;
            o.DataDirectory = Path.Combine(_root, id);
            o.Cluster.NodeId = id;
            o.Cluster.Secret = "cluster-secret";
            o.Cluster.Join = true;
            o.Cluster.ElectionTimeoutMs = 400;
            o.Cluster.HeartbeatMs = 80;
        }, port: port);
    }

    private void Kill(string id)
    {
        _servers[id]?.Dispose();
        _servers[id] = null;
    }

    private async Task<string> LeaderId(int seconds = 15)
    {
        var until = DateTime.UtcNow.AddSeconds(seconds);
        while (DateTime.UtcNow < until)
        {
            foreach (var (id, server) in _servers)
            {
                if (server is null) continue;
                var node = server.Services.GetService(typeof(NexusNode)) as NexusNode;
                if (node?.Raft?.IsReadyLeader == true) return id;
            }
            await Task.Delay(50);
        }
        throw new TimeoutException("No leader elected.");
    }

    private RaftStatus Status(string id) => ((NexusNode)_servers[id]!.Services.GetService(typeof(NexusNode))!).Raft!.Status();

    [Fact]
    public async Task Writes_are_confirmed_by_a_majority_and_followers_point_to_the_leader()
    {
        var leader = await LeaderId();
        using var client = new NexusClient(AllUrls, "master");
        await client.Admin.CreateQueueAsync("orders");
        await client.CreateSender("orders").SendMessagesAsync(Enumerable.Range(0, 20).Select(i => new NexusMessage($"m{i}")));
        Assert.Equal(Url(leader) + "/", client.CurrentEndpoint.ToString());

        // A confirmed write is on a majority: at least one follower already has it committed.
        var leaderCommit = Status(leader).CommitIndex;
        Assert.Contains(_ports.Keys.Where(id => id != leader), id => Status(id).LastLogIndex >= leaderCommit);

        var follower = _ports.Keys.First(id => id != leader);
        using var direct = new NexusClient(Url(follower), "master");
        var refused = await Assert.ThrowsAsync<NexusClientException>(() => direct.Admin.GetStatsAsync());
        Assert.Equal("Standby", refused.Code);

        using var viaFollower = new NexusClient($"{Url(follower)},{Url(leader)}", "master"); // follower first: hint leads to the leader
        Assert.Equal(20, (await viaFollower.Admin.GetStatsAsync()).Single(s => s.Path == "orders").Active);
    }

    [Fact]
    public async Task Leader_failure_elects_a_new_leader_without_losing_confirmed_messages()
    {
        var leader = await LeaderId();
        using var client = new NexusClient(AllUrls, "master");
        await client.Admin.CreateQueueAsync("ha");
        var received = new ConcurrentDictionary<string, bool>();
        await using var consumer = client.CreateProcessor("ha");
        consumer.ProcessMessageAsync += a => { received[a.Message.BodyAsString] = true; return Task.CompletedTask; };
        consumer.ProcessErrorAsync += _ => Task.CompletedTask;
        await consumer.StartProcessingAsync();

        var sender = client.CreateSender("ha");
        for (var i = 0; i < 10; i++) await sender.SendMessageAsync(new NexusMessage($"a{i}"));

        Kill(leader);
        var next = await LeaderId();
        Assert.NotEqual(leader, next);

        for (var i = 0; i < 10; i++) await sender.SendMessageAsync(new NexusMessage($"b{i}"));
        var until = DateTime.UtcNow.AddSeconds(20);
        while (received.Count < 20 && DateTime.UtcNow < until) await Task.Delay(100);
        Assert.Equal(20, received.Count);
        await consumer.StopProcessingAsync();
    }

    [Theory]
    [InlineData("socket")]
    [InlineData("http")]
    public async Task PreVote_reaches_real_servers_and_changes_nothing(string transport)
    {
        var leader = await LeaderId();
        var follower = _ports.Keys.First(id => id != leader);
        var options = new NexusClusterOptions { Secret = "cluster-secret" };
        using var socket = new WebSocketRaftTransport(options);
        using var http = new HttpRaftTransport(options);
        IRaftTransport t = transport == "socket" ? socket : http;
        // Both followers must already follow this leader (right after a restart one may not have heard from it yet, and a
        // server without a leader rightly says yes).
        for (var i = 0; i < 100 && _ports.Keys.Any(id => id != leader && Status(id).LeaderId != leader); i++) await Task.Delay(50);

        var before = Status(follower);
        var probe = new VoteRequest(before.Term + 10, "intruder", long.MaxValue, long.MaxValue);
        foreach (var id in new[] { follower, leader })
        {
            var answer = await t.RequestPreVoteAsync(new ClusterMember { Id = id, Url = Url(id) }, probe, CancellationToken.None);
            Assert.NotNull(answer);
            Assert.False(answer!.Granted); // a real answer (an old server's stand-in would say yes): there is a live leader
        }
        Assert.Equal(before.Term, Status(follower).Term);
        Assert.Equal(leader, await LeaderId());
        Assert.Equal(before.Term, Status(leader).Term);
    }

    [Theory]
    [InlineData("WebSocket")]
    [InlineData("Http")]
    public async Task Leadership_is_handed_over_between_real_servers(string transport)
    {
        await RestartAll(transport, handOver: false);
        using var client = new NexusClient(AllUrls, "master");
        await client.Admin.CreateQueueAsync("handover");
        await client.CreateSender("handover").SendMessageAsync(new NexusMessage("before"));
        var leader = await LeaderId();
        var target = _ports.Keys.First(id => id != leader);
        var term = Status(leader).Term;

        var result = await client.Admin.TransferLeadershipAsync(target);

        Assert.Equal(target, result.GetProperty("leader").GetString());
        Assert.Equal(Url(target), result.GetProperty("url").GetString());
        Assert.Equal(target, await LeaderId());
        Assert.Equal(term + 1, Status(target).Term); // one election, nothing else
        Assert.Equal(1, Status(target).TransfersIn);
        await client.CreateSender("handover").SendMessageAsync(new NexusMessage("after")); // the client follows by itself
        Assert.Equal(2, (await client.Admin.GetStatsAsync()).Single(s => s.Path == "handover").Active);
        var unknown = await Assert.ThrowsAsync<NexusClientException>(() => client.Admin.TransferLeadershipAsync("nobody"));
        Assert.Contains("not a voting member", unknown.Message);
    }

    [Fact]
    public async Task A_leader_shut_down_cleanly_hands_over_first()
    {
        await RestartAll("WebSocket", handOver: true);
        var leader = await LeaderId();
        var stopping = System.Diagnostics.Stopwatch.StartNew();
        Kill(leader); // a clean stop (service stop, Ctrl+C, container stop)
        // Before 1.19 this took 30 s: the host waited for the other servers' Raft connections to close, and kept the
        // cluster without a working leader meanwhile.
        Assert.True(stopping.Elapsed < TimeSpan.FromSeconds(5), $"stopping the leader took {stopping.Elapsed.TotalSeconds:0.0} s");
        var next = await LeaderId();
        Assert.NotEqual(leader, next);
        Assert.Equal(1, Status(next).TransfersIn); // handed over, not elected after a timeout
    }

    // ---------------------------------------------------------------- stale reads on followers

    private async Task<HttpResponseMessage> Get(string id, string path, bool key = true)
    {
        using var req = new HttpRequestMessage(HttpMethod.Get, Url(id) + path);
        if (key) req.Headers.Add("X-Api-Key", "master");
        return await new HttpClient().SendAsync(req);
    }

    private static string Header(HttpResponseMessage r, string name) =>
        r.Headers.TryGetValues(name, out var v) ? string.Join(",", v) : "";

    [Fact]
    public async Task A_follower_answers_stale_reads_from_its_own_copy()
    {
        using var client = new NexusClient(AllUrls, "master");
        await client.Admin.CreateQueueAsync("reads");
        for (var i = 0; i < 5; i++) await client.CreateSender("reads").SendMessageAsync(new NexusMessage($"m{i}"));
        var leader = await LeaderId();
        var follower = _ports.Keys.First(id => id != leader);

        // Without ?stale nothing changes: 503 and the leader's address.
        var plain = await Get(follower, "/api/stats");
        Assert.Equal(System.Net.HttpStatusCode.ServiceUnavailable, plain.StatusCode);
        Assert.Equal(Url(leader), Header(plain, "X-NexusMQ-Leader").TrimEnd('/'));

        // With ?stale: its own copy, marked as such, and (once the follower has applied the sends) the same numbers.
        JsonElement reads = default;
        HttpResponseMessage stale = null!;
        for (var i = 0; i < 100; i++)
        {
            stale = await Get(follower, "/api/stats?stale=true");
            Assert.Equal(System.Net.HttpStatusCode.OK, stale.StatusCode);
            reads = JsonDocument.Parse(await stale.Content.ReadAsStringAsync()).RootElement.EnumerateArray().Single(e => e.GetProperty("path").GetString() == "reads");
            if (reads.GetProperty("active").GetInt32() == 5) break;
            await Task.Delay(50);
        }
        Assert.Equal(5, reads.GetProperty("active").GetInt32());
        Assert.Equal("true", Header(stale, "X-NexusMQ-Stale"));
        Assert.Equal("true", Header(stale, "X-NexusMQ-KnownLeader"));
        Assert.True(long.Parse(Header(stale, "X-NexusMQ-LastContact")) < 5000);

        var leaderPeek = await client.CreateReceiver("reads").PeekMessagesAsync(10);
        var followerPeek = JsonDocument.Parse(await (await Get(follower, "/api/peek/reads?stale=true")).Content.ReadAsStringAsync()).RootElement;
        Assert.Equal(leaderPeek.Select(m => m.SequenceNumber), followerPeek.EnumerateArray().Select(m => m.GetProperty("sequenceNumber").GetInt64()));
        Assert.Contains("\"reads\"", await (await Get(follower, "/api/topology?stale=true")).Content.ReadAsStringAsync());
        var metrics = await (await Get(follower, "/api/metrics?stale=true")).Content.ReadAsStringAsync();
        Assert.Contains("nexusmq_entity_active_messages{entity=\"reads\",kind=\"queue\",copy=\"true\"} 5", metrics); // counted once by dashboards
        Assert.Contains("nexusmq_copy_last_contact_ms ", metrics);
        // Raft state for the cluster dashboard and alerts, on every server.
        Assert.Contains("nexusmq_raft_is_leader 0", metrics);
        Assert.Contains($"nexusmq_node_info{{node=\"{follower}\",role=\"follower\",voter=\"true\"}} 1", metrics);
        Assert.Matches(@"nexusmq_raft_leader_contact_ms [0-9]+\n", metrics);
        Assert.DoesNotContain("nexusmq_raft_peer_entries_behind", metrics); // only the leader knows the others' positions
        var leaderMetrics = await (await Get(leader, "/api/metrics")).Content.ReadAsStringAsync();
        Assert.DoesNotContain('\r', metrics);       // the text format is "\n"-separated (Windows wrote "\r\n" before 1.21)
        Assert.DoesNotContain('\r', leaderMetrics);
        Assert.Contains("nexusmq_raft_is_leader 1", leaderMetrics);
        Assert.Contains("nexusmq_entity_active_messages{entity=\"reads\",kind=\"queue\"} 5", leaderMetrics); // no copy label
        Assert.Contains("nexusmq_raft_voters 3", leaderMetrics);
        Assert.Contains("nexusmq_raft_majority 2", leaderMetrics);
        Assert.Contains("nexusmq_raft_voters_reachable 3", leaderMetrics);
        foreach (var peer in _ports.Keys.Where(id => id != leader))
            Assert.Contains($"nexusmq_raft_peer_entries_behind{{peer=\"{peer}\"}} ", leaderMetrics);

        // The leader answers ?stale from its broker, as usual (not marked stale).
        var fromLeader = await Get(leader, "/api/stats?stale=true");
        Assert.Equal(System.Net.HttpStatusCode.OK, fromLeader.StatusCode);
        Assert.Equal("", Header(fromLeader, "X-NexusMQ-Stale"));

        // A bound the copy can't meet sends the caller to the leader, saying why; keys are still checked; writes still refused.
        var tooOld = await Get(follower, "/api/stats?stale=true&maxStaleMs=-1");
        Assert.Equal(System.Net.HttpStatusCode.ServiceUnavailable, tooOld.StatusCode);
        Assert.Contains("maxStaleMs", await tooOld.Content.ReadAsStringAsync());
        Assert.Equal(System.Net.HttpStatusCode.Unauthorized, (await Get(follower, "/api/stats?stale=true", key: false)).StatusCode);
        using var purge = new HttpRequestMessage(HttpMethod.Delete, Url(follower) + "/api/messages/reads?stale=true");
        purge.Headers.Add("X-Api-Key", "master");
        Assert.Equal(System.Net.HttpStatusCode.ServiceUnavailable, (await new HttpClient().SendAsync(purge)).StatusCode);

        // The client option: talking only to the follower.
        await using var monitor = new NexusClient(Url(follower), "master", new NexusClientOptions { StaleReads = true });
        Assert.Equal(5, (await monitor.Admin.GetStatsAsync()).Single(s => s.Path == "reads").Active);
        Assert.Equal(5, (await monitor.CreateReceiver("reads").PeekMessagesAsync(10)).Count);
    }

    [Fact]
    public async Task A_single_surviving_node_refuses_writes()
    {
        var leader = await LeaderId();
        var term = Status(leader).Term;
        foreach (var id in _ports.Keys.Where(id => id != leader).Take(1).Append(leader).ToList()) Kill(id);
        var survivor = _servers.Single(kv => kv.Value is not null).Key;
        await Task.Delay(1500); // let it notice
        Assert.True(Status(survivor).PreVoteRounds > 0);
        Assert.Equal(term, Status(survivor).Term); // PreVote: alone, it never raises its term

        using var c = new NexusClient(Url(survivor), "master");
        var ex = await Assert.ThrowsAsync<NexusClientException>(() => c.Admin.CreateQueueAsync("x"));
        Assert.Equal("Standby", ex.Code);
        Assert.NotEqual(RaftRole.Leader, Status(survivor).Role);
    }

    [Fact]
    public async Task Alerts_reach_a_server_with_no_leader_and_show_on_it()
    {
        // The case alerts exist for: two of three servers are gone, so nothing can be written to the cluster.
        var leader = await LeaderId();
        foreach (var id in _ports.Keys.Where(id => id != leader).Take(1).Append(leader).ToList()) Kill(id);
        var survivor = _servers.Single(kv => kv.Value is not null).Key;
        await Task.Delay(800);
        Assert.NotEqual(RaftRole.Leader, Status(survivor).Role);

        // What Alertmanager posts (webhook v4), with the key in an Authorization: Bearer header as its http_config sends it.
        const string body = """
            {"version":"4","status":"firing","receiver":"nexusmq-dashboards","groupKey":"{}:{alertname=\"NexusMQNoLeader\"}","truncatedAlerts":0,
             "alerts":[{"status":"firing","labels":{"alertname":"NexusMQNoLeader","severity":"critical"},
                        "annotations":{"summary":"No server leads the cluster"},"startsAt":"2026-12-01T10:00:00Z",
                        "endsAt":"0001-01-01T00:00:00Z","fingerprint":"abc123"}]}
            """;
        using var post = new HttpRequestMessage(HttpMethod.Post, Url(survivor) + "/api/alerts/alertmanager")
        { Content = new StringContent(body, System.Text.Encoding.UTF8, "application/json") };
        post.Headers.Authorization = new System.Net.Http.Headers.AuthenticationHeaderValue("Bearer", "master");
        var r = await new HttpClient().SendAsync(post);
        Assert.Equal(System.Net.HttpStatusCode.OK, r.StatusCode);

        using var noKey = new HttpRequestMessage(HttpMethod.Post, Url(survivor) + "/api/alerts/alertmanager")
        { Content = new StringContent(body, System.Text.Encoding.UTF8, "application/json") };
        Assert.Equal(System.Net.HttpStatusCode.Unauthorized, (await new HttpClient().SendAsync(noKey)).StatusCode);

        using var c = new NexusClient(Url(survivor), "master");
        var alert = Assert.Single(await c.Admin.GetAlertsAsync(firingOnly: true));
        Assert.Equal(("NexusMQNoLeader", "firing", "critical", "No server leads the cluster"), (alert.Name, alert.Status, alert.Severity, alert.Summary));
        Assert.Null(alert.EndsAt);
    }

    [Fact]
    public async Task Doctor_checks_real_servers_and_sees_one_stop()
    {
        var leader = await LeaderId();
        // Healthy (info only, e.g. "no scheduled backups"); give a just-elected leader a moment to hear from every follower.
        DoctorReport report;
        var settle = DateTime.UtcNow.AddSeconds(10);
        do report = await NexusDoctor.CheckAsync([AllUrls], "master");
        while (report.Worst > DoctorSeverity.Info && DateTime.UtcNow < settle && await Task.Delay(200).ContinueWith(_ => true));
        Assert.True(report.Worst <= DoctorSeverity.Info, string.Join("; ", report.Findings.Where(f => f.Severity > DoctorSeverity.Info).Select(f => f.Message)));
        Assert.Contains(report.Findings, f => f.Check == "leader" && f.Message.StartsWith(leader + " ("));
        Assert.Contains(report.Findings, f => f.Check == "security" && f.Severity == DoctorSeverity.Ok); // a key is required
        Assert.Contains(report.Findings, f => f.Check == "version" && f.Message.StartsWith("all on 1."));
        Assert.All(report.Servers, s => Assert.True(s.ClockOffset!.Value.Duration() <= NexusDoctor.ClockTolerance)); // same machine

        var wrongKey = await NexusDoctor.CheckAsync([AllUrls], "nope");
        Assert.Equal(3, wrongKey.Findings.Count(f => f.Check == "key" && f.Severity == DoctorSeverity.Error));

        var follower = _ports.Keys.First(id => id != leader);
        Kill(follower);
        var until = DateTime.UtcNow.AddSeconds(15);
        do
        {
            report = await NexusDoctor.CheckAsync([AllUrls], "master");
            if (report.Findings.Any(f => f.Check == "quorum" && f.Severity == DoctorSeverity.Warning)) break;
            await Task.Delay(500);
        } while (DateTime.UtcNow < until);
        Assert.Contains($"{follower} unreachable", Assert.Single(report.Findings, f => f.Check == "quorum").Message);
        Assert.Contains(report.Findings, f => f.Check == "reachable" && f.Severity == DoctorSeverity.Warning);
    }

    [Fact]
    public async Task A_backup_from_a_follower_restores_into_a_cluster_and_reaches_every_server()
    {
        using var client = new NexusClient(AllUrls, "master");
        await client.Admin.CreateQueueAsync("bk");
        for (var i = 0; i < 30; i++) await client.CreateSender("bk").SendMessageAsync(new NexusMessage($"m{i}"));
        var leader = await LeaderId();
        var follower = _ports.Keys.First(id => id != leader);

        // From the follower alone (it answers backups from its own committed copy, not 503)
        await using var viaFollower = new NexusClient(Url(follower), "master", new NexusClientOptions { FailoverWaitTime = TimeSpan.Zero });
        using var file = new MemoryStream();
        NexusBackupSummary summary = null!;
        var until = DateTime.UtcNow.AddSeconds(10);
        do
        {
            file.SetLength(0);
            summary = await viaFollower.Admin.BackupAsync(file);
            if (summary.Messages == 30) break;
            await Task.Delay(200); // the follower applies the last sends a moment after the leader confirmed them
        } while (DateTime.UtcNow < until);
        Assert.Equal((30L, follower, "Follower"), (summary.Messages, summary.NodeId, summary.Role));

        // Restore into the cluster under another name: delete the queue, restore, and every server has the messages.
        await client.Admin.DeleteQueueAsync("bk");
        file.Position = 0;
        var r = await client.Admin.RestoreAsync(file);
        Assert.Equal(30, r.Restored["bk"]);
        foreach (var id in _ports.Keys)
        {
            await using var c = new NexusClient(Url(id), "master", new NexusClientOptions { StaleReads = true, FailoverWaitTime = TimeSpan.Zero });
            var deadline = DateTime.UtcNow.AddSeconds(10);
            int active;
            do
            {
                active = (await c.Admin.GetStatsAsync()).SingleOrDefault(x => x.Path == "bk")?.Active ?? 0;
                if (active == 30) break;
                await Task.Delay(100);
            } while (DateTime.UtcNow < deadline);
            Assert.Equal(30, active);
        }
        Assert.Equal(["m0", "m1", "m2"], (await client.CreateReceiver("bk").PeekMessagesAsync(3)).Select(m => m.BodyAsString));
    }

    [Fact]
    public async Task Scheduled_backups_are_taken_by_followers_not_the_leader()
    {
        _backupEvery = TimeSpan.FromSeconds(1);
        await RestartAll("WebSocket", handOver: false);
        using var client = new NexusClient(AllUrls, "master");
        await client.Admin.CreateQueueAsync("sched");
        await client.CreateSender("sched").SendMessageAsync(new NexusMessage("kept"));
        var leader = await LeaderId();

        async Task<NexusBackupStatus> StatusOf(string id)
        {
            await using var c = new NexusClient(Url(id), "master", new NexusClientOptions { FailoverWaitTime = TimeSpan.Zero });
            return await c.Admin.GetBackupStatusAsync();
        }
        var until = DateTime.UtcNow.AddSeconds(20);
        while (DateTime.UtcNow < until)
        {
            var followers = await Task.WhenAll(_ports.Keys.Where(id => id != leader).Select(StatusOf));
            if (followers.All(s => s.Files.Count >= 2)) break;
            await Task.Delay(250);
        }
        foreach (var id in _ports.Keys.Where(id => id != leader))
        {
            var s = await StatusOf(id);
            Assert.True(s.Files.Count >= 2, $"{id} wrote {s.Files.Count} backup(s)");
            Assert.All(s.Files, f => Assert.StartsWith($"nexusmq-backup-{id}-", f.Name));
            Assert.Null(s.LastError);
            // A follower's scheduled backup holds the committed messages, and restores like any backup.
            using var file = File.OpenRead(Path.Combine(s.Folder!, s.Files[0].Name));
            Assert.Equal(1, NexusBackups.Inspect(file).Messages);
        }
        // The leader writes none while it reaches its followers (one from the first seconds, before it heard from them, is fine).
        var before = (await StatusOf(leader)).Files.Count;
        var followersBefore = (await StatusOf(_ports.Keys.First(id => id != leader))).Files.Max(f => f.CreatedUtc);
        await Task.Delay(3000);
        var l = await StatusOf(leader);
        Assert.Equal(before, l.Files.Count);
        Assert.Contains("leader", l.Skipped);
        Assert.True((await StatusOf(_ports.Keys.First(id => id != leader))).Files.Max(f => f.CreatedUtc) > followersBefore);

        // The doctor sees them; metrics carry them for the alert.
        var report = await NexusDoctor.CheckAsync([AllUrls], "master");
        Assert.Contains(report.Findings, f => f.Check == "backups" && f.Severity == DoctorSeverity.Ok);
        using var http = new HttpClient();
        var metrics = await http.GetStringAsync(Url(leader) + "/api/metrics?apiKey=master");
        Assert.Contains("nexusmq_backup_skipping 1", metrics);
        Assert.Contains("nexusmq_backup_interval_seconds 1", metrics);
    }

    [Fact]
    public async Task Priorities_are_replicated_and_kept_after_a_leader_change()
    {
        using var client = new NexusClient(AllUrls, "master");
        await client.Admin.CreateQueueAsync("prio", new NexusQueueOptions { MaxPriority = 5 });
        await client.CreateSender("prio").SendMessagesAsync([
            new NexusMessage("p0"), new NexusMessage("p5") { Priority = 5 }, new NexusMessage("p2") { Priority = 2 }]);
        var leader = await LeaderId();
        Kill(leader);
        var got = new List<string>();
        var until = DateTime.UtcNow.AddSeconds(20);
        while (got.Count < 3 && DateTime.UtcNow < until)
        {
            try { got.AddRange((await client.CreateReceiver("prio", NexusReceiveMode.ReceiveAndDelete).ReceiveMessagesAsync(3, TimeSpan.FromSeconds(1))).Select(m => m.BodyAsString)); }
            catch (NexusClientException) { await Task.Delay(200); }
        }
        Assert.Equal(["p5", "p2", "p0"], got); // the new leader rebuilt the queue in priority order
    }

    [Fact]
    public async Task Dead_letter_groups_survive_a_leader_change_and_a_group_resend_is_replicated()
    {
        using var client = new NexusClient(AllUrls, "master");
        await client.Admin.CreateQueueAsync("dlq-groups");
        await client.CreateSender("dlq-groups").SendMessagesAsync(Enumerable.Range(0, 6).Select(i => new NexusMessage($"m{i}")));
        var r = client.CreateReceiver("dlq-groups");
        var got = new List<NexusReceivedMessage>();
        while (got.Count < 6) got.AddRange(await r.ReceiveMessagesAsync(6 - got.Count, TimeSpan.FromSeconds(2)));
        for (var i = 0; i < 6; i++) await r.DeadLetterMessageAsync(got[i], i < 4 ? "Bug" : "Other", $"failed at step {i}");

        Kill(await LeaderId());
        List<NexusDeadLetterGroup>? groups = null;
        var until = DateTime.UtcNow.AddSeconds(20);
        while (groups is null && DateTime.UtcNow < until)
        {
            try { groups = await client.Admin.GetDeadLetterGroupsAsync("dlq-groups"); }
            catch (NexusClientException) { await Task.Delay(200); }
        }
        Assert.NotNull(groups);
        var bug = groups!.Single(g => g.Reason == "Bug");
        Assert.Equal(4, bug.Count);
        Assert.Equal(4, (await client.Admin.ResendDeadLetterGroupAsync("dlq-groups", bug.Id, bug.MaxSequenceNumber)).Done);

        Kill(await LeaderId()); // the resend must have been committed, not only applied on the old leader
        Start(_ports.Keys.First(id => _servers[id] is null));
        var back = new List<string>();
        until = DateTime.UtcNow.AddSeconds(20);
        while (back.Count < 4 && DateTime.UtcNow < until)
        {
            try { back.AddRange((await client.CreateReceiver("dlq-groups", NexusReceiveMode.ReceiveAndDelete).ReceiveMessagesAsync(4, TimeSpan.FromSeconds(1))).Select(m => m.BodyAsString)); }
            catch (NexusClientException) { await Task.Delay(200); }
        }
        Assert.Equal(["m0", "m1", "m2", "m3"], back.Order());
        Assert.Equal(2, (await client.Admin.GetDeadLetterGroupsAsync("dlq-groups")).Single().Count);
    }

    [Fact]
    public async Task Consumers_are_listed_by_the_leader_and_follow_it_to_a_new_one()
    {
        using var client = new NexusClient(AllUrls, "master", new NexusClientOptions { ClientName = "cluster-worker" });
        await client.Admin.CreateQueueAsync("consumed");
        await using var p = client.CreateProcessor("consumed");
        p.ProcessMessageAsync += _ => Task.CompletedTask;
        p.ProcessErrorAsync += _ => Task.CompletedTask;
        await p.StartProcessingAsync();

        async Task<NexusConsumersReport?> WaitForWorker()
        {
            var until = DateTime.UtcNow.AddSeconds(20);
            while (DateTime.UtcNow < until)
            {
                try
                {
                    var r = await client.Admin.GetConsumersAsync("consumed");
                    if (r.Consumers.Any(c => c.Client == "cluster-worker" && c.Kind == "push")) return r;
                }
                catch (NexusClientException) { }
                await Task.Delay(200);
            }
            return null;
        }

        Assert.NotNull(await WaitForWorker());
        Kill(await LeaderId());
        Assert.NotNull(await WaitForWorker()); // the processor reconnected to the new leader, which lists it
    }

    [Fact]
    public async Task Limits_hold_after_a_leader_change_and_evictions_are_replicated()
    {
        using var client = new NexusClient(AllUrls, "master");
        await client.Admin.CreateQueueAsync("capped", new NexusQueueOptions { MaxSizeInBytes = 3000, Overflow = NexusOverflowPolicy.DropOldest });
        var sender = client.CreateSender("capped");
        for (var i = 0; i < 3; i++) await sender.SendMessageAsync(new NexusMessage(new string((char)('a' + i), 1000)));

        Kill(await LeaderId());
        NexusEntityStats? stats = null;
        var until = DateTime.UtcNow.AddSeconds(20);
        while (stats is null && DateTime.UtcNow < until)
        {
            try { stats = (await client.Admin.GetStatsAsync()).Single(s => s.Path == "capped"); }
            catch (NexusClientException) { await Task.Delay(200); }
        }
        Assert.NotNull(stats);
        Assert.Equal((3000L, 1.0), (stats!.SizeBytes, stats.FillRatio)); // the new leader counted the stored bytes

        await sender.SendMessageAsync(new NexusMessage(new string('d', 1000))); // drops "a"
        Kill(await LeaderId());
        Start(_ports.Keys.First(id => _servers[id] is null));
        List<string>? bodies = null;
        until = DateTime.UtcNow.AddSeconds(20);
        while (bodies is null && DateTime.UtcNow < until)
        {
            try { bodies = (await client.CreateReceiver("capped").PeekMessagesAsync(10)).Select(m => m.BodyAsString[..1]).ToList(); }
            catch (NexusClientException) { await Task.Delay(200); }
        }
        Assert.Equal(["b", "c", "d"], bodies); // the drop was committed, not only done on the old leader
    }

    [Fact]
    public async Task A_waiting_retry_keeps_its_time_after_a_leader_change()
    {
        using var client = new NexusClient(AllUrls, "master");
        await client.Admin.CreateQueueAsync("retried", new NexusQueueOptions { RetryDelay = TimeSpan.FromSeconds(4), RetryBackoff = NexusRetryBackoff.Fixed });
        await client.CreateSender("retried").SendMessageAsync(new NexusMessage("r"));
        var receiver = client.CreateReceiver("retried");
        var m = Assert.Single(await receiver.ReceiveMessagesAsync(1, TimeSpan.FromSeconds(5)));
        await receiver.AbandonMessageAsync(m);
        var due = Assert.Single(await receiver.PeekMessagesAsync(10)).RetryAfterUtc!.Value;

        Kill(await LeaderId());
        IReadOnlyList<NexusReceivedMessage>? peeked = null;
        var until = DateTime.UtcNow.AddSeconds(20);
        while (peeked is null && DateTime.UtcNow < until)
        {
            try { peeked = await receiver.PeekMessagesAsync(10); }
            catch (NexusClientException) { await Task.Delay(200); }
        }
        Assert.Equal(due, Assert.Single(peeked!).RetryAfterUtc); // the new leader keeps the same time
        if (DateTimeOffset.UtcNow < due.AddMilliseconds(-300))
            Assert.Empty(await receiver.ReceiveMessagesAsync(1, TimeSpan.Zero)); // still waiting
        var again = Assert.Single(await receiver.ReceiveMessagesAsync(1, TimeSpan.FromSeconds(10)));
        Assert.True(DateTimeOffset.UtcNow >= due.AddMilliseconds(-50));
        Assert.Equal(2, again.DeliveryCount);
    }

    [Fact]
    public async Task A_pause_holds_across_a_leader_change_and_followers_report_it()
    {
        using var client = new NexusClient(AllUrls, "master");
        await client.Admin.CreateQueueAsync("held");
        await client.Admin.PauseAsync("held", NexusPause.Receives, "cluster maintenance");
        await client.CreateSender("held").SendMessageAsync(new NexusMessage("h"));

        var leader = await LeaderId();
        var follower = _ports.Keys.First(id => id != leader);
        await using (var f = new NexusClient(Url(follower), "master", new NexusClientOptions { StaleReads = true, FailoverWaitTime = TimeSpan.Zero }))
        {
            NexusEntityStats? copy = null;
            var deadline = DateTime.UtcNow.AddSeconds(10);
            while (DateTime.UtcNow < deadline && copy?.Status != NexusEntityStatus.ReceiveDisabled)
            {
                copy = (await f.Admin.GetStatsAsync()).SingleOrDefault(x => x.Path == "held");
                await Task.Delay(100);
            }
            Assert.Equal((NexusEntityStatus.ReceiveDisabled, "cluster maintenance"), (copy!.Status, copy.StatusReason));
        }

        Kill(leader);
        await LeaderId();
        var receiver = client.CreateReceiver("held");
        IReadOnlyList<NexusReceivedMessage>? none = null;
        var until = DateTime.UtcNow.AddSeconds(20);
        while (none is null && DateTime.UtcNow < until)
        {
            try { none = await receiver.ReceiveMessagesAsync(1, TimeSpan.FromMilliseconds(300)); }
            catch (NexusClientException) { await Task.Delay(200); }
        }
        Assert.Empty(none!);                                   // the new leader keeps it paused
        Assert.Equal(NexusEntityStatus.ReceiveDisabled, (await client.Admin.GetStatsAsync()).Single(x => x.Path == "held").Status);
        await client.Admin.ResumeAsync("held");
        Assert.Equal("h", Assert.Single(await receiver.ReceiveMessagesAsync(1, TimeSpan.FromSeconds(5))).BodyAsString);
    }

    [Fact]
    public async Task A_follower_answers_a_search_from_its_copy()
    {
        using var client = new NexusClient(AllUrls, "master");
        await client.Admin.CreateQueueAsync("found");
        await client.CreateSender("found").SendMessagesAsync(Enumerable.Range(0, 30).Select(i =>
            new NexusMessage($"m{i}") { ApplicationProperties = { ["k"] = (i % 3).ToString() } }));
        var leader = await LeaderId();
        var follower = _ports.Keys.First(id => id != leader);
        await using var f = new NexusClient(Url(follower), "master", new NexusClientOptions { StaleReads = true, FailoverWaitTime = TimeSpan.Zero });
        NexusSearchResult? r = null;
        var deadline = DateTime.UtcNow.AddSeconds(10);
        while (DateTime.UtcNow < deadline && (r?.Messages.Count != 10 || r.Scanned != 30)) // until the copy has all 30
        {
            r = await f.CreateReceiver("found").SearchMessagesAsync("k = '1'");
            await Task.Delay(100);
        }
        Assert.Equal(10, r!.Messages.Count);
        Assert.Equal(30, r.Scanned);
        await using var strict = new NexusClient(Url(follower), "master", new NexusClientOptions { FailoverWaitTime = TimeSpan.Zero });
        var ex = await Assert.ThrowsAnyAsync<Exception>(() => strict.CreateReceiver("found").SearchMessagesAsync("k = '1'"));
        Assert.True(ex is NexusClientException { StatusCode: 503 } || ex is TimeoutException || ex.InnerException is not null, ex.ToString());
    }

    [Fact]
    public async Task A_bulk_move_is_kept_by_the_next_leader()
    {
        using var client = new NexusClient(AllUrls, "master");
        await client.Admin.CreateQueueAsync("bulk-src");
        await client.Admin.CreateQueueAsync("bulk-dst");
        await client.CreateSender("bulk-src").SendMessagesAsync(Enumerable.Range(0, 20).Select(i =>
            new NexusMessage($"b{i}") { ApplicationProperties = { ["odd"] = (i % 2).ToString() } }));
        var r = await client.Admin.ApplyToMatchingAsync("bulk-src", "odd = '1'", NexusBulkAction.Move, to: "bulk-dst");
        Assert.Equal(10, r.Done);

        Kill(await LeaderId());
        await LeaderId();
        IReadOnlyList<NexusEntityStats>? stats = null;
        var until = DateTime.UtcNow.AddSeconds(20);
        while (stats is null && DateTime.UtcNow < until)
        {
            try { stats = await client.Admin.GetStatsAsync(); }
            catch (NexusClientException) { await Task.Delay(200); }
        }
        Assert.Equal((10, 10), (stats!.Single(s => s.Path == "bulk-src").Active, stats!.Single(s => s.Path == "bulk-dst").Active));
        var moved = await client.CreateReceiver("bulk-dst").SearchMessagesAsync("odd = '1'");
        Assert.Equal(10, moved.Messages.Count);
    }

    [Fact]
    public async Task A_rescheduled_message_keeps_its_new_time_on_the_next_leader()
    {
        using var client = new NexusClient(AllUrls, "master");
        await client.Admin.CreateQueueAsync("later");
        var sender = client.CreateSender("later");
        var seq = await sender.ScheduleMessageAsync(new NexusMessage("r"), DateTimeOffset.UtcNow.AddMinutes(10));
        var at = DateTimeOffset.UtcNow.AddHours(5);
        await sender.RescheduleMessageAsync(seq, at);

        Kill(await LeaderId());
        await LeaderId();
        NexusScheduledOverview? o = null;
        var until = DateTime.UtcNow.AddSeconds(20);
        while (o is null && DateTime.UtcNow < until)
        {
            try { o = await sender.GetScheduledMessagesAsync(); }
            catch (NexusClientException) { await Task.Delay(200); }
        }
        Assert.Equal(1, o!.Count);
        Assert.Equal(at, o.NextUtc!.Value, TimeSpan.FromMilliseconds(1));
    }

    [Fact]
    public async Task The_next_leader_takes_over_webhook_delivery()
    {
        await using var hook = await HookReceiver.StartAsync();
        using var client = new NexusClient(AllUrls, "master");
        await client.Admin.CreateQueueAsync("hooked");
        await client.Admin.SetWebhookAsync("hooked", new NexusWebhookOptions { Url = hook.Url + "/hook/hooked" });
        var sender = client.CreateSender("hooked");
        for (var i = 0; i < 5; i++) await sender.SendMessageAsync(new NexusMessage($"before{i}") { MessageId = $"b{i}" });
        await hook.WaitFor(() => hook.Requests.Count >= 5);

        Kill(await LeaderId());
        await LeaderId();
        for (var i = 0; i < 5; i++)
        {
            var sent = false;
            for (var tries = 0; !sent && tries < 50; tries++)
            {
                try { await sender.SendMessageAsync(new NexusMessage($"after{i}") { MessageId = $"a{i}" }); sent = true; }
                catch (NexusClientException) { await Task.Delay(200); }
            }
        }
        await hook.WaitFor(() => hook.Requests.Select(r => r.Headers["X-NexusMQ-Message-Id"].ToString()).Distinct().Count() == 10, 30);
    }

    [Fact]
    public async Task The_archive_survives_a_leader_change_and_replays_from_the_next_leader()
    {
        using var client = new NexusClient(AllUrls, "master");
        await client.Admin.CreateQueueAsync("kept");
        await client.Admin.SetArchiveAsync("kept", new NexusArchiveOptions());
        var receiver = client.CreateReceiver("kept");
        for (var i = 0; i < 5; i++)
        {
            await client.CreateSender("kept").SendMessageAsync(new NexusMessage($"k{i}"));
            await receiver.CompleteMessageAsync((await receiver.ReceiveMessagesAsync(1, TimeSpan.FromSeconds(5)))[0]);
        }
        Kill(await LeaderId());
        await LeaderId();
        NexusArchiveSummary? s = null;
        var until = DateTime.UtcNow.AddSeconds(20);
        while (s is null && DateTime.UtcNow < until)
        {
            try { s = await client.Admin.GetArchiveAsync("kept"); }
            catch (NexusClientException) { await Task.Delay(200); }
        }
        Assert.Equal((true, 5), (s!.Archiving, s.Count));
        Assert.Equal(5, (await client.Admin.ReplayAsync("kept")).Done);
        Assert.Equal(5, (await receiver.PeekMessagesAsync(10)).Count);
    }

    [Fact]
    public async Task Restarted_node_catches_up()
    {
        var leader = await LeaderId();
        var follower = _ports.Keys.First(id => id != leader);
        Kill(follower);

        using var client = new NexusClient(AllUrls, "master");
        await client.Admin.CreateQueueAsync("q");
        await client.CreateSender("q").SendMessagesAsync(Enumerable.Range(0, 30).Select(i => new NexusMessage($"{i}")));
        var target = Status(leader).CommitIndex;

        Start(follower);
        var until = DateTime.UtcNow.AddSeconds(15);
        while (Status(follower).LastApplied < target && DateTime.UtcNow < until) await Task.Delay(100);
        Assert.True(Status(follower).LastApplied >= target);
    }

    [Fact]
    public async Task Messages_sent_one_at_a_time_are_each_delivered_promptly()
    {
        // Regression: with committed-only delivery, a commit that happened while receivers were being woken for an
        // earlier one was missed, and the message waited for the next commit (or a 20 s receive timeout).
        await LeaderId();
        using var client = new NexusClient(AllUrls, "master");
        await client.Admin.CreateQueueAsync("one-by-one");
        TaskCompletionSource<string>? waiting = null;
        await using var p = client.CreateProcessor("one-by-one");
        p.ProcessMessageAsync += a => { waiting?.TrySetResult(a.Message.BodyAsString); return Task.CompletedTask; };
        p.ProcessErrorAsync += _ => Task.CompletedTask;
        await p.StartProcessingAsync();
        await Task.Delay(300);

        var sender = client.CreateSender("one-by-one");
        var slowest = TimeSpan.Zero;
        for (var i = 0; i < 40; i++)
        {
            waiting = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
            var sw = System.Diagnostics.Stopwatch.StartNew();
            await sender.SendMessageAsync(new NexusMessage($"m{i}"));
            Assert.Equal($"m{i}", await waiting.Task.WaitAsync(TimeSpan.FromSeconds(5)));
            if (sw.Elapsed > slowest) slowest = sw.Elapsed;
        }
        await p.StopProcessingAsync();
        Assert.True(slowest < TimeSpan.FromSeconds(2), $"slowest delivery took {slowest.TotalMilliseconds:0} ms");
    }

    [Fact]
    public async Task Servers_can_be_added_and_removed_at_runtime_over_http()
    {
        await LeaderId();
        using var client = new NexusClient(AllUrls, "master");
        // Duplicate detection: a send retried across a leader change (at-least-once) must not leave a second copy, so the
        // exact counts below hold even on a slow machine where an election happens right after start-up.
        await client.Admin.CreateQueueAsync("orders", new NexusQueueOptions { DuplicateDetectionWindow = TimeSpan.FromMinutes(10) });
        await client.CreateSender("orders").SendMessagesAsync(Enumerable.Range(0, 10).Select(i => new NexusMessage($"m{i}")));

        // Add a fourth server (started in join mode), then retire one of the original three.
        StartJoiner("d", LiveServer.FreePort());
        var members = await client.Admin.AddClusterMemberAsync("d", Url("d"));
        Assert.Equal(4, members.GetArrayLength());
        var retire = _ports.Keys.First(id => id != "d");
        await client.Admin.RemoveClusterMemberAsync(retire);
        Kill(retire);

        // The cluster is now three servers including d; it keeps working, and d has all the data.
        using var rest = new NexusClient(string.Join(",", _ports.Keys.Where(id => id != retire).Select(Url)), "master");
        await rest.CreateSender("orders").SendMessageAsync(new NexusMessage("after-change"));
        Assert.Equal(11, (await rest.Admin.GetStatsAsync()).Single(s => s.Path == "orders").Active);
        var until = DateTime.UtcNow.AddSeconds(10);
        var commit = (await LeaderId()) is var l ? Status(l).CommitIndex : 0;
        while (Status("d").LastApplied < commit && DateTime.UtcNow < until) await Task.Delay(50);
        Assert.True(Status("d").LastApplied >= commit);
        Assert.Equal(3, Status("d").Members.Count);
    }

    public void Dispose()
    {
        foreach (var s in _servers.Values) s?.Dispose();
        try { Directory.Delete(_root, true); } catch { }
    }
}
