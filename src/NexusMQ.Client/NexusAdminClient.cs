namespace NexusMQ.Client;

/// <summary>Create and manage entities (like <c>ServiceBusAdministrationClient</c> / RabbitMQ declare calls). All create calls are idempotent.</summary>
public sealed class NexusAdminClient
{
    private readonly NexusClient _client;
    internal NexusAdminClient(NexusClient client) => _client = client;

    private static string E(string s) => Uri.EscapeDataString(s);

    public Task CreateQueueAsync(string name, NexusQueueOptions? options = null, CancellationToken ct = default) =>
        _client.SendAsync<bool>(HttpMethod.Put, $"api/queues/{E(name)}", options ?? new NexusQueueOptions(), ct);

    public Task DeleteQueueAsync(string name, CancellationToken ct = default) =>
        _client.SendAsync<bool>(HttpMethod.Delete, $"api/queues/{E(name)}", null, ct);

    public Task CreateTopicAsync(string name, TimeSpan? duplicateDetectionWindow = null, CancellationToken ct = default) =>
        _client.SendAsync<bool>(HttpMethod.Put, $"api/topics/{E(name)}", new { DuplicateDetectionWindow = duplicateDetectionWindow }, ct);

    public Task DeleteTopicAsync(string name, CancellationToken ct = default) =>
        _client.SendAsync<bool>(HttpMethod.Delete, $"api/topics/{E(name)}", null, ct);

    /// <summary>Create or update a subscription. A message is delivered when any rule matches; no rules = receive everything.</summary>
    public Task CreateSubscriptionAsync(string topic, string name, IEnumerable<NexusSubscriptionRule>? rules = null,
        NexusQueueOptions? options = null, CancellationToken ct = default) =>
        _client.SendAsync<bool>(HttpMethod.Put, $"api/topics/{E(topic)}/subscriptions/{E(name)}",
            new { Options = options, Rules = rules?.ToList() }, ct);

    public Task DeleteSubscriptionAsync(string topic, string name, CancellationToken ct = default) =>
        _client.SendAsync<bool>(HttpMethod.Delete, $"api/topics/{E(topic)}/subscriptions/{E(name)}", null, ct);

    public Task CreateExchangeAsync(string name, NexusExchangeType type, CancellationToken ct = default) =>
        _client.SendAsync<bool>(HttpMethod.Put, $"api/exchanges/{E(name)}", new { Type = type }, ct);

    public Task DeleteExchangeAsync(string name, CancellationToken ct = default) =>
        _client.SendAsync<bool>(HttpMethod.Delete, $"api/exchanges/{E(name)}", null, ct);

    /// <summary>Bind an exchange to a queue, topic, or "exchanges/{other}".</summary>
    public Task BindAsync(string exchange, string destination, string routingKey = "", Dictionary<string, string>? arguments = null, CancellationToken ct = default) =>
        _client.SendAsync<bool>(HttpMethod.Post, "api/bindings",
            new NexusBinding { Exchange = exchange, Destination = destination, RoutingKey = routingKey, Arguments = arguments }, ct);

    public Task UnbindAsync(string exchange, string destination, string routingKey = "", CancellationToken ct = default) =>
        _client.SendAsync<bool>(HttpMethod.Post, "api/bindings/remove",
            new NexusBinding { Exchange = exchange, Destination = destination, RoutingKey = routingKey }, ct);

    public Task<List<NexusEntityStats>> GetStatsAsync(CancellationToken ct = default) =>
        _client.SendAsync<List<NexusEntityStats>>(HttpMethod.Get, NexusClient.WithQuery("api/stats", _client.StaleQuery), null, ct);

    public async Task<int> PurgeAsync(string entityPath, CancellationToken ct = default) =>
        (await _client.SendAsync<Dictionary<string, int>>(HttpMethod.Delete, $"api/messages/{NexusClient.Encode(entityPath)}", null, ct)
            .ConfigureAwait(false))["purged"];

    /// <summary>Move all dead-lettered messages back to their source entity.</summary>
    public async Task<int> ResubmitDeadLettersAsync(string entityPath, CancellationToken ct = default) =>
        (await _client.SendAsync<Dictionary<string, int>>(HttpMethod.Post, $"api/resubmit/{NexusClient.Encode(entityPath)}", null, ct)
            .ConfigureAwait(false))["resubmitted"];

    /// <summary>
    /// Resend, move or delete every message of <paramref name="entityPath"/> that <paramref name="filter"/> matches (the search
    /// language: <c>customerId = 'C-17'</c>, <c>sys.DeadLetterReason = 'PaymentDeclined'</c>, ...). Do a dry run first and pass
    /// its <see cref="NexusBulkResult.UpTo"/>, so messages that arrive after you looked are left alone. Locked messages are skipped
    /// by moves and deletes; a refused copy keeps the original. Needs Manage on the entity and on <paramref name="to"/>.
    /// </summary>
    public Task<NexusBulkResult> ApplyToMatchingAsync(string entityPath, string filter, NexusBulkAction action, string? to = null,
        long? upTo = null, bool dryRun = false, int max = 10_000, CancellationToken ct = default) =>
        _client.SendAsync<NexusBulkResult>(HttpMethod.Post,
            $"api/messages/bulk/{action.ToString().ToLowerInvariant()}/{NexusClient.Encode(entityPath)}?filter={Uri.EscapeDataString(filter)}"
            + (to is null ? "" : "&to=" + Uri.EscapeDataString(to)) + (upTo is null ? "" : $"&upTo={upTo}")
            + $"&dryRun={(dryRun ? "true" : "false")}&max={max}", null, ct);

    /// <summary>
    /// Move every scheduled message that <paramref name="filter"/> matches to <paramref name="at"/>, or by <paramref name="shiftBy"/>
    /// (negative = earlier). A time that has passed delivers them at once. Only scheduled messages are touched; use
    /// <c>sys.State = 'Scheduled'</c> for all of them. Dry run first and pass its UpTo, as for the other bulk actions. Needs Manage.
    /// </summary>
    public Task<NexusBulkResult> RescheduleMatchingAsync(string entityPath, string filter, DateTimeOffset? at = null, TimeSpan? shiftBy = null,
        long? upTo = null, bool dryRun = false, int max = 10_000, CancellationToken ct = default) =>
        _client.SendAsync<NexusBulkResult>(HttpMethod.Post,
            $"api/messages/bulk/reschedule/{NexusClient.Encode(entityPath)}?filter={Uri.EscapeDataString(filter)}"
            + (at is { } t ? "&at=" + Uri.EscapeDataString(t.ToString("O")) : "")
            + (shiftBy is { } s ? "&shiftSeconds=" + s.TotalSeconds.ToString(System.Globalization.CultureInfo.InvariantCulture) : "")
            + (upTo is null ? "" : $"&upTo={upTo}") + $"&dryRun={(dryRun ? "true" : "false")}&max={max}", null, ct);

    /// <summary>
    /// Keep a copy of every completed message of a queue or subscription in "entity/$archive" for the retention period, to peek,
    /// search (receiver for "entity/$archive") and replay later. Declaring the entity again keeps it. Needs Manage.
    /// </summary>
    public Task SetArchiveAsync(string entityPath, NexusArchiveOptions archive, CancellationToken ct = default) =>
        _client.SendAsync<System.Text.Json.JsonElement>(HttpMethod.Put, $"api/archive/settings/{NexusClient.Encode(entityPath)}", archive, ct);

    /// <summary>Stop archiving; what is archived stays until its retention ends (purge "entity/$archive" to remove it now).</summary>
    public Task RemoveArchiveAsync(string entityPath, CancellationToken ct = default) =>
        _client.SendAsync<bool>(HttpMethod.Delete, $"api/archive/settings/{NexusClient.Encode(entityPath)}", null, ct);

    /// <summary>Whether the entity archives, and how many copies its archive holds from when to when. Needs Listen.</summary>
    public Task<NexusArchiveSummary> GetArchiveAsync(string entityPath, CancellationToken ct = default) =>
        _client.SendAsync<NexusArchiveSummary>(HttpMethod.Get, $"api/archive/summary/{NexusClient.Encode(entityPath)}", null, ct);

    /// <summary>
    /// Send archived messages again: those archived from <paramref name="from"/> until <paramref name="until"/> that match
    /// <paramref name="filter"/> (all optional), to <paramref name="to"/> (default: the entity itself). Copies get a new MessageId
    /// (the original is in the property nexusmq-original-message-id; nexusmq-replayed = "true"); the archive keeps its copies.
    /// Dry run first and pass its UpTo, as for the other bulk actions. Needs Manage (and Manage on <paramref name="to"/>).
    /// </summary>
    public Task<NexusBulkResult> ReplayAsync(string entityPath, DateTimeOffset? from = null, DateTimeOffset? until = null, string? filter = null,
        string? to = null, long? upTo = null, bool dryRun = false, int max = 10_000, CancellationToken ct = default) =>
        _client.SendAsync<NexusBulkResult>(HttpMethod.Post, $"api/replay/{NexusClient.Encode(entityPath)}?dryRun={(dryRun ? "true" : "false")}&max={max}"
            + (from is { } f ? "&from=" + Uri.EscapeDataString(f.ToString("O")) : "") + (until is { } u ? "&until=" + Uri.EscapeDataString(u.ToString("O")) : "")
            + (string.IsNullOrWhiteSpace(filter) ? "" : "&filter=" + Uri.EscapeDataString(filter)) + (to is null ? "" : "&to=" + Uri.EscapeDataString(to))
            + (upTo is null ? "" : $"&upTo={upTo}"), null, ct);

    /// <summary>
    /// Push every message of a queue or subscription to an HTTP endpoint, for services without a NexusMQ client. The server
    /// that serves clients (the leader in a cluster) POSTs each message: body as is, properties in headers (X-NexusMQ-Message
    /// holds them as JSON), signed with <see cref="NexusWebhookOptions.Secret"/>. 2xx completes, 4xx (but 408/429) dead-letters
    /// (reason WebhookRejected), anything else is retried with back-off and dead-lettered (WebhookFailed) on the last try.
    /// Declaring the entity again keeps the webhook. Needs Manage.
    /// </summary>
    public Task SetWebhookAsync(string entityPath, NexusWebhookOptions webhook, CancellationToken ct = default) =>
        _client.SendAsync<System.Text.Json.JsonElement>(HttpMethod.Put, $"api/webhooks/{NexusClient.Encode(entityPath)}", webhook, ct);

    /// <summary>Stop pushing this entity's messages to its webhook (consumers can receive them again).</summary>
    public Task RemoveWebhookAsync(string entityPath, CancellationToken ct = default) =>
        _client.SendAsync<bool>(HttpMethod.Delete, $"api/webhooks/{NexusClient.Encode(entityPath)}", null, ct);

    /// <summary>Every webhook and how it is doing: delivered, retried, rejected, in flight, the last success and error. Needs Monitor.</summary>
    public Task<List<NexusWebhookStatus>> GetWebhooksAsync(CancellationToken ct = default) =>
        _client.SendAsync<List<NexusWebhookStatus>>(HttpMethod.Get, "api/webhooks", null, ct);

    /// <summary>
    /// Pause a queue or subscription (adds to what is already paused), e.g. while a downstream system is repaired:
    /// <see cref="NexusPause.Receives"/> keeps accepting messages and delivers none (consumers stay connected and continue on
    /// resume), <see cref="NexusPause.Sends"/> refuses new messages (code "EntityDisabled"). Subscriptions pause receives only.
    /// Re-declaring the entity (CreateQueueAsync at start-up) does not resume it. Needs Manage.
    /// </summary>
    public Task<NexusEntityStats> PauseAsync(string entityPath, NexusPause what = NexusPause.All, string? reason = null, CancellationToken ct = default) =>
        _client.SendAsync<NexusEntityStats>(HttpMethod.Post,
            $"api/pause/{NexusClient.Encode(entityPath)}?what={PauseWhat(what)}{(reason is null ? "" : "&reason=" + Uri.EscapeDataString(reason))}", null, ct);

    /// <summary>Resume what was paused (default everything); waiting consumers get the messages at once.</summary>
    public Task<NexusEntityStats> ResumeAsync(string entityPath, NexusPause what = NexusPause.All, CancellationToken ct = default) =>
        _client.SendAsync<NexusEntityStats>(HttpMethod.Post, $"api/resume/{NexusClient.Encode(entityPath)}?what={PauseWhat(what)}", null, ct);

    private static string PauseWhat(NexusPause what) => what switch { NexusPause.Sends => "send", NexusPause.Receives => "receive", _ => "all" };

    /// <summary>
    /// Who consumes what on the server (the leader in a cluster): WebSocket subscribers (processors) and recent HTTP receivers,
    /// with their key, client name, prefetch, messages in flight and last activity, plus every entity's waiting messages and
    /// consumer count. Needs the Monitor right (on that entity, or broker-wide for all).
    /// </summary>
    public Task<NexusConsumersReport> GetConsumersAsync(string? entityPath = null, CancellationToken ct = default) =>
        _client.SendAsync<NexusConsumersReport>(HttpMethod.Get,
            entityPath is null ? "api/consumers" : $"api/consumers/{NexusClient.Encode(entityPath)}", null, ct);

    /// <summary>Dead letters of an entity (or of the "x/$deadletter" path itself) grouped by reason and error, largest first.</summary>
    public Task<List<NexusDeadLetterGroup>> GetDeadLetterGroupsAsync(string entityPath, CancellationToken ct = default) =>
        _client.SendAsync<List<NexusDeadLetterGroup>>(HttpMethod.Get, $"api/deadletters/groups/{NexusClient.Encode(entityPath)}", null, ct);

    /// <summary>
    /// Send every message of a dead-letter group back to the entity it failed in. Only messages with a sequence number up to
    /// <paramref name="upTo"/> are touched (use the group's MaxSequenceNumber); locked ones are skipped. <paramref name="dryRun"/> only counts.
    /// </summary>
    public Task<NexusDeadLetterGroupResult> ResendDeadLetterGroupAsync(string entityPath, string groupId, long? upTo = null, bool dryRun = false, CancellationToken ct = default) =>
        _client.SendAsync<NexusDeadLetterGroupResult>(HttpMethod.Post, GroupUrl("resend", entityPath, groupId, upTo, dryRun), null, ct);

    /// <summary>Delete every message of a dead-letter group (up to <paramref name="upTo"/>; locked ones are skipped).</summary>
    public Task<NexusDeadLetterGroupResult> DeleteDeadLetterGroupAsync(string entityPath, string groupId, long? upTo = null, bool dryRun = false, CancellationToken ct = default) =>
        _client.SendAsync<NexusDeadLetterGroupResult>(HttpMethod.Post, GroupUrl("delete", entityPath, groupId, upTo, dryRun), null, ct);

    private static string GroupUrl(string action, string entityPath, string groupId, long? upTo, bool dryRun) =>
        $"api/deadletters/{action}/{NexusClient.Encode(entityPath)}?group={E(groupId)}"
        + (upTo is null ? "" : $"&upTo={upTo}") + (dryRun ? "&dryRun=true" : "");

    /// <summary>The whole topology (queues, topics, subscriptions, exchanges, bindings) as JSON.</summary>
    public Task<System.Text.Json.JsonElement> GetTopologyAsync(CancellationToken ct = default) =>
        _client.SendAsync<System.Text.Json.JsonElement>(HttpMethod.Get, NexusClient.WithQuery("api/topology", _client.StaleQuery), null, ct);

    /// <summary>Prometheus metrics text.</summary>
    public async Task<string> GetMetricsTextAsync(CancellationToken ct = default)
    {
        using var resp = await _client.Http.GetAsync(new Uri(_client.CurrentEndpoint, NexusClient.WithQuery("api/metrics", _client.StaleQuery)), ct)
            .ConfigureAwait(false);
        var text = await resp.Content.ReadAsStringAsync(ct).ConfigureAwait(false);
        if (!resp.IsSuccessStatusCode) throw new NexusClientException(resp.StatusCode.ToString(), (int)resp.StatusCode, text);
        return text;
    }

    /// <summary>Replication status of the current server (role, position, connected standbys).</summary>
    public Task<System.Text.Json.JsonElement> GetReplicationStatusAsync(CancellationToken ct = default) =>
        _client.SendAsync<System.Text.Json.JsonElement>(HttpMethod.Get, "api/replication/status", null, ct);

    // ------------------------------------------------------------------ cluster membership (Raft mode, on the leader)

    /// <summary>Current voting members, learners being added, and the leader id.</summary>
    public Task<System.Text.Json.JsonElement> GetClusterMembersAsync(CancellationToken ct = default) =>
        _client.SendAsync<System.Text.Json.JsonElement>(HttpMethod.Get, "api/cluster/members", null, ct);

    /// <summary>
    /// Add a server to the cluster. Start it first with <c>NexusMQ:Cluster:Join=true</c> and the cluster secret; it catches up
    /// as a non-voting learner, then becomes a voting member. Returns when the change is committed.
    /// </summary>
    public Task<System.Text.Json.JsonElement> AddClusterMemberAsync(string id, string url, CancellationToken ct = default) =>
        _client.SendAsync<System.Text.Json.JsonElement>(HttpMethod.Post, "api/cluster/members", new { Id = id, Url = url }, ct);

    /// <summary>Remove a server from the cluster (it can then be shut down). Returns when the change is committed.</summary>
    public Task<System.Text.Json.JsonElement> RemoveClusterMemberAsync(string id, CancellationToken ct = default) =>
        _client.SendAsync<System.Text.Json.JsonElement>(HttpMethod.Delete, $"api/cluster/members/{E(id)}", null, ct);

    /// <summary>
    /// Hand the leader role to another server, e.g. before restarting the leader. <paramref name="to"/>: a member id, or
    /// <c>null</c> for the most up-to-date one. Writes pause for about one round trip. Returns <c>{ leader, url }</c>.
    /// </summary>
    public Task<System.Text.Json.JsonElement> TransferLeadershipAsync(string? to = null, CancellationToken ct = default) =>
        _client.SendAsync<System.Text.Json.JsonElement>(HttpMethod.Post,
            "api/cluster/leader/transfer" + (string.IsNullOrEmpty(to) ? "" : "?to=" + E(to)), null, ct);

    // ------------------------------------------------------------------ access keys (needs a broker-wide Manage key)

    public Task<List<NexusAccessKeyInfo>> ListKeysAsync(CancellationToken ct = default) =>
        _client.SendAsync<List<NexusAccessKeyInfo>>(HttpMethod.Get, "api/keys", null, ct);

    /// <summary>Create a key. The returned secret is shown only once. The first key on an open broker must include Manage.</summary>
    public Task<NexusKeySecret> CreateKeyAsync(string name, NexusKeyRights rights, IEnumerable<string>? entities = null, CancellationToken ct = default) =>
        CreateKeyAsync(name, rights, entities, null, null, ct);

    /// <summary>Create a key with a request limit (<paramref name="requestsPerSecond"/> sustained, <paramref name="burst"/> at once).</summary>
    public Task<NexusKeySecret> CreateKeyAsync(string name, NexusKeyRights rights, IEnumerable<string>? entities,
        double? requestsPerSecond, int? burst = null, CancellationToken ct = default) =>
        _client.SendAsync<NexusKeySecret>(HttpMethod.Post, "api/keys",
            new { Name = name, Rights = rights, Entities = entities?.ToList(), RequestsPerSecond = requestsPerSecond, Burst = burst }, ct);

    /// <summary>Change a runtime key's request limit; nulls remove it.</summary>
    public Task<NexusAccessKeyInfo> SetKeyLimitsAsync(string name, double? requestsPerSecond, int? burst = null, CancellationToken ct = default) =>
        _client.SendAsync<NexusAccessKeyInfo>(HttpMethod.Post, $"api/keys/{E(name)}/limits", new { RequestsPerSecond = requestsPerSecond, Burst = burst }, ct);

    /// <summary>
    /// This server's scheduled backups (<c>NexusMQ:Backup:Every</c>): when the last one was written, its file, failures, and the
    /// files kept. Each server answers for itself (followers and standbys too). Needs the Monitor right.
    /// </summary>
    public Task<NexusBackupStatus> GetBackupStatusAsync(CancellationToken ct = default) =>
        _client.SendAsync<NexusBackupStatus>(HttpMethod.Get, "api/backup/status", null, ct);

    /// <summary>Have the server write a backup to its backup folder now (broker-wide Manage). Returns the file written.</summary>
    public Task<NexusBackupFileInfo> BackupNowAsync(CancellationToken ct = default) =>
        _client.SendAsync<NexusBackupFileInfo>(HttpMethod.Post, "api/backup/now", null, ct);

    /// <summary>
    /// Save a backup of everything the server holds (topology, every message including dead letters, scheduled and deferred
    /// ones, session state, runtime keys as hashes) to <paramref name="destination"/> as gzipped JSON. Needs a broker-wide
    /// Manage key. Any server can answer: a cluster follower or a standby backs up its own committed copy, so the backup
    /// does not load the leader; the summary says which server and role it came from.
    /// </summary>
    public async Task<NexusBackupSummary> BackupAsync(Stream destination, CancellationToken ct = default)
    {
        var backup = await _client.SendAsync<System.Text.Json.JsonElement>(HttpMethod.Get, "api/backup", null, ct).ConfigureAwait(false);
        var counting = new CountingStream(destination);
        await using (var gzip = new System.IO.Compression.GZipStream(counting, System.IO.Compression.CompressionLevel.Optimal, leaveOpen: true))
        await using (var writer = new System.Text.Json.Utf8JsonWriter(gzip))
            backup.WriteTo(writer);
        return NexusBackups.Summarize(backup, counting.Written);
    }

    /// <summary>
    /// Restore a backup into this server or cluster (the leader or primary; clients find it): creates the topology, adds the
    /// messages entity by entity in batches, then the runtime keys that do not exist yet. Messages get new sequence numbers and
    /// keep everything else (enqueue time, delivery count, dead-letter reason, schedule, deferral, session state).
    /// Refuses when an entity in the backup already holds messages here, unless <paramref name="merge"/> (then they are added).
    /// With <paramref name="dryRun"/> it only checks and reports. Needs a broker-wide Manage key. Like any send, a batch retried
    /// after a failover can be added twice.
    /// </summary>
    public async Task<NexusRestoreResult> RestoreAsync(Stream source, bool merge = false, bool restoreKeys = true, bool dryRun = false,
        IProgress<string>? progress = null, CancellationToken ct = default)
    {
        var bytes = source.CanSeek ? source.Length - source.Position : 0;
        using var doc = NexusBackups.Read(source);
        var root = doc.RootElement;
        var result = new NexusRestoreResult { Backup = NexusBackups.Summarize(root, bytes), DryRun = dryRun };
        var entities = NexusBackups.Entities(root).ToList();

        if (!merge)
        {
            var stats = await GetStatsAsync(ct).ConfigureAwait(false);
            var busy = new List<string>();
            foreach (var (path, _) in entities)
            {
                if (path.EndsWith(NexusBackups.SessionStateSuffix, StringComparison.OrdinalIgnoreCase)) continue;
                var dlq = path.EndsWith(NexusBackups.DeadLetterSuffix, StringComparison.OrdinalIgnoreCase);
                var basePath = dlq ? path[..^NexusBackups.DeadLetterSuffix.Length] : path;
                var s = stats.FirstOrDefault(x => x.Path.Equals(basePath, StringComparison.OrdinalIgnoreCase));
                if (s is not null && (dlq ? s.DeadLetter : s.Active + s.Locked + s.Scheduled + s.Deferred) > 0) busy.Add(path);
            }
            if (busy.Count > 0)
                throw new NexusClientException("Conflict", 409,
                    $"These entities already hold messages here: {string.Join(", ", busy)}. Restore into an empty server, or merge to add the backup's messages to them.");
        }
        if (dryRun) return result;

        var topology = root.TryGetProperty("topology", out var t) ? t.GetRawText() : "{}";
        await PostRawAsync("api/restore/topology", topology, ct).ConfigureAwait(false);
        progress?.Report($"topology: {result.Backup.Queues} queue(s), {result.Backup.Topics} topic(s), {result.Backup.Exchanges} exchange(s)");
        foreach (var (path, messages) in entities)
        {
            var added = 0;
            foreach (var batch in NexusBackups.Batches(messages))
            {
                var r = await PostRawAsync("api/restore/messages/" + NexusClient.Encode(path), batch, ct).ConfigureAwait(false);
                added += r.GetProperty("restored").GetInt32();
            }
            result.Restored[path] = added;
            progress?.Report($"{path}: {added:N0}");
        }
        if (restoreKeys && NexusBackups.Str(root, "keys") is { Length: > 0 } keys)
        {
            var r = await PostRawAsync("api/restore/keys", System.Text.Json.JsonSerializer.Serialize(new { keys }), ct).ConfigureAwait(false);
            result.KeysAdded = r.GetProperty("added").GetInt32();
            result.KeysSkipped = r.GetProperty("skipped").GetInt32();
            progress?.Report($"keys: {result.KeysAdded} added, {result.KeysSkipped} already there");
        }
        return result;
    }

    private Task<System.Text.Json.JsonElement> PostRawAsync(string url, string json, CancellationToken ct) =>
        _client.SendAsync<System.Text.Json.JsonElement>(HttpMethod.Post, url,
            () => new StringContent(json, System.Text.Encoding.UTF8, "application/json"), ct);

    private sealed class CountingStream(Stream inner) : Stream
    {
        public long Written { get; private set; }
        public override bool CanRead => false;
        public override bool CanSeek => false;
        public override bool CanWrite => true;
        public override long Length => throw new NotSupportedException();
        public override long Position { get => throw new NotSupportedException(); set => throw new NotSupportedException(); }
        public override void Flush() => inner.Flush();
        public override Task FlushAsync(CancellationToken ct) => inner.FlushAsync(ct);
        public override int Read(byte[] buffer, int offset, int count) => throw new NotSupportedException();
        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
        public override void SetLength(long value) => throw new NotSupportedException();
        public override void Write(byte[] buffer, int offset, int count) { inner.Write(buffer, offset, count); Written += count; }
        public override async ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken ct = default)
        {
            await inner.WriteAsync(buffer, ct).ConfigureAwait(false);
            Written += buffer.Length;
        }
    }

    /// <summary>
    /// Alerts this server received from Prometheus Alertmanager (firing first, then resolved within the last 24 h). Every server
    /// keeps its own list, so this works on followers and with no leader.
    /// </summary>
    public Task<List<NexusAlertInfo>> GetAlertsAsync(bool firingOnly = false, CancellationToken ct = default) =>
        _client.SendAsync<List<NexusAlertInfo>>(HttpMethod.Get, "api/alerts" + (firingOnly ? "?firing=true" : ""), null, ct);

    /// <summary>Recent management actions and denied requests, newest first.</summary>
    public Task<List<NexusAuditEntry>> GetAuditAsync(int max = 100, string? actor = null, string? result = null, CancellationToken ct = default)
    {
        var url = $"api/audit?max={max}";
        if (actor is not null) url += $"&actor={E(actor)}";
        if (result is not null) url += $"&result={E(result)}";
        return _client.SendAsync<List<NexusAuditEntry>>(HttpMethod.Get, url, null, ct);
    }

    // ------------------------------------------------------------------ single messages

    /// <summary>Delete one message by sequence number (it must not be locked by a receiver).</summary>
    public Task DeleteMessageAsync(string entityPath, long sequenceNumber, CancellationToken ct = default) =>
        _client.SendAsync<bool>(HttpMethod.Delete, $"api/messages/{NexusClient.Encode(entityPath)}?seq={sequenceNumber}", null, ct);

    /// <summary>
    /// Send one message again. From a dead-letter queue the default moves it back to where it failed; elsewhere it is duplicated.
    /// <paramref name="destination"/> can be another queue, subscription, topic or "exchanges/name".
    /// </summary>
    public async Task<int> ResendMessageAsync(string entityPath, long sequenceNumber, string? destination = null, bool? removeOriginal = null, CancellationToken ct = default)
    {
        var url = $"api/messages/resend/{NexusClient.Encode(entityPath)}?seq={sequenceNumber}";
        if (destination is not null) url += $"&to={E(destination)}";
        if (removeOriginal is not null) url += $"&move={(removeOriginal.Value ? "true" : "false")}";
        return (await _client.SendAsync<Dictionary<string, int>>(HttpMethod.Post, url, null, ct).ConfigureAwait(false))["delivered"];
    }

    /// <summary>Issue a new secret. During <paramref name="gracePeriod"/> the old secret keeps working.</summary>
    public Task<NexusKeySecret> RotateKeyAsync(string name, TimeSpan? gracePeriod = null, CancellationToken ct = default) =>
        _client.SendAsync<NexusKeySecret>(HttpMethod.Post,
            $"api/keys/{E(name)}/rotate?graceSeconds={(int)(gracePeriod ?? TimeSpan.Zero).TotalSeconds}", null, ct);

    public Task DeleteKeyAsync(string name, CancellationToken ct = default) =>
        _client.SendAsync<bool>(HttpMethod.Delete, $"api/keys/{E(name)}", null, ct);
}
