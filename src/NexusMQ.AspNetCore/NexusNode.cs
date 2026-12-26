using System.Collections.Concurrent;
using System.Net.WebSockets;
using System.Text.Json;
using System.Text.Json.Serialization;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using NexusMQ.Core;
using NexusMQ.Core.Cluster;
using NexusMQ.Core.Persistence;
using NexusMQ.Core.Replication;

namespace NexusMQ.AspNetCore;

public enum NexusRole
{
    /// <summary>Serves clients and streams its changes to standbys.</summary>
    Primary,
    /// <summary>Keeps a live copy of a primary and refuses client traffic (HTTP 503) until promoted.</summary>
    Standby
}

/// <summary>High-availability settings (section <c>NexusMQ:Replication</c>).</summary>
public sealed class NexusReplicationOptions
{
    public NexusRole Role { get; set; } = NexusRole.Primary;
    /// <summary>Standby only: the primary's base URL, e.g. http://nexusmq-a:5680.</summary>
    public string? PrimaryUrl { get; set; }
    /// <summary>Standby only: an access key on the primary with broker-wide Manage rights (not needed when the primary is open).</summary>
    public string? PrimaryKey { get; set; }
    /// <summary>Standby only: promote itself when the primary has been silent for <see cref="FailoverAfterSeconds"/>.</summary>
    public bool AutoFailover { get; set; }
    public double FailoverAfterSeconds { get; set; } = 15;
    /// <summary>Primary only: how many recent changes are kept for standbys that briefly disconnect.</summary>
    public int LogCapacity { get; set; } = 200_000;
    /// <summary>Development only: accept the primary's self-signed TLS certificate.</summary>
    public bool AllowUntrustedCertificates { get; set; }
}

public sealed class StandbyConnectionInfo
{
    public string? RemoteIp { get; init; }
    public DateTimeOffset ConnectedUtc { get; init; }
    public long SentPosition { get; set; }
    public DateTimeOffset LastSentUtc { get; set; }
}

/// <summary>AppendEntries calls this server received from a leader, by format (counted since start-up).</summary>
public sealed class RaftAppendsReceived
{
    internal static long BinaryCount, SocketJsonCount, HttpCount;
    /// <summary>Over the server-to-server WebSocket with raw bodies (1.14+ leaders).</summary>
    public long Binary { get; init; }
    /// <summary>Over the WebSocket as JSON (leaders on 1.11–1.13).</summary>
    public long SocketJson { get; init; }
    /// <summary>As HTTP requests (leaders before 1.11, or <c>Cluster:Transport=Http</c>).</summary>
    public long Http { get; init; }
    internal static RaftAppendsReceived Now() => new()
    {
        Binary = Interlocked.Read(ref BinaryCount), SocketJson = Interlocked.Read(ref SocketJsonCount), Http = Interlocked.Read(ref HttpCount)
    };
}

public sealed class ReplicationStatus
{
    /// <summary>This server's NexusMQ version (1.23 and later), so tools can spot a cluster left half-upgraded.</summary>
    public string? Version { get; init; } = NexusVersion.Current;
    /// <summary>Cluster mode: how this server's AppendEntries arrived (shows when a rolling upgrade has reached the binary format).</summary>
    public RaftAppendsReceived? AppendsReceived { get; init; }
    public NexusRole Role { get; init; }
    public long Position { get; init; }
    // standby side
    public string? PrimaryUrl { get; init; }
    public bool ConnectedToPrimary { get; init; }
    public DateTimeOffset? LastContactUtc { get; init; }
    public double? SecondsSinceContact { get; init; }
    public long? PrimaryPosition { get; init; }
    public bool AutoFailover { get; init; }
    public DateTimeOffset? PromotedUtc { get; init; }
    // primary side
    public List<StandbyConnectionInfo> Standbys { get; init; } = [];
    // cluster mode
    public RaftStatus? Cluster { get; init; }
    public string? LeaderUrl { get; init; }
}

/// <summary>A NexusMQ backup (<c>GET {api}/backup</c>; <c>nexusmq backup</c> saves it gzipped).</summary>
public sealed class NexusBackup
{
    public string Format { get; init; } = "nexusmq-backup";
    public int FormatVersion { get; init; } = 1;
    public DateTimeOffset CreatedUtc { get; init; }
    public string? ServerVersion { get; init; }
    /// <summary>Cluster member it was taken from (null outside a cluster).</summary>
    public string? NodeId { get; init; }
    public string Role { get; init; } = "";
    /// <summary>Raft log index or replication position the backup is at.</summary>
    public long Position { get; init; }
    /// <summary>On a follower: how long since it heard from the leader (how old its copy may be).</summary>
    public long? LeaderContactMs { get; init; }
    public TopologySnapshot Topology { get; init; } = new();
    /// <summary>Stored messages per entity path ("orders", "orders/$deadletter", "orders/$sessionstate", ...).</summary>
    public Dictionary<string, List<BrokerMessage>> Entities { get; init; } = new();
    /// <summary>Runtime access keys as stored (names, rights and SHA-256 hashes, never secrets).</summary>
    public string? Keys { get; init; }
}

/// <summary>Body of <c>POST {api}/restore/keys</c>: the backup's <see cref="NexusBackup.Keys"/>.</summary>
public sealed class RestoreKeysRequest
{
    public string? Keys { get; init; }
}

internal static class NexusVersion
{
    /// <summary>The package version (e.g. 1.23.0), without the source-link commit suffix.</summary>
    internal static readonly string? Current = (typeof(NexusVersion).Assembly
        .GetCustomAttributes(typeof(System.Reflection.AssemblyInformationalVersionAttribute), false)
        .FirstOrDefault() as System.Reflection.AssemblyInformationalVersionAttribute)?.InformationalVersion.Split('+')[0];
}

/// <summary>
/// This server's place in a primary/standby pair. Owns the <see cref="Broker"/> on a primary; on a standby it applies the
/// primary's replication stream to local storage and creates the broker only when promoted.
/// </summary>
public sealed class NexusNode : IDisposable
{
    private readonly IMessageStore _store;
    private readonly NexusAuthorizer _auth;
    private readonly ILogger _log;
    private readonly Lock _gate = new();
    private Broker? _broker;
    private ReplicationLog? _replicationLog;

    internal readonly SemaphoreSlim ApplyGate = new(1, 1);
    internal NexusReplicationOptions Options { get; }
    internal ConcurrentDictionary<Guid, StandbyConnectionInfo> Standbys { get; } = new();

    // standby progress
    internal long AppliedPosition;
    internal long? PrimaryPosition;
    internal DateTimeOffset? LastContactUtc;
    internal bool ConnectedToPrimary;
    internal bool HasSynced;
    private DateTimeOffset? _promotedUtc;

    public NexusRole Role { get; private set; }

    // ------------------------------------------------------------------ cluster mode (Raft)
    internal NexusClusterOptions ClusterOptions { get; }
    public RaftNode? Raft { get; }
    private readonly RaftStore? _raftStore;
    private readonly ReadModelStore? _readModel;
    private readonly IRaftTransport? _transport;

    /// <summary>Raised when this node starts or stops serving clients (leader elected, leadership lost, promotion).</summary>
    public event Action<NexusRole>? RoleChanged;

    public bool IsCluster => Raft is not null;

    /// <summary>"Primary"/"Standby", or "Leader"/"Follower" in a cluster.</summary>
    public string RoleName => IsCluster ? (Role == NexusRole.Primary ? "Leader" : "Follower") : Role.ToString();

    /// <summary>The URL clients should use instead of this node (the leader / primary), when known.</summary>
    public string? LeaderUrl
    {
        get
        {
            if (Raft is null) return Role == NexusRole.Standby ? Options.PrimaryUrl : null;
            var id = Raft.LeaderId;
            return id is null ? null : Raft.Members.FirstOrDefault(n => n.Id == id)?.Url;
        }
    }

    public TimeSpan CommitTimeout => TimeSpan.FromMilliseconds(ClusterOptions.CommitTimeoutMs);

    public NexusNode(NexusServerOptions options, IMessageStore store, NexusAuthorizer auth, ILogger<NexusNode> log, string? dataDirectory = null)
    {
        Options = options.Replication;
        ClusterOptions = options.Cluster;
        // A server that can be a follower or standby keeps an index of its own copy, so it can answer stale reads. Not with
        // in-memory storage: that store keeps nothing (the broker holds the messages), so its "copy" would always be empty.
        if ((options.Cluster.Enabled || options.Replication.Role == NexusRole.Standby) && store is not InMemoryMessageStore)
            store = _readModel = new ReadModelStore(store);
        _store = store;
        _auth = auth;
        _log = log;
        Consumers.Window = options.ConsumerActivityWindow > TimeSpan.Zero ? options.ConsumerActivityWindow : TimeSpan.FromMinutes(2);
        Role = Options.Role;

        if (ClusterOptions.Enabled)
        {
            if (!options.Durable || dataDirectory is null)
                throw new InvalidOperationException("A NexusMQ cluster needs durable storage (NexusMQ:Durable = true).");
            if (string.IsNullOrWhiteSpace(ClusterOptions.Secret))
                throw new InvalidOperationException("NexusMQ:Cluster:Secret is required: members authenticate each other with it.");
            if (string.IsNullOrWhiteSpace(ClusterOptions.NodeId))
                throw new InvalidOperationException("NexusMQ:Cluster:NodeId is required.");
            if (!ClusterOptions.Join && ClusterOptions.Nodes.All(n => n.Id != ClusterOptions.NodeId))
                throw new InvalidOperationException($"NexusMQ:Cluster:NodeId '{ClusterOptions.NodeId}' is not one of NexusMQ:Cluster:Nodes (set NexusMQ:Cluster:Join=true for a server being added).");

            Role = NexusRole.Standby; // until elected leader
            _transport = ClusterOptions.Transport.Equals("Http", StringComparison.OrdinalIgnoreCase)
                ? new HttpRaftTransport(ClusterOptions)
                : new WebSocketRaftTransport(ClusterOptions);
            Raft = new RaftNode(ClusterOptions.NodeId!, ClusterOptions.Nodes,
                new RaftLog(Path.Combine(dataDirectory, "raft"), options.FlushToDisk, options.StorageFormat), store, _transport,
                new RaftOptions
                {
                    ElectionTimeout = TimeSpan.FromMilliseconds(ClusterOptions.ElectionTimeoutMs),
                    HeartbeatInterval = TimeSpan.FromMilliseconds(ClusterOptions.HeartbeatMs),
                    MaxLogEntries = ClusterOptions.MaxLogEntries,
                    MaxInflightAppends = ClusterOptions.MaxInflightAppends,
                    JoinExisting = ClusterOptions.Join,
                    PreVote = ClusterOptions.PreVote
                })
            {
                KeysApplied = json => _auth.ReplaceKeys(json),
                ExportKeys = () => _auth.ExportKeysJson()
            };
            _raftStore = new RaftStore(store, Raft);
            Raft.LeadershipChanged += OnLeadershipChanged;
            _auth.KeysChanged += json =>
            {
                if (Role == NexusRole.Primary) _raftStore.ProposeKeys(json);
            };
            Raft.Start();
            return;
        }
        if (Role == NexusRole.Standby && string.IsNullOrWhiteSpace(Options.PrimaryUrl))
            throw new InvalidOperationException("NexusMQ:Replication:PrimaryUrl is required when Role is Standby.");

        _auth.KeysChanged += json => _replicationLog?.Append(new ReplicationOp { Kind = ReplicationOpKind.Keys, Payload = json });
        if (Role == NexusRole.Primary) StartAsPrimary();
    }

    private void StartAsPrimary()
    {
        _replicationLog = new ReplicationLog(Options.LogCapacity);
        _broker = new Broker(new ReplicatingMessageStore(_store, _replicationLog));
    }

    /// <summary>The broker (primary only). Throws Standby on a standby.</summary>
    /// <summary>The broker when this server serves clients, else null (no exception): for background work such as webhooks.</summary>
    internal Broker? CurrentBroker => _broker;

    public Broker Broker => _broker ?? throw new NexusException(NexusErrorCode.Standby,
        $"This node is a standby (primary: {Options.PrimaryUrl}). Send requests to the primary.");

    internal ReplicationLog? ReplicationLog => _replicationLog;

    // ------------------------------------------------------------------ stale reads (Consul "stale", etcd "serializable")

    /// <summary>The request asks for a stale read: <c>?stale</c>, <c>?stale=true</c> or <c>?stale=1</c>.</summary>
    internal static bool WantsStale(HttpContext http) =>
        http.Request.Query.TryGetValue("stale", out var v)
        && (v.Count == 0 || string.IsNullOrEmpty(v[0]) || v[0] is "true" or "True" or "1" or "yes");

    /// <summary>Milliseconds since this follower/standby last heard from its leader/primary; null if never (or this is it).</summary>
    internal long? StaleForMs() => IsCluster
        ? Raft!.Status().LeaderContactMs
        : LastContactUtc is { } t ? (long)(DateTimeOffset.UtcNow - t).TotalMilliseconds : null;

    /// <summary>
    /// Whether this server (not the leader) may answer a stale read: it keeps a copy, and the copy is no older than the request's
    /// <c>maxStaleMs</c>, if given. Otherwise the request gets the usual 503 with the leader's address, and clients go there.
    /// </summary>
    internal bool AcceptsStaleRead(HttpContext http, out string reason)
    {
        reason = "";
        if (_readModel is null) { reason = "this server keeps no copy to read from"; return false; }
        if (http.Request.Query.TryGetValue("maxStaleMs", out var raw) && long.TryParse(raw, out var max))
        {
            var age = StaleForMs();
            if (age is null || age > max)
            {
                reason = $"its copy may be older than maxStaleMs={max} (last contact with the leader: {(age is null ? "never" : $"{age} ms ago")})";
                return false;
            }
        }
        return true;
    }

    /// <summary>
    /// Where a read-only request is answered: the broker on the leader/primary, or (for a request with <c>?stale</c>) this
    /// server's own copy, with headers that say so: <c>X-NexusMQ-Stale</c>, <c>X-NexusMQ-LastContact</c> (ms) and
    /// <c>X-NexusMQ-KnownLeader</c>, like Consul's X-Consul-LastContact / X-Consul-KnownLeader.
    /// </summary>
    internal NexusReads Reads(HttpContext http)
    {
        if (_broker is { } broker) return new NexusReads(broker, null, null, Raft, Consumers);
        if (_readModel is null || !WantsStale(http)) _ = Broker; // throws Standby, as before
        var age = StaleForMs();
        var h = http.Response.Headers;
        h["X-NexusMQ-Stale"] = "true";
        h["X-NexusMQ-LastContact"] = age?.ToString(System.Globalization.CultureInfo.InvariantCulture) ?? "never";
        h["X-NexusMQ-KnownLeader"] = (IsCluster ? Raft!.Status().LeaderId is not null : ConnectedToPrimary) ? "true" : "false";
        h["X-NexusMQ-Role"] = RoleName.ToLowerInvariant();
        return new NexusReads(null, _readModel, age, Raft);
    }
    internal IMessageStore Store => _store;
    /// <summary>Consumers connected to this server (they connect to the leader / primary).</summary>
    public NexusConsumerRegistry Consumers { get; } = new();
    internal NexusAuthorizer Authorizer => _auth;

    private void OnLeadershipChanged(bool leading)
    {
        if (leading)
        {
            lock (_gate)
            {
                // The local store holds every committed change (applied by Raft): start the broker on it.
                _readModel?.Reset(); // the broker answers reads from memory now
                var raft = Raft!;
                _broker = new Broker(_raftStore!, new BrokerOptions
                {
                    CommittedIndex = ClusterOptions.DeliverOnlyCommitted ? () => raft.CommitIndex : null
                });
                Role = NexusRole.Primary;
                if (ClusterOptions.DeliverOnlyCommitted) _ = Task.Run(() => WakeReceiversOnCommitAsync(_broker));
            }
            _log.LogWarning("NexusMQ node {Node} is now the cluster LEADER (term {Term})", ClusterOptions.NodeId, Raft!.CurrentTerm);
            RoleChanged?.Invoke(NexusRole.Primary);
        }
        else
        {
            Broker? old;
            lock (_gate)
            {
                old = _broker;
                _broker = null;
                Role = NexusRole.Standby;
            }
            _log.LogWarning("NexusMQ node {Node} lost cluster leadership; now a follower", ClusterOptions.NodeId);
            RoleChanged?.Invoke(NexusRole.Standby);
            // Let in-flight requests fail on their own (they cannot commit), then release the old broker.
            if (old is not null) _ = Task.Delay(TimeSpan.FromSeconds(10)).ContinueWith(_ => old.Dispose());
        }
    }

    /// <summary>While <paramref name="broker"/> is ours: each time the cluster commits more, wake receivers waiting for those messages.</summary>
    private async Task WakeReceiversOnCommitAsync(Broker broker)
    {
        var raft = Raft!;
        var seen = raft.CommitIndex;
        while (ReferenceEquals(_broker, broker))
        {
            // Take the signal BEFORE reading the index: an advance after this point completes the task, and an advance
            // before it shows up in the index. Either way none is missed (a missed one would leave a message undelivered).
            var changed = raft.CommitChanged();
            if (raft.CommitIndex == seen)
            {
                try { await changed.WaitAsync(TimeSpan.FromSeconds(1)); } catch (TimeoutException) { }
            }
            var now = raft.CommitIndex;
            if (now != seen)
            {
                seen = now;
                broker.NotifyCommitted();
            }
        }
    }

    /// <summary>Make this standby the primary: stop following, load the replicated state, start serving.</summary>
    public void Promote()
    {
        if (IsCluster)
            throw new NexusException(NexusErrorCode.BadRequest, "In a cluster the leader is elected automatically; promotion is not used.");
        ApplyGate.Wait();
        try
        {
            lock (_gate)
            {
                if (Role == NexusRole.Primary) return;
                StartAsPrimary();
                _readModel?.Reset();
                Role = NexusRole.Primary;
                _promotedUtc = DateTimeOffset.UtcNow;
            }
            _log.LogWarning("NexusMQ standby promoted to PRIMARY at replicated position {Position}", AppliedPosition);
            RoleChanged?.Invoke(NexusRole.Primary);
        }
        finally
        {
            ApplyGate.Release();
        }
    }

    public ReplicationStatus Status()
    {
        var now = DateTimeOffset.UtcNow;
        return new ReplicationStatus
        {
            Role = Role,
            Position = Role == NexusRole.Primary ? _replicationLog?.Position ?? 0 : AppliedPosition,
            PrimaryUrl = Options.PrimaryUrl,
            ConnectedToPrimary = Role == NexusRole.Standby && ConnectedToPrimary,
            LastContactUtc = LastContactUtc,
            SecondsSinceContact = LastContactUtc is { } c ? Math.Round((now - c).TotalSeconds, 1) : null,
            PrimaryPosition = PrimaryPosition,
            AutoFailover = Options.AutoFailover,
            PromotedUtc = _promotedUtc,
            Standbys = [.. Standbys.Values],
            Cluster = Raft?.Status(),
            AppendsReceived = Raft is null ? null : RaftAppendsReceived.Now(),
            LeaderUrl = LeaderUrl
        };
    }

    /// <summary>
    /// Everything this server holds, for <c>GET {api}/backup</c>: topology, every entity's stored messages (dead letters,
    /// scheduled, deferred and session state included) and the runtime keys (hashes only). In a cluster, from this server's
    /// committed state (any member: one consistent snapshot); on a standby, from its copy; otherwise from the broker, each
    /// entity exported atomically (a message moving between entities at that moment can appear twice, never not at all).
    /// </summary>
    public async Task<NexusBackup> ExportBackupAsync(CancellationToken ct = default)
    {
        ReplicationSnapshot snapshot;
        long position;
        if (Raft is not null)
        {
            (snapshot, position) = await Raft.ExportCommittedAsync(ct);
        }
        else if (Role == NexusRole.Standby)
        {
            if (_store is InMemoryMessageStore)
                throw new NexusException(NexusErrorCode.BadRequest, "This standby keeps no copy (in-memory storage): back up the primary.");
            await ApplyGate.WaitAsync(ct);
            try
            {
                position = AppliedPosition;
                snapshot = ReplicationApplier.ExportStore(_store, position);
                snapshot.KeysPayload = _auth.ExportKeysJson();
            }
            finally { ApplyGate.Release(); }
        }
        else
        {
            position = _replicationLog?.Position ?? 0;
            snapshot = Broker.ExportState(position);
            snapshot.KeysPayload = _auth.ExportKeysJson();
        }
        var st = Raft?.Status();
        return new NexusBackup
        {
            CreatedUtc = DateTimeOffset.UtcNow,
            ServerVersion = NexusVersion.Current,
            NodeId = st?.NodeId,
            Role = RoleName,
            Position = position,
            LeaderContactMs = st?.Role == RaftRole.Leader ? 0 : st?.LeaderContactMs,
            Topology = snapshot.Topology,
            Entities = snapshot.Entities.Where(e => e.Value.Count > 0).ToDictionary(e => e.Key, e => e.Value),
            Keys = snapshot.KeysPayload
        };
    }

    private readonly CancellationTokenSource _closing = new();
    /// <summary>Cancelled when the server shuts down, after any leader hand-over: long-lived connections end then.</summary>
    public CancellationToken Closing => _closing.Token;
    internal void SignalClosing() { try { _closing.Cancel(); } catch (ObjectDisposedException) { } }

    public void Dispose()
    {
        SignalClosing();
        Raft?.Dispose();
        (_transport as IDisposable)?.Dispose();
        _broker?.Dispose();
        if (_broker is null || IsCluster) _store.Dispose();
    }
}

/// <summary>Primary side of the replication stream: <c>{prefix}/replication/stream</c> (WebSocket, broker-wide Manage key).</summary>
internal static class NexusReplicationStream
{
    internal static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web)
    {
        DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull,
        Converters = { new JsonStringEnumConverter() }
    };

    public static async Task HandleAsync(HttpContext http)
    {
        var node = http.RequestServices.GetRequiredService<NexusNode>();
        var auth = http.RequestServices.GetRequiredService<NexusAuthorizer>();
        try
        {
            auth.Demand(auth.Authenticate(NexusAuthorizer.PresentedKey(http)), NexusRights.Manage, null);
        }
        catch (NexusException ex)
        {
            http.RequestServices.GetRequiredService<NexusAuditLog>().Record("unknown", "replication connect", null, "denied", ex.Message,
                http.Connection.RemoteIpAddress?.ToString());
            http.Response.StatusCode = ex.Code == NexusErrorCode.Unauthorized ? 401 : 403;
            return;
        }
        if (node.Role != NexusRole.Primary || node.ReplicationLog is null)
        {
            http.Response.StatusCode = StatusCodes.Status503ServiceUnavailable;
            return;
        }
        if (!http.WebSockets.IsWebSocketRequest)
        {
            http.Response.StatusCode = StatusCodes.Status400BadRequest;
            return;
        }

        using var ws = await http.WebSockets.AcceptWebSocketAsync();
        var log = node.ReplicationLog;
        var id = Guid.NewGuid();
        var info = new StandbyConnectionInfo { RemoteIp = http.Connection.RemoteIpAddress?.ToString(), ConnectedUtc = DateTimeOffset.UtcNow };
        node.Standbys[id] = info;
        using var shutdown = NexusShutdown.Linked(http);
        var ct = shutdown.Token;
        try
        {
            // Read loop only to notice the standby closing the socket.
            var closed = Task.Run(async () =>
            {
                var buf = new byte[1024];
                while (ws.State == WebSocketState.Open && !ct.IsCancellationRequested)
                    if ((await ws.ReceiveAsync(buf, ct)).MessageType == WebSocketMessageType.Close) return;
            }, ct);

            var after = long.TryParse(http.Request.Query["from"], out var from) ? from : -1;
            List<ReplicationOp>? ops = null;
            if (after >= 0) ops = log.ReadAfter(after, 500, out _);
            if (after < 0 || ops is null) after = await SendSnapshotAsync(ws, node, ct);

            var lastSend = DateTimeOffset.UtcNow;
            while (ws.State == WebSocketState.Open && !closed.IsCompleted && !ct.IsCancellationRequested)
            {
                ops = log.ReadAfter(after, 500, out var wake);
                if (ops is null)
                {
                    after = await SendSnapshotAsync(ws, node, ct); // fell out of the ring: start over
                    continue;
                }
                if (ops.Count > 0)
                {
                    await SendAsync(ws, new { type = "ops", ops, position = log.Position }, ct);
                    after = ops[^1].Position;
                    info.SentPosition = after;
                    info.LastSentUtc = lastSend = DateTimeOffset.UtcNow;
                    continue;
                }
                if (DateTimeOffset.UtcNow - lastSend >= TimeSpan.FromSeconds(2))
                {
                    await SendAsync(ws, new { type = "heartbeat", position = log.Position, utc = DateTimeOffset.UtcNow }, ct);
                    info.LastSentUtc = lastSend = DateTimeOffset.UtcNow;
                }
                try { await wake.WaitAsync(TimeSpan.FromSeconds(1), ct); } catch (TimeoutException) { }
            }
        }
        catch (OperationCanceledException) { }
        catch (WebSocketException) { }
        finally
        {
            node.Standbys.TryRemove(id, out _);
        }
    }

    private static async Task<long> SendSnapshotAsync(WebSocket ws, NexusNode node, CancellationToken ct)
    {
        var position = node.ReplicationLog!.Position;
        var snapshot = node.Broker.ExportState(position);
        snapshot.KeysPayload = node.Authorizer.ExportKeysJson();
        await SendAsync(ws, new { type = "snapshot", snapshot }, ct);
        return position;
    }

    internal static Task SendAsync(WebSocket ws, object payload, CancellationToken ct) =>
        ws.SendAsync(JsonSerializer.SerializeToUtf8Bytes(payload, Json), WebSocketMessageType.Text, true, ct);
}

/// <summary>Standby side: follows the primary's stream into local storage, and promotes on silence when AutoFailover is on.</summary>
/// <summary>
/// On a clean shutdown of the cluster leader, hand the leader role to another server before this one goes away
/// (<see cref="NexusClusterOptions.TransferLeadershipOnShutdown"/>). Runs on ApplicationStopping, while this server still
/// answers its peers; if the hand-over fails the others elect a leader as usual.
/// </summary>
/// <summary>A read-only view: the live broker (leader/primary) or this server's own copy (stale read on a follower/standby).</summary>
internal sealed class NexusReads(Broker? broker, ReadModelStore? copy, long? staleForMs, NexusMQ.Core.Cluster.RaftNode? raft = null,
    NexusConsumerRegistry? consumers = null)
{
    public List<EntityStats> GetStats() => broker?.GetStats() ?? copy!.GetStats();
    public TopologySnapshot GetTopology() => broker?.GetTopology() ?? copy!.GetTopology();
    public List<BrokerMessage> Peek(string path, long from, int max) => broker?.Peek(path, from, max) ?? copy!.Peek(path, from, max);
    public string RenderMetrics() =>
        (broker is not null ? PrometheusExporter.Render(broker, consumers) : PrometheusExporter.RenderCopy(copy!.GetStats(), staleForMs))
        + (raft is null ? "" : PrometheusExporter.RenderCluster(raft.Status()));
}

internal static class NexusShutdown
{
    /// <summary>
    /// Ends when the request is aborted OR this server starts shutting down. Long-lived sockets (other servers' Raft links,
    /// clients' push connections, a standby's stream) only end when the other side closes them, and the web host waits up
    /// to 30 s for them on shutdown; ending them at once lets the server stop in moments and the clients move on.
    /// </summary>
    public static CancellationTokenSource Linked(HttpContext http) =>
        CancellationTokenSource.CreateLinkedTokenSource(http.RequestAborted, http.RequestServices.GetRequiredService<NexusNode>().Closing);
}

internal sealed class NexusShutdownService(NexusNode node, IHostApplicationLifetime lifetime, ILogger<NexusShutdownService> log)
    : IHostedService
{
    public Task StartAsync(CancellationToken cancellationToken)
    {
        // One hook, in this order: hand over (needs the links to the other servers), stop Raft, then close the long-lived
        // connections. (Separate hooks would run newest first and close the links before the hand-over.)
        lifetime.ApplicationStopping.Register(() =>
        {
            if (node.Raft is { } raft)
            {
                if (node.ClusterOptions.TransferLeadershipOnShutdown && raft.Status() is { Role: RaftRole.Leader, LeaderReady: true })
                {
                    try
                    {
                        var leader = raft.TransferLeadershipAsync(null).GetAwaiter().GetResult();
                        log.LogInformation("Shutting down: handed the leader role to {Leader}.", leader);
                    }
                    catch (Exception ex)
                    {
                        log.LogWarning("Shutting down: could not hand over the leader role ({Reason}); the others will elect a leader.", ex.Message);
                    }
                }
                // From here this server no longer answers clients, so it must not keep the cluster waiting on it either:
                // no more heartbeats, votes or elections (as if it had stopped), while the host finishes shutting down.
                raft.Stop();
            }
            node.SignalClosing();
        });
        return Task.CompletedTask;
    }

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
}

internal sealed class NexusStandbyService(NexusNode node, ILogger<NexusStandbyService> log) : BackgroundService
{
    private sealed class Frame
    {
        public string Type { get; set; } = "";
        public ReplicationSnapshot? Snapshot { get; set; }
        public List<ReplicationOp>? Ops { get; set; }
        public long? Position { get; set; }
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        if (node.Role != NexusRole.Standby || node.IsCluster) return;
        var opts = node.Options;
        using var watchdog = opts.AutoFailover ? Task.Run(() => WatchdogAsync(stoppingToken), stoppingToken) : null;

        while (!stoppingToken.IsCancellationRequested && node.Role == NexusRole.Standby)
        {
            try
            {
                await FollowAsync(stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                return;
            }
            catch (Exception ex)
            {
                if (node.ConnectedToPrimary) log.LogWarning("NexusMQ standby lost the primary: {Error}", ex.Message);
            }
            finally
            {
                node.ConnectedToPrimary = false;
            }
            if (node.Role != NexusRole.Standby) return;
            try { await Task.Delay(TimeSpan.FromSeconds(1), stoppingToken); } catch (OperationCanceledException) { return; }
        }
    }

    private async Task FollowAsync(CancellationToken ct)
    {
        var opts = node.Options;
        var baseUri = new Uri(opts.PrimaryUrl!.TrimEnd('/') + "/");
        var ub = new UriBuilder(new Uri(baseUri, "api/replication/stream"))
        {
            Scheme = baseUri.Scheme == Uri.UriSchemeHttps ? "wss" : "ws",
            Query = $"from={(node.HasSynced ? node.AppliedPosition : -1)}"
        };
        using var ws = new ClientWebSocket();
        ws.Options.KeepAliveInterval = TimeSpan.FromSeconds(10);
        if (!string.IsNullOrEmpty(opts.PrimaryKey)) ws.Options.SetRequestHeader("X-Api-Key", opts.PrimaryKey);
        using var invoker = new HttpMessageInvoker(NexusMQ.Client.NexusConnect.CreateHandler(opts.AllowUntrustedCertificates), disposeHandler: true);
        await ws.ConnectAsync(ub.Uri, invoker, ct); // races IPv6/IPv4 addresses (see NexusConnect)
        node.ConnectedToPrimary = true;
        node.LastContactUtc = DateTimeOffset.UtcNow;
        log.LogInformation("NexusMQ standby connected to primary {Primary}", opts.PrimaryUrl);

        var buffer = new byte[256 * 1024];
        while (ws.State == WebSocketState.Open && !ct.IsCancellationRequested && node.Role == NexusRole.Standby)
        {
            using var ms = new MemoryStream();
            WebSocketReceiveResult r;
            using (var silence = CancellationTokenSource.CreateLinkedTokenSource(ct))
            {
                silence.CancelAfter(TimeSpan.FromSeconds(Math.Max(5, opts.FailoverAfterSeconds)));
                do
                {
                    r = await ws.ReceiveAsync(buffer, silence.Token);
                    if (r.MessageType == WebSocketMessageType.Close) return;
                    ms.Write(buffer, 0, r.Count);
                } while (!r.EndOfMessage);
            }
            node.LastContactUtc = DateTimeOffset.UtcNow;
            var frame = JsonSerializer.Deserialize<Frame>(ms.GetBuffer().AsSpan(0, (int)ms.Length), NexusReplicationStream.Json)!;

            await node.ApplyGate.WaitAsync(ct);
            try
            {
                if (node.Role != NexusRole.Standby) return; // promoted meanwhile: stop applying
                switch (frame.Type)
                {
                    case "snapshot":
                        ReplicationApplier.ApplySnapshot(node.Store, frame.Snapshot!);
                        node.Authorizer.ReplaceKeys(frame.Snapshot!.KeysPayload);
                        node.AppliedPosition = frame.Snapshot.Position;
                        node.HasSynced = true;
                        log.LogInformation("NexusMQ standby loaded snapshot at position {Position} ({Entities} entities)",
                            frame.Snapshot.Position, frame.Snapshot.Entities.Count);
                        break;
                    case "ops":
                        foreach (var op in frame.Ops!)
                        {
                            if (op.Position <= node.AppliedPosition && node.HasSynced) continue;
                            if (ReplicationApplier.Apply(node.Store, op) is { } keys) node.Authorizer.ReplaceKeys(keys);
                            node.AppliedPosition = op.Position;
                        }
                        node.PrimaryPosition = frame.Position;
                        break;
                    case "heartbeat":
                        node.PrimaryPosition = frame.Position;
                        break;
                }
            }
            finally
            {
                node.ApplyGate.Release();
            }
        }
    }

    private async Task WatchdogAsync(CancellationToken ct)
    {
        var limit = TimeSpan.FromSeconds(node.Options.FailoverAfterSeconds);
        while (!ct.IsCancellationRequested && node.Role == NexusRole.Standby)
        {
            await Task.Delay(TimeSpan.FromMilliseconds(500), ct);
            // Only fail over once we have a copy worth serving; never promote an empty standby.
            if (node.HasSynced && node.LastContactUtc is { } last && DateTimeOffset.UtcNow - last > limit)
            {
                log.LogWarning("NexusMQ primary silent for {Seconds:0}s: automatic failover", (DateTimeOffset.UtcNow - last).TotalSeconds);
                node.Promote();
                return;
            }
        }
    }
}
