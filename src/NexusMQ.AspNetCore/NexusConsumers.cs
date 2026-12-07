using System.Collections.Concurrent;
using NexusMQ.Core;

namespace NexusMQ.AspNetCore;

/// <summary>One consumer of an entity, as this server sees it.</summary>
public sealed class NexusConsumerInfo
{
    public string Entity { get; init; } = "";
    /// <summary>"push" (a WebSocket subscription, e.g. a processor) or "pull" (HTTP receives, e.g. a receiver loop).</summary>
    public string Kind { get; init; } = "";
    /// <summary>The access key it uses (as in the audit log).</summary>
    public string Key { get; init; } = "";
    /// <summary>What the client calls itself (NexusClientOptions.ClientName: app@machine by default), if it says.</summary>
    public string? Client { get; init; }
    public string? RemoteIp { get; init; }
    public string Mode { get; init; } = "";
    /// <summary>Push: how many unsettled messages the server may push ahead.</summary>
    public int? Prefetch { get; init; }
    /// <summary>Push: messages it holds right now (delivered, not yet settled).</summary>
    public int? InFlight { get; init; }
    public bool Sessions { get; init; }
    /// <summary>Push with sessions: the session it holds now.</summary>
    public string? SessionId { get; init; }
    /// <summary>Push: when it subscribed. Pull: its first receive in the current run of activity.</summary>
    public DateTimeOffset SinceUtc { get; init; }
    /// <summary>Last delivery to it, or (pull) its last receive call.</summary>
    public DateTimeOffset LastActivityUtc { get; init; }
    /// <summary>Messages delivered to it since <see cref="SinceUtc"/>.</summary>
    public long Delivered { get; init; }
    /// <summary>Pull: receive calls waiting for messages right now.</summary>
    public int Waiting { get; init; }
}

/// <summary>An entity with how many consumers it has and how many messages wait.</summary>
public sealed class NexusConsumerEntityInfo
{
    public string Entity { get; init; } = "";
    public string Kind { get; init; } = "";
    public int Active { get; init; }
    public int Push { get; init; }
    public int Pull { get; init; }
    public int Consumers => Push + Pull;
}

public sealed class NexusConsumerSnapshot
{
    /// <summary>Pull consumers count while they received within this many seconds (or are waiting in a receive).</summary>
    public double WindowSeconds { get; init; }
    public List<NexusConsumerInfo> Consumers { get; init; } = [];
    public List<NexusConsumerEntityInfo> Entities { get; init; } = [];
}

/// <summary>
/// Who consumes what on this server: WebSocket subscriptions while they are open, and HTTP receivers while they are
/// waiting in a receive or received within <see cref="Window"/>. In memory, per server (consumers connect to the leader).
/// </summary>
public sealed class NexusConsumerRegistry(TimeProvider? time = null)
{
    private readonly TimeProvider _time = time ?? TimeProvider.System;
    private readonly ConcurrentDictionary<PushEntry, byte> _push = new();
    private readonly ConcurrentDictionary<(string Entity, string Key, string? Client, string? Ip, string Mode), PullEntry> _pull = new();

    /// <summary>How long a pull consumer counts after its last receive. Long-polls wait up to 60 s, so keep it above that.</summary>
    public TimeSpan Window { get; set; } = TimeSpan.FromMinutes(2);
    /// <summary>At most this many pull entries are kept; the oldest are dropped first.</summary>
    public int MaxPullEntries { get; set; } = 5000;

    public static string Normalize(string entity) => entity.Trim('/');

    public sealed class PushEntry
    {
        internal string Entity = "", Key = "", Mode = "";
        internal string? Client, Ip;
        internal int Prefetch;
        internal bool Sessions;
        internal Func<int> InFlight = () => 0;
        internal Func<string?> SessionId = () => null;
        internal DateTimeOffset Since;
        internal long LastTicks, Delivered;
        private readonly TimeProvider _time;
        internal PushEntry(TimeProvider time) => _time = time;

        public void OnDelivered(int count)
        {
            if (count <= 0) return;
            Interlocked.Add(ref Delivered, count);
            Interlocked.Exchange(ref LastTicks, _time.GetUtcNow().UtcTicks);
        }
    }

    private sealed class PullEntry
    {
        public DateTimeOffset Since;
        public long LastTicks, Delivered;
        public int Waiting;
    }

    public PushEntry AddPush(string entity, string key, string? client, string? ip, string mode, int prefetch, bool sessions,
        Func<int> inFlight, Func<string?> sessionId)
    {
        var now = _time.GetUtcNow();
        var e = new PushEntry(_time)
        {
            Entity = Normalize(entity), Key = key, Client = client, Ip = ip, Mode = mode, Prefetch = prefetch, Sessions = sessions,
            InFlight = inFlight, SessionId = sessionId, Since = now, LastTicks = now.UtcTicks
        };
        _push[e] = 0;
        return e;
    }

    public void RemovePush(PushEntry entry) => _push.TryRemove(entry, out _);

    /// <summary>A receive call starts. Dispose the result with the number of messages it returned.</summary>
    public PullScope BeginPull(string entity, string key, string? client, string? ip, string mode)
    {
        var now = _time.GetUtcNow();
        var id = (Normalize(entity), key, client, ip, mode);
        var e = _pull.GetOrAdd(id, _ => new PullEntry { Since = now, LastTicks = now.UtcTicks });
        lock (e)
        {
            // A consumer that went quiet longer than the window starts a new run of activity.
            if (e.Waiting == 0 && now.UtcTicks - e.LastTicks > Window.Ticks) { e.Since = now; e.Delivered = 0; }
            e.Waiting++;
            e.LastTicks = now.UtcTicks;
        }
        if (_pull.Count > MaxPullEntries) Prune(force: true);
        return new PullScope(this, e);
    }

    public readonly struct PullScope
    {
        private readonly NexusConsumerRegistry? _owner;
        private readonly object? _entry;
        internal PullScope(NexusConsumerRegistry owner, object entry) { _owner = owner; _entry = entry; }

        public void End(int received)
        {
            if (_owner is null || _entry is not PullEntry e) return;
            lock (e)
            {
                e.Waiting = Math.Max(0, e.Waiting - 1);
                e.Delivered += received;
                e.LastTicks = _owner._time.GetUtcNow().UtcTicks;
            }
        }
    }

    private void Prune(bool force = false)
    {
        var cutoff = _time.GetUtcNow().UtcTicks - Window.Ticks;
        foreach (var (k, e) in _pull)
            lock (e)
                if (e.Waiting == 0 && e.LastTicks < cutoff) _pull.TryRemove(k, out _);
        if (force && _pull.Count > MaxPullEntries)
            foreach (var (k, _) in _pull.OrderBy(kv => kv.Value.LastTicks).Take(_pull.Count - MaxPullEntries))
                _pull.TryRemove(k, out _);
    }

    /// <summary>Current consumers, optionally of one entity (and, for an entity, not its dead-letter queue).</summary>
    public List<NexusConsumerInfo> List(string? entity = null)
    {
        Prune();
        var only = entity is null ? null : Normalize(entity);
        bool Wanted(string e) => only is null || e.Equals(only, StringComparison.OrdinalIgnoreCase);
        var list = new List<NexusConsumerInfo>();
        foreach (var p in _push.Keys.Where(p => Wanted(p.Entity)))
        {
            int inFlight;
            try { inFlight = p.InFlight(); } catch { inFlight = 0; }
            list.Add(new NexusConsumerInfo
            {
                Entity = p.Entity, Kind = "push", Key = p.Key, Client = p.Client, RemoteIp = p.Ip, Mode = p.Mode, Prefetch = p.Prefetch,
                InFlight = inFlight, Sessions = p.Sessions, SessionId = p.SessionId(), SinceUtc = p.Since,
                LastActivityUtc = new DateTimeOffset(Interlocked.Read(ref p.LastTicks), TimeSpan.Zero), Delivered = Interlocked.Read(ref p.Delivered)
            });
        }
        foreach (var ((e, key, client, ip, mode), p) in _pull.Where(kv => Wanted(kv.Key.Entity)))
            lock (p)
                list.Add(new NexusConsumerInfo
                {
                    Entity = e, Kind = "pull", Key = key, Client = client, RemoteIp = ip, Mode = mode, SinceUtc = p.Since,
                    LastActivityUtc = new DateTimeOffset(p.LastTicks, TimeSpan.Zero), Delivered = p.Delivered, Waiting = p.Waiting
                });
        return list.OrderBy(c => c.Entity, StringComparer.OrdinalIgnoreCase).ThenBy(c => c.Kind).ThenByDescending(c => c.LastActivityUtc).ToList();
    }

    /// <summary>Consumers per entity path (case-insensitive): (push, pull).</summary>
    public Dictionary<string, (int Push, int Pull)> Counts()
    {
        var counts = new Dictionary<string, (int Push, int Pull)>(StringComparer.OrdinalIgnoreCase);
        foreach (var c in List())
        {
            counts.TryGetValue(c.Entity, out var n);
            counts[c.Entity] = c.Kind == "push" ? (n.Push + 1, n.Pull) : (n.Push, n.Pull + 1);
        }
        return counts;
    }

    /// <summary>The report behind GET /api/consumers: consumers plus every entity's waiting messages and consumer counts.</summary>
    public NexusConsumerSnapshot Report(Broker broker, string? entity = null)
    {
        var counts = Counts();
        var only = entity is null ? null : Normalize(entity);
        var entities = broker.GetStats()
            .Where(s => only is null || s.Path.Trim('/').Equals(only, StringComparison.OrdinalIgnoreCase))
            .Select(s =>
            {
                counts.TryGetValue(s.Path.Trim('/'), out var n);
                return new NexusConsumerEntityInfo { Entity = s.Path.Trim('/'), Kind = s.Kind, Active = s.Active, Push = n.Push, Pull = n.Pull };
            }).ToList();
        if (only is not null && entities.Count == 0) broker.GetEntity(only); // 404 for an unknown entity
        return new NexusConsumerSnapshot { WindowSeconds = Window.TotalSeconds, Consumers = List(only), Entities = entities };
    }
}
