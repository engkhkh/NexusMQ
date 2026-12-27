using System.Collections.Concurrent;

namespace NexusMQ.Core.Persistence;

/// <summary>
/// Lets a server that is not the leader (a Raft follower or an HA standby) answer read-only questions from its own copy of the
/// data: per-entity counts, the topology, and peeks. Wraps the store that server applies committed changes to.
/// <para>
/// The index (sequence number → state, per entity) is built on first use and from then on kept up to date by every write the
/// server applies, so a stats request costs a count, not a scan of the journals. Until someone asks, this layer only adds an
/// uncontended lock per write. Like Consul's "stale" and etcd's "serializable" reads, the answer can lag the leader by the time
/// since the last contact; it never invents data, and it cannot know which messages are locked (locks live on the leader).
/// </para>
/// </summary>
public sealed class ReadModelStore(IMessageStore inner) : IMessageStore
{
    private readonly ReaderWriterLockSlim _rw = new(LockRecursionPolicy.NoRecursion);
    // Writes take the read lock (they may run in parallel for different entities); building the index takes the write lock,
    // so every write lands either in what the build loads or in the index afterwards.
    private volatile ConcurrentDictionary<string, ConcurrentDictionary<long, MessageState>>? _index;

    public IMessageStore Inner => inner;

    /// <summary>True once the index has been built (the first stale read).</summary>
    public bool IndexBuilt => _index is not null;

    public void Put(string entityPath, BrokerMessage message) => Write(() =>
    {
        inner.Put(entityPath, message);
        _index?.GetOrAdd(entityPath, _ => new())[message.SequenceNumber] = message.State;
    });

    public void Remove(string entityPath, long sequenceNumber) => Write(() =>
    {
        inner.Remove(entityPath, sequenceNumber);
        if (_index?.TryGetValue(entityPath, out var e) == true) e.TryRemove(sequenceNumber, out _);
    });

    public void DeleteEntity(string entityPath) => Write(() =>
    {
        inner.DeleteEntity(entityPath);
        _index?.TryRemove(entityPath, out _);
    });

    public void Compact(string entityPath, IEnumerable<BrokerMessage> liveMessages) => Write(() =>
    {
        var live = liveMessages as IReadOnlyCollection<BrokerMessage> ?? liveMessages.ToList();
        inner.Compact(entityPath, live);
        if (_index is { } index) index[entityPath] = new(live.Select(m => KeyValuePair.Create(m.SequenceNumber, m.State)));
    });

    public void Clear() => Write(() =>
    {
        inner.Clear();
        _index?.Clear();
    });

    public void SaveTopology(TopologySnapshot topology) => Write(() => inner.SaveTopology(topology));

    public IEnumerable<BrokerMessage> Load(string entityPath) => inner.Load(entityPath);
    public bool NeedsCompaction(string entityPath) => inner.NeedsCompaction(entityPath);
    public TopologySnapshot? LoadTopology() => inner.LoadTopology();
    public IEnumerable<string> ListEntities() => inner.ListEntities();

    private void Write(Action write)
    {
        _rw.EnterReadLock();
        try { write(); }
        finally { _rw.ExitReadLock(); }
    }

    private ConcurrentDictionary<string, ConcurrentDictionary<long, MessageState>> EnsureIndex()
    {
        if (_index is { } ready) return ready;
        _rw.EnterWriteLock();
        try
        {
            if (_index is { } built) return built;
            var index = new ConcurrentDictionary<string, ConcurrentDictionary<long, MessageState>>(StringComparer.Ordinal);
            foreach (var path in inner.ListEntities())
                index[path] = new(inner.Load(path).Select(m => KeyValuePair.Create(m.SequenceNumber, m.State)));
            _index = index;
            return index;
        }
        finally { _rw.ExitWriteLock(); }
    }

    /// <summary>Drop the index (this server became the leader, whose broker answers from memory).</summary>
    public void Reset()
    {
        _rw.EnterWriteLock();
        try { _index = null; }
        finally { _rw.ExitWriteLock(); }
    }

    // ------------------------------------------------------------------ the read-only answers

    /// <summary>
    /// The same list as <see cref="Broker.GetStats"/>, from this server's copy. <c>Locked</c> is always 0 (locked messages are
    /// counted as active: locks are known only to the leader), and the totals are 0 (they are leader counters).
    /// </summary>
    public List<EntityStats> GetStats()
    {
        var index = EnsureIndex();
        var topology = inner.LoadTopology() ?? new TopologySnapshot();
        var entities = topology.Queues.Select(q => (Path: q.Name, Kind: "queue", q.Options))
            .Concat(topology.Topics.SelectMany(t => t.Subscriptions.Select(s => (Path: Broker.SubscriptionPath(t.Name, s.Name), Kind: "subscription", s.Options))));
        return entities.Select(e =>
        {
            int Count(MessageState state) => index.TryGetValue(e.Path, out var m) ? m.Values.Count(s => s == state) : 0;
            return new EntityStats
            {
                Path = e.Path,
                Kind = e.Kind,
                Active = Count(MessageState.Active) + Count(MessageState.Locked),
                Scheduled = Count(MessageState.Scheduled),
                Deferred = Count(MessageState.Deferred),
                DeadLetter = index.TryGetValue(e.Path + "/$deadletter", out var dl) ? dl.Count : 0,
                Archived = index.TryGetValue(e.Path + "/$archive", out var ar) ? ar.Count : 0,
                Status = e.Options.Status,
                StatusChangedUtc = e.Options.StatusChangedUtc,
                StatusReason = e.Options.StatusReason
            };
        }).OrderBy(s => s.Path, StringComparer.Ordinal).ToList();
    }

    public TopologySnapshot GetTopology() => inner.LoadTopology() ?? new TopologySnapshot();

    /// <summary>Messages of a queue, subscription or their dead-letter queue, from this server's copy, in sequence order.</summary>
    public List<BrokerMessage> Peek(string path, long fromSequence, int max)
    {
        var topology = GetTopology();
        var entity = path.EndsWith("/$deadletter", StringComparison.Ordinal) ? path[..^"/$deadletter".Length] : path;
        var known = topology.Queues.Any(q => q.Name == entity)
                    || topology.Topics.Any(t => t.Subscriptions.Any(s => Broker.SubscriptionPath(t.Name, s.Name) == entity));
        if (!known) throw new NexusException(NexusErrorCode.EntityNotFound, $"Entity '{path}' does not exist.");
        return inner.Load(path).Where(m => m.SequenceNumber >= fromSequence).OrderBy(m => m.SequenceNumber).Take(max).ToList();
    }

    public void Dispose() => inner.Dispose(); // (the lock is left to the GC: a late write must not hit a disposed lock)
}
