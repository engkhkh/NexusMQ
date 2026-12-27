using System.Globalization;
using System.Text;
using NexusMQ.Core;

namespace NexusMQ.AspNetCore;

/// <summary>Renders broker metrics in the Prometheus text exposition format (scrape <c>/api/metrics</c>).</summary>
public static class PrometheusExporter
{
    private static readonly (string Metric, string Name, string Help)[] Counters =
    [
        ("sent", "nexusmq_messages_sent_total", "Messages accepted into an entity."),
        ("delivered", "nexusmq_messages_delivered_total", "Messages handed to receivers."),
        ("completed", "nexusmq_messages_completed_total", "Messages completed (acknowledged)."),
        ("abandoned", "nexusmq_messages_abandoned_total", "Messages abandoned by receivers."),
        ("deadlettered", "nexusmq_messages_deadlettered_total", "Messages moved to a dead-letter queue."),
        ("expired", "nexusmq_messages_expired_total", "Messages whose time-to-live elapsed."),
        ("lock_expired", "nexusmq_locks_expired_total", "Message locks that expired before settlement."),
        ("retry_delayed", "nexusmq_messages_retry_delayed_total", "Failed messages held back for their retry delay."),
    ];

    private static readonly (string Name, string Help, Func<EntityStats, long> Pick)[] Gauges =
    [
        ("nexusmq_entity_active_messages", "Messages ready for delivery.", s => s.Active),
        ("nexusmq_entity_locked_messages", "Messages locked by receivers.", s => s.Locked),
        ("nexusmq_entity_scheduled_messages", "Scheduled messages.", s => s.Scheduled),
        ("nexusmq_entity_retrying_messages", "Failed messages waiting for their retry delay.", s => s.Retrying),
        ("nexusmq_entity_deferred_messages", "Deferred messages.", s => s.Deferred),
        ("nexusmq_entity_deadletter_messages", "Messages in the dead-letter queue.", s => s.DeadLetter),
        ("nexusmq_entity_locked_sessions", "Sessions locked by receivers.", s => s.LockedSessions),
        ("nexusmq_entity_archived_messages", "Completed messages kept in the entity's archive for replay.", s => s.Archived),
        ("nexusmq_entity_send_paused", "1 when the entity is paused for sends (new messages refused).",
            s => s.Status is EntityStatus.SendDisabled or EntityStatus.Disabled ? 1 : 0),
        ("nexusmq_entity_receive_paused", "1 when the entity is paused for receives (nothing delivered).",
            s => s.Status is EntityStatus.ReceiveDisabled or EntityStatus.Disabled ? 1 : 0),
        ("nexusmq_entity_paused_since_timestamp_seconds", "When the entity was paused (Unix time); 0 when it is not paused.",
            s => s.Status != EntityStatus.Active && s.StatusChangedUtc is { } t ? t.ToUnixTimeSeconds() : 0),
    ];

    public static string Render(Broker broker, NexusConsumerRegistry? consumers = null)
    {
        var sb = new StringBuilder();
        var totals = broker.Metrics.Totals;
        foreach (var (metric, name, help) in Counters)
        {
            sb.Append("# HELP ").Append(name).Append(' ').Line(help);
            sb.Append("# TYPE ").Append(name).Line(" counter");
            foreach (var ((m, entity), value) in totals.Where(kv => kv.Key.Metric == metric).OrderBy(kv => kv.Key.Entity))
                sb.Append(name).Append("{entity=\"").Append(Escape(entity)).Append("\"} ").Line(value.ToString(CultureInfo.InvariantCulture));
        }

        const string byReason = "nexusmq_messages_deadlettered_by_reason_total";
        sb.Append("# HELP ").Append(byReason).Line(" Messages moved to a dead-letter queue, by reason (custom reasons past 32 count as \"other\").");
        sb.Append("# TYPE ").Append(byReason).Line(" counter");
        foreach (var ((entity, reason), value) in broker.Metrics.DeadLetteredByReason.OrderBy(kv => kv.Key.Entity).ThenBy(kv => kv.Key.Reason))
            sb.Append(byReason).Append("{entity=\"").Append(Escape(entity)).Append("\",reason=\"").Append(Escape(reason)).Append("\"} ")
              .Line(value.ToString(CultureInfo.InvariantCulture));

        var stats = broker.GetStats();
        foreach (var (name, help, pick) in Gauges)
        {
            sb.Append("# HELP ").Append(name).Append(' ').Line(help);
            sb.Append("# TYPE ").Append(name).Line(" gauge");
            foreach (var s in stats)
                sb.Append(name).Append("{entity=\"").Append(Escape(s.Path)).Append("\",kind=\"").Append(s.Kind).Append("\"} ")
                  .Line(pick(s).ToString(CultureInfo.InvariantCulture));
        }
        // Size against limits (the broker's own numbers: a follower's copy does not track bytes).
        foreach (var (name, help, pick) in new (string, string, Func<EntityStats, double>)[]
        {
            ("nexusmq_entity_size_bytes", "Bytes of message bodies held by the entity.", s => s.SizeBytes),
            ("nexusmq_entity_max_messages", "The entity's message limit (0 = unlimited).", s => s.MaxSizeInMessages),
            ("nexusmq_entity_max_bytes", "The entity's byte limit (0 = unlimited).", s => s.MaxSizeInBytes),
            ("nexusmq_entity_fill_ratio", "How full the entity is against its limits, 0 to 1 (0 without limits).", s => s.FillRatio),
        })
        {
            sb.Append("# HELP ").Append(name).Append(' ').Line(help);
            sb.Append("# TYPE ").Append(name).Line(" gauge");
            foreach (var s in stats)
                sb.Append(name).Append("{entity=\"").Append(Escape(s.Path)).Append("\",kind=\"").Append(s.Kind).Append("\"} ")
                  .Line(pick(s).ToString(CultureInfo.InvariantCulture));
        }
        const string overflowed = "nexusmq_messages_overflowed_total";
        sb.Append("# HELP ").Append(overflowed).Line(" Sends refused (action=\"rejected\") or old messages removed (\"dropped\", \"deadlettered\") because an entity was full.");
        sb.Append("# TYPE ").Append(overflowed).Line(" counter");
        foreach (var ((entity, action), value) in broker.Metrics.OverflowTotals.OrderBy(kv => kv.Key.Entity).ThenBy(kv => kv.Key.Action))
            sb.Append(overflowed).Append("{entity=\"").Append(Escape(entity)).Append("\",action=\"").Append(action).Append("\"} ")
              .Line(value.ToString(CultureInfo.InvariantCulture));

        if (consumers is not null)
        {
            // Every entity, 0 included, so "messages waiting and no consumer" can be an alert.
            const string name = "nexusmq_entity_consumers";
            var counts = consumers.Counts();
            sb.Append("# HELP ").Append(name).Line(" Consumers of the entity on this server: WebSocket subscriptions (push) and recent HTTP receivers (pull).");
            sb.Append("# TYPE ").Append(name).Line(" gauge");
            foreach (var s in stats)
            {
                counts.TryGetValue(s.Path.Trim('/'), out var n);
                foreach (var (mode, v) in new[] { ("push", n.Push), ("pull", n.Pull) })
                    sb.Append(name).Append("{entity=\"").Append(Escape(s.Path)).Append("\",kind=\"").Append(s.Kind).Append("\",via=\"").Append(mode).Append("\"} ")
                      .Line(v.ToString(CultureInfo.InvariantCulture));
            }
        }
        return sb.ToString();
    }

    /// <summary>
    /// A follower or standby (stale read): the gauges from its own copy, plus how old that copy may be. The counters are the
    /// leader's and are left out; scrape the leader for them.
    /// </summary>
    public static string RenderCopy(IReadOnlyList<EntityStats> stats, long? staleForMs)
    {
        var sb = new StringBuilder();
        foreach (var (name, help, pick) in Gauges)
        {
            if (name is "nexusmq_entity_locked_messages" or "nexusmq_entity_locked_sessions") continue; // only the leader knows
            sb.Append("# HELP ").Append(name).Append(' ').Line(help);
            sb.Append("# TYPE ").Append(name).Line(" gauge");
            foreach (var s in stats)
                // copy="true": a follower's or standby's own copy, so dashboards can count each queue once (copy!="true").
                sb.Append(name).Append("{entity=\"").Append(Escape(s.Path)).Append("\",kind=\"").Append(s.Kind).Append("\",copy=\"true\"} ")
                  .Line(pick(s).ToString(CultureInfo.InvariantCulture));
        }
        sb.Line("# HELP nexusmq_copy_last_contact_ms Milliseconds since this server last heard from the leader (-1: never).");
        sb.Line("# TYPE nexusmq_copy_last_contact_ms gauge");
        sb.Append("nexusmq_copy_last_contact_ms ").Line((staleForMs ?? -1).ToString(CultureInfo.InvariantCulture));
        return sb.ToString();
    }

    /// <summary>
    /// Raft state of this server, appended to /api/metrics on every cluster member (leader and followers alike), so one
    /// Prometheus job over all servers shows who leads, how far each server is, and how often elections happen.
    /// </summary>
    /// <param name="st">This server's Raft status.</param>
    /// <param name="unreachableAfterMs">A follower the leader has not heard from for this long counts as unreachable (dashboard: 5 s).</param>
    public static string RenderCluster(NexusMQ.Core.Cluster.RaftStatus st, long unreachableAfterMs = 5000)
    {
        var sb = new StringBuilder();
        var inv = CultureInfo.InvariantCulture;
        void Metric(string name, string type, string help, IEnumerable<(string Labels, long Value)> values)
        {
            sb.Append("# HELP ").Append(name).Append(' ').Line(help);
            sb.Append("# TYPE ").Append(name).Append(' ').Line(type);
            foreach (var (labels, value) in values)
                sb.Append(name).Append(labels.Length == 0 ? "" : "{" + labels + "}").Append(' ').Line(value.ToString(inv));
        }
        void One(string name, string type, string help, long value) => Metric(name, type, help, [("", value)]);

        var leader = st.Role == NexusMQ.Core.Cluster.RaftRole.Leader;
        Metric("nexusmq_node_info", "gauge", "This server: its cluster id and current role (always 1).",
            [($"node=\"{Escape(st.NodeId)}\",role=\"{st.Role.ToString().ToLowerInvariant()}\",voter=\"{(st.IsVoter ? "true" : "false")}\"", 1)]);
        One("nexusmq_raft_is_leader", "gauge", "1 if this server is the cluster leader and ready to serve, else 0.", leader && st.LeaderReady ? 1 : 0);
        One("nexusmq_raft_has_leader", "gauge", "1 if this server knows a leader (itself or another), else 0.", st.LeaderId is null ? 0 : 1);
        One("nexusmq_raft_term", "gauge", "Current Raft term (rises with every election).", st.Term);
        One("nexusmq_raft_last_log_index", "gauge", "Index of the last entry in this server's log.", st.LastLogIndex);
        One("nexusmq_raft_commit_index", "gauge", "Highest entry known to be stored on a majority.", st.CommitIndex);
        One("nexusmq_raft_applied_index", "gauge", "Highest entry applied to this server's store.", st.LastApplied);
        One("nexusmq_raft_leader_contact_ms", "gauge", "Follower: milliseconds since the leader last reached it (-1: never, or this is the leader).",
            st.LeaderContactMs ?? -1);
        One("nexusmq_raft_prevote_rounds_total", "counter", "PreVote rounds this server ran (its election timer expired).", st.PreVoteRounds);
        One("nexusmq_raft_elections_started_total", "counter", "Real elections this server started (each raises the term).", st.ElectionsStarted);
        One("nexusmq_raft_transfers_in_total", "counter", "Leadership hand-overs this server received.", st.TransfersIn);
        One("nexusmq_raft_transfers_out_total", "counter", "Leadership hand-overs this server gave.", st.TransfersOut);
        if (leader)
        {
            var peers = st.Members.Where(m => m.Id != st.NodeId).ToList();
            var reachable = 1 + peers.Count(p => st.PeerLastContactMs.GetValueOrDefault(p.Id) is { } ms && ms <= unreachableAfterMs);
            One("nexusmq_raft_voters", "gauge", "Leader: voting members, itself included.", st.Members.Count);
            One("nexusmq_raft_majority", "gauge", "Leader: votes needed for a majority.", st.Members.Count / 2 + 1);
            One("nexusmq_raft_voters_reachable", "gauge", "Leader: voters heard from recently, itself included. At the majority, one more failure stops writes.", reachable);
            var all = peers.Concat(st.Learners).ToList();
            Metric("nexusmq_raft_peer_entries_behind", "gauge", "Leader: log entries each other server still lacks.",
                all.Select(p => ($"peer=\"{Escape(p.Id)}\"", Math.Max(0, st.LastLogIndex - st.PeerMatchIndex.GetValueOrDefault(p.Id)))));
            Metric("nexusmq_raft_peer_last_contact_ms", "gauge", "Leader: milliseconds since each other server last answered (-1: never).",
                all.Select(p => ($"peer=\"{Escape(p.Id)}\"", st.PeerLastContactMs.GetValueOrDefault(p.Id) ?? -1)));
        }
        return sb.ToString();
    }

    /// <summary>
    /// The text format separates lines with "\n" only. AppendLine would write "\r\n" on Windows, and Prometheus does not accept
    /// that (found by the Windows CI run of a test that read the metrics line by line).
    /// </summary>
    private static StringBuilder Line(this StringBuilder sb, string text) => sb.Append(text).Append('\n');

    private static string Escape(string v) => v.Replace("\\", "\\\\").Replace("\"", "\\\"").Replace("\n", "\\n");
}
