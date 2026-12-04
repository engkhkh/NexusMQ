using System.Collections.Concurrent;
using System.Text.Json.Serialization;

namespace NexusMQ.AspNetCore;

/// <summary>
/// Receives Prometheus Alertmanager webhooks (<c>POST {api}/alerts/alertmanager</c>) and keeps the latest state of each alert, so
/// every NexusMQ dashboard can show what is firing. Each server keeps its own list in memory, outside Raft: alerts about a
/// cluster that has lost its leader must still arrive and be shown, and that is exactly when nothing can be written to the
/// cluster. Alertmanager is configured to send to every server.
/// </summary>
public sealed class NexusAlertInbox
{
    private readonly ConcurrentDictionary<string, NexusAlert> _alerts = new();
    private readonly TimeProvider _time;
    /// <summary>At most this many alerts are kept (the oldest resolved ones go first).</summary>
    public int Capacity { get; init; } = 500;
    /// <summary>Resolved alerts are dropped after this long.</summary>
    public TimeSpan KeepResolved { get; init; } = TimeSpan.FromHours(24);

    public NexusAlertInbox(TimeProvider? time = null) => _time = time ?? TimeProvider.System;

    /// <summary>Record one Alertmanager notification (webhook payload version 4). Returns how many alerts it carried.</summary>
    public int Receive(AlertmanagerPayload payload)
    {
        var now = _time.GetUtcNow();
        foreach (var a in payload.Alerts ?? [])
        {
            var labels = a.Labels ?? new();
            var key = string.IsNullOrEmpty(a.Fingerprint)
                ? string.Join(",", labels.OrderBy(l => l.Key, StringComparer.Ordinal).Select(l => l.Key + "=" + l.Value))
                : a.Fingerprint;
            var alert = new NexusAlert
            {
                Fingerprint = key,
                Name = labels.GetValueOrDefault("alertname") ?? "",
                Status = a.Status == "resolved" ? "resolved" : "firing",
                Severity = labels.GetValueOrDefault("severity") ?? "",
                Summary = a.Annotations?.GetValueOrDefault("summary") ?? "",
                Description = a.Annotations?.GetValueOrDefault("description") ?? "",
                RunbookUrl = a.Annotations?.GetValueOrDefault("runbook_url"),
                Labels = labels,
                StartsAt = a.StartsAt,
                EndsAt = a.Status == "resolved" ? a.EndsAt : null,
                ReceivedAt = now,
                Receiver = payload.Receiver ?? ""
            };
            // Alertmanager may deliver out of order (retries): never let an older "firing" overwrite a later "resolved".
            _alerts.AddOrUpdate(key, alert, (_, old) =>
                old.Status == "resolved" && alert.Status == "firing" && old.StartsAt == alert.StartsAt ? old : alert);
        }
        Trim(now);
        return payload.Alerts?.Count ?? 0;
    }

    /// <summary>Firing alerts first (critical, then warning, then the rest), then resolved ones, newest first.</summary>
    public List<NexusAlert> List(bool includeResolved = true)
    {
        Trim(_time.GetUtcNow());
        return _alerts.Values
            .Where(a => includeResolved || a.Status == "firing")
            .OrderBy(a => a.Status == "firing" ? 0 : 1)
            .ThenBy(a => a.Severity switch { "critical" => 0, "warning" => 1, _ => 2 })
            .ThenByDescending(a => a.Status == "firing" ? a.StartsAt : a.EndsAt ?? a.ReceivedAt)
            .ToList();
    }

    private void Trim(DateTimeOffset now)
    {
        foreach (var (key, a) in _alerts)
            if (a.Status == "resolved" && now - a.ReceivedAt > KeepResolved) _alerts.TryRemove(key, out _);
        var over = _alerts.Count - Capacity;
        if (over <= 0) return;
        foreach (var a in _alerts.Values.OrderBy(a => a.Status == "resolved" ? 0 : 1).ThenBy(a => a.ReceivedAt).Take(over))
            _alerts.TryRemove(a.Fingerprint, out _);
    }
}

/// <summary>One alert as the dashboards show it.</summary>
public sealed class NexusAlert
{
    public string Fingerprint { get; init; } = "";
    public string Name { get; init; } = "";
    /// <summary><c>firing</c> or <c>resolved</c>.</summary>
    public string Status { get; init; } = "";
    public string Severity { get; init; } = "";
    public string Summary { get; init; } = "";
    public string Description { get; init; } = "";
    /// <summary>What to do about it (the alert's <c>runbook_url</c> annotation), if the rule has one.</summary>
    public string? RunbookUrl { get; init; }
    public Dictionary<string, string> Labels { get; init; } = new();
    public DateTimeOffset StartsAt { get; init; }
    public DateTimeOffset? EndsAt { get; init; }
    /// <summary>When this server last heard about it.</summary>
    public DateTimeOffset ReceivedAt { get; init; }
    public string Receiver { get; init; } = "";
}

/// <summary>Alertmanager's webhook body (version 4): the fields NexusMQ uses.</summary>
public sealed class AlertmanagerPayload
{
    [JsonPropertyName("version")] public string? Version { get; init; }
    [JsonPropertyName("status")] public string? Status { get; init; }
    [JsonPropertyName("receiver")] public string? Receiver { get; init; }
    [JsonPropertyName("alerts")] public List<AlertmanagerAlert>? Alerts { get; init; }
}

public sealed class AlertmanagerAlert
{
    [JsonPropertyName("status")] public string? Status { get; init; }
    [JsonPropertyName("labels")] public Dictionary<string, string>? Labels { get; init; }
    [JsonPropertyName("annotations")] public Dictionary<string, string>? Annotations { get; init; }
    [JsonPropertyName("startsAt")] public DateTimeOffset StartsAt { get; init; }
    [JsonPropertyName("endsAt")] public DateTimeOffset EndsAt { get; init; }
    [JsonPropertyName("fingerprint")] public string? Fingerprint { get; init; }
}
