using System.Collections.Concurrent;
using System.Diagnostics.Metrics;

namespace NexusMQ.Core;

/// <summary>
/// Broker metrics. Published through <see cref="System.Diagnostics.Metrics"/> under the meter name
/// <see cref="MeterName"/> (hook it into OpenTelemetry with <c>.AddMeter("NexusMQ")</c>), and also kept as
/// in-memory totals for the built-in Prometheus endpoint.
/// </summary>
public sealed class BrokerMetrics : IDisposable
{
    public const string MeterName = "NexusMQ";

    private readonly Meter _meter;
    private readonly Counter<long> _sent, _delivered, _completed, _abandoned, _deadLettered, _expired, _lockExpired;
    private readonly ConcurrentDictionary<(string Metric, string Entity), long> _totals = new();

    public BrokerMetrics(Func<IEnumerable<EntityStats>>? statsSource = null)
    {
        _meter = new Meter(MeterName, "1.2.0");
        _sent = _meter.CreateCounter<long>("nexusmq.messages.sent", "{message}", "Messages accepted into an entity");
        _delivered = _meter.CreateCounter<long>("nexusmq.messages.delivered", "{message}", "Messages handed to receivers");
        _completed = _meter.CreateCounter<long>("nexusmq.messages.completed", "{message}", "Messages completed (acknowledged)");
        _abandoned = _meter.CreateCounter<long>("nexusmq.messages.abandoned", "{message}", "Messages abandoned by receivers");
        _deadLettered = _meter.CreateCounter<long>("nexusmq.messages.deadlettered", "{message}", "Messages moved to a dead-letter queue");
        _expired = _meter.CreateCounter<long>("nexusmq.messages.expired", "{message}", "Messages whose time-to-live elapsed");
        _lockExpired = _meter.CreateCounter<long>("nexusmq.locks.expired", "{lock}", "Message locks that expired before settlement");
        _retryDelayed = _meter.CreateCounter<long>("nexusmq.messages.retry_delayed", "{message}", "Failed messages held back for their retry delay");
        _overflowed = _meter.CreateCounter<long>("nexusmq.messages.overflowed", "{message}", "Sends refused or old messages removed because an entity was full");

        if (statsSource is not null)
        {
            _meter.CreateObservableGauge("nexusmq.entity.active", () => Gauge(statsSource, s => s.Active), "{message}", "Messages ready for delivery");
            _meter.CreateObservableGauge("nexusmq.entity.locked", () => Gauge(statsSource, s => s.Locked), "{message}", "Messages locked by receivers");
            _meter.CreateObservableGauge("nexusmq.entity.retrying", () => Gauge(statsSource, s => s.Retrying), "{message}", "Failed messages waiting for their retry delay");
            _meter.CreateObservableGauge("nexusmq.entity.scheduled", () => Gauge(statsSource, s => s.Scheduled), "{message}", "Scheduled messages");
            _meter.CreateObservableGauge("nexusmq.entity.deadletter", () => Gauge(statsSource, s => s.DeadLetter), "{message}", "Messages in the dead-letter queue");
        }
    }

    private static IEnumerable<Measurement<int>> Gauge(Func<IEnumerable<EntityStats>> source, Func<EntityStats, int> pick) =>
        source().Select(s => new Measurement<int>(pick(s), new KeyValuePair<string, object?>("entity", s.Path)));

    private void Add(Counter<long> counter, string metric, string entity, long n = 1)
    {
        counter.Add(n, new KeyValuePair<string, object?>("entity", entity));
        _totals.AddOrUpdate((metric, entity), n, (_, v) => v + n);
    }

    internal void Sent(string entity) => Add(_sent, "sent", entity);

    private readonly Counter<long> _overflowed;
    private readonly ConcurrentDictionary<(string Entity, string Action), long> _overflow = new();

    /// <summary>A full entity refused a send ("rejected") or removed old messages to make room ("dropped", "deadlettered").</summary>
    internal void Overflowed(string entity, string action, long n = 1)
    {
        _overflowed.Add(n, new KeyValuePair<string, object?>("entity", entity), new KeyValuePair<string, object?>("action", action));
        _overflow.AddOrUpdate((entity, action), n, (_, v) => v + n);
    }

    /// <summary>Overflow totals since start: (entity, action) → count.</summary>
    public IReadOnlyDictionary<(string Entity, string Action), long> OverflowTotals => _overflow;
    internal void Delivered(string entity) => Add(_delivered, "delivered", entity);
    internal void Completed(string entity) => Add(_completed, "completed", entity);
    internal void Abandoned(string entity) => Add(_abandoned, "abandoned", entity);
    private readonly Counter<long> _retryDelayed;
    /// <summary>A failed message was held back for a retry delay instead of coming back at once.</summary>
    internal void RetryDelayed(string entity) => Add(_retryDelayed, "retry_delayed", entity);
    internal void DeadLettered(string entity, string? reason = null)
    {
        var r = ReasonLabel(reason);
        _deadLettered.Add(1, new KeyValuePair<string, object?>("entity", entity), new KeyValuePair<string, object?>("reason", r));
        _totals.AddOrUpdate(("deadlettered", entity), 1, (_, v) => v + 1);
        _byReason.AddOrUpdate((entity, r), 1, (_, v) => v + 1);
    }

    /// <summary>Most distinct reasons kept as their own label; past this, new custom reasons count as "other".</summary>
    public const int MaxReasonLabels = 32;
    private readonly ConcurrentDictionary<(string Entity, string Reason), long> _byReason = new();
    private readonly ConcurrentDictionary<string, byte> _reasons = new(StringComparer.Ordinal);

    private string ReasonLabel(string? reason)
    {
        var r = string.IsNullOrWhiteSpace(reason) ? "(none)" : reason.Trim();
        if (r.Length > 64) r = r[..64];
        if (_reasons.ContainsKey(r)) return r;
        if (_reasons.Count >= MaxReasonLabels) return "other";
        _reasons.TryAdd(r, 0);
        return r;
    }

    /// <summary>Dead-lettered totals since start: (entity, reason) → count. Reasons are capped at <see cref="MaxReasonLabels"/>.</summary>
    public IReadOnlyDictionary<(string Entity, string Reason), long> DeadLetteredByReason => _byReason;
    internal void Expired(string entity) => Add(_expired, "expired", entity);
    internal void LockExpired(string entity) => Add(_lockExpired, "lock_expired", entity);

    /// <summary>Running totals since start: (metric, entity) → count.</summary>
    public IReadOnlyDictionary<(string Metric, string Entity), long> Totals => _totals;

    public void Dispose() => _meter.Dispose();
}
