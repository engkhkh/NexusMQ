using System.Collections.Concurrent;
using System.Globalization;
using System.Net;
using System.Text;
using System.Text.Json;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using NexusMQ.Client;
using NexusMQ.Core;

namespace NexusMQ.AspNetCore;

/// <summary>How one entity's webhook is doing on this server.</summary>
public sealed class NexusWebhookReport
{
    public required string Entity { get; init; }
    /// <summary>Scheme, host and path (query strings are hidden: they often carry tokens).</summary>
    public required string Url { get; init; }
    public bool Signed { get; init; }
    public int MaxConcurrency { get; init; }
    public double TimeoutSeconds { get; init; }
    /// <summary>delivering, idle, failing, paused, or not here (another server delivers).</summary>
    public required string State { get; init; }
    public long Delivered { get; init; }
    public long Retried { get; init; }
    public long Rejected { get; init; }
    public int InFlight { get; init; }
    public int ConsecutiveFailures { get; init; }
    public DateTimeOffset? LastSuccessUtc { get; init; }
    public DateTimeOffset? LastFailureUtc { get; init; }
    public string? LastError { get; init; }
    public int? LastStatusCode { get; init; }
}

/// <summary>
/// Delivers webhook entities (<see cref="QueueOptions.Webhook"/>) on the server that has the broker (single server, primary,
/// cluster leader): for each, takes messages with peek-lock and POSTs them, at most MaxConcurrency at a time. 2xx completes,
/// 4xx (but 408 and 429) and redirects dead-letter with reason <c>WebhookRejected</c>, anything else is abandoned with back-off
/// (Retry-After if the endpoint sent one, else the entity's retry delay, else 5 s doubling to 10 min) and dead-lettered with
/// reason <c>WebhookFailed</c> on the last delivery. Every second it compares the topology with what runs, so new, changed and
/// removed webhooks, a lost leadership and a new broker are picked up.
/// </summary>
public sealed class NexusWebhookDispatcher : BackgroundService
{
    private readonly NexusNode _node;
    private readonly ILogger<NexusWebhookDispatcher> _log;
    private readonly HttpClient _http;
    private readonly ConcurrentDictionary<string, Worker> _workers = new(StringComparer.OrdinalIgnoreCase);
    private readonly ConcurrentDictionary<string, Counters> _counters = new(StringComparer.OrdinalIgnoreCase);

    public NexusWebhookDispatcher(NexusNode node, ILogger<NexusWebhookDispatcher> log, HttpMessageHandler? handler = null)
    {
        _node = node;
        _log = log;
        _http = new HttpClient(handler ?? new SocketsHttpHandler
        {
            AllowAutoRedirect = false,                      // a redirect is a configuration mistake: say so, don't follow it
            PooledConnectionLifetime = TimeSpan.FromMinutes(2),
            ConnectTimeout = TimeSpan.FromSeconds(10)
        }) { Timeout = Timeout.InfiniteTimeSpan };
        _http.DefaultRequestHeaders.UserAgent.ParseAdd($"NexusMQ-Webhook/{typeof(NexusWebhookDispatcher).Assembly.GetName().Version?.ToString(3)}");
    }

    private sealed class Worker
    {
        public required Broker Broker { get; init; }
        public required string Signature { get; init; }
        public required CancellationTokenSource Stop { get; init; }
        public required Task Run { get; init; }
    }

    private sealed class Counters
    {
        public long Delivered, Retried, Rejected;
        public int InFlight, ConsecutiveFailures;
        public DateTimeOffset? LastSuccess, LastFailure;
        public string? LastError;
        public int? LastStatus;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            try { Reconcile(stoppingToken); }
            catch (Exception ex) { _log.LogWarning(ex, "Webhook dispatcher could not compare the topology"); }
            try { await Task.Delay(TimeSpan.FromSeconds(1), stoppingToken); } catch (OperationCanceledException) { }
        }
        foreach (var w in _workers.Values) w.Stop.Cancel();
        await Task.WhenAll(_workers.Values.Select(w => w.Run)).WaitAsync(TimeSpan.FromSeconds(5)).ContinueWith(_ => { });
    }

    private void Reconcile(CancellationToken ct)
    {
        var broker = _node.CurrentBroker;
        var wanted = new Dictionary<string, WebhookOptions>(StringComparer.OrdinalIgnoreCase);
        if (broker is not null)
        {
            var t = broker.GetTopology();
            foreach (var q in t.Queues) if (q.Options.Webhook is { } w) wanted[q.Name] = w;
            foreach (var topic in t.Topics)
                foreach (var s in topic.Subscriptions)
                    if (s.Options.Webhook is { } w) wanted[Broker.SubscriptionPath(topic.Name, s.Name)] = w;
        }

        foreach (var (path, worker) in _workers)
        {
            var keep = wanted.TryGetValue(path, out var w) && ReferenceEquals(worker.Broker, broker) && worker.Signature == SignatureOf(w);
            if (keep && !worker.Run.IsCompleted) continue;
            worker.Stop.Cancel();
            _workers.TryRemove(path, out _);
        }
        foreach (var path in _counters.Keys.Where(p => !wanted.ContainsKey(p) && broker is not null).ToList()) _counters.TryRemove(path, out _);

        foreach (var (path, w) in wanted)
        {
            if (_workers.ContainsKey(path)) continue;
            var stop = CancellationTokenSource.CreateLinkedTokenSource(ct);
            var options = w.Copy();
            _workers[path] = new Worker { Broker = broker!, Signature = SignatureOf(w), Stop = stop, Run = Task.Run(() => RunAsync(broker!, path, options, stop.Token)) };
        }
    }

    private static bool Changed(Broker broker, string path, WebhookOptions options)
    {
        try { return broker.GetEntity(path).Options.Webhook is not { } now || SignatureOf(now) != SignatureOf(options); }
        catch (NexusException) { return true; }
    }

    private static string SignatureOf(WebhookOptions w) => $"{w.Url}\n{w.Secret}\n{w.MaxConcurrency}\n{w.Timeout.Ticks}";

    private async Task RunAsync(Broker broker, string path, WebhookOptions options, CancellationToken ct)
    {
        var c = _counters.GetOrAdd(path, _ => new Counters());
        using var slots = new SemaphoreSlim(options.MaxConcurrency);
        var running = new List<Task>();
        // Listed as a consumer (nexusmq consumers, the dashboard), so "messages waiting and no consumer" does not fire for it.
        var consumer = _node.Consumers.AddPush(path, "(webhook)", $"webhook {Broker.RedactUrl(options.Url)}", null, "PeekLock",
            options.MaxConcurrency, false, () => Volatile.Read(ref c.InFlight), () => null);
        try
        {
        while (!ct.IsCancellationRequested)
        {
            try
            {
                await slots.WaitAsync(ct);
                var free = 1;
                while (free < options.MaxConcurrency && slots.Wait(0)) free++;
                if (Changed(broker, path, options)) { slots.Release(free); break; }
                IReadOnlyList<ReceivedMessage> got;
                try { got = await broker.ReceiveAsync(path, free, TimeSpan.FromSeconds(5), ReceiveMode.PeekLock, ct); }
                catch { slots.Release(free); throw; }
                if (got.Count < free) slots.Release(free - got.Count);
                // Removed or changed while we waited (the reconcile loop notices within a second): hand these back and stop,
                // rather than POST them to an endpoint that is no longer wanted.
                if (Changed(broker, path, options))
                {
                    foreach (var m in got) { try { broker.Abandon(path, m.LockToken!.Value, null, TimeSpan.Zero); } catch (NexusException) { } }
                    slots.Release(got.Count);
                    break;
                }
                if (got.Count > 0) consumer.OnDelivered(got.Count);
                foreach (var m in got)
                    running.Add(Task.Run(async () => { try { await DeliverAsync(broker, path, options, m, c, ct); } finally { slots.Release(); } }, CancellationToken.None));
                running.RemoveAll(t => t.IsCompleted);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested) { break; }
            catch (NexusException ex) when (ex.Code is NexusErrorCode.EntityNotFound or NexusErrorCode.Standby) { break; } // removed, or not leading
            catch (Exception ex)
            {
                _log.LogWarning(ex, "Webhook for {Entity}: receiving failed", path);
                try { await Task.Delay(TimeSpan.FromSeconds(1), ct); } catch (OperationCanceledException) { break; }
            }
        }
        // Requests in flight finish (or time out) on their own; their locks are settled or expire.
        await Task.WhenAll(running).WaitAsync(options.Timeout + TimeSpan.FromSeconds(1)).ContinueWith(_ => { });
        }
        finally { _node.Consumers.RemovePush(consumer); }
    }

    private async Task DeliverAsync(Broker broker, string path, WebhookOptions options, ReceivedMessage r, Counters c, CancellationToken ct)
    {
        var m = r.Message;
        var token = r.LockToken!.Value;
        Interlocked.Increment(ref c.InFlight);
        string? error = null;
        int? status = null;
        TimeSpan? retryAfter = null;
        var rejected = false;
        try
        {
            using var request = BuildRequest(path, options, m);
            using var timeout = CancellationTokenSource.CreateLinkedTokenSource(ct);
            timeout.CancelAfter(options.Timeout);
            using var response = await _http.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, timeout.Token);
            status = (int)response.StatusCode;
            if (response.IsSuccessStatusCode)
            {
                broker.Complete(path, token);
                lock (c) { c.Delivered++; c.ConsecutiveFailures = 0; c.LastSuccess = DateTimeOffset.UtcNow; c.LastStatus = status; }
                Interlocked.Decrement(ref c.InFlight);
                return;
            }
            var text = await ReadSomeAsync(response, timeout.Token);
            error = $"HTTP {status} {response.ReasonPhrase} from {new Uri(options.Url).Authority}{(text.Length > 0 ? ": " + text : "")}";
            rejected = status is >= 300 and < 500 and not 408 and not 429;
            retryAfter = response.Headers.RetryAfter is { } ra
                ? (ra.Delta ?? (ra.Date is { } d ? d - DateTimeOffset.UtcNow : null)) : null;
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested) { Interlocked.Decrement(ref c.InFlight); return; } // stopping: the lock expires
        catch (OperationCanceledException) { error = $"No answer from {new Uri(options.Url).Authority} within {options.Timeout.TotalSeconds:0.#} s"; }
        catch (HttpRequestException ex) { error = $"Could not reach {new Uri(options.Url).Authority}: {ex.Message}"; }
        catch (NexusException) { Interlocked.Decrement(ref c.InFlight); return; } // the lock was lost meanwhile: delivered again later
        catch (Exception ex) { error = ex.Message; }

        try
        {
            var entity = broker.GetEntity(path);
            if (rejected)
            {
                broker.DeadLetter(path, token, "WebhookRejected", Cut(error!, 1000));
                lock (c) { c.Rejected++; Failed(c, error, status); }
            }
            else if (m.DeliveryCount >= entity.Options.MaxDeliveryCount)
            {
                broker.DeadLetter(path, token, "WebhookFailed", Cut($"{error} (after {m.DeliveryCount} tries)", 1000));
                lock (c) { c.Rejected++; Failed(c, error, status); }
            }
            else
            {
                if (retryAfter is { } ra) retryAfter = ra < TimeSpan.Zero ? TimeSpan.Zero : ra > TimeSpan.FromHours(1) ? TimeSpan.FromHours(1) : ra;
                else if (entity.Options.RetryDelay <= TimeSpan.Zero)
                    retryAfter = TimeSpan.FromSeconds(Math.Min(600, 5 * Math.Pow(2, Math.Min(m.DeliveryCount, 20) - 1)));
                broker.Abandon(path, token, null, retryAfter); // null: the entity's own retry back-off decides
                lock (c) { c.Retried++; Failed(c, error, status); }
            }
        }
        catch (NexusException) { /* lock expired: it comes back anyway */ }
        finally { Interlocked.Decrement(ref c.InFlight); }
    }

    private static void Failed(Counters c, string? error, int? status)
    {
        c.ConsecutiveFailures++;
        c.LastFailure = DateTimeOffset.UtcNow;
        c.LastError = error;
        c.LastStatus = status;
    }

    private static string Cut(string s, int max) => s.Length <= max ? s : s[..max] + "…";

    private static async Task<string> ReadSomeAsync(HttpResponseMessage response, CancellationToken ct)
    {
        try
        {
            var bytes = await response.Content.ReadAsByteArrayAsync(ct);
            var text = Encoding.UTF8.GetString(bytes, 0, Math.Min(bytes.Length, 300)).ReplaceLineEndings(" ").Trim();
            return bytes.Length > 300 ? text + "…" : text;
        }
        catch { return ""; }
    }

    /// <summary>The POST for one message: its body as is, its properties as headers, and the signature when there is a secret.</summary>
    internal static HttpRequestMessage BuildRequest(string path, WebhookOptions options, BrokerMessage m, DateTimeOffset? now = null)
    {
        var body = m.Body ?? [];
        var request = new HttpRequestMessage(HttpMethod.Post, options.Url) { Content = new ByteArrayContent(body) };
        request.Content.Headers.TryAddWithoutValidation("Content-Type", string.IsNullOrEmpty(m.ContentType) ? "application/octet-stream" : m.ContentType);
        var h = request.Headers;
        h.TryAddWithoutValidation("X-NexusMQ-Entity", Uri.EscapeDataString(path));
        h.TryAddWithoutValidation("X-NexusMQ-Message-Id", Uri.EscapeDataString(m.MessageId));
        h.TryAddWithoutValidation("X-NexusMQ-Sequence-Number", m.SequenceNumber.ToString(CultureInfo.InvariantCulture));
        h.TryAddWithoutValidation("X-NexusMQ-Delivery-Count", m.DeliveryCount.ToString(CultureInfo.InvariantCulture));
        // Everything else in one ASCII-only JSON header (non-ASCII is \u-escaped), so Arabic subjects and properties survive.
        h.TryAddWithoutValidation("X-NexusMQ-Message", JsonSerializer.Serialize(new
        {
            entity = path, messageId = m.MessageId, sequenceNumber = m.SequenceNumber, deliveryCount = m.DeliveryCount,
            enqueuedTimeUtc = m.EnqueuedTimeUtc, subject = m.Subject, correlationId = m.CorrelationId, sessionId = m.SessionId,
            contentType = m.ContentType, properties = m.ApplicationProperties
        }));
        if (m.ApplicationProperties?.TryGetValue("traceparent", out var tp) == true) h.TryAddWithoutValidation("traceparent", tp);
        if (!string.IsNullOrEmpty(options.Secret))
            h.TryAddWithoutValidation(NexusWebhookSignature.Header, NexusWebhookSignature.Sign(options.Secret, body, now ?? DateTimeOffset.UtcNow));
        return request;
    }

    /// <summary>Every webhook in the topology, with how it is doing here.</summary>
    public List<NexusWebhookReport> GetStatus()
    {
        var broker = _node.CurrentBroker;
        var list = new List<NexusWebhookReport>();
        if (broker is null) return list;
        var t = broker.GetTopology();
        var stats = broker.GetStats().ToDictionary(s => s.Path, StringComparer.OrdinalIgnoreCase);
        IEnumerable<(string Path, QueueOptions Options)> all = t.Queues.Select(q => (q.Name, q.Options))
            .Concat(t.Topics.SelectMany(x => x.Subscriptions.Select(s => (Broker.SubscriptionPath(x.Name, s.Name), s.Options))));
        foreach (var (path, o) in all)
        {
            if (o.Webhook is not { } w) continue;
            var c = _counters.GetOrAdd(path, _ => new Counters());
            lock (c)
            {
                var waiting = stats.TryGetValue(path, out var s) ? s.Active : 0;
                var state = o.Status is EntityStatus.ReceiveDisabled or EntityStatus.Disabled ? "paused"
                    : c.ConsecutiveFailures > 0 && (c.LastSuccess is null || c.LastFailure > c.LastSuccess) ? "failing"
                    : c.InFlight > 0 || waiting > 0 ? "delivering" : "idle";
                list.Add(new NexusWebhookReport
                {
                    Entity = path, Url = Broker.RedactUrl(w.Url), Signed = !string.IsNullOrEmpty(w.Secret), MaxConcurrency = w.MaxConcurrency,
                    TimeoutSeconds = w.Timeout.TotalSeconds, State = state, Delivered = c.Delivered, Retried = c.Retried, Rejected = c.Rejected,
                    InFlight = c.InFlight, ConsecutiveFailures = c.ConsecutiveFailures, LastSuccessUtc = c.LastSuccess,
                    LastFailureUtc = c.LastFailure, LastError = c.LastError, LastStatusCode = c.LastStatus
                });
            }
        }
        return list;
    }

    /// <summary>Prometheus lines: deliveries by result, in flight, consecutive failures and the last success, per webhook.</summary>
    public string RenderMetrics()
    {
        var status = GetStatus();
        if (status.Count == 0) return "";
        var sb = new StringBuilder();
        static string L(string e) => e.Replace("\\", "\\\\").Replace("\"", "\\\"");
        sb.Append("# HELP nexusmq_webhook_deliveries_total Webhook requests by result: ok (2xx), retry (will be tried again), rejected (dead-lettered).\n");
        sb.Append("# TYPE nexusmq_webhook_deliveries_total counter\n");
        foreach (var s in status)
        {
            sb.Append($"nexusmq_webhook_deliveries_total{{entity=\"{L(s.Entity)}\",result=\"ok\"}} {s.Delivered}\n");
            sb.Append($"nexusmq_webhook_deliveries_total{{entity=\"{L(s.Entity)}\",result=\"retry\"}} {s.Retried}\n");
            sb.Append($"nexusmq_webhook_deliveries_total{{entity=\"{L(s.Entity)}\",result=\"rejected\"}} {s.Rejected}\n");
        }
        sb.Append("# HELP nexusmq_webhook_in_flight Webhook requests waiting for an answer.\n# TYPE nexusmq_webhook_in_flight gauge\n");
        foreach (var s in status) sb.Append($"nexusmq_webhook_in_flight{{entity=\"{L(s.Entity)}\"}} {s.InFlight}\n");
        sb.Append("# HELP nexusmq_webhook_consecutive_failures Webhook requests that failed since the last success.\n# TYPE nexusmq_webhook_consecutive_failures gauge\n");
        foreach (var s in status) sb.Append($"nexusmq_webhook_consecutive_failures{{entity=\"{L(s.Entity)}\"}} {s.ConsecutiveFailures}\n");
        sb.Append("# HELP nexusmq_webhook_last_success_timestamp_seconds When a webhook request last succeeded (Unix time; 0 = not yet).\n# TYPE nexusmq_webhook_last_success_timestamp_seconds gauge\n");
        foreach (var s in status) sb.Append($"nexusmq_webhook_last_success_timestamp_seconds{{entity=\"{L(s.Entity)}\"}} {s.LastSuccessUtc?.ToUnixTimeSeconds() ?? 0}\n");
        return sb.ToString();
    }

    public override void Dispose()
    {
        _http.Dispose();
        base.Dispose();
    }
}
