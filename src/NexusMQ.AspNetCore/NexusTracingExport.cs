using System.Collections.Concurrent;
using Microsoft.AspNetCore.Builder;
using System.Diagnostics;
using System.Globalization;
using System.Net.Http.Headers;
using System.Text;
using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using NexusMQ.Client;
using NexusMQ.Core;

namespace NexusMQ.AspNetCore;

/// <summary>Spans the broker records (<see cref="ActivitySource"/> <c>"NexusMQ.Server"</c>).</summary>
public static class NexusServerTracing
{
    internal static readonly ActivitySource Source = new(NexusTracing.ServerSourceName,
        typeof(NexusServerTracing).Assembly.GetName().Version?.ToString(3));

    private static bool Parent(IReadOnlyDictionary<string, string>? props, out ActivityContext ctx)
    {
        ctx = default;
        if (props is null) return false;
        var tp = props.GetValueOrDefault(NexusTracing.TraceParentProperty) ?? props.GetValueOrDefault(NexusTracing.DiagnosticIdProperty);
        return tp is not null && ActivityContext.TryParse(tp, props.GetValueOrDefault(NexusTracing.TraceStateProperty), true, out ctx);
    }

    /// <summary>
    /// <c>publish {entity}</c> around storing a send: a child of the HTTP request (when that is traced), otherwise of the first
    /// message's trace, linked to every message's trace. Null when nobody listens or nothing is traced.
    /// </summary>
    internal static Activity? StartPublish(string entity, IReadOnlyList<OutgoingMessage> messages)
    {
        if (!Source.HasListeners()) return null;
        var links = new List<ActivityLink>();
        foreach (var m in messages)
            if (Parent(m.ApplicationProperties, out var c) && !links.Any(l => l.Context.TraceId == c.TraceId && l.Context.SpanId == c.SpanId))
                links.Add(new ActivityLink(c));
        var request = Activity.Current is { Recorded: true } current ? current : null;
        if (links.Count == 0 && request is null) return null; // an untraced send stays untraced
        var parent = request?.Context ?? links[0].Context;
        var a = Source.StartActivity($"publish {entity}", ActivityKind.Internal, parent, links: links.Take(32));
        if (a is null) return null;
        a.SetTag("messaging.system", "nexusmq");
        a.SetTag("messaging.operation.type", "publish");
        a.SetTag("messaging.destination.name", entity);
        a.SetTag("messaging.batch.message_count", messages.Count);
        return a;
    }

    /// <summary>A short <c>deliver {entity}</c> span when a traced message is handed to a consumer (pull or push).</summary>
    internal static void Delivered(string entity, ReceivedMessage r, string how)
    {
        if (!Source.HasListeners() || !Parent(r.Message.ApplicationProperties, out var parent)) return;
        using var a = Source.StartActivity($"deliver {entity}", ActivityKind.Internal, parent);
        if (a is null) return;
        a.SetTag("messaging.system", "nexusmq");
        a.SetTag("messaging.operation.type", "deliver");
        a.SetTag("messaging.destination.name", entity);
        a.SetTag("messaging.message.id", r.Message.MessageId);
        a.SetTag("messaging.nexusmq.sequence_number", r.Message.SequenceNumber);
        a.SetTag("messaging.nexusmq.delivery_count", r.Message.DeliveryCount);
        a.SetTag("messaging.nexusmq.delivery", how);
    }
}

/// <summary>Where and what to export (<c>NexusMQ:Tracing</c> on a server, or <c>AddNexusMQTracing</c> in an app).</summary>
public sealed class NexusTracingOptions
{
    /// <summary>
    /// OTLP/HTTP endpoint, e.g. <c>http://jaeger:4318</c> (spans go to <c>{endpoint}/v1/traces</c> as OTLP JSON). Falls back to the
    /// standard <c>OTEL_EXPORTER_OTLP_TRACES_ENDPOINT</c> / <c>OTEL_EXPORTER_OTLP_ENDPOINT</c> variables. Empty: no export.
    /// </summary>
    public string? OtlpEndpoint { get; set; }
    /// <summary>Service name in the traces (default: <c>OTEL_SERVICE_NAME</c>, else "nexusmq").</summary>
    public string? ServiceName { get; set; }
    /// <summary>Activity sources to export. Default: NexusMQ.Server, NexusMQ.Client and ASP.NET Core requests.</summary>
    public List<string> Sources { get; set; } = [NexusTracing.ServerSourceName, NexusTracing.ClientSourceName, "Microsoft.AspNetCore"];
    /// <summary>
    /// Also record requests that arrive without a trace context (an app's own incoming requests). Off on the broker server,
    /// where only requests from traced clients are worth a span (not health checks, metric scrapes or server-to-server calls).
    /// </summary>
    public bool RecordUntracedRequests { get; set; } = true;
    /// <summary>Extra headers for the collector, e.g. an API key.</summary>
    public Dictionary<string, string> Headers { get; set; } = new();
}

/// <summary>
/// A small OTLP/HTTP (JSON) span exporter with no package dependencies: listens to the configured activity sources, batches
/// finished activities and posts them to <c>{OtlpEndpoint}/v1/traces</c> every 2 seconds. Jaeger, Grafana Tempo and the
/// OpenTelemetry Collector accept it. Apps that already use the OpenTelemetry SDK do not need it: add the sources there.
/// </summary>
public sealed class NexusOtlpExporter : BackgroundService
{
    private const int MaxQueued = 20_000, MaxBatch = 1_000;
    private readonly NexusTracingOptions _opts;
    private readonly ILogger<NexusOtlpExporter> _log;
    private readonly ConcurrentQueue<Activity> _queue = new();
    private readonly HttpClient _http;
    private readonly Uri? _url;
    private readonly string _service;
    private readonly string? _instance;
    private ActivityListener? _listener;
    private int _queued;
    private long _exported, _dropped, _failed;

    public NexusOtlpExporter(IOptions<NexusTracingOptions> options, ILogger<NexusOtlpExporter> log, string? instanceId = null)
    {
        _opts = options.Value;
        _log = log;
        _instance = instanceId;
        var endpoint = _opts.OtlpEndpoint;
        if (string.IsNullOrWhiteSpace(endpoint))
        {
            var traces = Environment.GetEnvironmentVariable("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT");
            if (!string.IsNullOrWhiteSpace(traces)) _url = new Uri(traces);
            else endpoint = Environment.GetEnvironmentVariable("OTEL_EXPORTER_OTLP_ENDPOINT");
        }
        if (_url is null && !string.IsNullOrWhiteSpace(endpoint)) _url = new Uri(endpoint.TrimEnd('/') + "/v1/traces");
        _service = _opts.ServiceName ?? Environment.GetEnvironmentVariable("OTEL_SERVICE_NAME") ?? "nexusmq";
        _http = new HttpClient(NexusConnect.CreateHandler(false, TimeSpan.FromSeconds(3))) { Timeout = TimeSpan.FromSeconds(10) };
        foreach (var (k, v) in _opts.Headers) _http.DefaultRequestHeaders.TryAddWithoutValidation(k, v);
    }

    public bool Enabled => _url is not null;
    /// <summary>Spans sent, dropped (queue full) and failed (collector unreachable) since start.</summary>
    public (long Exported, long Dropped, long Failed) Counts => (Interlocked.Read(ref _exported), Interlocked.Read(ref _dropped), Interlocked.Read(ref _failed));

    public override Task StartAsync(CancellationToken ct)
    {
        if (!Enabled) return Task.CompletedTask;
        var sources = new HashSet<string>(_opts.Sources, StringComparer.Ordinal);
        _listener = new ActivityListener
        {
            ShouldListenTo = s => sources.Contains(s.Name),
            Sample = (ref ActivityCreationOptions<ActivityContext> o) =>
                o.Source.Name == "Microsoft.AspNetCore" && !_opts.RecordUntracedRequests && o.Parent.TraceId == default
                    ? ActivitySamplingResult.None
                    : o.Parent.TraceId != default && o.Parent.IsRemote && (o.Parent.TraceFlags & ActivityTraceFlags.Recorded) == 0
                        ? ActivitySamplingResult.PropagationData // the caller chose not to record this trace
                        : ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = a =>
            {
                if (!a.Recorded) return;
                if (Interlocked.Increment(ref _queued) > MaxQueued) { Interlocked.Decrement(ref _queued); Interlocked.Increment(ref _dropped); return; }
                _queue.Enqueue(a);
            }
        };
        ActivitySource.AddActivityListener(_listener);
        _log.LogInformation("Exporting traces ({Sources}) to {Url} as service {Service}", string.Join(", ", sources), _url, _service);
        return base.StartAsync(ct);
    }

    protected override async Task ExecuteAsync(CancellationToken stop)
    {
        if (!Enabled) return;
        using var timer = new PeriodicTimer(TimeSpan.FromSeconds(2));
        try { while (await timer.WaitForNextTickAsync(stop)) await FlushAsync(stop); }
        catch (OperationCanceledException) { }
    }

    public override async Task StopAsync(CancellationToken ct)
    {
        await base.StopAsync(ct);
        _listener?.Dispose();
        if (Enabled) await FlushAsync(ct);
    }

    /// <summary>Send everything queued now.</summary>
    public async Task FlushAsync(CancellationToken ct = default)
    {
        while (!_queue.IsEmpty)
        {
            var batch = new List<Activity>(Math.Min(MaxBatch, _queued));
            while (batch.Count < MaxBatch && _queue.TryDequeue(out var a)) batch.Add(a);
            Interlocked.Add(ref _queued, -batch.Count);
            if (batch.Count == 0) return;
            try
            {
                using var content = new ByteArrayContent(Serialize(batch));
                content.Headers.ContentType = new MediaTypeHeaderValue("application/json");
                using var resp = await _http.PostAsync(_url, content, ct);
                if (!resp.IsSuccessStatusCode) throw new HttpRequestException($"{(int)resp.StatusCode} {resp.ReasonPhrase}");
                Interlocked.Add(ref _exported, batch.Count);
            }
            catch (Exception ex) when (ex is HttpRequestException or TaskCanceledException && !ct.IsCancellationRequested)
            {
                if (Interlocked.Add(ref _failed, batch.Count) == batch.Count) // log the first failure, not every one
                    _log.LogWarning("Could not send {Count} spans to {Url}: {Error}", batch.Count, _url, ex.Message);
                return;
            }
        }
    }

    /// <summary>OTLP/JSON <c>ExportTraceServiceRequest</c> (ids as hex, times as nanosecond strings).</summary>
    internal byte[] Serialize(IReadOnlyList<Activity> spans)
    {
        using var ms = new MemoryStream();
        using (var w = new Utf8JsonWriter(ms))
        {
            w.WriteStartObject();
            w.WriteStartArray("resourceSpans");
            w.WriteStartObject();
            w.WriteStartObject("resource");
            w.WriteStartArray("attributes");
            Attr(w, "service.name", _service);
            if (_instance is not null) Attr(w, "service.instance.id", _instance);
            Attr(w, "telemetry.sdk.name", "nexusmq");
            w.WriteEndArray();
            w.WriteEndObject();
            w.WriteStartArray("scopeSpans");
            foreach (var scope in spans.GroupBy(s => (s.Source.Name, s.Source.Version)))
            {
                w.WriteStartObject();
                w.WriteStartObject("scope");
                w.WriteString("name", scope.Key.Name);
                if (scope.Key.Version is not null) w.WriteString("version", scope.Key.Version);
                w.WriteEndObject();
                w.WriteStartArray("spans");
                foreach (var a in scope) Span(w, a);
                w.WriteEndArray();
                w.WriteEndObject();
            }
            w.WriteEndArray();
            w.WriteEndObject();
            w.WriteEndArray();
            w.WriteEndObject();
        }
        return ms.ToArray();
    }

    private static void Span(Utf8JsonWriter w, Activity a)
    {
        w.WriteStartObject();
        w.WriteString("traceId", a.TraceId.ToHexString());
        w.WriteString("spanId", a.SpanId.ToHexString());
        if (a.ParentSpanId != default) w.WriteString("parentSpanId", a.ParentSpanId.ToHexString());
        if (!string.IsNullOrEmpty(a.TraceStateString)) w.WriteString("traceState", a.TraceStateString);
        w.WriteString("name", a.DisplayName);
        w.WriteNumber("kind", a.Kind switch
        {
            ActivityKind.Server => 2, ActivityKind.Client => 3, ActivityKind.Producer => 4, ActivityKind.Consumer => 5, _ => 1
        });
        w.WriteString("startTimeUnixNano", Nanos(a.StartTimeUtc));
        w.WriteString("endTimeUnixNano", Nanos(a.StartTimeUtc + a.Duration));
        w.WriteStartArray("attributes");
        foreach (var (k, v) in a.TagObjects) Attr(w, k, v);
        w.WriteEndArray();
        if (a.Events.Any())
        {
            w.WriteStartArray("events");
            foreach (var e in a.Events)
            {
                w.WriteStartObject();
                w.WriteString("name", e.Name);
                w.WriteString("timeUnixNano", Nanos(e.Timestamp.UtcDateTime));
                w.WriteStartArray("attributes");
                foreach (var (k, v) in e.Tags) Attr(w, k, v);
                w.WriteEndArray();
                w.WriteEndObject();
            }
            w.WriteEndArray();
        }
        if (a.Links.Any())
        {
            w.WriteStartArray("links");
            foreach (var l in a.Links)
            {
                w.WriteStartObject();
                w.WriteString("traceId", l.Context.TraceId.ToHexString());
                w.WriteString("spanId", l.Context.SpanId.ToHexString());
                w.WriteEndObject();
            }
            w.WriteEndArray();
        }
        if (a.Status != ActivityStatusCode.Unset)
        {
            w.WriteStartObject("status");
            w.WriteNumber("code", a.Status == ActivityStatusCode.Ok ? 1 : 2);
            if (a.StatusDescription is not null) w.WriteString("message", a.StatusDescription);
            w.WriteEndObject();
        }
        w.WriteEndObject();
    }

    private static string Nanos(DateTime utc) =>
        ((utc.Ticks - DateTime.UnixEpoch.Ticks) * 100L).ToString(CultureInfo.InvariantCulture);

    private static void Attr(Utf8JsonWriter w, string key, object? value)
    {
        if (value is null) return;
        w.WriteStartObject();
        w.WriteString("key", key);
        w.WriteStartObject("value");
        switch (value)
        {
            case bool b: w.WriteBoolean("boolValue", b); break;
            case int or long or short or byte or uint:
                w.WriteString("intValue", Convert.ToInt64(value, CultureInfo.InvariantCulture).ToString(CultureInfo.InvariantCulture)); break;
            case double or float or decimal: w.WriteNumber("doubleValue", Convert.ToDouble(value, CultureInfo.InvariantCulture)); break;
            default: w.WriteString("stringValue", Convert.ToString(value, CultureInfo.InvariantCulture)); break;
        }
        w.WriteEndObject();
        w.WriteEndObject();
    }

    public override void Dispose()
    {
        _listener?.Dispose();
        _http.Dispose();
        base.Dispose();
    }
}

public static class NexusTracingExtensions
{
    /// <summary>
    /// Export this app's NexusMQ traces (sends, handlers, incoming requests) to an OTLP endpoint such as Jaeger, with no
    /// OpenTelemetry packages. If the app already uses the OpenTelemetry SDK, add <c>.AddSource("NexusMQ.Client")</c> there instead.
    /// </summary>
    public static IServiceCollection AddNexusMQTracing(this IServiceCollection services, Action<NexusTracingOptions>? configure = null)
    {
        if (configure is not null) services.Configure(configure);
        services.AddHostedService<NexusOtlpExporter>();
        services.AddTransient<Microsoft.AspNetCore.Hosting.IStartupFilter, NexusRequestNamingFilter>();
        return services;
    }
}

/// <summary>Names traced incoming requests after their route ("POST /orders") and records the status code.</summary>
internal sealed class NexusRequestNamingFilter : Microsoft.AspNetCore.Hosting.IStartupFilter
{
    public Action<Microsoft.AspNetCore.Builder.IApplicationBuilder> Configure(Action<Microsoft.AspNetCore.Builder.IApplicationBuilder> next) => app =>
    {
        app.Use(async (http, nextMiddleware) =>
        {
            var request = Activity.Current is { Recorded: true, Source.Name: "Microsoft.AspNetCore" } a ? a : null;
            try { await nextMiddleware(); }
            finally
            {
                if (request is not null)
                {
                    var route = (Microsoft.AspNetCore.Http.EndpointHttpContextExtensions.GetEndpoint(http) as Microsoft.AspNetCore.Routing.RouteEndpoint)?.RoutePattern.RawText;
                    request.DisplayName = $"{http.Request.Method} {route ?? http.Request.Path.Value}";
                    request.SetTag("http.request.method", http.Request.Method);
                    if (route is not null) request.SetTag("http.route", route);
                    request.SetTag("url.path", http.Request.Path.Value);
                    request.SetTag("http.response.status_code", http.Response.StatusCode);
                    if (http.Response.StatusCode >= 500) request.SetStatus(ActivityStatusCode.Error);
                }
            }
        });
        next(app);
    };
}
