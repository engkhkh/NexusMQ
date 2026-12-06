using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text.Json;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using NexusMQ.AspNetCore;
using NexusMQ.Client;

namespace NexusMQ.Tests.Integration;

/// <summary>A trace from the sender, through the server, to the handler (W3C traceparent on messages, OTLP export).</summary>
public sealed class TracingTests : IAsyncDisposable
{
    /// <summary>A stand-in OTLP/HTTP collector that keeps every span it is sent.</summary>
    private sealed class FakeCollector : IAsyncDisposable
    {
        private readonly WebApplication _app;
        public ConcurrentBag<JsonElement> Spans { get; } = [];
        public string Url { get; }
        public FakeCollector()
        {
            var b = WebApplication.CreateSlimBuilder();
            b.WebHost.UseUrls("http://127.0.0.1:0");
            b.Logging.ClearProviders();
            _app = b.Build();
            _app.MapPost("/v1/traces", async (HttpRequest r) =>
            {
                var doc = await JsonDocument.ParseAsync(r.Body);
                foreach (var rs in doc.RootElement.GetProperty("resourceSpans").EnumerateArray())
                foreach (var ss in rs.GetProperty("scopeSpans").EnumerateArray())
                foreach (var sp in ss.GetProperty("spans").EnumerateArray())
                    Spans.Add(sp.Clone());
                return Results.Ok();
            });
            _app.StartAsync().GetAwaiter().GetResult();
            Url = _app.Urls.First();
        }
        public async Task<List<JsonElement>> WaitForAsync(Func<List<JsonElement>, bool> done, int seconds = 15)
        {
            var until = DateTime.UtcNow.AddSeconds(seconds);
            while (!done([.. Spans]) && DateTime.UtcNow < until) await Task.Delay(200);
            return [.. Spans];
        }
        public async ValueTask DisposeAsync() => await _app.DisposeAsync();
    }

    private readonly FakeCollector _collector = new();
    private readonly LiveServer _server;
    private readonly ConcurrentBag<Activity> _client = [];
    private readonly ActivityListener _listener;

    public TracingTests()
    {
        _server = LiveServer.Start(o => { o.ApiKey = "master"; o.Tracing.OtlpEndpoint = _collector.Url; o.Tracing.ServiceName = "nexusmq-test"; });
        _listener = new ActivityListener
        {
            ShouldListenTo = s => s.Name is NexusTracing.ClientSourceName or "test",
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = a => { if (a.Source.Name == NexusTracing.ClientSourceName) _client.Add(a); }
        };
        ActivitySource.AddActivityListener(_listener);
    }

    public async ValueTask DisposeAsync()
    {
        _listener.Dispose();
        await _server.DisposeAsync();
        await _collector.DisposeAsync();
    }

    private static readonly ActivitySource Test = new("test");

    private static string S(JsonElement e, string p) => e.TryGetProperty(p, out var v) ? v.GetString() ?? "" : "";

    [Fact]
    public async Task One_trace_from_the_request_through_the_server_to_the_handler()
    {
        await using var c = new NexusClient(_server.Url, "master");
        await c.Admin.CreateQueueAsync("traced");

        string traceId, sendSpan;
        using (var request = Test.StartActivity("POST /orders", ActivityKind.Server)!)
        {
            await c.CreateSender("traced").SendMessageAsync(new NexusMessage("order 1"));
            traceId = request.TraceId.ToHexString();
            sendSpan = Assert.Single(_client, a => a.DisplayName == "send traced").SpanId.ToHexString();
        }

        var handled = new TaskCompletionSource<string?>();
        await using var processor = c.CreateProcessor("traced");
        processor.ProcessMessageAsync += a => { handled.TrySetResult(Activity.Current?.TraceId.ToHexString()); return Task.CompletedTask; };
        processor.ProcessErrorAsync += _ => Task.CompletedTask;
        await processor.StartProcessingAsync();
        Assert.Equal(traceId, await handled.Task.WaitAsync(TimeSpan.FromSeconds(10))); // the handler runs inside the sender's trace

        var process = await WaitForClient("process traced");
        Assert.Equal(traceId, process.TraceId.ToHexString());
        Assert.Equal(sendSpan, process.ParentSpanId.ToHexString());               // child of the send
        Assert.Equal(ActivityKind.Consumer, process.Kind);

        // The server exported its part of the same trace: the HTTP request (the client sent traceparent), publish and deliver.
        var spans = await _collector.WaitForAsync(s => s.Any(x => S(x, "name") == "publish traced") && s.Any(x => S(x, "name") == "deliver traced"));
        var publish = Assert.Single(spans, x => S(x, "name") == "publish traced");
        var deliver = Assert.Single(spans, x => S(x, "name") == "deliver traced");
        Assert.Equal(traceId, S(publish, "traceId"));
        Assert.Equal(traceId, S(deliver, "traceId"));
        Assert.Equal(sendSpan, S(deliver, "parentSpanId"));                         // delivered in the message's trace
        var httpSend = Assert.Single(spans, x => S(x, "spanId") == S(publish, "parentSpanId"));
        Assert.Equal(traceId, S(httpSend, "traceId"));                              // POST /api/send, from the client's traceparent header
        Assert.Equal("POST /api/send/{**path}", S(httpSend, "name"));
        Assert.Equal(2, httpSend.GetProperty("kind").GetInt32());                   // SERVER
        Assert.Contains(publish.GetProperty("attributes").EnumerateArray(),
            a => S(a, "key") == "messaging.destination.name" && a.GetProperty("value").GetProperty("stringValue").GetString() == "traced");
    }

    [Fact]
    public async Task Untraced_traffic_makes_no_server_spans_and_messages_keep_their_own_traceparent()
    {
        await using var c = new NexusClient(_server.Url, "master");
        await c.Admin.CreateQueueAsync("plain");
        _listener.Dispose(); // nobody listens in this process: no client activity
        Activity.Current = null; // and no ambient trace (an app request that is not traced)
        await c.CreateSender("plain").SendMessageAsync(new NexusMessage("no trace"));
        var m = Assert.Single(await c.CreateReceiver("plain").PeekMessagesAsync(5));
        Assert.False(m.ApplicationProperties.ContainsKey(NexusTracing.TraceParentProperty));

        // A message that already carries a trace (e.g. forwarded on) keeps it.
        var own = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";
        using (var outer = new Activity("outer").Start())
            await c.CreateSender("plain").SendMessageAsync(new NexusMessage("forwarded") { ApplicationProperties = { [NexusTracing.TraceParentProperty] = own } });
        var kept = (await c.CreateReceiver("plain").PeekMessagesAsync(5)).Single(x => x.BodyAsString == "forwarded");
        Assert.Equal(own, kept.ApplicationProperties[NexusTracing.TraceParentProperty]);

        await new HttpClient().GetStringAsync(_server.Url + "/api/health");
        await Task.Delay(2500); // one export period
        Assert.DoesNotContain(_collector.Spans, x => S(x, "traceId") != "0af7651916cd43dd8448eb211c80319c");
    }

    [Fact]
    public void Otlp_json_has_hex_ids_kinds_and_typed_attributes()
    {
        var exporter = new NexusOtlpExporter(Options.Create(new NexusTracingOptions { OtlpEndpoint = "http://unused:4318", ServiceName = "svc" }),
            NullLogger<NexusOtlpExporter>.Instance, "n1");
        using var src = new ActivitySource("otlp-test");
        using var l = new ActivityListener { ShouldListenTo = s => s.Name == "otlp-test", Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded };
        ActivitySource.AddActivityListener(l);
        var a = src.StartActivity("work", ActivityKind.Consumer)!;
        a.SetTag("count", 3); a.SetTag("ok", true); a.SetTag("name", "x"); a.SetTag("ratio", 0.5);
        a.SetStatus(ActivityStatusCode.Error, "boom");
        a.Stop();
        using var doc = JsonDocument.Parse(exporter.Serialize([a]));
        var rs = doc.RootElement.GetProperty("resourceSpans")[0];
        Assert.Contains(rs.GetProperty("resource").GetProperty("attributes").EnumerateArray(), x => S(x, "key") == "service.instance.id");
        var span = rs.GetProperty("scopeSpans")[0].GetProperty("spans")[0];
        Assert.Equal(a.TraceId.ToHexString(), S(span, "traceId"));
        Assert.Equal(32, S(span, "traceId").Length);
        Assert.Equal(5, span.GetProperty("kind").GetInt32());
        Assert.Equal(2, span.GetProperty("status").GetProperty("code").GetInt32());
        var attrs = span.GetProperty("attributes").EnumerateArray().ToDictionary(x => S(x, "key"), x => x.GetProperty("value"));
        Assert.Equal("3", attrs["count"].GetProperty("intValue").GetString());
        Assert.True(attrs["ok"].GetProperty("boolValue").GetBoolean());
        Assert.Equal(0.5, attrs["ratio"].GetProperty("doubleValue").GetDouble());
        Assert.True(long.Parse(S(span, "endTimeUnixNano")) >= long.Parse(S(span, "startTimeUnixNano")));
    }

    private async Task<Activity> WaitForClient(string name)
    {
        var until = DateTime.UtcNow.AddSeconds(10);
        while (DateTime.UtcNow < until)
        {
            var a = _client.FirstOrDefault(x => x.DisplayName == name);
            if (a is not null) return a;
            await Task.Delay(50);
        }
        throw new TimeoutException(name);
    }
}
