using System.Collections.Concurrent;
using System.Text;
using System.Text.Json;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.Logging;
using NexusMQ.Client;

namespace NexusMQ.Tests.Integration;

/// <summary>A small HTTP endpoint that records what NexusMQ POSTs and answers what the test says.</summary>
public sealed class HookReceiver : IAsyncDisposable
{
    private readonly WebApplication _app;
    public string Url { get; }
    public ConcurrentQueue<(byte[] Body, IHeaderDictionary Headers, DateTime At)> Requests { get; } = new();
    /// <summary>(request number from 1, headers) → status code and optional Retry-After seconds.</summary>
    public Func<int, IHeaderDictionary, (int Status, int? RetryAfter)> Answer { get; set; } = (_, _) => (200, null);
    public TimeSpan Delay { get; set; }
    /// <summary>The most requests that were being answered at the same moment.</summary>
    public int MaxConcurrent => _maxConcurrent;
    private int _count, _concurrent, _maxConcurrent;

    private HookReceiver(WebApplication app, string url) { _app = app; Url = url; }

    public static async Task<HookReceiver> StartAsync()
    {
        var b = WebApplication.CreateSlimBuilder();
        b.WebHost.UseUrls("http://127.0.0.1:0");
        b.Logging.ClearProviders();
        var app = b.Build();
        HookReceiver? me = null;
        app.MapPost("/hook/{**rest}", async (HttpContext ctx) =>
        {
            using var ms = new MemoryStream();
            await ctx.Request.Body.CopyToAsync(ms);
            var n = Interlocked.Increment(ref me!._count);
            var headers = new HeaderDictionary();                 // a copy: Kestrel reuses the request's own after it ends
            foreach (var (k, v) in ctx.Request.Headers) headers[k] = v;
            me.Requests.Enqueue((ms.ToArray(), headers, DateTime.UtcNow));
            var now = Interlocked.Increment(ref me._concurrent);
            int seen;
            while (now > (seen = me._maxConcurrent) && Interlocked.CompareExchange(ref me._maxConcurrent, now, seen) != seen) { }
            try { if (me.Delay > TimeSpan.Zero) await Task.Delay(me.Delay); }
            finally { Interlocked.Decrement(ref me._concurrent); }
            var (status, retry) = me.Answer(n, ctx.Request.Headers);
            if (retry is { } r) ctx.Response.Headers.RetryAfter = r.ToString();
            ctx.Response.StatusCode = status;
            if (status >= 400) await ctx.Response.WriteAsync($"answer {status} for request {n}");
        });
        await app.StartAsync();
        var url = app.Urls.First();
        me = new HookReceiver(app, url);
        return me;
    }

    public async Task WaitFor(Func<bool> condition, int seconds = 15)
    {
        var until = DateTime.UtcNow.AddSeconds(seconds);
        while (!condition() && DateTime.UtcNow < until) await Task.Delay(50);
        Assert.True(condition(), $"timed out; {Requests.Count} request(s) so far");
    }

    public ValueTask DisposeAsync() => _app.DisposeAsync();
}

/// <summary>Webhook delivery against a real server and a real HTTP endpoint.</summary>
public sealed class WebhookLiveTests : IAsyncDisposable
{
    private readonly LiveServer _server = LiveServer.Start(o => o.ApiKey = "master");
    public ValueTask DisposeAsync() => _server.DisposeAsync();

    [Fact]
    public async Task Delivers_each_message_signed_with_its_properties_and_completes_it()
    {
        await using var hook = await HookReceiver.StartAsync();
        await using var c = new NexusClient(_server.Url, "master");
        await c.Admin.CreateQueueAsync("orders");
        await c.Admin.SetWebhookAsync("orders", new NexusWebhookOptions { Url = hook.Url + "/hook/orders?token=abc", Secret = "s3cret" });

        await c.CreateSender("orders").SendMessageAsync(new NexusMessage("{\"id\":1}")
        {
            ContentType = "application/json", Subject = "طلب جديد", ApplicationProperties = { ["customer"] = "سارة", ["traceparent"] = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01" }
        });
        await hook.WaitFor(() => hook.Requests.Count == 1);
        var (body, headers, _) = hook.Requests.Single();
        Assert.Equal("{\"id\":1}", Encoding.UTF8.GetString(body));
        Assert.Equal("application/json", headers.ContentType.ToString());
        Assert.True(NexusWebhookSignature.Verify("s3cret", headers[NexusWebhookSignature.Header], body));
        Assert.False(NexusWebhookSignature.Verify("wrong", headers[NexusWebhookSignature.Header], body));
        Assert.Equal("orders", headers["X-NexusMQ-Entity"].ToString());
        Assert.Equal("1", headers["X-NexusMQ-Delivery-Count"].ToString());
        Assert.Equal("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01", headers["traceparent"].ToString());
        using var meta = JsonDocument.Parse(headers["X-NexusMQ-Message"].ToString());
        Assert.Equal("طلب جديد", meta.RootElement.GetProperty("subject").GetString());
        Assert.Equal("سارة", meta.RootElement.GetProperty("properties").GetProperty("customer").GetString());

        await WaitUntil(async () => (await c.Admin.GetStatsAsync()).Single(s => s.Path == "orders") is { Active: 0, Locked: 0 });
        var status = Assert.Single(await c.Admin.GetWebhooksAsync());
        Assert.Equal(("orders", 1L, 0L, true), (status.Entity, status.Delivered, status.Retried, status.Signed));
        Assert.EndsWith("/hook/orders?…", status.Url);                               // the token in the query is hidden
        var topology = (await c.Admin.GetTopologyAsync()).ToString();
        Assert.DoesNotContain("s3cret", topology);
        Assert.DoesNotContain("token=abc", topology);
        Assert.Contains("nexusmq_webhook_deliveries_total{entity=\"orders\",result=\"ok\"} 1", await c.Admin.GetMetricsTextAsync());
        var consumer = Assert.Single((await c.Admin.GetConsumersAsync("orders")).Consumers);      // listed as the entity's consumer
        Assert.Equal(("(webhook)", "push"), (consumer.Key, consumer.Kind));
        Assert.StartsWith("webhook http://127.0.0.1:", consumer.Client);
    }

    [Fact]
    public async Task Retries_with_back_off_and_honours_retry_after_then_succeeds()
    {
        await using var hook = await HookReceiver.StartAsync();
        hook.Answer = (n, _) => n switch { 1 => (503, null), 2 => (429, 1), _ => (200, null) };
        await using var c = new NexusClient(_server.Url, "master");
        await c.Admin.CreateQueueAsync("jobs", new NexusQueueOptions { RetryDelay = TimeSpan.FromMilliseconds(500), RetryBackoff = NexusRetryBackoff.Fixed });
        await c.Admin.SetWebhookAsync("jobs", new NexusWebhookOptions { Url = hook.Url + "/hook/jobs" });
        await c.CreateSender("jobs").SendMessageAsync(new NexusMessage("x"));

        await hook.WaitFor(() => hook.Requests.Count == 3, 20);
        var r = hook.Requests.ToArray();
        Assert.Equal(["1", "2", "3"], r.Select(x => x.Headers["X-NexusMQ-Delivery-Count"].ToString()));
        Assert.True((r[1].At - r[0].At).TotalMilliseconds >= 450, "the entity's retry delay applies");
        Assert.True((r[2].At - r[1].At).TotalMilliseconds >= 950, "Retry-After: 1 applies");
        try { await WaitUntil(async () => (await c.Admin.GetWebhooksAsync()).Single() is { Delivered: 1, Retried: 2, ConsecutiveFailures: 0, State: "idle" }); }
        catch { Console.WriteLine(JsonSerializer.Serialize((await c.Admin.GetWebhooksAsync()).Single())); throw; }
    }

    [Fact]
    public async Task A_4xx_dead_letters_at_once_and_the_last_failed_try_says_why()
    {
        await using var hook = await HookReceiver.StartAsync();
        hook.Answer = (_, h) => h["X-NexusMQ-Entity"] == "bad" ? (422, null) : (500, null);
        await using var c = new NexusClient(_server.Url, "master");
        await c.Admin.CreateQueueAsync("bad");
        await c.Admin.CreateQueueAsync("down", new NexusQueueOptions { MaxDeliveryCount = 3, RetryDelay = TimeSpan.FromMilliseconds(200) });
        await c.Admin.SetWebhookAsync("bad", new NexusWebhookOptions { Url = hook.Url + "/hook/bad" });
        await c.Admin.SetWebhookAsync("down", new NexusWebhookOptions { Url = hook.Url + "/hook/down" });
        await c.CreateSender("bad").SendMessageAsync(new NexusMessage("rejected"));
        await c.CreateSender("down").SendMessageAsync(new NexusMessage("never answered well"));

        NexusReceivedMessage? Dead(string q) => c.CreateReceiver(q + "/$deadletter").PeekMessagesAsync(1).Result.SingleOrDefault();
        await WaitUntil(() => Task.FromResult(Dead("bad") is not null && Dead("down") is not null));
        var bad = Dead("bad")!;
        Assert.Equal("WebhookRejected", bad.DeadLetterReason);
        Assert.Contains("HTTP 422", bad.DeadLetterErrorDescription);
        Assert.Contains("answer 422 for request", bad.DeadLetterErrorDescription);           // the endpoint's own words
        var down = Dead("down")!;
        Assert.Equal("WebhookFailed", down.DeadLetterReason);
        Assert.Contains("HTTP 500", down.DeadLetterErrorDescription);
        Assert.Contains("after 3 tries", down.DeadLetterErrorDescription);
        var warning = Assert.Single((await NexusDoctor.CheckAsync([_server.Url], "master")).Findings, f => f.Check == "webhook");
        Assert.Equal(DoctorSeverity.Warning, warning.Severity);
        Assert.Contains("down's webhook to", warning.Message);
        Assert.Contains("failed 3 times in a row (no success yet): HTTP 500", warning.Message);
        var states = (await c.Admin.GetWebhooksAsync()).ToDictionary(s => s.Entity);
        Assert.Equal(("failing", 422), (states["bad"].State, states["bad"].LastStatusCode));
    }

    [Fact]
    public async Task A_slow_endpoint_times_out_and_is_retried()
    {
        await using var hook = await HookReceiver.StartAsync();
        hook.Delay = TimeSpan.FromSeconds(3);
        await using var c = new NexusClient(_server.Url, "master");
        await c.Admin.CreateQueueAsync("slow", new NexusQueueOptions { RetryDelay = TimeSpan.FromMilliseconds(100) });
        await c.Admin.SetWebhookAsync("slow", new NexusWebhookOptions { Url = hook.Url + "/hook/slow", Timeout = TimeSpan.FromSeconds(1) });
        await c.CreateSender("slow").SendMessageAsync(new NexusMessage("x"));
        await WaitUntil(async () => (await c.Admin.GetWebhooksAsync()).Single().LastError?.Contains("No answer") == true);
        hook.Delay = TimeSpan.Zero;
        await WaitUntil(async () => (await c.Admin.GetWebhooksAsync()).Single().Delivered == 1, 20);
    }

    [Fact]
    public async Task Concurrency_pause_redeclare_removal_and_validation()
    {
        await using var hook = await HookReceiver.StartAsync();
        hook.Delay = TimeSpan.FromMilliseconds(300);
        await using var c = new NexusClient(_server.Url, "master");
        await c.Admin.CreateQueueAsync("bulk");
        await c.Admin.SetWebhookAsync("bulk", new NexusWebhookOptions { Url = hook.Url + "/hook/bulk", MaxConcurrency = 3 });
        await c.CreateSender("bulk").SendMessagesAsync(Enumerable.Range(0, 9).Select(i => new NexusMessage($"m{i}")));
        await hook.WaitFor(() => hook.Requests.Count >= 1);
        Assert.InRange((await c.Admin.GetWebhooksAsync()).Single().InFlight, 1, 3);
        await hook.WaitFor(() => hook.Requests.Count == 9);
        Assert.Equal(3, hook.MaxConcurrent);                                         // in parallel, never more than MaxConcurrency
        await WaitUntil(async () => (await c.Admin.GetWebhooksAsync()).Single().Delivered == 9);

        hook.Delay = TimeSpan.Zero;
        await c.Admin.PauseAsync("bulk", NexusPause.Receives);
        await c.CreateSender("bulk").SendMessageAsync(new NexusMessage("held"));
        await c.Admin.CreateQueueAsync("bulk", new NexusQueueOptions { MaxDeliveryCount = 5 });   // an app declaring it again
        await Task.Delay(1500);
        Assert.Equal(9, hook.Requests.Count);
        Assert.Equal("paused", (await c.Admin.GetWebhooksAsync()).Single().State);
        await c.Admin.ResumeAsync("bulk");
        await hook.WaitFor(() => hook.Requests.Count == 10);                          // still has its webhook

        await c.Admin.RemoveWebhookAsync("bulk");
        Assert.Empty(await c.Admin.GetWebhooksAsync());
        await c.CreateSender("bulk").SendMessageAsync(new NexusMessage("for a consumer"));
        await Task.Delay(1500);
        Assert.Equal(10, hook.Requests.Count);
        Assert.Single(await c.CreateReceiver("bulk").ReceiveMessagesAsync(1, TimeSpan.FromSeconds(2)));

        async Task<int> Status(NexusWebhookOptions o, string q = "bulk") =>
            (await Assert.ThrowsAsync<NexusClientException>(() => c.Admin.SetWebhookAsync(q, o))).StatusCode;
        Assert.Equal(400, await Status(new() { Url = "ftp://x/y" }));
        Assert.Equal(400, await Status(new() { Url = hook.Url, Timeout = TimeSpan.FromSeconds(30) }));   // not shorter than the 30 s lock
        Assert.Equal(400, await Status(new() { Url = hook.Url, MaxConcurrency = 0 }));
        await c.Admin.CreateQueueAsync("ordered", new NexusQueueOptions { RequiresSession = true });
        Assert.Equal(400, await Status(new() { Url = hook.Url }, "ordered"));
        Assert.Equal(404, await Status(new() { Url = hook.Url }, "nothing"));

        var key = await c.Admin.CreateKeyAsync("mon", NexusKeyRights.Monitor | NexusKeyRights.Listen);
        await using var mon = new NexusClient(_server.Url, key.Secret);
        Assert.Empty(await mon.Admin.GetWebhooksAsync());
        Assert.Equal(403, (await Assert.ThrowsAsync<NexusClientException>(() => mon.Admin.SetWebhookAsync("bulk", new() { Url = hook.Url }))).StatusCode);
    }

    private static async Task WaitUntil(Func<Task<bool>> condition, int seconds = 15)
    {
        var until = DateTime.UtcNow.AddSeconds(seconds);
        while (DateTime.UtcNow < until) { if (await condition()) return; await Task.Delay(100); }
        Assert.True(await condition(), "timed out");
    }
}
