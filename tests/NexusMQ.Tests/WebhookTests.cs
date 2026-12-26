using System.Text;
using NexusMQ.AspNetCore;
using NexusMQ.Client;
using NexusMQ.Core;
using NexusMQ.Core.Persistence;

namespace NexusMQ.Tests;

/// <summary>Webhook settings, request format, signatures and redaction.</summary>
public class WebhookTests
{
    private static readonly DateTimeOffset T = new(2026, 12, 26, 12, 0, 0, TimeSpan.Zero);

    [Fact]
    public void Signatures_verify_only_with_the_right_secret_body_and_time()
    {
        var body = Encoding.UTF8.GetBytes("{\"id\":1}");
        var header = NexusWebhookSignature.Sign("s3cret", body, T);
        Assert.StartsWith($"t={T.ToUnixTimeSeconds()},v1=", header);
        Assert.True(NexusWebhookSignature.Verify("s3cret", header, body, now: T.AddMinutes(4)));
        Assert.False(NexusWebhookSignature.Verify("other", header, body, now: T));
        Assert.False(NexusWebhookSignature.Verify("s3cret", header, Encoding.UTF8.GetBytes("{\"id\":2}"), now: T));
        Assert.False(NexusWebhookSignature.Verify("s3cret", header, body, now: T.AddMinutes(6)));            // too old: a replay
        Assert.True(NexusWebhookSignature.Verify("s3cret", header, body, TimeSpan.FromHours(1), T.AddMinutes(30)));
        Assert.True(NexusWebhookSignature.Verify("s3cret", $"t={T.ToUnixTimeSeconds()},v1=00ff,{header.Split(',')[1]}", body, now: T)); // any v1 may match
        foreach (var bad in new[] { null, "", "v1=abc", $"t={T.ToUnixTimeSeconds()}", "t=x,v1=zz", "garbage" })
            Assert.False(NexusWebhookSignature.Verify("s3cret", bad, body, now: T));
    }

    [Fact]
    public void The_request_carries_the_body_as_is_and_ascii_only_headers()
    {
        var m = new BrokerMessage
        {
            Body = Encoding.UTF8.GetBytes("مرحبا"), SequenceNumber = 7, DeliveryCount = 2, MessageId = "id-1", Subject = "طلب",
            ContentType = "text/plain; charset=utf-8", ApplicationProperties = new() { ["customer"] = "سارة" }
        };
        using var req = NexusWebhookDispatcher.BuildRequest("t/subscriptions/s", new WebhookOptions { Url = "https://h.example/x", Secret = "k" }, m, T);
        Assert.Equal(HttpMethod.Post, req.Method);
        Assert.Equal("مرحبا", req.Content!.ReadAsStringAsync().Result);
        Assert.Equal("text/plain; charset=utf-8", req.Content.Headers.ContentType!.ToString());
        Assert.Equal("t%2Fsubscriptions%2Fs", req.Headers.GetValues("X-NexusMQ-Entity").Single());
        Assert.Equal("2", req.Headers.GetValues("X-NexusMQ-Delivery-Count").Single());
        var meta = req.Headers.GetValues("X-NexusMQ-Message").Single();
        Assert.All(meta, ch => Assert.True(ch < 128, "headers must be ASCII"));
        Assert.Contains("\\u0637", meta);                                                // ط, escaped
        Assert.True(NexusWebhookSignature.Verify("k", req.Headers.GetValues(NexusWebhookSignature.Header).Single(), m.Body, now: T));

        using var unsigned = NexusWebhookDispatcher.BuildRequest("q", new WebhookOptions { Url = "https://h.example/x" }, new BrokerMessage { Body = [1] }, T);
        Assert.False(unsigned.Headers.Contains(NexusWebhookSignature.Header));
        Assert.Equal("application/octet-stream", unsigned.Content!.Headers.ContentType!.ToString());
    }

    [Fact]
    public void Settings_are_checked_kept_on_redeclare_and_on_restart_and_hidden_from_monitoring()
    {
        var dir = Path.Combine(Path.GetTempPath(), "nexusmq-hook-" + Guid.NewGuid().ToString("N"));
        try
        {
            using (var store = new FileMessageStore(dir))
            using (var b = new Broker(store))
            {
                b.CreateQueue("q");
                b.CreateTopic("t");
                b.CreateSubscription("t", "s");
                b.SetWebhook("q", new WebhookOptions { Url = "https://hooks.example/q?token=abc", Secret = "s3cret", MaxConcurrency = 8 });
                b.SetWebhook("t/subscriptions/s", new WebhookOptions { Url = "http://svc/s" });

                b.CreateQueue("q", new QueueOptions { MaxDeliveryCount = 3 });           // an app declaring it again
                b.CreateSubscription("t", "s", new QueueOptions());
                var t = b.GetTopology();
                Assert.Equal(("s3cret", 8, 3), (t.Queues.Single().Options.Webhook!.Secret, t.Queues.Single().Options.Webhook!.MaxConcurrency, t.Queues.Single().Options.MaxDeliveryCount));
                Assert.NotNull(t.Topics.Single().Subscriptions.Single().Options.Webhook);

                var shown = Broker.RedactSecrets(t);
                Assert.Equal(("***", "https://hooks.example/q?…"), (shown.Queues.Single().Options.Webhook!.Secret, shown.Queues.Single().Options.Webhook!.Url));
                Assert.Equal("s3cret", b.GetTopology().Queues.Single().Options.Webhook!.Secret);   // the copy was redacted, not the broker

                NexusErrorCode Code(Action a) => Assert.Throws<NexusException>(a).Code;
                Assert.Equal(NexusErrorCode.BadRequest, Code(() => b.SetWebhook("q", new WebhookOptions { Url = "not a url" })));
                Assert.Equal(NexusErrorCode.BadRequest, Code(() => b.SetWebhook("q", new WebhookOptions { Url = "file:///etc/passwd" })));
                Assert.Equal(NexusErrorCode.BadRequest, Code(() => b.SetWebhook("q", new WebhookOptions { Url = "http://x", MaxConcurrency = 65 })));
                Assert.Equal(NexusErrorCode.BadRequest, Code(() => b.SetWebhook("q", new WebhookOptions { Url = "http://x", Timeout = TimeSpan.FromMilliseconds(500) })));
                Assert.Equal(NexusErrorCode.BadRequest, Code(() => b.SetWebhook("q", new WebhookOptions { Url = "http://x", Timeout = TimeSpan.FromSeconds(30) })));
                Assert.Equal(NexusErrorCode.BadRequest, Code(() => b.SetWebhook("q/$deadletter", new WebhookOptions { Url = "http://x" })));
                Assert.Equal(NexusErrorCode.EntityNotFound, Code(() => b.SetWebhook("nope", new WebhookOptions { Url = "http://x" })));
                Assert.Equal(NexusErrorCode.BadRequest, Code(() => b.CreateQueue("s", new QueueOptions { RequiresSession = true, Webhook = new() { Url = "http://x" } })));
            }
            using (var store = new FileMessageStore(dir))
            using (var b = new Broker(store))
            {
                Assert.Equal("s3cret", b.GetTopology().Queues.Single().Options.Webhook!.Secret);
                b.SetWebhook("q", null);
                Assert.Null(b.GetTopology().Queues.Single().Options.Webhook);
            }
        }
        finally { try { Directory.Delete(dir, true); } catch { } }
    }
}
