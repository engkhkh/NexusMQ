# Using NexusMQ in your own project

**New to NexusMQ?** Start with [`GETTING-STARTED.md`](GETTING-STARTED.md): a web API and a console app talking through
NexusMQ, step by step from `dotnet new`. This page is the reference.

NexusMQ ships as **3 NuGet packages** (already built in the `nupkg` folder):

| Package | Add it to | What it gives you |
|---|---|---|
| `NexusMQ.Client` | Any .NET 10 app that **sends or receives** messages (console, WPF, WinForms, MAUI, API, worker) | `NexusClient`, senders, receivers, processors, sessions, admin. No other dependencies. |
| `NexusMQ.AspNetCore` | ASP.NET Core / Worker Service apps | `AddNexusMQClient`, `AddNexusMQHandler<T>` (background consumers with DI), and optionally `AddNexusMQBroker` + `MapNexusMQ` to **host the broker inside your app**. Pulls in Client and Core. |
| `NexusMQ.Core` | Only if you want the raw engine in-process with no HTTP | `Broker` class. |
| `NexusMQ.Cli` | Your machine (a .NET tool, not a library) | The `nexusmq` command: `dotnet tool install -g NexusMQ.Cli --add-source E:\projects-claude\NexusMQ\nupkg` |

You do **not** copy DLLs by hand. Packages are the clean way: Visual Studio restores them, and an updated version is a single version bump.

---

## Step 1: add the local package feed (one time)

**In Visual Studio:**
1. **Tools → Options → NuGet Package Manager → Package Sources**.
2. Click **+**. Set the Name to `NexusMQ` and the Source to `E:\projects-claude\NexusMQ\nupkg`, then click **Update** and **OK**.

**Or** put a `nuget.config` next to your own solution's `.sln` file:
```xml
<?xml version="1.0" encoding="utf-8"?>
<configuration>
  <packageSources>
    <add key="nuget.org" value="https://api.nuget.org/v3/index.json" />
    <add key="NexusMQ" value="E:\projects-claude\NexusMQ\nupkg" />
  </packageSources>
</configuration>
```

## Step 2: install the package

In Visual Studio, right-click your project → **Manage NuGet Packages** → choose the **NexusMQ** source → **Browse** → install **NexusMQ.AspNetCore** (web or worker apps) or **NexusMQ.Client** (any other app).

Or from the command line:
```powershell
dotnet add package NexusMQ.AspNetCore --source E:\projects-claude\NexusMQ\nupkg
```

---

## Option A: separate broker server (recommended for several services)

Run `NexusMQ.Server` once (F5 in this solution, or `dotnet run --project src/NexusMQ.Server`). Every app connects to it at `http://localhost:5680`.

**ASP.NET Core / Worker app** (`Program.cs`):
```csharp
using NexusMQ.AspNetCore;
using NexusMQ.Client;

builder.Services.AddNexusMQClient("http://localhost:5680");               // inject NexusClient anywhere
builder.Services.AddNexusMQHandler<OrderHandler, OrderPlaced>("orders"); // background consumer

// in a controller / endpoint
app.MapPost("/orders", async (OrderPlaced order, NexusClient nexus) =>
{
    await nexus.CreateSender("orders").SendMessageAsync(NexusMessage.FromJson(order));
    return Results.Accepted();
});

public record OrderPlaced(string OrderId, decimal Total);

public class OrderHandler(MyDbContext db) : INexusMessageHandler<OrderPlaced>   // DI works (scoped per message)
{
    public async Task HandleAsync(OrderPlaced order, ProcessMessageEventArgs args)
    {
        // ... your logic. Return = complete. Throw = retry (after the queue's RetryDelay, if set);
        // after MaxDeliveryCount → dead-letter queue.
    }
}
```

**Console / WPF / WinForms app** (package `NexusMQ.Client` only):
```csharp
await using var client = new NexusClient("http://localhost:5680");
await client.Admin.CreateQueueAsync("orders");                          // idempotent
await client.CreateSender("orders").SendMessageAsync(new NexusMessage("hello"));

var receiver = client.CreateReceiver("orders");
var msg = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(10));
if (msg is not null) await receiver.CompleteMessageAsync(msg);
```

## Option B: broker embedded in your app (single service or modular monolith)

No separate server to run. Add these lines to your ASP.NET Core `Program.cs`:
```csharp
builder.Services.AddNexusMQBroker(builder.Configuration.GetSection("NexusMQ")); // storage in ./data by default
builder.Services.AddNexusMQClient("http://localhost:5000");                       // your app's own URL
builder.Services.AddNexusMQHandler<OrderHandler, OrderPlaced>("orders");

var app = builder.Build();

var broker = app.Services.GetRequiredService<NexusMQ.Core.Broker>();     // create the topology at startup
broker.CreateQueue("orders");

app.MapNexusMQ("/api");                        // broker HTTP API
app.MapNexusMQDashboard("/nexusmq", "/api");   // dashboard
```
`samples/Sample.WebApp` is a complete working example of this option. It uses a typed handler, a topic subscription with a SQL filter, and an ordered session handler.

> **Embedded broker and the data folder:** ASP.NET watches your app's content root (to reload appsettings.json), subfolders included.
> If NexusMQ's data folder is inside it (the default `"data"` is), every message write wakes that watcher and costs a lot of CPU, and NexusMQ
> logs a warning at start-up. Fix it with either:
> - an absolute data folder outside the app, e.g. `"NexusMQ": { "DataDirectory": "C:\\NexusMQData" }`, or
> - turning reloading off: `var builder = WebApplication.CreateBuilder(["--hostBuilder:reloadConfigOnChange=false", .. args]);`

## Option C: project reference (while you're still developing NexusMQ itself)

If your app's solution and NexusMQ are both on your machine: right-click your solution → **Add → Existing Project** → `E:\projects-claude\NexusMQ\src\NexusMQ.Client\NexusMQ.Client.csproj` (and/or `NexusMQ.AspNetCore`). Then right-click your project → **Add → Project Reference**. Changes to NexusMQ show up immediately, with no repacking.

## Option D: plain DLL reference (not recommended)

Build NexusMQ in Release. In your project use **Add → Project Reference → Browse** and pick `src\NexusMQ.Client\bin\Release\net10.0\NexusMQ.Client.dll`. This works for `NexusMQ.Client` because it has no dependencies. For `NexusMQ.AspNetCore` you'd also have to reference `NexusMQ.Core.dll` and `NexusMQ.Client.dll` yourself, which is why packages are better.

---

## Updating after you change NexusMQ
1. Bump `<Version>` in `Directory.Build.props` (for example 1.8.0 → 1.9.0).
2. Run `pack.ps1` from the NexusMQ folder. It writes new `.nupkg` files into `nupkg`.
3. In your project, update the package in **Manage NuGet Packages → Updates**.

## Feature cheat sheet
```csharp
// Topic + SQL-filtered subscription (Azure Service Bus style)
await client.Admin.CreateTopicAsync("events");
await client.Admin.CreateSubscriptionAsync("events", "big-eu",
    [new NexusSubscriptionRule { SqlFilter = "region = 'eu' AND amount > 100" }]);

// Exchange routing (RabbitMQ style)
await client.Admin.CreateExchangeAsync("logs", NexusExchangeType.Topic);
await client.Admin.BindAsync("logs", "errors", "*.error");
await client.CreateSender("exchanges/logs").PublishAsync("billing.error", new NexusMessage("boom"));

// Ordered processing per key (sessions)
await client.Admin.CreateQueueAsync("shipments", new NexusQueueOptions { RequiresSession = true });
await client.CreateSender("shipments").SendMessageAsync(new NexusMessage("packed") { SessionId = "order-42" });
var processor = client.CreateSessionProcessor("shipments", new NexusSessionProcessorOptions { MaxConcurrentSessions = 8 });

// Auto-forwarding and a shared failures queue
await client.Admin.CreateQueueAsync("all-failures");
await client.Admin.CreateQueueAsync("inbox", new NexusQueueOptions { ForwardTo = "orders", ForwardDeadLetteredMessagesTo = "all-failures" });

// Rule action: tag the copy that a subscription receives
await client.Admin.CreateSubscriptionAsync("events", "eu",
    [new NexusSubscriptionRule { SqlFilter = "region = 'eu'", SqlAction = "SET priority = 'high'" }]);

// Limits and what happens when full (RabbitMQ's max-length / max-length-bytes / overflow):
await client.Admin.CreateQueueAsync("orders", new NexusQueueOptions { MaxSizeInMessages = 100_000, MaxSizeInBytes = 1L << 30 }); // refuse when full
await client.Admin.CreateQueueAsync("prices", new NexusQueueOptions { MaxSizeInMessages = 1_000, Overflow = NexusOverflowPolicy.DropOldest });
await client.Admin.CreateQueueAsync("jobs", new NexusQueueOptions { MaxSizeInBytes = 512L << 20, Overflow = NexusOverflowPolicy.DeadLetterOldest });
// RejectNew (default): the send fails with NexusClientException code "QuotaExceeded" (HTTP 429): slow down or retry later.

// Exactly one copy even when a send is retried (timeouts, failover): duplicate detection on the queue.
// Every NexusMessage gets a MessageId when created; set your own (e.g. the order number) to make re-sent business events idempotent.
await client.Admin.CreateQueueAsync("payments", new NexusQueueOptions { DuplicateDetectionWindow = TimeSpan.FromMinutes(10) });
await client.CreateSender("payments").SendMessageAsync(new NexusMessage(json) { MessageId = $"payment-{orderId}" });

// Priorities (RabbitMQ's x-max-priority): higher first, FIFO within a priority
await client.Admin.CreateQueueAsync("jobs", new NexusQueueOptions { MaxPriority = 9 });
await client.CreateSender("jobs").SendMessageAsync(new NexusMessage("rebuild index") { Priority = 1 });
await client.CreateSender("jobs").SendMessageAsync(new NexusMessage("password reset email") { Priority = 9 });  // delivered first

// Retries with back-off: a failed message waits before it comes back (default: straight back).
// Exponential: 5 s, 10 s, 20 s, 40 s ... up to MaxRetryDelay. A throwing handler or an expired lock counts as a failure.
await client.Admin.CreateQueueAsync("webhooks", new NexusQueueOptions
{
    RetryDelay = TimeSpan.FromSeconds(5), RetryBackoff = NexusRetryBackoff.Exponential,
    MaxRetryDelay = TimeSpan.FromMinutes(10), RetryJitter = true, MaxDeliveryCount = 8
});
// Or choose the delay yourself, e.g. when a service answers "429, retry after 30 s" (works on any queue; 0 = at once):
processor.ProcessMessageAsync += async args =>
{
    var response = await http.PostAsync(url, content);
    if ((int)response.StatusCode == 429) { await args.AbandonMessageAsync(TimeSpan.FromSeconds(30)); return; }
    response.EnsureSuccessStatusCode();
};
await receiver.AbandonMessageAsync(msg, TimeSpan.FromMinutes(1));   // the same with a receiver
// Waiting messages: stats.Retrying, msg.RetryAfterUtc in peek. Not for session queues (it would break the order).

// Find messages with a SQL filter, without locking them (like peek): application properties plus sys.DeliveryCount, sys.State,
// sys.EnqueuedTimeUtc, sys.DeadLetterReason, sys.Size, sys.Body ... Needs Listen. CLI: nexusmq search orders "customerId = 'C-17'" --dlq
var page = await client.CreateReceiver("orders").SearchMessagesAsync("customerId = 'C-17' AND sys.DeliveryCount > 1");
await foreach (var m in client.CreateReceiver("orders/$deadletter").SearchAllMessagesAsync("sys.Body LIKE '%timeout%'"))
    Console.WriteLine($"#{m.SequenceNumber} {m.DeadLetterReason}");

// Act on every match: dry run first, then pass its UpTo so messages arriving meanwhile are left alone. Needs Manage.
// Dead letters go back to where they failed by default; Move needs a destination otherwise; locked messages are skipped.
var dry = await client.Admin.ApplyToMatchingAsync("orders/$deadletter", "sys.DeadLetterReason = 'PaymentDeclined'", NexusBulkAction.Resend, dryRun: true);
var done = await client.Admin.ApplyToMatchingAsync("orders/$deadletter", "sys.DeadLetterReason = 'PaymentDeclined'", NexusBulkAction.Resend, upTo: dry.UpTo);
// CLI: nexusmq search orders "customerId = 'C-17'" --move --to review   |   ... --delete --yes   |   ... --dry-run

// Pause a queue while something it depends on is repaired: messages keep arriving and wait, consumers stay connected and
// continue when it is resumed. Re-declaring the queue at start-up does not resume it. Needs Manage; shown in stats and the doctor.
await client.Admin.PauseAsync("orders", NexusPause.Receives, "payment provider outage");
await client.Admin.ResumeAsync("orders");
await client.Admin.PauseAsync("orders", NexusPause.Sends);      // refuse new messages (NexusClientException "EntityDisabled", 409)
// Subscriptions pause receives only. CLI: nexusmq pause orders --receive --reason "...", nexusmq resume orders.

// Scheduled messages: what is coming (by due time), move one, deliver now, or move every match. Listing needs Listen,
// one reschedule Send (like cancelling), the bulk reschedule Manage. CLI: nexusmq scheduled reminders [reschedule <seq> --in 2h]
var coming = await sender.GetScheduledMessagesAsync();                 // Count, NextUtc, LastUtc, Messages by due time
await sender.RescheduleMessageAsync(coming.Messages[0].SequenceNumber, DateTimeOffset.UtcNow.AddHours(2));
await sender.RescheduleMessageAsync(coming.Messages[0].SequenceNumber, DateTimeOffset.UtcNow);   // deliver now
await client.Admin.RescheduleMatchingAsync("reminders", "tenant = 'acme'", shiftBy: TimeSpan.FromMinutes(-30));

// Delayed delivery, TTL, dead letters
await sender.ScheduleMessageAsync(msg, DateTimeOffset.UtcNow.AddMinutes(5));
msg.TimeToLive = TimeSpan.FromHours(1);
var dlq = client.CreateReceiver("orders/$deadletter");
await client.Admin.ResubmitDeadLettersAsync("orders");

// Dead letters grouped by reason and error ("Order 17 failed" and "Order 42 failed" are one group)
foreach (var g in await client.Admin.GetDeadLetterGroupsAsync("orders"))
    Console.WriteLine($"{g.Id} {g.Count}x {g.Reason}: {g.ErrorPattern} (since {g.FirstUtc:t})");
// After fixing the cause: send one group back. upTo leaves messages that fail after you looked; dryRun only counts.
var groups = await client.Admin.GetDeadLetterGroupsAsync("orders");
var g0 = groups[0];
var check = await client.Admin.ResendDeadLetterGroupAsync("orders", g0.Id, g0.MaxSequenceNumber, dryRun: true);
await client.Admin.ResendDeadLetterGroupAsync("orders", g0.Id, g0.MaxSequenceNumber);   // or DeleteDeadLetterGroupAsync
```

Reading groups needs **Listen** on the entity; resending or deleting a group needs **Manage** (and is audited). The CLI does the
same with `nexusmq deadletters orders` and `nexusmq deadletters orders resend <group> [--dry-run]`; the dashboard shows the groups
above the messages when you click **DLQ**. Prometheus gets `nexusmq_messages_deadlettered_by_reason_total{entity,reason}`.

## Archive and replay: process messages again later

Keep a copy of every message once it is completed, then send any of them again: after fixing a bug in a consumer, to fill a new
service, or to rebuild a read model. Set it once (Manage); apps declaring the queue later keep it:
```powershell
nexusmq archive orders set --keep 7d                         # completed messages go to orders/$archive for 7 days
nexusmq archive orders                                       # how many, from when to when
nexusmq search 'orders/$archive' "customerId = 'C-17'"       # look before replaying
nexusmq replay orders --from 2h --filter "region = 'eu'" --dry-run
nexusmq replay orders --from 2026-12-27T08:00 --until 2026-12-27T09:00 --to orders-rebuild
```
```csharp
await client.Admin.SetArchiveAsync("orders", new NexusArchiveOptions { Retention = TimeSpan.FromDays(7) });
var dry = await client.Admin.ReplayAsync("orders", from: DateTimeOffset.UtcNow.AddHours(-2), filter: "region = 'eu'", dryRun: true);
await client.Admin.ReplayAsync("orders", from: DateTimeOffset.UtcNow.AddHours(-2), filter: "region = 'eu'", upTo: dry.UpTo);
```
Replayed messages are new messages: a new `MessageId` (so duplicate detection lets them in), the original in the property
`nexusmq-original-message-id`, and `nexusmq-replayed` = `"true"`, so a handler can tell (and stay idempotent). Only completed
messages are archived; failures are in the dead-letter queue. The archive counts as `Archived` in the stats and
`nexusmq_entity_archived_messages`.

## Webhooks: deliver to a service without a NexusMQ client

The server can POST every message of a queue or subscription to an HTTP endpoint, so any service (Node, Python, a SaaS) can
consume it. Set it once (Manage key); apps declaring the queue later do not remove it:
```powershell
nexusmq webhook orders set --endpoint https://billing.example/hooks/orders --new-secret   # prints the secret once
nexusmq webhooks                                                                           # state, counts, last error
```
```csharp
await client.Admin.SetWebhookAsync("orders", new NexusWebhookOptions { Url = "https://billing.example/hooks/orders", Secret = secret, MaxConcurrency = 8 });
```
Each request carries the body as is, its content type, `X-NexusMQ-Message-Id`, `X-NexusMQ-Delivery-Count` and
`X-NexusMQ-Message` (JSON with subject, ids and properties). The endpoint answers: **2xx** = done; **4xx** (but 408/429) =
dead-lettered at once (`WebhookRejected`, with your answer); **5xx, 429, a timeout or no answer** = tried again later (your
`Retry-After`, else the queue's `RetryDelay`, else 5 s doubling to 10 min), dead-lettered (`WebhookFailed`) after the last try.
Delivery is at-least-once: make the handler safe to run twice (use `X-NexusMQ-Message-Id`).

Check the signature in the receiving service (.NET, with the `NexusMQ.Client` package):
```csharp
app.MapPost("/hooks/orders", async (HttpRequest req) =>
{
    using var ms = new MemoryStream();
    await req.Body.CopyToAsync(ms);
    if (!NexusWebhookSignature.Verify(secret, req.Headers["X-NexusMQ-Signature"], ms.ToArray())) return Results.Unauthorized();
    var order = JsonSerializer.Deserialize<OrderPlaced>(ms.ToArray());
    // ... 
    return Results.Ok();
});
```
Elsewhere: the header is `t=<unix seconds>,v1=<hex>`, where hex = HMAC-SHA256(secret, `"<t>." + raw body`); reject old `t`.
The dashboard's **Webhooks** panel, `nexusmq_webhook_*` metrics, the doctor and the `NexusMQWebhookFailing` alert show trouble.

## Push vs long-polling
Processors use WebSocket push by default. Tune them with:
```csharp
builder.Services.AddNexusMQHandler<OrderHandler, OrderPlaced>("orders", o =>
{
    o.MaxConcurrentCalls = 8;   // handlers running in parallel
    o.PrefetchCount = 32;       // messages the server may push ahead (more = faster, but they are locked while buffered)
    // o.Transport = NexusTransport.LongPolling;  // if a proxy blocks WebSockets
});
```
Message bodies travel as raw bytes in both directions (`NexusClientOptions.BinaryBodies`, on by default): sends go as a binary batch and
push delivers binary frames. Large messages are several times faster (16 KB bodies: about 3–4× to send, about 5× to consume). It works with
older servers too: a server before 1.12 refuses the binary send once and the client switches to JSON for it.

## Monitoring
- Prometheus: scrape `http://<server>/api/metrics`. In a cluster, scrape every server with `?stale=true` (followers answer from their
  own copy); `docker-compose.cluster.yml` comes with Prometheus, alert rules, Alertmanager and a Grafana cluster dashboard
  (`docs/CLUSTER.md`). Alerts also show on every NexusMQ dashboard: `await client.Admin.GetAlertsAsync(firingOnly: true)`.
- Health check of the whole deployment: `nexusmq --url <all servers> --key <key> doctor`, or from code
  `var report = await NexusDoctor.CheckAsync([urls], key);` (findings with a fix and a `docs/RUNBOOK.md` link each).
- **Who consumes what:** `nexusmq consumers [entity]` (or `await client.Admin.GetConsumersAsync()`, or the dashboard's
  **Consumers** column and panel) lists every consumer: processors and handlers (push, while connected) and receivers (pull, while
  waiting in a receive or for 2 minutes after one: `NexusMQ:ConsumerActivityWindow`), with key, client name, address, prefetch,
  messages in flight, messages delivered and last activity; then the entities whose messages wait with no consumer. Name your apps
  so they are easy to tell apart: `new NexusClientOptions { ClientName = "billing-worker" }` (default: `app@machine`). Monitor
  right needed. Prometheus: `nexusmq_entity_consumers{entity,via="push|pull"}`; alert `NexusMQNoConsumers`; the doctor reports it too.
- **How full:** stats carry `SizeBytes`, the limits, `Overflow` and `FillRatio` (0–1); `nexusmq stats` shows SIZE and FULL, the
  dashboard a **Full** column (amber from 80%). Metrics `nexusmq_entity_size_bytes`, `_max_messages`, `_max_bytes`,
  `_fill_ratio` and `nexusmq_messages_overflowed_total{action="rejected|dropped|deadlettered"}`; alerts `NexusMQEntityNearlyFull`
  and `NexusMQEntityOverflowing`; the doctor warns from 80%.
- A monitoring app that should not load the leader: `new NexusClientOptions { StaleReads = true }` and the URL of a follower; stats,
  topology and peek are then answered by that server (locked counts and totals are only on the leader).
- OpenTelemetry: `builder.Services.AddOpenTelemetry().WithMetrics(m => m.AddMeter("NexusMQ"))` in the app that hosts the broker.

## Tracing (OpenTelemetry)
Every send carries the sender's trace on the message (W3C `traceparent` application property), and handlers run inside it, so
**one trace** shows your HTTP request, the send, the server storing and delivering the message, and the handler that processed
it, across services.

- **Your apps**, with no extra packages: `builder.Services.AddNexusMQTracing(o => { o.OtlpEndpoint = "http://localhost:4318"; o.ServiceName = "order-api"; });`
  It exports the app's incoming requests (named after their routes), NexusMQ sends and handler runs as OTLP to Jaeger, Grafana Tempo
  or an OpenTelemetry Collector.
- **Already using the OpenTelemetry SDK?** Add the source instead: `.WithTracing(t => t.AddSource("NexusMQ.Client"))`.
- **The server**: `NexusMQ:Tracing:OtlpEndpoint` (or `OTEL_EXPORTER_OTLP_ENDPOINT`) exports `publish {entity}` and `deliver {entity}` spans,
  and the requests of traced clients. Untraced traffic (health checks, metric scrapes, servers talking to each other) makes no spans.
  `docker-compose.cluster.yml` includes Jaeger: http://localhost:16686.
- Receiving yourself (no processor)? `using var activity = NexusTracing.StartProcessActivity(message, "orders");` continues the
  sender's trace. A message that already has a `traceparent` keeps it when sent on. Azure Service Bus' `Diagnostic-Id` is read too.
- Nothing is recorded unless something listens; the trace context is passed on either way.

## Security: give each app its own key
By default the API is open, which is fine on your own machine. Before exposing it on a network, add keys to the server's `appsettings.json`
(see the README's "Access keys" section) and give each app only what it needs:
```csharp
// Web API that only publishes orders
builder.Services.AddNexusMQClient("http://nexusmq:5680", builder.Configuration["NexusMQ:SendKey"]);
// Worker that only consumes them
builder.Services.AddNexusMQClient("http://nexusmq:5680", builder.Configuration["NexusMQ:ListenKey"]);
```
Create keys without touching config: `nexusmq keys create orders-api --rights Send --entity orders` (or the dashboard's
**Access keys** panel). To change a secret with no downtime, run `nexusmq keys rotate orders-api --grace 600`, roll the new secret out to the app,
and the old one stops working after 10 minutes.

If a key lacks a right, calls fail with `NexusClientException` code `Forbidden` (HTTP 403). Processors report this through `ProcessErrorAsync`.

## Rate limits and HTTPS in your app
- If you give an app's key a rate limit, the client waits and retries automatically when it's exceeded (default 3 retries).
  Change this with `new NexusClientOptions { MaxRateLimitRetries = 5 }`.
- For HTTPS, just use an `https://` URL. Push switches to `wss://` automatically. See `docs/TLS.md`.
  `NexusClientOptions.AllowUntrustedCertificates = true` is for self-signed **development** certificates only.

## Two servers for high availability
Give your app both server URLs, comma-separated, and it fails over by itself:
```csharp
builder.Services.AddNexusMQClient("http://mq-a:5680,http://mq-b:5680", key);
```
Setup and the important caveats (async replication, at-least-once, split brain) are in `docs/HA.md`.

## Three servers (Raft cluster)
For the strongest guarantees, run 3 servers in cluster mode and give your app all three URLs:
```csharp
builder.Services.AddNexusMQClient("http://mq-1:5680,http://mq-2:5680,http://mq-3:5680", key);
```
A send that returned OK is stored on a majority, so losing any one server loses nothing. See `docs/CLUSTER.md`.

## Backup and restore

```powershell
nexusmq --url http://mq-1:5680 --key <master> backup --out D:\backups\     # one file: nexusmq-backup-20261206-091500.json.gz
nexusmq backup inspect D:\backups\nexusmq-backup-20261206-091500.json.gz    # what is in it
nexusmq --url http://new-server:5680 --key <master> restore D:\backups\nexusmq-backup-20261206-091500.json.gz
```
- **In a backup:** queues, topics, subscriptions (rules), exchanges and bindings; every stored message with its properties,
  enqueue time, delivery count, schedule and deferral; dead letters with their reason; session state; runtime access keys
  (their hashes, so the same secrets keep working after a restore; configuration keys are not included). Gzipped JSON.
- **From any server:** a cluster follower or a standby answers from its own committed copy, so backups need not load the
  leader. In a cluster it is one consistent snapshot; on a single server each entity is exported atomically (a message
  being moved at that moment, e.g. dead-lettered, can appear twice, never not at all).
- **Restore** goes to the leader or primary (give all URLs; the client finds it): topology first, then the messages in
  batches, then keys whose names do not exist yet. Messages get new sequence numbers; everything else is kept. In a cluster
  every server gets them (a majority confirms each batch). Restoring into entities that already hold messages is refused
  (it would duplicate them) unless `--merge`; `--dry-run` checks without changing anything; `--no-keys` skips keys.
- Both need a broker-wide **Manage** key and are recorded in the audit log. `nexusmq backup` writes to a temporary
  name and renames when complete, so a failed backup never looks like a good one.
- From code: `await admin.BackupAsync(stream)` / `await admin.RestoreAsync(stream)`. To back up every night, schedule
  `nexusmq backup --out <folder>` (Windows Task Scheduler, cron) and delete old files after a while.
- Lost a cluster's majority for good? See `docs/RUNBOOK.md`, "Rebuilding from a backup".

### Scheduled backups (in the server)

Let each server back itself up, with nothing to schedule outside it (server `appsettings.json` or environment variables):
```json
"NexusMQ": {
  "Backup": { "Every": "06:00:00", "Folder": "D:\\NexusMQ-backups", "Keep": 14 }
}
```
- `Every` (off when not set), `Folder` (relative paths are inside the data folder; default `backups`), `Keep` (default 7: older
  files of this server are deleted). Files are named `nexusmq-backup-<server>-<UTC time>.json.gz` and restore with
  `nexusmq restore`, like any backup.
- **In a cluster** the leader leaves backups to its followers while it can reach one, so backups never load the server clients
  use, and each follower keeps its own copies on its own disk. Likewise a primary while a standby is connected.
  `SkipWhereClientsAre: false` makes every server take them.
- The schedule follows the newest file in the folder, so restarting a server does not take an extra backup.
- `nexusmq backup status` (each server: last, next, files, failures, why it skips), `nexusmq backup now` (take one there now),
  the dashboard's **Backups** panel, the doctor ("newest backup … ago", or overdue / failing), metrics
  `nexusmq_backup_last_success_timestamp_seconds` and friends, and the `NexusMQBackupTooOld` alert.
- Copy the folder somewhere else as well (another machine, cloud storage): a backup on the data's own disk does not survive that disk.

## Running it in Docker
From the NexusMQ folder: `docker compose up -d --build`. Your apps then use `http://localhost:5680` (or `http://nexusmq:5680` from other
containers on the same compose network), and Grafana at http://localhost:3000 shows the NexusMQ dashboard.
