# Getting started: NexusMQ in a new .NET project

In about 15 minutes you build two small apps that talk through NexusMQ:

- **OrderApi**: an ASP.NET Core web API. `POST /orders` puts an order on the `orders` queue, and a background handler in the same app processes each order.
- **OrderSender**: a console app that sends orders too, then reads the dead-letter queue.

Every command and every line of code below was run as written against NexusMQ 1.23 (new projects made with `dotnet new`,
packages from the local `nupkg` folder).

You need the .NET 10 SDK and the NexusMQ folder (`E:\projects-claude\NexusMQ`). Paths below assume that folder; change them if yours is elsewhere.

---

## 1. Start the NexusMQ server

Open a terminal and run:

```powershell
set NexusMQ__ApiKey=change-me
E:\projects-claude\NexusMQ\setup\start-server.cmd
```

`NexusMQ__ApiKey` is the master key: every app needs it (or a key you create later). Leave this window open.
Open **http://localhost:5680** for the dashboard.

> To keep the key permanently, put it in `setup\server\appsettings.json` under `"NexusMQ": { "ApiKey": "..." }`.
> To run the server as a Windows service, see `setup\README.md` (`install-service.ps1`).

## 2. Tell NuGet where the NexusMQ packages are

Make a folder for your apps, and put this `nuget.config` file in it. Every project in the folder will find the packages:

```powershell
mkdir C:\projects\Orders
cd C:\projects\Orders
```

`C:\projects\Orders\nuget.config`:
```xml
<?xml version="1.0" encoding="utf-8"?>
<configuration>
  <packageSources>
    <add key="nuget.org" value="https://api.nuget.org/v3/index.json" />
    <add key="NexusMQ" value="E:\projects-claude\NexusMQ\nupkg" />
  </packageSources>
</configuration>
```

(In Visual Studio you can instead add the folder once under **Tools → Options → NuGet Package Manager → Package Sources**.)

Which package?

| Your app | Package |
|---|---|
| ASP.NET Core API, MVC, Blazor server, Worker Service | `NexusMQ.AspNetCore` (dependency injection, background handlers; includes the client) |
| Console, WPF, WinForms, MAUI, anything else | `NexusMQ.Client` (no other dependencies) |

## 3. The web API (sends, and handles in the background)

```powershell
dotnet new web -n OrderApi
cd OrderApi
dotnet add package NexusMQ.AspNetCore
```

Replace `Program.cs` with:

```csharp
using NexusMQ.AspNetCore;
using NexusMQ.Client;

var builder = WebApplication.CreateBuilder(args);

// 1. Connect to the NexusMQ server (URL and key come from appsettings.json)
var nexus = builder.Configuration.GetSection("NexusMQ");
builder.Services.AddNexusMQClient(nexus["Url"]!, nexus["Key"]);

// 2. A background consumer: OrderHandler runs for every message on the "orders" queue
builder.Services.AddNexusMQHandler<OrderHandler, OrderPlaced>("orders", o => o.MaxConcurrentCalls = 4);

var app = builder.Build();

// 3. Make sure the queue exists (safe to run every start): after 3 failed tries a message goes to orders/$deadletter
await app.Services.GetRequiredService<NexusAdminClient>()
    .CreateQueueAsync("orders", new NexusQueueOptions { MaxDeliveryCount = 3 });

// 4. An endpoint that sends a message
app.MapPost("/orders", async (OrderPlaced order, NexusClient client) =>
{
    await client.CreateSender("orders").SendMessageAsync(NexusMessage.FromJson(order));
    return Results.Accepted(value: new { queued = order.OrderId });
});

app.Run();

public record OrderPlaced(string OrderId, string Customer, decimal Total);

// Return normally = done (the message is completed). Throw = it is retried (after the queue's RetryDelay, if you set one); after MaxDeliveryCount it is dead-lettered.
public class OrderHandler(ILogger<OrderHandler> log) : INexusMessageHandler<OrderPlaced>
{
    public Task HandleAsync(OrderPlaced order, ProcessMessageEventArgs args)
    {
        if (order.Total <= 0) throw new InvalidOperationException($"Order {order.OrderId} has no total");
        log.LogInformation("Processing order {Id} for {Customer}: {Total} (try {Try})",
            order.OrderId, order.Customer, order.Total, args.Message.DeliveryCount);
        return Task.CompletedTask;
    }
}
```

Add the connection to `appsettings.json`:

```json
{
  "NexusMQ": {
    "Url": "http://localhost:5680",
    "Key": "change-me"
  },
  "Logging": { "LogLevel": { "Default": "Information", "Microsoft.AspNetCore": "Warning" } },
  "AllowedHosts": "*"
}
```

Run it and send an order:

```powershell
dotnet run --urls http://localhost:5100
```
```powershell
# in another terminal
curl.exe -X POST http://localhost:5100/orders -H "Content-Type: application/json" -d "{\"orderId\":\"W-1\",\"customer\":\"Lina\",\"total\":42}"
```

The API answers `{"queued":"W-1"}` and its log shows `Processing order W-1 for Lina: 42 (try 1)`.

What happened: the endpoint sent the order to the `orders` queue and returned immediately; the handler received it from
the server a moment later, in the background, and completed it. If the API is stopped, orders wait safely in the queue
(on disk) until it starts again.

## 4. A console app that sends

```powershell
cd ..
dotnet new console -n OrderSender
cd OrderSender
dotnet add package NexusMQ.Client
```

`Program.cs`:

```csharp
using NexusMQ.Client;

await using var client = new NexusClient("http://localhost:5680", "change-me");

var sender = client.CreateSender("orders");
await sender.SendMessageAsync(NexusMessage.FromJson(new OrderPlaced("A-1", "Sara", 120m)));
await sender.SendMessageAsync(NexusMessage.FromJson(new OrderPlaced("A-2", "Omar", 75.5m)));
await sender.SendMessageAsync(NexusMessage.FromJson(new OrderPlaced("A-3", "Bad order", 0m)));   // will fail 3 times
Console.WriteLine("Sent 3 orders.");

// Wait a moment for the API's handler, then look at the dead-letter queue
await Task.Delay(TimeSpan.FromSeconds(5));
foreach (var dead in await client.CreateReceiver("orders/$deadletter").PeekMessagesAsync(10))
    Console.WriteLine($"Dead letter: {dead.BodyAsString}  reason: {dead.DeadLetterReason}");

public record OrderPlaced(string OrderId, string Customer, decimal Total);
```

With the API still running:

```powershell
dotnet run
```
```
Sent 3 orders.
Dead letter: {"orderId":"A-3","customer":"Bad order","total":0}  reason: MaxDeliveryCountExceeded
```

The API processed A-1 and A-2; A-3 failed three times (you see the exception three times in the API's log) and was moved to
the dead-letter queue instead of blocking the others. Open the dashboard: `orders` shows 1 in the **Dead-letter** column.
Click **DLQ** to see it: above the messages, dead letters are grouped by reason and error, with **resend group** and
**delete group** buttons (each first tells you how many messages it will touch). Or use **resubmit DLQ** to send them all back.

The two apps share only the message shape (`OrderPlaced`). In a real solution put such records in a small shared class
library, or let each side have its own copy (JSON is matched by property names).

## 5. See it as one trace (optional)

Start Jaeger (`docker run --rm -p 16686:16686 -p 4318:4318 -e JAEGER_LISTEN_HOST=0.0.0.0 jaegertracing/jaeger:latest`), start the
server with `set NexusMQ__Tracing__OtlpEndpoint=http://localhost:4318`, and add one line to OrderApi's `Program.cs`, before `builder.Build()`:

```csharp
builder.Services.AddNexusMQTracing(o => { o.OtlpEndpoint = "http://localhost:4318"; o.ServiceName = "order-api"; });
```

Send an order again and open http://localhost:16686: one trace holds `POST /orders` → `send orders` (order-api) →
`POST /api/send/{**path}` → `publish orders` (nexusmq) → `deliver orders` → `process orders` (order-api, your handler).

## 6. The command line tool (optional, handy)

```powershell
dotnet tool install -g NexusMQ.Cli --add-source E:\projects-claude\NexusMQ\nupkg
nexusmq --key change-me stats
nexusmq --key change-me peek "orders/$deadletter"
nexusmq --key change-me consumers                     # who consumes what (your OrderApi shows as OrderApi@<your PC>)
nexusmq --key change-me deadletters orders            # grouped by reason and error
nexusmq --key change-me deadletters orders resend <group> --dry-run
nexusmq --key change-me doctor
```

## 7. What to use for what

| You want | Use |
|---|---|
| One consumer per message (work queue) | a **queue**: `CreateQueueAsync("orders")` |
| Several services each get a copy | a **topic** with one **subscription** per service: `CreateTopicAsync("order-events")`, `CreateSubscriptionAsync("order-events", "billing")`; receive from `order-events/subscriptions/billing` |
| A subscription that only gets some messages | a SQL filter: `CreateSubscriptionAsync("order-events", "big", [new NexusSubscriptionRule { SqlFilter = "total > 1000" }])` (set `ApplicationProperties["total"]` when sending) |
| RabbitMQ-style routing by key | an **exchange** (`direct`, `topic`, `fanout`, `headers`) bound to queues; send to `exchanges/<name>` with a routing key |
| Messages for one customer processed in order | a **session** queue (`RequiresSession = true`), set `SessionId` when sending, and `AddNexusMQSessionHandler<T>` |
| Do it later | `ScheduledEnqueueTimeUtc` on the message (or `sender.ScheduleMessageAsync`); see and move them with `nexusmq scheduled <queue>` |
| Urgent messages before the rest | a queue with `MaxPriority = 9` and `Priority` on each message (higher first, FIFO within a priority) |
| No duplicates when a send is retried | `DuplicateDetectionWindow` on the queue; messages keep their `MessageId` across retries |
| Several messages processed at the same time | `MaxConcurrentCalls` (and `PrefetchCount`) on the handler options |
| Failed messages retried later, not at once | `RetryDelay` on the queue (5 s, 10 s, 20 s …), or `args.AbandonMessageAsync(TimeSpan)` |
| Find one customer's messages (or why they failed) | `nexusmq search orders "customerId = 'C-17'" --dlq`, or the dashboard's filter box |
| Send back, move or delete all of those | add `--resend`, `--move --to <queue>` or `--delete --yes` (after `--dry-run`), or the buttons by the search results |
| Process messages again later (after a bug fix, for a new service) | `nexusmq archive orders set --keep 7d`, then `nexusmq replay orders --from 2h` |
| A service without a NexusMQ client receives the messages | a webhook: `nexusmq webhook orders set --endpoint https://service/hooks/orders --new-secret` |
| Hold deliveries while something is repaired | `nexusmq pause orders --receive`, then `nexusmq resume orders` (or the dashboard's **pause**) |

More examples (sessions, filters, exchanges, an embedded broker inside your own app, settings): `docs/USING-IN-YOUR-PROJECT.md`.

## 8. Before production

- **Keys:** do not use the master key in apps. Create one per app with only what it needs:
  `nexusmq --key <master> keys create order-api --rights Send,Listen --entity orders`, and put that secret in the app's settings
  (or user secrets / environment variables), not in source control.
- **More than one server:** run 3 servers as a cluster (`docs/CLUSTER.md`) and give apps all the URLs:
  `"Url": "http://mq-1:5680,http://mq-2:5680,http://mq-3:5680"`. The client finds the leader and fails over by itself.
- **HTTPS** between apps and servers on different machines: `docs/TLS.md`.
- **Check health:** `nexusmq --url <all servers> --key <key> doctor` (what to fix, with links to `docs/RUNBOOK.md`).
- **Back up** regularly: set `"Backup": { "Every": "06:00:00" }` under `NexusMQ` in the server's settings (the server keeps the
  newest 7 in `data\backups`), or run `nexusmq --key <master> backup --out D:\backups\` yourself; restore with
  `nexusmq restore <file>`. See "Backup and restore" in `docs/USING-IN-YOUR-PROJECT.md`.
- Handlers must be safe to run twice for the same message (delivery is at-least-once: a message being processed when a
  server fails is delivered again).
