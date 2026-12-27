# NexusMQ — a message broker inspired by RabbitMQ and Azure Service Bus

## Goal
A self-hosted message broker written in C#/.NET 10 that combines:
- **RabbitMQ routing**: exchanges (direct, fanout, topic, headers) bound to queues.
- **Azure Service Bus semantics**: queues and topics/subscriptions, peek-lock receive,
  complete / abandon / dead-letter / defer, max delivery count, dead-letter queues,
  TTL, scheduled messages, duplicate detection.

## Solution layout (open `NexusMQ.sln` or `NexusMQ.slnx` in Visual Studio)

| Project | Role |
|---|---|
| `src/NexusMQ.Core` | Broker engine: entities, routing, locking, DLQ, persistence. No web dependency. |
| `src/NexusMQ.AspNetCore` | HTTP/JSON API (`MapNexusMQ`), dashboard, DI client and hosted handlers. NuGet package. |
| `src/NexusMQ.Server` | Standalone broker host built on NexusMQ.AspNetCore, dashboard at `/`. |
| `src/NexusMQ.Client` | .NET SDK: `NexusClient`, `NexusSender`, `NexusReceiver`, `NexusProcessor`, `NexusAdminClient`. |
| `samples/Sample.Producer` | Creates entities and publishes messages. |
| `samples/Sample.Consumer` | Processor with concurrency + auto-complete, like `ServiceBusProcessor`. |
| `samples/Sample.WebApp` | Your-app example: embedded broker, DI handlers, SQL-filtered subscription, ordered sessions. |
| `tests/NexusMQ.Tests` | xUnit tests for engine behaviour and an end-to-end HTTP test. |

## Concepts

| NexusMQ | RabbitMQ equivalent | Azure Service Bus equivalent |
|---|---|---|
| Queue | Queue | Queue |
| Exchange (Direct/Fanout/Topic/Headers) + Binding | Exchange + Binding | — |
| Topic + Subscription (+ filter rules) | Fanout exchange + queues | Topic + Subscription + Rules |
| Peek-lock receive, `Complete` | `basic.ack` | `CompleteMessageAsync` |
| `Abandon` | `basic.nack(requeue=true)` | `AbandonMessageAsync` |
| `DeadLetter` | `basic.reject` → DLX | `DeadLetterMessageAsync` |
| `$deadletter` sub-queue | Dead-letter exchange | `/$deadletterqueue` |
| ReceiveAndDelete | auto-ack | ReceiveAndDelete mode |

Entity paths:
- Queue: `orders`
- Queue DLQ: `orders/$deadletter`
- Subscription: `events/subscriptions/billing` (DLQ: `events/subscriptions/billing/$deadletter`)
- Exchanges publish via `exchanges/{name}` with a routing key.

## Message lifecycle
1. Send → (duplicate check) → if `ScheduledEnqueueTimeUtc` is in the future, hold as scheduled; else Active.
2. Receive (peek-lock) → message Locked for `LockDuration`, `DeliveryCount++`, lock token returned.
3. Complete → removed. Abandon / lock expiry → Active again. `DeliveryCount > MaxDeliveryCount` → DLQ.
4. TTL expired while Active → DLQ (reason `TTLExpiredException`) if `DeadLetterOnExpiration`, else dropped.
5. Defer → kept aside, retrievable only by sequence number.

## Persistence
`IMessageStore` with two implementations:
- `InMemoryMessageStore` (fast, non-durable; used in tests).
- `FileMessageStore`: per-entity append-only journal (JSON lines: put/remove records) in `data/`,
  replayed on startup, compacted when the journal grows. Entity definitions live in `data/topology.json`.

## Transport (Phase 1: HTTP/JSON)
- `PUT/DELETE /api/queues/{name}`, `/api/topics/{name}`, `/api/topics/{t}/subscriptions/{s}`, `/api/exchanges/{name}`, `/api/bindings`
- `POST /api/messages/{*entity}` send (single or batch)
- `POST /api/receive/{*entity}?max=10&waitSeconds=20&mode=peeklock` long-poll receive
- `POST /api/locks/{*entity}` complete / abandon / deadletter / defer / renew
- `GET /api/peek/{*entity}`, `GET /api/stats`, dashboard at `/`.
- Optional API key via `NexusMQ:ApiKey` (header `X-Api-Key`).

## Sessions (Phase 2)
Entities with `RequiresSession = true` need a `SessionId` on every message. A receiver locks a whole session
(`AcceptNextSession` or `AcceptSession(id)`), gets that session's messages in order, can store session state,
and renews or releases the session lock. `NexusSessionProcessor` runs many sessions in parallel while keeping each one in order.
HTTP: `/api/sessions/accept|receive|renew|release|state/get|state/set/{entity}`.

## SQL filters (Phase 2)
`SubscriptionRule.SqlFilter` supports `= <> != > >= < <=`, `AND OR NOT`, `LIKE` (with `%`, `_` and `ESCAPE`), `IN`, `IS [NOT] NULL`, `EXISTS()`,
`sys.*` system properties, `[quoted names]`, numeric comparison of numeric strings, and SQL three-valued logic.

## Push delivery (Phase 3)
`/api/ws` is a WebSocket with JSON frames (`subscribe`, `unsubscribe`, `settle`, `credit`, `send`, `ping`).
The server pushes messages as they arrive, holding at most `prefetch` unsettled messages per subscription (credit-based flow
control, like RabbitMQ `basic.qos`). When a socket closes, every message it holds a lock on is abandoned at once.
`NexusProcessor` uses push by default (`Transport = WebSocket`) and reconnects with back-off; `LongPolling` remains available.
Session-enabled entities are still consumed through the HTTP session API.

## Auto-forwarding and rule actions (Phase 3)
`QueueOptions.ForwardTo` passes every arriving message to another queue, topic or exchange (max 8 hops; loops stop and keep the message).
`ForwardDeadLetteredMessagesTo` sends dead letters to a shared queue and falls back to the entity's own DLQ if the target is gone.
`SubscriptionRule.SqlAction` (`SET x = 'v'; SET sys.Subject = 'a.' + region; REMOVE y`) edits the copy delivered to that subscription.

## Metrics (Phase 3)
Meter `NexusMQ`: counters `nexusmq.messages.sent|delivered|completed|abandoned|deadlettered|expired`, `nexusmq.locks.expired`,
and gauges `nexusmq.entity.active|locked|scheduled|deadletter` (tag `entity`). Prometheus text at `/api/metrics`.

## Access control (Phase 4)
`NexusServerOptions.AccessKeys`: named keys with `Send`, `Listen`, `Manage` and `Monitor` rights, scoped to entity patterns
(`orders`, `events/subscriptions/billing`, `tenant-*`; empty = all). `ApiKey` stays as the master key. Keys come from the
`X-Api-Key` header or `?apiKey=`, compared in constant time. HTTP routes map to a right and entity (`NexusAuthorizer.RequirementFor`).
WebSocket connections authenticate once, then each subscribe, settle and send is checked. 401 = no or invalid key, 403 = key lacks the right.

## Sessions over push (Phase 4)
`subscribe` with `"sessions": true`: the server accepts the next free session, sends `session`, pushes that session's messages
(prefetch 1 by default for strict order even across retries), renews the session lock itself, and sends `sessionClosed` after
`idleSeconds` without messages. `NexusSessionProcessor` uses one subscription per concurrent session slot.

## Deployment (Phase 4)
`Dockerfile` (multi-stage, non-root, data volume `/data`) and `docker-compose.yml` with Prometheus (scraping `/api/metrics` with a
Monitor key) and Grafana (provisioned data source plus a "NexusMQ" dashboard: throughput, backlog, locks, dead letters, failures).

## Runtime key management (Phase 5)
`GET/POST /api/keys`, `POST /api/keys/{name}/rotate?graceSeconds=`, `DELETE /api/keys/{name}` (broker-wide Manage).
Secrets look like `nmq_…` (256 random bits). They are returned once and stored as SHA-256 hashes in `access-keys.json`.
Rules: the first key on an open broker must include Manage, a key cannot grant rights it lacks (no escalation),
config keys are read-only through the API, and the last broker-wide Manage key cannot be deleted. Last-used time is tracked in memory.

## CLI (Phase 5)
`NexusMQ.Cli` is a .NET tool (`nexusmq`) with send/peek/receive/listen, stats/topology/metrics, create/delete/bind/unbind,
purge/resubmit and keys list/create/rotate/delete. It also offers `--json` output, `NEXUSMQ_URL`/`NEXUSMQ_KEY`, and exit codes 0 / 1 (server error) / 2 (usage).

## Integration tests (Phase 5)
`tests/NexusMQ.Tests/Integration` starts a real server (Kestrel on a random port, in-memory storage) per test class and drives it
through the public client: HTTP and WebSocket delivery, dead-lettering, sessions, filters, exchanges, metrics, and key enforcement and rotation.

## Operations (Phase 6)
- **Audit log** (`NexusAuditLog`): every Manage action (except reads) and every 401/403, over HTTP or WebSocket, records actor (key name),
  action (method + route), target, result, detail (options, binding, key rights, query) and remote IP. The latest 2000 entries
  are kept in memory for `GET /api/audit`, and the log is appended to `audit.log` (rolled at 10 MB). Secrets and bodies are never recorded.
- **Rate limits** (`NexusRateLimiter`, token bucket per key): `RequestsPerSecond` and `Burst` on config or runtime keys
  (`POST /api/keys/{name}/limits`). Each HTTP call and each WebSocket operation costs one token. Over the limit the server returns 429 with
  `Retry-After`, or a WebSocket error frame with `retryAfterMs`. The client retries automatically.
- **Single-message operations:** `DELETE /api/messages/{entity}?seq=N` and
  `POST /api/messages/resend/{entity}?seq=N[&to=dest][&move=]`. From a DLQ the default moves the message back to its source,
  including back to that one subscription. Elsewhere the default copies it. A move keeps the original if the copy was not accepted.
- **TLS:** Kestrel certificates by configuration, `docker-compose.tls.yml`, reverse-proxy notes (`docs/TLS.md`), and
  `NexusClientOptions.AllowUntrustedCertificates` / CLI `--insecure` for development.

## High availability (Phase 7)
- **Replication log:** `ReplicatingMessageStore` wraps the primary's store, and every Put, Remove, DeleteEntity, Replace (compaction) and Topology change, plus
  runtime-key changes, is appended to an in-memory ring (`ReplicationLog`, default 200,000 changes). Ops are idempotent.
- **Stream:** `GET {api}/replication/stream?from=N` (WebSocket, broker-wide Manage key). A standby that is new or too far behind gets a
  snapshot (`Broker.ExportState`, consistent because ops after the snapshot position are replayed idempotently), then batches of ops and
  2-second heartbeats.
- **Standby** (`NexusNode` role Standby): applies the stream to its own store, answers 503 `Standby` to client traffic (status and health still work),
  and on promotion builds the broker from the replicated store and starts its own replication log, so a new standby can follow it.
  Auto-failover promotes after `FailoverAfterSeconds` of silence, but only once it has synced.
- **Clients:** comma-separated URLs. On a connection failure or 503 Standby they move to the next server (HTTP and WebSocket), and wait
  through a failover for up to `FailoverWaitTime`.
- **Limits:** replication is asynchronous (a tiny loss window on a crash), delivery is at-least-once, and there is a split-brain risk with auto-failover
  across an unreliable network. See `docs/HA.md`.

## Raft cluster (Phase 8)
- `NexusMQ.Core/Cluster`: `RaftLog` (durable log plus term/vote/applied state, compaction, truncation) and `RaftNode` (elections with randomized
  timeouts, AppendEntries replication with fast conflict back-off, majority commit of current-term entries, a no-op on election, InstallSnapshot
  for laggards, and check-quorum so a cut-off leader steps down). Transport is pluggable (`IRaftTransport`), so there are fake-network unit tests and HTTP in production.
- **State machine:** the existing replication ops. The leader's broker writes through `RaftStore`, which turns each store change into a log entry.
  All nodes apply committed entries to their store, so every store holds exactly the committed state and snapshots are store exports.
- **Write barrier:** each HTTP request and WebSocket operation records the log entries it produced (AsyncLocal) and answers only after
  majority commit; otherwise it returns 503 `NotCommitted`.
- **Leadership:** when a node becomes leader and has applied its no-op, it builds the broker from its store. On losing leadership it drops the broker and
  closes push connections. Followers answer 503 with `X-NexusMQ-Leader`, which clients follow.

## Membership changes and committed-only delivery (Phase 10)
- **Membership** is a Raft log entry (`RaftEntry.Config`) and takes effect as soon as it is in a node's log. Snapshots carry the membership too.
  The first leader writes the static configuration into the log.
- Changes go **one server at a time** (Ongaro, section 4.1): new servers catch up as non-voting **learners**, then get a config entry. Only one change can be
  uncommitted at a time, and a leader that removes itself steps down once the change commits.
- **Join mode** (`Cluster:Join`): a new server has no membership and never campaigns until the leader replicates the configuration to it.
- **Leader stickiness:** a server that has heard from a leader within the election timeout rejects higher-term vote requests, so removed servers can't
  disrupt the cluster. Only voters run elections.
- **Committed-only delivery:** `RaftStore.Put` records the entry index on the message. Entities stop delivering at the first message whose index is
  above the commit index, which preserves order. The node wakes receivers whenever the commit index moves (taking the signal before reading the index, so no
  advance is missed: a regression test covers the lost-wake-up bug found by the benchmark).
- WebSocket frames are handled concurrently per connection (up to 64), so cluster settlements share commits (push throughput in a 3-node cluster went from 455 to 1,100 msg/s).

## Performance (Phase 11)
- Profiled a 3-node cluster: the servers were CPU-bound, but the Raft and store code itself costs only ~10 µs per entry. Most of the time went into
  overhead: a rewrite of `raft-state.json` after every apply batch, and the appsettings file watcher waking on every data write (the data folder sits
  inside the content root).
- **Group commit:** `RaftLog.Append` buffers, `TakePending`/`Flush` write a batch (fsync with `FlushToDisk`) outside the Raft lock, and
  `DurableIndex` limits what the leader counts for itself. Followers flush once per AppendEntries call before acknowledging. A rewrite (truncate,
  compaction, snapshot) bumps a generation number, so a flush captured before it is dropped instead of appending stale entries.
- **Batched apply:** `FileMessageStore.DeferFlush()` buffers journal writes for the whole apply batch. The store is flushed before LastApplied is
  persisted (every 500 entries or once a second) and before log compaction.
- The server starts with `hostBuilder:reloadConfigOnChange=false`, and embedded brokers warn when the data folder is under a watched content root.
- Results on the 2-core machine: cluster push throughput +60% (2,200–2,500 → 3,700–4,000 msg/s), with `FlushToDisk` +65% push and +95% long-polling.
  Tests prove the leader never counts an entry it has not written (with the bug put back, the test fails).
- `scripts/live-regression.sh` replays every live scenario from phases 1–10 (samples, CLI, keys, rate limits, HTTPS, failover, leader kill,
  membership changes, minority refusal, benchmarks) against real servers and prints PASS/FAIL. `tools/NexusMQ.ChaosClient` is its
  producer/consumer that counts lost and duplicated messages.

## Cluster management in the dashboard (Phase 12)
- A **Servers** panel at the top of the dashboard, fed by `GET /api/replication/status` every 2 s (Monitor key).
  - **Raft leader:** every member and learner with role, health (from `PeerLastContactMs`, new on `RaftStatus`: ok under 1.5 s, slow, unreachable over 5 s),
    entries behind, time since its last answer, voters reachable against the majority (amber when one more failure would stop writes), an
    **Add server** form and a **remove** button per server (the leader can remove itself and hands over).
  - **Follower:** a banner with a link to the leader's dashboard (browsers can't follow the 503 leader hint across servers). The entity panels pause
    instead of showing an error every 2 s.
  - **Removed or not-yet-joined server:** says so and links to the members' dashboards, instead of claiming an election is running.
  - **Primary/standby pair:** primary and standbys with positions, lag and contact. On the standby, a banner links to the primary.
- Also fixed: wide entity rows pushed the right-hand column off-screen (panels now scroll sideways), and an empty tag showed as a dot.
- Checked in headless Chrome against live servers: leader and follower views, adding a 4th server with the form, a killed server turning
  unreachable, removing it, removing the leader from its own page (hand-over to a new leader), and the pair views. No JavaScript errors.

## Faster links (Phase 13)
Every change was measured on the 2-core machine. To simulate servers about 1 ms apart, a latency proxy holds every byte for 1 ms in each
direction (the sandbox has no `tc netem`). Only changes that measured better became defaults.
- **Server-to-server WebSocket** (`Cluster:Transport`, default `WebSocket`): one connection per peer, binary frames `[kind][id][JSON]`, many
  calls multiplexed, handled in order by the receiver. A full HTTP request cost more CPU than the Raft work it carried. Results:
  +5–15% cluster throughput and about 25% lower latency with 1 ms between servers (median 3.1–3.6 ms → 2.4–2.5 ms).
  Snapshots stay on HTTP. A peer without the endpoint (404/405, i.e. an older version) is reached over HTTP for 5 minutes, then the socket
  is retried. Tested live with a mixed 1.10/1.11 cluster: a 1.10 leader killed under traffic, a 1.11 leader taking over, the 1.10 server
  rejoining over HTTP, and 987/987 messages delivered with no loss and no duplicates.
- **Pipelined replication** (`Cluster:MaxInflightAppends`, default **1**): implemented and correct (all Raft tests pass with 4), but slower here.
  With several calls in flight, batches shrink (4.6 → 3 entries per call), so a CPU-bound cluster does more calls for the same work, and
  long-polling throughput dropped 10–25%. It stays available for servers far apart with spare CPU.
- **Binary message bodies on push** (`NexusClientOptions.BinaryBodies`, default on): a client that connects with `?binaryBodies=1` receives each
  message as `[header length][header JSON][raw body]` instead of base64 inside JSON. Base64 plus JSON escaping of a 64 KB body took 182 µs and
  a large-object-heap string per message. Single server, push throughput: 16 KB bodies 2,000–2,200 → 9,400–11,700 msg/s (about 5×), 64 KB
  bodies 850–990 → 3,100–4,300 msg/s (about 4×), small bodies unchanged (checked with 30,000-message runs; the short runs were too noisy).
  Older servers ignore the flag and send JSON, which the client still reads. `NexusReceivedMessage.Body` is now decoded once instead of on every read.
- Not done, by measurement: a binary format for small messages. JSON costs about 3 µs of the ~45 µs per message, so at most ~5% to gain.

## Binary sends (Phase 14)
- `POST /api/send/{entity}` also accepts `Content-Type: application/vnd.nexusmq.batch`: `[header length: int32 LE][JSON list of messages, each
  with "bodyLength" instead of a body][raw bodies, in order]`. Same endpoint, so access keys, rate limits, audit and the cluster commit barrier
  apply unchanged. Malformed batches (lengths that don't add up, impossible header length) get 400 with a reason.
- The .NET client sends binary batches by default (`NexusClientOptions.BinaryBodies`, which now covers both directions). A server before 1.12
  answers 415 (checked against a real 1.10 server); the client then resends as JSON and keeps using JSON with that client for 5 minutes.
- Single server, send throughput (250-message batches): 100 B bodies 38k–65k → 75k–83k msg/s, 16 KB 2,500–2,800 → 6,600–11,100 msg/s,
  64 KB 850–880 → 2,200–2,500 msg/s. Median end-to-end latency at 64 KB 3.4–3.6 ms → 1.0 ms.
- 3-node cluster at 16 KB: consuming 1,000–1,160 → 3,200–4,000 msg/s, sending 900–1,160 → 1,440–1,960 msg/s, latency 2.7–3.7 → 1.85 ms.
  Sending gains less here because inside the cluster bodies are still base64 in the Raft log, between servers and in the journals.
- `Sample.Benchmark` now also reports send throughput and takes a body size (`… [messages] [key|-] [bodyBytes]`, `NEXUSMQ_BINARY=0` for JSON).

## Binary storage (Phase 15)
- Measured first: inside a server, a 16 KB message costs ~13 µs of base64 per encode, but the bigger cost is bytes. Every server writes each body
  twice (Raft log and journal), and base64 makes both copies a third bigger.
- **Record format** (`BinaryRecords`): magic `NMQBIN1\n`, then `[length][CRC-32C][flags][JSON length][JSON without the body][raw body]`. The CRC
  is hardware-accelerated (`BitOperations.Crc32C`). A cut-off or corrupt record ends the readable part of the file. The tail is trimmed before
  anything new is appended (journals) or the file is rewritten from memory (Raft log), so new records never land behind damage.
- **Journals** keep their names and are detected by the magic. **The Raft log** is `raft-log.bin` (`raft-log.jsonl` in Json mode).
- **Compatibility:** files in the other format are read and converted on load, in both directions. `NexusMQ:StorageFormat=Json` keeps the 1.12
  format, so you can still go back. Tested live: a 1.10 single server and a 1.10 cluster with data (including a 20 KB random body) restarted on
  1.13. All messages were present, the body matched by SHA-256, the files were converted, and writes and replication continued.
- Also fixed: journal lines were built as UTF-16 strings before writing (costly for large bodies), and `Dispose` didn't flush pending writes.
- Results, 3-node cluster, Json vs Binary storage on the same build:
  - 16 KB: send 1,510–1,780 → 1,830–2,070 msg/s, consume 2,670–2,820 → 2,750–3,000 msg/s, p99 11–26 → 7–8 ms, disk 1,309 → 989 MB (−24%).
  - 100 B: no clear difference (within run-to-run noise).
- Tests prove the checksum and the tail trim (each test fails with its protection removed).

## Windows service and xUnit v3 (Phase 18, 1.17)
- `NexusMQ.Server --windows-service` runs under Windows' Service Control Manager. It calls advapi32 directly
  (`StartServiceCtrlDispatcher`, `RegisterServiceCtrlHandlerEx`, `SetServiceStatus`) on a background thread, as ServiceBase does, so no
  extra package is needed (NuGet cannot be reached from the build sandbox). It reports RUNNING once Kestrel listens, and STOP_PENDING →
  host shutdown → STOPPED on Stop or machine shutdown. Content root is the program folder (services start in System32). Started by hand
  with the flag, it falls back to a console app with a warning.
- `setup/install-service.ps1` / `uninstall-service.ps1`: automatic start, shown in services.msc, recovery restarts after 5 s / 5 s / 1 min.
  The startup-task scripts remain as an alternative.
- CI (Windows runner) installs the service, checks it serves, `Restart-Service` (message kept), kills the process (Windows restarts it),
  `Stop-Service` (nothing serving afterwards, data in the chosen folder), then uninstalls it.
- Tests moved to xUnit v3 (`xunit.v3`, test project is an executable). No test code changes were needed (only facts, theories and
  assertions are used). Dependabot no longer holds back xunit.runner.visualstudio 4.x.

## Demo and Arabic guide (1.16)
- `nexusmq demo [--minutes 5]` creates demo-orders (queue, poison orders dead-lettered after 3 tries), demo-events (topic; "billing" with
  SQL filter amount > 500, "shipping" processed slowly so a backlog builds up), demo-logs (topic exchange, `*.error` → demo-errors) and a
  scheduled message, then sends and processes orders with Arabic and English customer names, printing progress every 3 s.
- `docs/GUIDE-AR.md`: Arabic step-by-step guide (start, dashboard columns, peek, dead letters, routed errors, trying it yourself, CLI,
  C# client, clean-up, troubleshooting), with screenshots in `docs/guide/` taken from a live run. Every command in it was run as written.
- First GitHub release: v1.15.0 (packages, symbols, win-x64/linux-x64/portable setups, container image), started from the API with the
  manual release trigger, because this session's git proxy does not push tags.

## Setup and first release (Phase 17)
- `scripts/make-setup.ps1` / `make-setup.sh` build `setup/` in the project folder: `server/` (published broker), `cli/` (nexusmq),
  `start-server.cmd/.sh`, `nexusmq.cmd/.sh`, `install-startup-task.ps1` / `uninstall-startup-task.ps1` and a README. Portable by default;
  `-Runtime win-x64` (or linux-x64, …) makes a self-contained single-file build. The start scripts pass `--urls` (default
  `http://localhost:5680`), because a published server would otherwise listen on .NET's default port 5000.
- Starting with Windows uses a scheduled task (at boot, as SYSTEM, restarts every minute if it stops, data in `C:\ProgramData\NexusMQ\data`).
  A Windows service would need `Microsoft.Extensions.Hosting.WindowsServices`, which could not be downloaded and tested here.
- CI: a `setup-windows` job builds the self-contained setup on a real Windows runner, starts it, uses the CLI, and installs, checks and removes
  the startup task. The release workflow attaches win-x64, linux-x64 and portable setups to every GitHub Release.
- Dependabot: GitHub Actions bumps (checkout stays v5; setup-dotnet v6, upload-artifact v7, docker actions v4/v6) and test tools
  (Microsoft.NET.Test.Sdk 18.12, coverlet 10.1) applied on main. Ignored from now on: .NET 11 container images (they must move with the
  target framework) and xunit.runner.visualstudio 4.x (that is for xUnit v3).
- **Duplicate detection now survives restarts and leader changes** (found by an intermittent Windows CI failure: a batch of 10 stored twice
  after an election). Its history was only in memory, so a server that restored a queue from disk forgot it, and a client's retried send
  became a second copy. Now the history is rebuilt from the stored messages still inside the window, and `NexusMessage` gets its
  `MessageId` when created, so a retry carries the same id. Limit: ids of messages already completed before a restart are not remembered.
- Also fixed a race in a Raft test (checked the snapshot index right after the message count, which the follower updates a moment apart).
- Tested here: the portable setup started from `start-server.sh`, served the dashboard, and the bundled CLI created a queue, sent and received a
  message, with the data in `setup/server/data`.

## Binary replication between servers (Phase 16)
- New server-to-server call `KindAppendBinary`: `[header length][AppendEntries JSON without bodies][body count][body lengths][raw bodies]`
  (`RaftFrames`). A server announces it with `X-NexusMQ-Raft-Features: binary-append` on the WebSocket upgrade, so leaders send it only to
  servers that understand it and keep JSON for 1.11–1.13 peers.
- `GET /api/replication/status` → `appendsReceived` `{binary, socketJson, http}`: how this server's AppendEntries arrived, which shows when a
  rolling upgrade has reached the binary format.
- Mixed-version cluster tested live, with two new servers and one 1.13.1:
  - While the 1.13.1 server led, the new followers received JSON.
  - After it was killed under traffic, a new leader sent binary to the new follower (986/986 messages, no loss, no duplicates).
  - The restarted 1.13.1 server was sent JSON and caught up to the identical log.
- Measured, 3-node cluster, 1.13.1 vs 1.14 (alternating runs):
  - 64 KB: sending 740–1,000 → 960–1,070 msg/s, p99 7.2–7.4 → 6.4–6.9 ms (with a settle pause before consuming).
  - 16 KB: sending +3–12%. Consuming unchanged (its run-to-run spread is larger than any difference).
  - Server-to-server bytes about 25% fewer, which matters more on real networks than on this loopback test.
- `scripts/live-regression.sh` has an **upgrade** scenario. With `OLD_SERVER=<older NexusMQ.Server.dll>` it writes data with the old server and
  checks that the new one reads every message, matches a 20 KB random body by SHA-256, and converts the journal. CI builds the previous commit of
  `main` on every push and runs it.
- `Sample.Benchmark`: `NEXUSMQ_SETTLE_MS` waits between the send and consume phases.

## 1.13.1: connections on Windows (found by the first GitHub CI run)
- On the Windows runner every cluster test failed with "No leader elected", and an HA failover test timed out. `localhost` resolves to `::1` and
  `127.0.0.1`. The test servers listen on IPv4 only, and Windows takes ~2 s to refuse the IPv6 attempt. .NET tries addresses in order, so the
  server-to-server WebSocket (2 s connect timeout) never reached the IPv4 address.
- `NexusConnect` (client library) races all of a host's addresses and keeps the first that connects. It is used for every outgoing connection:
  Raft HTTP and WebSocket, the standby's replication stream, and the client's HTTP and push connections.
- Tested with a listener whose accept queue is full (attempts get no answer) placed first in the address list: connected through the
  second address in milliseconds, and the test fails when the race is removed.

## CI/CD (Phase 9)
- `.github/workflows/ci.yml`: build and test on ubuntu-latest and windows-latest (test classes run sequentially via `xunit.runner.json`),
  pack with `-ci.N` versions and install the CLI tool from the packages, and build and smoke-test the Docker image.
- `.github/workflows/release.yml` (tags `v*.*.*`): test, pack, push to GitHub Packages (and nuget.org if `NUGET_API_KEY` is set),
  create a GitHub Release, and push a multi-arch image to ghcr.io with semver and latest tags.
- Package metadata: MIT license, repository URL and commit (Source Link), `.snupkg` symbols, deterministic CI builds, and a configurable package-ID prefix.
- Checked locally: actionlint + shellcheck are clean, the pack job's commands produce correct packages, and the whole test suite passes against the real
  xUnit v2 assertion library compiled from source.

## Raft PreVote (Phase 19)
- Before raising its term, a server whose election timer expired asks the others "would you vote for me?" (`HandlePreVote`): the
  same checks as a real vote (no live leader, term, log up to date), but nothing is recorded. Only with a majority of yes does it run
  a real election. A server that is cut off gets no majority, so its term never moves.
- Peers agree on it when they connect: the Raft socket advertises `pre-vote` next to `binary-append`, and HTTP has
  `POST {api}/raft/prevote`. A peer without either (1.17 and older) is counted as yes without being asked, which is the old behaviour.
- `RaftStatus.PreVoteRounds` / `ElectionsStarted` show it working.
- Measured with three real servers, one of them cut off for 10 s through a TCP proxy and then reconnected:

  | | cut-off server's term | after reconnecting |
  |---|---|---|
  | 1.17.0 | 1 → 7 | forced an election (term 8) and took over as leader |
  | 1.18.0 | stayed 1 | followed the same leader, same term, no election |

- `live-regression.sh` (upgrade section, also run in CI) now starts a real mixed cluster: one server of this version and two of the
  previous release. This version is elected with the older servers' votes, the older ones elect each other, this version rejoins
  without an election and takes over again, and all confirmed messages are kept. The checks fail when older peers are not counted.
- Found and fixed while repeating the tests 10×: a server whose election was split stayed "candidate", and the first version of the
  PreVote check only let followers try again, so it could get stuck. The tests now run 25× clean.

## Compared with other Raft systems, leadership transfer (Phase 20, 1.19)
- Compared NexusMQ's elections with etcd raft, HashiCorp Raft, Kafka KRaft (KIP-996) and RabbitMQ Ra; the table is in
  `docs/CLUSTER.md`. Main gap: **leadership transfer** (Raft thesis §3.10), which all of them except KRaft have.
- `RaftNode.TransferLeadershipAsync(target?)`: refuse new writes (retryable 503), wait until the target has every entry, send
  `TimeoutNow`; the target campaigns at once, skipping PreVote, with `Transfer` set on its vote so voters skip the leader check.
  Given up after about two election timeouts, and the leader carries on.
- `HandleTimeoutNow` only accepts its current leader's request, in the current term, with its log complete (the raft-rs 234
  late-message problem cannot start an election).
- Negotiated: socket call kind 5 with the `timeout-now` feature, `POST {api}/raft/timeout-now`; older servers cannot be targets.
- Uses: `nexusmq cluster transfer [id]`, **make leader** in the dashboard, `POST /api/cluster/leader/transfer`, automatic on a clean
  leader shutdown (`TransferLeadershipOnShutdown`, an `ApplicationStopping` hook) and when the leader removes itself.
- `Cluster:PreVote` option (default on), as in etcd, Ratis and openraft.
- Tests (each sabotage-checked): hand-over to a named server and to the most up-to-date one, a transfer that cannot finish is
  given up and writes resume, stray/late TimeoutNow ignored, self-removal hands over, Ra issue 439 scenario, PreVote off; on real
  servers over both links and on a clean shutdown. The crash tests keep the hand-over off so they still test crashes.

## Planned leader restart, measured (Phase 21, 1.19)
- Measured a clean stop of the leader (SIGTERM, like a service stop or `docker stop`) of three real servers under steady
  traffic (`nexusmq-chaos` now reports `longestPauseMs`, the longest gap between confirmed sends, counting a gap still open at the end):

  | | stopping took | writes paused |
  |---|---|---|
  | 1.18.0 | 30.1 s | 30.2 s |
  | 1.19, hand-over off | 0.22–0.23 s | 2.7–2.8 s (an election) |
  | 1.19, hand-over on (default) | 0.22–0.44 s | 0.23–0.31 s |

- **Found by measuring: stopping any cluster server took 30 s**, and a stopping leader blocked writes all that time. The web host
  waits up to 30 s for open requests on shutdown, and the other servers' Raft WebSocket links (and clients' push connections, and a
  standby's stream) only ended when the other side closed them. Meanwhile the stopping leader kept sending heartbeats, so no one
  else took over. Now one shutdown hook runs in order: hand over (it needs those links), stop Raft (`RaftNode.Stop`: no heartbeats,
  votes or elections, as if gone), then end the long-lived connections (`NexusNode.Closing`).
- The .NET client waited a fixed 500 ms when no server could name a leader; now 50, 100, 200, 400, then 500 ms. That took the
  hand-over pause from 0.57–0.59 s to the figures above.
- `scripts/live-regression.sh` scenario `restart` (also in CI): a clean leader stop under traffic must hand over, stop within 5 s,
  pause writes under 1.5 s with no loss and no failed send; then `nexusmq cluster transfer` to a chosen server. A duplicate is a
  warning, not a failure (at-least-once: a completion that arrives during the hand-over is refused, so that message comes again).
- On GitHub's runner: planned restart 207 ms pause, leader removing itself under traffic 210 ms (it hands over too), a hard-killed
  leader 3.3 s (an election).
- The in-process cluster tests now take 1–3 s each instead of 30–60 s (they were waiting for the same 30 s on every stop).

## Tests on xUnit 4 (1.19)
- xUnit 4 runs on Microsoft Testing Platform v2, and the .NET 10 SDK needs `global.json` (`"test": {"runner":
  "Microsoft.Testing.Platform"}`) for `dotnet test` to use it. The VSTest packages (Microsoft.NET.Test.Sdk, xunit.runner.visualstudio,
  coverlet.collector) were removed. Run the tests with `dotnet test --project tests/NexusMQ.Tests` or Visual Studio 2026's Test Explorer.
- CI writes the results as TRX with xUnit's own reporter (`--report-xunit-trx`).

## Reads from any server (Phase 22, 1.20)
- Compared with Consul (`?stale`, with `X-Consul-LastContact` / `X-Consul-KnownLeader`) and etcd (serializable reads from a member's
  applied state); both keep strong reads as the default and make stale reads opt-in per request. NexusMQ does the same.
- `ReadModelStore` (Core) wraps the store a follower or standby applies committed changes to, and keeps an index (entity →
  sequence number → state). It is built on the first stale read and then updated by every applied write, so a stats request is a
  count, not a journal scan. Writes take a reader lock and the build takes the writer lock, so each write lands either in what the
  build loads or in the index after it.
- `?stale=true` on `GET` stats, topology, metrics and peek lets a follower/standby answer from it (the 503 guard lets those through;
  access keys are checked as before). Headers `X-NexusMQ-Stale`, `X-NexusMQ-LastContact`, `X-NexusMQ-KnownLeader`; `maxStaleMs`
  bounds the age. `RaftStatus.LeaderContactMs` tracks when the leader last reached a follower (votes no longer reset it).
- Client `StaleReads` / `MaxStaleness`, CLI `--stale` / `--max-stale-ms`, dashboard on a follower shows its own copy (labelled,
  leader-only columns as "—", write buttons hidden), follower metrics add `nexusmq_copy_last_contact_ms`.
- Found while testing: the in-memory store keeps nothing (the broker holds messages), so an HA standby without durable storage has
  no copy; stale reads are not offered there instead of answering zeros.
- Tests (sabotage-checked): the copy's counts equal the broker's across sends, scheduling, completion, defer, dead-lettering,
  abandon, sweep, resubmit, purge and delete/recreate, before and after the index is built; peek matches; writes during the build
  are not lost (with the lock removed the test fails 3 of 3); on real servers a follower and a standby answer with the right
  numbers and headers, refuse without `?stale`, honour `maxStaleMs`, check keys and still refuse writes. Checked the dashboard in
  headless Chrome on a leader and a follower. Regression scenario `restart` checks it on every push.

## Monitoring a cluster (Phase 23, 1.21)
- `/api/metrics` adds each server's Raft state (`PrometheusExporter.RenderCluster`): role and node id, leader flag, term, log,
  commit and applied positions, leader-contact age, PreVote/election/hand-over counters; on the leader also voters, majority,
  reachable voters and per-server lag and contact. Followers' queue gauges carry `copy="true"`.
- `docker-compose.cluster.yml` gains Prometheus (`prometheus-cluster.yml`: all servers, Monitor key, `stale=true`, alert rules) and
  Grafana (new "NexusMQ cluster" dashboard as home). The single-server dashboard's gauges now select `copy!="true"`, so it is
  right in a cluster too (it would have counted each queue three times).
- Eight alerts (now twelve) with `promtool` unit tests for each (firing and not firing).
- Found while checking against real servers: without `stale=true` Prometheus gets 503 from followers and marks them down.
- No Docker or Prometheus in the build sandbox (release downloads and the Go module mirror are blocked), so locally the real
  servers' `/api/metrics` were parsed with the official Prometheus Python parser and every metric the dashboards and alerts use was
  checked to exist. The full stack runs in CI (`scripts/check-monitoring.sh`, also usable locally): see `docs/CLUSTER.md`.
  First CI run: all checks passed; after the leader was stopped, ServerDown and QuorumAtRisk fired about 70 s later (their 1-minute
  wait) and cleared about 10 s after it was back; NoLeader stayed quiet.
- **Found by the Windows CI run: `/api/metrics` on Windows ended every line with `\r\n`** (`StringBuilder.AppendLine`), but
  Prometheus' text format uses `\n`. Fixed (the exporter writes `\n` itself); the cluster test now asserts there is no `\r`.

## Alerts that reach someone (Phase 24, 1.22)
- `docker-compose.cluster.yml` gains Alertmanager (port 9093); Prometheus sends its alerts there.
- `deploy/alertmanager/alertmanager.yml`: every alert to every NexusMQ server's alert inbox; critical alerts also to an `oncall`
  receiver with commented e-mail and Microsoft Teams (Workflows, `msteamsv2_configs`) examples; grouping, reminders, and an
  inhibit rule (NoLeader holds back warnings).
- **Alert inbox on every server** (`NexusAlertInbox`): `POST /api/alerts/alertmanager` takes Alertmanager's webhook (version 4),
  `GET /api/alerts` lists them; Monitor right for both. In memory and outside Raft on purpose: the alerts that matter most
  (no leader, quorum lost) come when nothing can be written to the cluster, so the standby guard lets `/alerts` through on
  followers and with no leader. Keyed by fingerprint; a late "firing" retry cannot undo "resolved"; resolved alerts kept 24 h;
  at most 500.
- Keys may now also be sent as `Authorization: Bearer <key>` (what Alertmanager's `http_config.authorization` sends, on every
  version; custom headers need a recent one).
- Dashboard Alerts panel (only when there are alerts), `nexusmq alerts [--firing]`, `NexusAdminClient.GetAlertsAsync`.
- Tests: inbox unit tests (state, out-of-order retries, label identity, order, expiry, capacity); a real server left alone with
  no leader accepts the webhook and lists the alert, and refuses it without a key (fails if the guard exemption or Bearer support
  is removed); live regression: a Send key gets 403, a Monitor key 200, the CLI lists it. `scripts/check-monitoring.sh` now checks
  the Alertmanager config and that stopping the leader puts NexusMQServerDown in both running servers' inboxes, resolved after.

## Runbooks and `nexusmq doctor` (Phase 25, 1.23)
- `docs/RUNBOOK.md`: for each alert and each doctor finding, what it means, how to check and how to fix, with the commands.
  Every alert rule has a `runbook_url` to its section (promtool tests updated); the alert inbox keeps it, and the dashboard
  (**what to do**), `nexusmq alerts` and the doctor show it. `scripts/check-monitoring.sh` checks that every alert links to an
  existing section and that the link reaches the inbox.
- `nexusmq doctor` (`NexusDoctor` in the client library): asks every given server for its status, a keyless read and its
  firing alerts and stats, then reports reachability, key rights, the leader (and a cut-off old leader), quorum against the
  majority, even voter counts, lag and leader contact, members not checked, non-members, versions, clocks (HTTP `Date`,
  corrected for Kestrel's once-a-second header), open brokers, plain HTTP to other machines, firing alerts and dead letters; for a
  pair, two primaries and a disconnected or lagging standby. Most serious first; exit 1 on errors, `--strict` for warnings, `--json`.
- `/api/replication/status` now includes the server's `version`, so a half-finished upgrade shows.
- Tests: 10 diagnosis tests on recorded answers (each check, the order, alerts shown once, dead letters from the leader;
  sabotage-checked), a test against three real servers (healthy, a wrong key, then a stopped follower reported as quorum at
  risk), and the `cluster` regression runs the CLI with a server stopped (warning, exit 0, `--strict` exit 1) and after it is back.

## Backup and restore, getting started guide (Phase 26, 1.24)
- `GET /api/backup` (broker-wide Manage, audited): topology, every entity's stored messages (dead letters, scheduled,
  deferred, session state) and runtime keys (hashes). In a cluster any member answers from its committed state
  (`RaftNode.ExportCommittedAsync`, under the apply lock: one consistent snapshot, like the one a new follower gets; the
  standby guard lets it through on followers); a standby from its copy under its apply gate; otherwise from the broker
  (`ExportState`, each entity atomic: a message moved between entities at that instant can appear twice, never vanish).
- Restore in steps, so large backups fit in requests and every step goes through the normal write path (the Raft commit
  barrier in a cluster, the replication log on a primary): `POST /api/restore/topology` (`Broker.ImportTopology`: forwarding
  set after every target exists), `POST /api/restore/messages/{path}` in batches of 500 messages / 4 MB
  (`MessageEntity.Import`: new sequence numbers; enqueue time, delivery count, expiry, schedule, deferral and dead-letter
  details kept; locked → active; a passed schedule → active; duplicate detection learns the ids; session state too),
  `POST /api/restore/keys` (`ImportKeys`: only names that do not exist).
- Client `BackupAsync` / `RestoreAsync` (refuses entities that already hold messages unless merging; dry run) and
  `NexusBackups` (gzipped file, format check, summary); CLI `backup [--out]`, `backup inspect`, `restore [--merge]
  [--no-keys] [--dry-run]`.
- `docs/GETTING-STARTED.md`: a new web API (sender + background handler) and console app from `dotnet new`, with the local
  package feed, dead letters and the CLI. Run as written against real servers before publishing.
- Runbook: "Rebuilding from a backup" (a cluster that lost its majority for good).
- Tests: broker export/import of everything (forwarding order, locked/deferred/scheduled states, session state, dedup;
  sabotage-checked); two real servers (1,200 messages in batches, dead letters, a runtime key's secret working on the new
  server, dry run, 409 on a second restore, merge, Manage right, audit); a cluster backup from a follower restored into the
  cluster and visible on every server; regression scenario `backup` with the CLI (gzip, inspect, dry run, restore, refusal,
  data surviving a restart of the restored server, a non-backup file refused).

## Scheduled backups (Phase 27, 1.25)
- `NexusMQ:Backup` (`Every`, `Folder`, `Keep`, `SkipWhereClientsAre`): `NexusBackupScheduler`, a hosted service on every server,
  writes the same export as `GET /api/backup` to `nexusmq-backup-<server>-<UTC>.json.gz` (temporary name, renamed when complete;
  partial files removed after a failure) and keeps the newest `Keep`. The schedule follows the newest existing file, so a restart
  adds no backup; failures retry within 5 minutes.
- Where: a cluster leader skips while it reaches another voter (rechecked every minute, so after a leader change the roles swap);
  a primary skips while a standby is connected. Each follower keeps copies on its own disk; with every follower down the leader
  takes them itself.
- `GET /api/backup/status` (Monitor; every server answers for itself, also with no leader), `POST /api/backup/now` (Manage);
  client `GetBackupStatusAsync` / `BackupNowAsync`; CLI `backup status`, `backup now`; dashboard **Backups** panel; doctor
  check (off, overdue, failing, fine); metrics `nexusmq_backup_interval_seconds`, `_last_success_timestamp_seconds`,
  `_last_size_bytes`, `_failures_total`, `_skipping`; alert `NexusMQBackupTooOld` (promtool tests) with a runbook section.
- Tests: a real server writing on schedule, pruning to `Keep` and restoring the newest file elsewhere; off by default,
  `backup now` needing Manage while Monitor may read the status; a restart keeping the schedule; a cluster where followers write
  and the leader does not (fails when the skip rule is removed); doctor cases. CI on Windows runs a restore drill with the
  self-contained setup: scheduled backup on one server, restored into a new one, all 25 messages back.
- Docs paths now point to `E:\projects-claude` (the folder moved).

## Distributed tracing (Phase 28, 1.26)
- Client (`NexusTracing`, ActivitySource `NexusMQ.Client`): a `send {entity}` Producer activity; every message sent carries the
  current W3C context as application properties `traceparent` / `tracestate` (computed when serializing, so the caller's message
  object is not changed; a message that already has one keeps it). Processors and session processors run each handler in a
  `process {entity}` Consumer activity whose parent is the message's context (`Diagnostic-Id` from Azure Service Bus is read too);
  failures set the status and record the exception. `NexusTracing.StartProcessActivity` for hand-written receive loops.
- Server (ActivitySource `NexusMQ.Server`): `publish {entity}` around storing a send (child of the traced request, linked to
  every message's context) over HTTP and WebSocket, and `deliver {entity}` when a traced message goes to a consumer (pull or push).
  Untraced traffic makes no spans. Traced requests are named after their route (`POST /api/send/{**path}`).
- `NexusOtlpExporter`: an OTLP/HTTP JSON exporter with no package dependencies (the build has no NuGet access, and apps should not
  need OpenTelemetry packages to see a trace): ActivityListener on the configured sources, honours the caller's sampled flag,
  drops beyond 20,000 queued spans, posts every 2 s. Server: `NexusMQ:Tracing` (`OtlpEndpoint`, `ServiceName`, or the standard
  `OTEL_*` variables), with only requests from traced callers recorded. Apps: `AddNexusMQTracing(...)` (also names their
  requests after the route). With the OpenTelemetry SDK, `AddSource("NexusMQ.Client")` is enough.
- `docker-compose.cluster.yml`: Jaeger (16686, OTLP 4318) and the servers export to it.
- Tests: a real server with a stand-in OTLP collector: a request → send → server request, publish and deliver → handler, all one
  trace with the right parents (fails when the context is not put on the message); untraced traffic exports nothing; a message's
  own `traceparent` is kept; the OTLP JSON (hex ids, kinds, typed attributes, status). `scripts/check-monitoring.sh` sends a traced
  message to the cluster and finds the request, publish and deliver spans in Jaeger. Also run by hand: the getting-started OrderApi
  with `AddNexusMQTracing`, one trace across order-api and nexusmq (`POST /orders` → `send orders` → `POST /api/send/{**path}` →
  `publish orders` → `deliver orders` → `process orders`).
- Test runner (local) now disposes `IAsyncDisposable` test classes, as xUnit does.

## Message priorities (Phase 29, 1.27)
- `QueueOptions.MaxPriority` (0 = off, 1–255), like RabbitMQ's `x-max-priority`, on queues and subscriptions; `Priority` on
  `OutgoingMessage` / `BrokerMessage` / `NexusMessage` (wire field `priority`, omitted when 0), shown by peek, receive and push.
- The active set is now ordered by (priority descending, sequence number) with a sequence-number index (`MessageEntity.ActiveSet`),
  so taking the next message stays O(log n); without `MaxPriority` the order is the old FIFO. Priorities above the maximum count as
  the maximum, below 0 as 0 (RabbitMQ's rule); changing `MaxPriority` re-sorts the waiting messages. Abandoned messages return to
  their place; dead-letter queues stay FIFO.
- Sessions: FIFO inside a session whatever the priorities (order is the point of a session); the highest waiting priority decides
  which session is handed out next.
- Committed-only delivery in a cluster still stops at the first unconfirmed message in delivery order. The priority is part of
  the stored and replicated message, so a new leader rebuilds the same order; backups keep it. SQL filters can use `sys.Priority`.
- Client `NexusMessage.Priority`, `NexusQueueOptions.MaxPriority`; CLI `send --priority n`, `create queue --max-priority n`, peek
  shows `priority=n`; dashboard message browser shows `pN`.
- Mixed versions: a server before 1.27 ignores the field, so priorities only take effect once every server is upgraded.
- Tests: ordering, FIFO without priorities, the cap, abandon, re-sorting on update, sessions, subscriptions and `sys.Priority`,
  validation, a restart from disk and dead letters (fails when the ranking is removed); over HTTP with binary and JSON sends, push
  with a processor; a cluster whose leader is killed delivers in priority order from the new leader; CLI regression. Benchmark
  unchanged (single server WebSocket about 10,600 msg/s).

## Dead-letter insight (Phase 30, 1.28)
- `DeadLetterGrouping` (Core): dead letters group by reason plus an error pattern, the description with GUIDs, ISO times, long hex
  strings and numbers replaced by `<guid>`, `<time>`, `<hex>`, `<n>` and spaces collapsed (cut at 300 characters). The group id is
  the first 10 hex digits of SHA-256(reason, pattern), so it stays the same between calls and servers. Each group has a count,
  the locked count, first and last dead-letter time (the dead-letter queue's enqueue time), the sources, an example description,
  the highest sequence number and 5 sample sequence numbers.
- `Broker.DeadLetterGroups(path)`, `ResendDeadLetterGroup(path, id, upTo, dryRun)` (each message through `ResendMessage`, back
  to where it failed) and `DeleteDeadLetterGroup(...)`. `upTo` (the group's highest sequence number when you looked) keeps
  messages that fail later out of the action. Locked messages are skipped and counted; a resend that is refused (target full or
  gone) keeps the message and reports `Failed` and the first error. The path can be the entity or its `/$deadletter`.
- HTTP: `GET /api/deadletters/groups/{**path}` (Listen, like peek), `POST /api/deadletters/resend|delete/{**path}?group=&upTo=&dryRun=`
  (Manage, audited). In a cluster they go through the leader like the other message operations, so the result is replicated.
- Metrics: `nexusmq_messages_deadlettered_by_reason_total{entity,reason}`, and a `reason` tag on the OpenTelemetry counter.
  At most 32 distinct reasons per server; custom reasons past that count as `other`.
- Client `GetDeadLetterGroupsAsync`, `ResendDeadLetterGroupAsync`, `DeleteDeadLetterGroupAsync`; CLI `nexusmq deadletters <entity>
  [resend|delete <group>] [--dry-run] [--all] [--json]` (without `--all` the CLI looks up the group's `upTo` first); dashboard: a
  groups table above the dead-letter messages with **resend group** / **delete group**, which run a dry run and confirm the count.
- Runbook `NexusMQDeadLetters` now starts from the groups.
- Tests: patterns, grouping (custom and built-in reasons, subscriptions), resend with `upTo`, dry runs, locked messages, a failing
  resend, delete, the metric cap (sabotage: ignoring `upTo` or the reason fails them); over HTTP with rights (Listen may look,
  Manage on another entity is refused), audit and metrics; a cluster where the leader is killed before and after a group resend;
  CLI regression. 322 tests.

## Consumer insight (Phase 31, 1.29)
- `NexusConsumerRegistry` (AspNetCore, one per server on `NexusNode.Consumers`): WebSocket subscriptions are registered on
  subscribe and removed on unsubscribe or disconnect, with key (the audit log's actor), client name, address, mode, prefetch,
  sessions and the session held now, messages in flight (the subscription's unsettled count) and messages delivered. HTTP receives
  (`/receive`, `/sessions/receive`) count per (entity, key, client, address, mode) while a receive waits and for
  `NexusMQ:ConsumerActivityWindow` (default 2 minutes; long-polls wait up to 60 s) after the last one; a quiet spell longer than
  the window starts a new run. At most 5,000 pull entries, oldest dropped. Entity paths compare case-insensitively.
- Clients name themselves: `NexusClientOptions.ClientName` (default `app@machine`, `""` for none), sent as `X-NexusMQ-Client`
  (escaped) on HTTP and on the WebSocket upgrade (`?client=` works too); the server keeps 100 characters.
- `GET /api/consumers` (broker-wide Monitor) and `GET /api/consumers/{**path}` (Monitor on that entity): the consumers plus every
  entity's waiting messages and push/pull counts. Leader / primary only (consumers connect there); 404 for an unknown entity.
- Metrics: `nexusmq_entity_consumers{entity,kind,via="push|pull"}` for every entity, 0 included, on the server that has the broker.
  Alert `NexusMQNoConsumers` (warning, 10 minutes): waiting messages and a consumer count of 0; it needs the consumer series, so
  servers before 1.29 never fire it. promtool tests (fires; not with a consumer, not without the series, not for a follower's copy,
  not for an empty queue). Runbook section.
- Doctor: an info finding per entity with messages waiting and no consumer. CLI `nexusmq consumers [entity] [--json]`. Dashboard:
  a Consumers column (a red 0 when messages wait) and a Consumers panel. Client `GetConsumersAsync`, `NexusConsumersReport.Unconsumed`.
- Tests: the registry (push lifetime, pull window, runs, counts, case, report, metric with and without a registry, cap); a real
  server with a processor holding 3 messages (key, escaped client name, prefetch, in flight, delivered, metric, gone after stop), a
  receiver counted while it waits and for the window after, scoped Monitor rights, 404 and the doctor (each fails when its tracking
  is removed); a cluster where the processor is listed by the new leader after the old one is killed; CLI regression with a
  listening CLI. 331 tests.

## 1.29.1: "server not started" now says so (from a build log on Windows)
- Reported: running `Sample.Benchmark` with no server ended, after the 15 s connect timeout, in `TaskCanceledException` →
  `TimeoutException` instead of "connection refused". "localhost" gave two addresses; one was refused, the other never answered,
  and `NexusConnect` waited for it. Now, once a loopback address is refused, the other loopback addresses get 3 s
  (`NexusConnect.LoopbackGrace`; a server on the same machine answers at once), then the refusal is reported. Other addresses
  are not affected. Test: 127.0.0.1 refused plus a silent 127.0.0.2 fails in 3 s with ConnectionRefused (20 s timeout before).
- `Sample.Benchmark`, `Sample.Producer` and `Sample.Consumer` check the server first and print "Cannot reach NexusMQ at …: start
  the server first" with exit code 1.
- The test project no longer prints ~370 xUnit1051 warnings per build (`NoWarn`: the tests bound their own waits); the two
  xUnit1031 tests (blocking `.Result` / `Task.WaitAll`) now await. 332 tests.

## Queue limits and back-pressure (Phase 32, 1.30)
- `QueueOptions.MaxSizeInBytes` (message bodies, like RabbitMQ's `x-max-length-bytes`) next to `MaxSizeInMessages`, and
  `Overflow` (`RejectNew` default; `DropOldest`, RabbitMQ's `drop-head`; `DeadLetterOldest`, reason `MaxSizeExceeded`). Queues
  and subscriptions; validated (no negatives, known policy).
- Sizes are tracked, not scanned: every message enters an entity through `Persist` (or `Restore` at start / on a new leader) and
  leaves through `Unpersist`, which keep a per-sequence size map and a total (`MessageEntity.SizeBytes`). Locked, scheduled and
  deferred messages count.
- Making room: oldest waiting (active) messages by sequence number; locked, scheduled and deferred ones are never evicted. What has
  to go is worked out first, so a send that cannot fit (only locked messages left, or a message bigger than the whole byte limit)
  changes nothing and is refused. Evictions go through the store, so in a cluster they are committed and replicated with the send.
- Dead-lettering evicted messages happens after the entity's lock; only the first eviction follows `ForwardDeadLetteredMessagesTo`,
  evictions it causes elsewhere stay in their own dead-letter queue (found by a test: two full entities forwarding dead letters to
  each other overflowed the stack).
- Lowering a limit below the current content evicts (or refuses) on the next send, not at once.
- Stats: `SizeBytes`, `MaxSizeInMessages`, `MaxSizeInBytes`, `Overflow`, `FillRatio` (the larger of messages and bytes against
  their limits). Followers' copies report 0 for sizes. Metrics `nexusmq_entity_size_bytes`, `_max_messages`, `_max_bytes`,
  `_fill_ratio` (leader / single server), `nexusmq_messages_overflowed_total{entity,action}` and the OTel counter
  `nexusmq.messages.overflowed`. Alerts `NexusMQEntityNearlyFull` (≥ 80% for 5 minutes) and `NexusMQEntityOverflowing`
  (any in 10 minutes), with promtool tests and runbook sections.
- Doctor: warning from 80%, error when full, saying what the policy will do; percentages and numbers culture-independent.
- Client `NexusQueueOptions.MaxSizeInBytes` / `Overflow` (`NexusOverflowPolicy`), `NexusEntityStats` size fields; CLI
  `--max-bytes 10MB --overflow reject|drop-oldest|dead-letter-oldest`, `stats` columns SIZE and FULL; dashboard **Full** column.
- Tests: size through every way in and out (complete, defer, abandon to dead letter, dead-letter, cancel schedule, resend, purge),
  byte limit refusal, drop-oldest by count and by bytes, locked never evicted, dead-letter-oldest with reason and groups, the
  forwarding ping-pong, restart, validation, subscriptions, metrics (sabotage: not counting restored bytes, evicting locked ones);
  over HTTP (429, fill, policies, doctor warning and error, 400); a cluster whose new leader counts the bytes and whose drop
  survives another leader change; CLI regression. 344 tests.

## Arabic dashboard (1.31)
- The dashboard has an English / Arabic switch: the **العربية** / **English** button in the header, `?lang=ar|en` (remembered in
  the browser), or the browser's language on the first visit. Arabic sets `dir="rtl"` on the page, so the layout mirrors
  (CSS uses logical properties: `text-align:start/end`, `margin-inline-*`, `inset-inline-end`), with an Arabic-capable font stack.
- One dictionary (`AR`) keyed by the English text; `t('...', args)` for everything the script writes, and a pass over the static
  markup (text, placeholders, titles). Names that must match the CLI and docs stay as they are: entity names, reason codes, rights,
  exchange types, and alert texts from Prometheus. Names, paths, URLs, bodies and errors are isolated (`<bdi>`, `dir="ltr"`) so
  they read correctly inside Arabic text. Dates use `ar-u-ca-gregory-nu-latn`: Gregorian, digits 0–9 (`ar-SA` would be Hijri).
- Found and fixed on the way: the page defined `ago()` three times and the last (taking a date) won, so the Servers panel's "Last
  answer" read milliseconds as dates (about 20,000 days). Now `agoMs()` (milliseconds) and `since()` (a time), once each.
- Wide tables fit better in both languages: headers and the buttons cell wrap, entity paths break after `/`.
- `docs/GUIDE-AR.md` rewritten for the Arabic dashboard: switching language, every column and button with its English name,
  consumers, fill level, dead-letter groups, activity, keys, servers, alerts, backups, the newer CLI commands and an Arabic ↔
  English glossary. New screenshots (`docs/guide/ar-*.png`) taken in headless Chrome from a running demo; no script errors.
- Tests: every `t('...')` text and every static text and title has an Arabic entry (fails when one is removed), the direction
  switch, the date locale and the single duration helpers.

## Retries with back-off (Phase 33, 1.32)
- `QueueOptions.RetryDelay` (0 = off, the old behaviour), `RetryBackoff` (`Exponential` default: `RetryDelay × 2^(failures-1)`;
  or `Fixed`), `MaxRetryDelay` (cap, 10 minutes by default) and `RetryJitter` (up to 20% shorter, so many failed messages do not all
  come back at the same moment). Queues and subscriptions; validated (delay up to a day, cap up to 7 days, known kind). Refused on
  session entities: a waiting message would let later messages of its session go first.
- A failure is an abandon or an expired lock (a crashed consumer). The failed message stays in the entity, counts towards its
  limits, and waits with `RetryAfterUtc` set; the sweep makes it deliverable when the time has passed. When `MaxDeliveryCount` is
  reached it is dead-lettered at once, without waiting. A message whose TTL ends while it waits expires on time.
- `Abandon` with a delay: `receiver.AbandonMessageAsync(m, TimeSpan)` and `args.AbandonMessageAsync(TimeSpan)` in a processor,
  over HTTP (`retryAfterMs` on settle) and WebSocket. It overrides the entity's delay (0 = at once), works on entities without one
  (for a "429, retry after 30 s" from a downstream service), up to 7 days; refused on sessions except 0.
- Stored as an active message with `RetryAfterUtc`, so it survives restarts and leader changes with the same time (the leader
  writes it; followers keep the leader's value, not their own clock or jitter), and an older server that reads it simply delivers
  it. Restore of a backup clears it.
- Stats `Retrying` (not in `Active`); peek shows `RetryAfterUtc`. Metrics `nexusmq_entity_retrying_messages`,
  `nexusmq_messages_retry_delayed_total` and the OTel counter `nexusmq.messages.retry_delayed`.
- Client `NexusQueueOptions.RetryDelay`, `RetryBackoff` (`NexusRetryBackoff`), `MaxRetryDelay`, `RetryJitter`,
  `NexusReceivedMessage.RetryAfterUtc`, `NexusEntityStats.Retrying`. CLI `create queue --retry-delay 5s --retry-backoff
  exponential|fixed --max-retry-delay 10m --retry-jitter`, `receive --abandon --retry-after 30s`, `stats` column RETRYING, peek
  `retry in 12s`; durations accept `500ms`, `30s`, `5m`, `2h`, `1d`. Dashboard: `+N↻` next to Active and a **Retrying** tag in the
  message browser, in both languages.
- Tests: fixed and exponential delays through real deliveries, the cap and no overflow at 200 failures, jitter range, explicit
  delays and their limits, expired locks, dead-lettering without waiting, TTL while waiting, restart keeps the time and the limits,
  delete, purge, backup, metrics and validation (sabotage: no restore, no doubling, no sweep, purge forgetting them); over HTTP and
  WebSocket (policy from a throwing handler, a handler's own delay, options round-trip, 400 for sessions); a cluster whose new leader
  keeps the time; CLI regression. 371 tests.

## Pausing entities (Phase 34, 1.33)
- `EntityStatus` (`Active`, `SendDisabled`, `ReceiveDisabled`, `Disabled`, as in Azure Service Bus) with `StatusChangedUtc` and a
  free-text `StatusReason` (up to 200 characters), kept in the entity's options, so it is saved with the topology, replicated in
  a cluster, kept by a new leader and by backups.
- `Broker.Pause(path, send, receive, reason)` adds to what is paused; `Resume(path, send, receive)` takes away. Only these change
  it: declaring an existing entity again (as apps do at start-up) keeps its status, found while designing it: an app restarting
  during an incident would otherwise resume the queue someone paused.
- **Receives paused:** messages are accepted and kept, nothing is handed out (pull, push, next session). Receivers wait as usual
  and consumers stay connected; resuming signals the entity, so waiting receivers and push subscriptions get the messages at
  once. Messages already locked can be completed, abandoned, renewed; TTL, retries and dead-lettering keep working, and the
  dead-letter queue stays readable.
- **Sends paused:** new messages are refused with `EntityDisabled` (HTTP 409), and so are topic, exchange and forwarding routes
  into it (like a full `RejectNew` entity). Consumers keep draining it. Subscriptions pause receives only: refusing a topic's
  copy would fail every send to the topic.
- HTTP `POST /api/pause/{**path}?what=send|receive|all&reason=` and `POST /api/resume/{**path}?what=` (Manage on the entity,
  audited); dead-letter queues and unknown entities are refused. Stats `Status`, `StatusChangedUtc`, `StatusReason` (also on a
  follower's copy). Metrics `nexusmq_entity_send_paused`, `nexusmq_entity_receive_paused`,
  `nexusmq_entity_paused_since_timestamp_seconds`. Alert `NexusMQEntityPaused` (still paused after an hour) with promtool tests;
  `NexusMQNoConsumers` no longer fires for an entity whose receives are paused. Runbook section.
- Doctor: a finding per paused entity (info, warning after an hour) with what, how long, the reason and the resume command; no
  "no consumer" finding for it. Client `PauseAsync`, `ResumeAsync` (`NexusPause`), `NexusEntityStats.Status`, `SendPaused`,
  `ReceivePaused`. CLI `pause <entity> [--send | --receive] [--reason]`, `resume`, stats column PAUSED. Dashboard: a ⏸ tag with
  what is paused, since when and why, and **pause** / **resume** buttons, in both languages.
- Mixed versions: a server before 1.33 ignores the status, so while one leads, a paused entity delivers and accepts as usual.
- Tests: receives held and resumed (a waiting receiver gets the message within a second), abandon while paused, sends refused
  directly, through an exchange and a forward, dead letters and expiry while paused, pauses adding up, subscriptions and their
  topic, re-declaring, sessions, restart and a follower's copy, metrics (sabotage: no receive gate, a re-declare resuming, no
  signal on resume, no send check, the copy without status); over HTTP and WebSocket (rights, 409, audit, a processor idling and
  continuing, consumers and the doctor); a cluster whose new leader keeps the pause; CLI regression. 387 tests.

## Finding messages (Phase 35, 1.34)
- `MessageSearch.Run(peek, filter, from, max, scanLimit)` (Core): reads the entity through peek in pages of 1,000 and keeps what
  the SQL filter matches; nothing is locked, removed or counted as a delivery, and the entity is never held for long. Because it
  only needs peek, a follower or standby answers it from its own copy (`?stale=true`), like peek.
- The subscriptions' filter language plus system properties for stored messages: `sys.SequenceNumber`, `sys.DeliveryCount`,
  `sys.State` (Active, Locked, Scheduled, Deferred), `sys.EnqueuedTimeUtc` / `sys.ScheduledEnqueueTimeUtc` / `sys.RetryAfterUtc`
  (ISO 8601 UTC text, so `> '2026-12-18T09:00'` compares as time), `sys.DeadLetterReason`, `sys.DeadLetterErrorDescription`,
  `sys.DeadLetterSource`, `sys.Size` (body bytes) and `sys.Body` (UTF-8 text, for `LIKE '%C-17%'`).
- Up to `max` matches (1–1000, default 100) after looking at up to `scanLimit` messages (default 100,000, at most 1,000,000);
  `nextFromSequence` says where to continue, null when the whole entity was searched.
- Found while building it: parsed filters were cached forever (fine for a few subscriptions, not for typed searches). The cache
  is now cleared at 2,000 expressions.
- HTTP `GET /api/search/{**path}?filter=&max=&from=&scanLimit=` (Listen on the entity, like peek; 400 with the parser's message
  for a bad filter). Client `receiver.SearchMessagesAsync(...)` (`NexusSearchResult`) and `SearchAllMessagesAsync` (every page).
  CLI `nexusmq search <entity> "<filter>" [--dlq] [--max 20] [--from seq] [--json]` (`--dlq` searches the dead-letter queue
  too). Dashboard: a filter box above the messages (peek or DLQ view) with how many matched in how many messages, in both languages.
- Tests: application and system properties, state, tries and time, dead letters by reason, description and source, paging by
  matches and by scan limit (every match once across pages), bad requests, the cache bound, a follower's copy (sabotage: cursor
  off by one, unbounded cache, `max` ignored); over HTTP with quotes, `&`, `%` and Arabic in filters, 2,200 messages across pages,
  nothing locked, scoped Listen rights; a cluster follower answering with `?stale` and refusing without it; CLI regression.
  397 tests.

## Acting on search results (Phase 36, 1.35)
- `Broker.ApplyToMatching(path, filter, Resend|Move|Delete, to, upTo, dryRun, max)`: finds the matches with the search (pages
  of 1,000, up to 1,000,000 messages looked at) and acts on each through the single-message operations (`ResendMessage`,
  `DeleteMessage`), so limits, pauses, duplicate detection, routing and cluster replication all apply as usual.
  - **Resend** copies to `to` or the same entity; from a dead-letter queue it moves back to where each message failed (delivery
    count and dead-letter details cleared), as resending one message does. **Move** removes the originals (`to` is required
    except for dead letters). **Delete** removes them.
  - `upTo`: only messages up to that sequence number, so a dry run's count is what is acted on (`UpTo` in its result); later
    arrivals are left alone. Locked messages are skipped by moves and deletes. A refused copy (full, paused, duplicate, no route)
    keeps its original and is counted as failed with the first reason. `max` (default 10,000, at most 100,000) with `More`.
  - Checked before anything happens: the action, `max`, a missing or pointless destination (move to itself, delete with one),
    an unknown destination, the filter.
- HTTP `POST /api/messages/bulk/{resend|move|delete}/{**path}?filter=&to=&upTo=&dryRun=&max=` (Manage on the entity and on `to`,
  audited). Client `Admin.ApplyToMatchingAsync` (`NexusBulkAction`, `NexusBulkResult`). CLI `nexusmq search <entity> "<filter>"
  --resend [--to x] | --move --to x | --delete --yes [--dry-run] [--dlq]`: a dry run first, then exactly those messages; delete
  needs `--yes`. Dashboard: **resend matches**, **move matches**, **delete matches** next to the search results, each confirming
  the dry run's count, in both languages.
- Tests: dry run then delete with a locked message and a late arrival, dead letters back to their source by reason, copy vs move
  (copies made in place are not copied again), refused copies into a full and a paused queue, bad requests changing nothing,
  1,200 matches over page boundaries with `max` and `More` (sabotage: `upTo` ignored, a dry run that acts, a move keeping the
  originals, `max` overshooting across pages, the last found only after strengthening the test); over HTTP (dry run and `upTo`
  with a late arrival, quotes and `&` in the filter, audit, rights on the entity and on the destination); a cluster whose next
  leader keeps a bulk move; CLI regression. 406 tests.

## Scheduled messages (Phase 37, 1.36)
- `MessageEntity.GetScheduled(max)` / `Broker.GetScheduled(path, max)`: the scheduled messages by due time (then sequence
  number), with the count and the next and last due time. `Reschedule(seq, at)`: a new due time; the message's expiry moves with
  it (time-to-live counts from the scheduled time); a time that has passed makes it deliverable at once and wakes waiting
  receivers. Not scheduled → 400 saying what it is; gone → 404; more than 10 years ahead → 400. Stored like any change, so it
  survives restarts and leader changes.
- Bulk: `BulkAction.Reschedule` with `rescheduleAt` or `shiftBy` (negative = earlier) on `ApplyToMatching`; only scheduled
  messages match (the filter is ANDed with `sys.State = 'Scheduled'`), with the same dry run, `upTo` and `max` as the other bulk
  actions. Cancelling every match is the existing bulk delete.
- HTTP `GET /api/scheduled/list/{**path}?max=` (Listen, like peek), `POST /api/scheduled/reschedule/{**path}?seq=&at=` (Send, like
  cancelling), `POST /api/messages/bulk/reschedule/{**path}?filter=&at=|shiftSeconds=` (Manage). Client
  `sender.GetScheduledMessagesAsync`, `sender.RescheduleMessageAsync`, `Admin.RescheduleMatchingAsync`. CLI `nexusmq scheduled
  <entity>` (by due time, local times), `scheduled <entity> cancel <seq>`, `scheduled <entity> reschedule <seq> --at <time> |
  --in 2h | --now` (`--at` is local unless it says Z or +03:00), `search ... --reschedule --at|--in|--shift -30m|--now`.
  Dashboard: the Scheduled count opens a scheduled view (due time and "in 2 h", **deliver now**, **reschedule** with `+2h`, `-30m`,
  a date or `now`, **cancel**) and **reschedule matches** by the search results, in both languages.
- Tests: order by due time, reschedule later (held back, expiry moved), to now (delivered, waiting receiver woken), not scheduled
  / gone / too far, restart, bulk by shift and to a time (active messages with the same properties untouched, a shift into the
  past delivers), bulk validation (sabotage: expiry not moved, no wake-up, not stored, non-scheduled matched); over HTTP on a
  subscription, deliver now, bulk shift, rights (Listen lists, Send reschedules one, bulk needs Manage); a cluster whose next
  leader keeps the new time; CLI regression. 416 tests.

## Webhook delivery (Phase 38, 1.37)
- `QueueOptions.Webhook` (`WebhookOptions`: `Url`, `Secret`, `MaxConcurrency` 1–64, `Timeout` 1 s–5 min and shorter than the
  lock duration) on queues and subscriptions, set with `Broker.SetWebhook(path, options | null)`. Like the pause status it is
  kept when an app declares the entity again. Refused on session entities (parallel requests would break the order) and dead-letter
  queues; only http and https URLs.
- `NexusWebhookDispatcher` (AspNetCore, a hosted service) runs on the server that has the broker. Every second it compares the
  topology with its workers, so new, changed and removed webhooks, a lost leadership and a new leader's broker are picked up.
  A worker peek-locks up to `MaxConcurrency` messages and POSTs each: the body as is with its content type,
  `X-NexusMQ-Entity`, `-Message-Id`, `-Sequence-Number`, `-Delivery-Count`, `X-NexusMQ-Message` (JSON with subject, ids, time and
  properties, non-ASCII escaped so Arabic text survives a header), `traceparent` when the message has one, and with a secret
  `X-NexusMQ-Signature: t=<unix>,v1=<hex HMAC-SHA256 of "t.body">` (Stripe-style, with a timestamp against replays).
  - 2xx completes. 4xx (but 408 and 429) and redirects (not followed) dead-letter at once with reason `WebhookRejected` and the
    status plus the start of the endpoint's answer. Anything else, a timeout or no connection is abandoned with back-off: the
    endpoint's `Retry-After` (up to an hour), else the entity's retry delay (Phase 33), else 5 s doubling to 10 minutes; on the
    last delivery it is dead-lettered with reason `WebhookFailed`.
  - Each worker is listed as a push consumer (key `(webhook)`), so `nexusmq consumers`, the doctor and `NexusMQNoConsumers` see it.
  - Found by the tests: a worker could still POST a message sent right after its webhook was removed (it noticed only at the next
    reconcile); handing such messages back made the worker take them again in a loop until they were dead-lettered. Now a
    worker checks its webhook before and after each receive and stops when it changed, handing back what it took. Also found:
    the in-flight count leaked on success.
- `NexusWebhookSignature.Sign/Verify` (client library) for the receiving service (5-minute tolerance, constant-time compare).
- HTTP `GET /api/webhooks` (Monitor: state delivering/idle/failing/paused, delivered, retried, rejected, in flight, consecutive
  failures, last success, last error and status), `PUT|DELETE /api/webhooks/{**path}` (Manage, audited). URLs are shown as
  scheme, host and path (query strings hidden), and `GET /api/topology` shows secrets as `***`; backups keep them.
- Metrics `nexusmq_webhook_deliveries_total{entity,result=ok|retry|rejected}`, `nexusmq_webhook_in_flight`,
  `nexusmq_webhook_consecutive_failures`, `nexusmq_webhook_last_success_timestamp_seconds`; alert `NexusMQWebhookFailing`
  (failures and no success for 10 minutes, for 5 minutes) with promtool tests; runbook section; doctor warning after 3 failures
  in a row.
- Client `Admin.SetWebhookAsync`, `RemoveWebhookAsync`, `GetWebhooksAsync`; CLI `nexusmq webhooks`, `nexusmq webhook <entity> set
  --endpoint <url> [--new-secret | --secret s] [--concurrency 4] [--timeout 10s]` (not `--url`: found by the regression, that is
  the server's address), `webhook <entity> remove`; dashboard **Webhooks** panel in both languages.
- Tests: signatures (tampering, wrong secret, old timestamps, several v1 values, bad headers), the request (body, ASCII-only
  headers, content type), settings checked, kept on re-declare and restart, redacted for monitoring (sabotage: in-flight leak,
  no stop after removal, re-declare dropping it, 429 treated as rejected, secret shown); against a real endpoint: signed
  delivery with Arabic properties and `traceparent`, retry delay and `Retry-After`, 4xx and last-try dead letters with the
  endpoint's words, timeouts, at most `MaxConcurrency` at once, pause, re-declare, removal, validation, rights, consumers and the
  doctor; a cluster whose next leader takes over delivery; CLI regression with a Python receiver. 425 tests.

## Archive and replay (Phase 39, 1.38)
- `QueueOptions.Archive` (`ArchiveOptions`: `Retention` 1 minute–365 days, default 7 days; `MaxMessages` 1–10,000,000, default
  1,000,000) on queues and subscriptions, set with `Broker.SetArchive(path, options | null)`; like the webhook and the pause it is
  kept when an app declares the entity again.
- Every queue and subscription has an archive sub-entity `entity/$archive` next to its dead-letter queue. When archiving is on,
  a completed message (complete, or receive-and-delete) is copied there with `ArchivedAtUtc` and an expiry of now + retention;
  beyond `MaxMessages` the oldest copy goes. Abandoned, dead-lettered, deleted, purged and expired messages are not archived (they
  were not processed). Expired copies are dropped by the sweep, never dead-lettered. Turning archiving off keeps what is there
  until its retention ends. Stored like any entity: kept on restart, replicated in a cluster, in backups, deleted with its entity.
- An archive can be peeked, searched (`sys.ArchivedAtUtc` is new in the filter language) and have single messages resent, purged
  or deleted; receiving from it and sending to it are refused, and so is moving out of it.
- `Broker.Replay(path, from, until, filter, to, upTo, dryRun, max)`: archived in `[from, until)` and matching the filter, resent
  as copies to `to` (default the entity itself) through the bulk machinery (dry run, `upTo`, locked/failed counts). Copies get a
  new `MessageId` (so duplicate detection does not drop a replay) with `nexusmq-original-message-id` and `nexusmq-replayed: true`,
  delivery count 0; the archive keeps its copies. Bulk resend from an archive is a replay too.
- Stats `Archived` (also on a follower's copy); metric `nexusmq_entity_archived_messages`.
- HTTP `PUT|DELETE /api/archive/settings/{**path}` (Manage), `GET /api/archive/summary/{**path}` (Listen: archiving, retention,
  count, oldest and newest), `POST /api/replay/{**path}?from=&until=&filter=&to=&upTo=&dryRun=&max=` (Manage on the entity and on
  `to`). Client `Admin.SetArchiveAsync`, `RemoveArchiveAsync`, `GetArchiveAsync`, `ReplayAsync`; `NexusReceivedMessage.ArchivedAtUtc`.
  CLI `nexusmq archive <entity> [set --keep 7d [--max n] | off]`, `nexusmq replay <entity> [--from 2h|<time>] [--until …]
  [--filter "…"] [--to x] [--dry-run]` (dry run, then exactly those). Dashboard: an **archive (N)** button per entity opens the
  archive in the message browser (an **Archived** tag with when), where search and **resend matches** replay, in both languages.
- Tests: only completed messages archived and only when on, not receivable or sendable, searchable, retention and the cap (dropped,
  not dead-lettered), replay by time and filter to the entity and elsewhere with new ids past duplicate detection, settings
  checked, kept on re-declare and restart, a follower's count, metrics, archiving off keeps old copies, deleting the queue deletes
  its archive (sabotage: receive-and-delete not archived, no retention, replays keeping ids, re-declare dropping it, the archive
  outliving its queue); over HTTP with a processor (archived, searched, replayed back to it), time ranges, destinations and
  rights; a cluster whose next leader has the archive and replays it; CLI regression. 433 tests.

## Packaging
`NexusMQ.Core`, `NexusMQ.Client` and `NexusMQ.AspNetCore` are NuGet packages (`pack.ps1` → `nupkg/`).
See `docs/USING-IN-YOUR-PROJECT.md`.

## Roadmap
- **Phase 1 (done)**: queues, exchanges, topics/subscriptions, peek-lock, DLQ, TTL, scheduling, dedup, durable journal, HTTP API, dashboard, client SDK.
- **Phase 2 (done)**: message sessions + session state, SQL filters, ASP.NET Core integration (embedded broker, DI, hosted handlers), NuGet packages.
- **Phase 3 (done)**: WebSocket push with prefetch and abandon-on-disconnect, auto-forwarding, SQL rule actions, metrics (Meter + Prometheus), benchmark sample.
- **Phase 4 (done)**: access keys with per-entity rights, sessions over push, Docker image + Prometheus/Grafana compose, dashboard rates.
- **Phase 5 (done)**: runtime key management (API, CLI, dashboard), `nexusmq` CLI tool, live-server integration tests.
- **Phase 6 (done)**: audit log, per-key rate limits, message browser (view/resend/delete), HTTPS guide + Docker TLS + client options.
- **Phase 7 (done)**: primary/standby replication, manual and automatic failover, multi-URL client failover, HA compose file.
- **Phase 8 (done)**: Raft cluster with majority-confirmed writes, automatic leader election, catch-up by log or snapshot, cluster compose file.
- **Phase 9 (done)**: GitHub Actions CI (Linux + Windows), release pipeline to GitHub Packages, nuget.org and ghcr.io, Dependabot, and the release guide.
- **Phase 10 (done)**: runtime membership changes (learners, join mode, leader stickiness) and committed-only delivery.
- **Phase 11 (done)**: performance (group commit, batched apply, no per-batch state rewrite, no file watcher on the data) and the live regression script.
- **Phase 12 (done)**: Servers panel in the dashboard (members, roles, health, lag; add and remove servers; follower and standby guidance).
- **Phase 13 (done)**: server-to-server WebSocket transport, pipelined replication (opt-in), binary message bodies for push.
- **Phase 14 (done)**: binary send batches with automatic JSON fallback for older servers.
- **Phase 15 (done)**: binary journals and Raft log with checksums, converting old files in both directions.
- **Phase 16 (done)**: binary AppendEntries between servers (negotiated), append-format counters, automatic upgrade test in CI.
- **Phase 17 (done)**: server setup (scripts, start-with-Windows task, tested on a Windows runner), Dependabot updates, first GitHub release.
- **Phase 18 (done)**: Windows service (no extra package), tested install/restart/crash/stop on a Windows runner; tests on xUnit v3.
- **Phase 19 (done)**: Raft PreVote: a server cut off from the network no longer raises its term, so when it comes back it follows the
  leader again instead of forcing an election. Negotiated with peers, so mixed-version clusters keep working during an upgrade.
- **Phase 20 (done)**: compared with etcd, HashiCorp Raft, Kafka KRaft and RabbitMQ Ra; leadership transfer (CLI, API,
  dashboard, clean shutdown, self-removal) and a PreVote switch.
- **Phase 21 (done)**: measured a planned leader restart; fixed the 30 s shutdown wait; faster client retries; regression scenario.
  Tests on xUnit 4; GitHub Actions updates (checkout 7, setup-qemu 4, build-push 7).
- **Phase 22 (done)**: reads from any server (`?stale`, like Consul and etcd): stats, topology, metrics and peek on followers
  and standbys; client, CLI and dashboard.
- **Phase 23 (done)**: monitoring a cluster: Raft metrics on every server, Prometheus + Grafana in the cluster compose file,
  cluster dashboard, eight tested alerts, end-to-end check in CI.
- **Phase 24 (done)**: Alertmanager in the cluster compose file (e-mail and Teams examples), an alert inbox on every server
  shown on the dashboards and in the CLI, keys as Bearer tokens.
- **Phase 25 (done)**: runbooks for every alert (`runbook_url`, shown on the dashboard, CLI and Alertmanager) and
  `nexusmq doctor`, which checks a cluster, pair or server and says what to fix.
- **Phase 26 (done)**: backup and restore (`nexusmq backup` from any server, `nexusmq restore` into a server or cluster),
  disaster-recovery runbook, and a getting-started guide for new .NET projects.
- **Phase 27 (done)**: scheduled backups inside the server (followers take them, leader skips), status in the CLI,
  dashboard, doctor, metrics and an alert; restore drill on Windows in CI.
- **Phase 28 (done)**: distributed tracing: `traceparent` on every message, spans in the client and the server, an OTLP exporter
  with no dependencies (`AddNexusMQTracing`), Jaeger in the cluster compose file.
- **Phase 29 (done)**: message priorities (`MaxPriority`, `Priority`), sessions and the cluster included.
- **Phase 30 (done)**: dead-letter insight: dead letters grouped by reason and error in the API, CLI and dashboard; resend or
  delete a whole group (with a dry run and `upTo`); dead letters by reason in the metrics.
- **Phase 31 (done)**: consumer insight: who consumes each entity (push and recent pulls) with key, client name, prefetch, in
  flight and last activity, in the API, CLI, dashboard, metrics and doctor; alert `NexusMQNoConsumers`.
- **Phase 32 (done)**: queue limits and back-pressure: byte limits, overflow policies (reject, drop oldest, dead-letter oldest),
  fill level in stats, CLI, dashboard, metrics and doctor, two alerts.
- **Phase 33 (done)**: retries with back-off: entity retry delay (fixed or exponential, capped, optional jitter), abandon with a
  delay from receivers and processors, kept through restarts and leader changes; visible in peek, stats, CLI, dashboard and metrics.
- **Phase 34 (done)**: pausing entities: sends, receives or both on a queue (receives on a subscription), with a reason, from the
  API, CLI and dashboard; consumers stay connected; kept by re-declares, restarts and leader changes; doctor, metrics and an alert.
- **Phase 35 (done)**: finding messages: SQL filters over stored messages (application properties, delivery count, state, times,
  dead-letter details, size, body) in the API, client, CLI and dashboard, also on followers; pages through large entities.
- **Phase 36 (done)**: acting on search results: resend, move or delete every match (dead letters back to where they failed),
  with a dry run and `upTo`, in the API, client, CLI and dashboard.
- **Phase 37 (done)**: scheduled messages: by due time, cancel and reschedule one or every match (to a time or by a shift), in
  the API, client, CLI and dashboard.
- **Phase 38 (done)**: webhook delivery: queues and subscriptions push to an HTTP endpoint (signed, retried with back-off,
  dead-lettered with the endpoint's answer), status in the API, CLI, dashboard, metrics, doctor and an alert.
- **Phase 39 (done)**: archive and replay: completed messages kept per entity for a retention period, searchable, and replayed by
  time range and filter to the entity or elsewhere, in the API, client, CLI and dashboard.
- **Phase 40 (next)**: hardening the cluster tests: four different cluster tests each failed once under load in phases 36–38 and
  passed when run again. Find what each waits for (elections, contact windows, reconnects), make them wait on conditions rather
  than fixed times, and run the cluster tests several times in CI so a rare failure shows up before a release.
- **Later**: a published benchmark on proper hardware.
