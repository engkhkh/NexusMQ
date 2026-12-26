# NexusMQ runbook: what to do when…

Every alert in `deploy/prometheus/nexusmq-alerts.yml` links here (`runbook_url`), and so does every problem `nexusmq doctor` reports.
Each section says what it means, how to check, and how to fix it.

**Start here:** `nexusmq --url http://mq-1:5680,http://mq-2:5680,http://mq-3:5680 --key <key> doctor` checks the whole cluster
in a few seconds and lists what is wrong, most serious first. Give it **all** your servers' URLs and a key with the Monitor right.

Commands below use `nexusmq --url <all servers> --key <key>`, shortened to `nexusmq …`.

| Alert / finding | Severity | Section |
|---|---|---|
| NexusMQNoLeader | critical | [No leader](#nexusmqnoleader) |
| NexusMQMoreThanOneLeader | critical | [More than one leader](#nexusmqmorethanoneleader) |
| NexusMQServerDown | warning | [Server down](#nexusmqserverdown) |
| NexusMQQuorumAtRisk | warning | [Quorum at risk](#nexusmqquorumatrisk) |
| NexusMQFollowerLagging | warning | [Follower lagging](#nexusmqfollowerlagging) |
| NexusMQFollowerOutOfContact | warning | [Follower out of contact](#nexusmqfolloweroutofcontact) |
| NexusMQFrequentElections | warning | [Frequent elections](#nexusmqfrequentelections) |
| NexusMQDeadLetters | info | [Dead letters](#nexusmqdeadletters) |
| NexusMQNoConsumers | warning (doctor: info) | [No consumers](#nexusmqnoconsumers) |
| NexusMQEntityNearlyFull | warning (doctor: warning, error when full) | [Nearly full](#nexusmqentitynearlyfull) |
| NexusMQEntityOverflowing | warning | [Overflowing](#nexusmqentityoverflowing) |
| NexusMQEntityPaused | warning (doctor: info, warning after an hour) | [Paused](#nexusmqentitypaused) |
| NexusMQWebhookFailing | warning (doctor: after 3 failures in a row) | [Webhook failing](#nexusmqwebhookfailing) |
| NexusMQBackupTooOld | warning | [Backups too old](#nexusmqbackuptooold) |
| doctor only | | [Open broker](#open-broker), [Plain HTTP](#plain-http), [Clocks](#clocks), [Mixed versions](#mixed-versions), [Even number of voters](#even-number-of-voters), [Server not checked](#server-not-checked), [Key rejected](#key-rejected), [Standby](#standby) |

---

## NexusMQNoLeader

**Means:** no server has led for 30 seconds. Nothing can be sent, received or changed. Clients wait and retry
(`FailoverWaitTime`), then fail. Messages already confirmed are safe on disk.

**Usual cause:** fewer than a majority of voters are running or can reach each other (2 of 3, 3 of 5).

**Check:**
- `nexusmq … doctor` or `nexusmq … replication status`: which servers answer, and what each thinks (role, term, leader).
- On each server: is the process or service running (`Get-Service NexusMQ`, `docker compose ps`, `systemctl status`)? Its log
  says why it stopped.
- Can the servers reach each other on the URLs in `Cluster:Nodes` (firewall, DNS, a changed IP)? The same cluster `Secret` on all?

**Fix:** start the stopped servers or restore the network between them. As soon as a majority can talk, they elect a leader
within a few seconds, with no data loss. Do **not** wipe a server's data folder to "fix" it: that throws away its copy of the
confirmed messages.

If servers are lost for good (disk gone) and only a minority is left, the cluster cannot elect a leader on its own:
see [Rebuilding from a backup](#rebuilding-from-a-backup).

## NexusMQMoreThanOneLeader

**Means:** for over a minute, two servers each report that they lead. Raft allows only one leader per term, so the extra one is
an old leader that was cut off and has not noticed yet. It cannot confirm writes (it has no majority), so nothing is lost, but
clients sent to it wait and retry.

**Check:** `nexusmq … replication status`: compare the `term` of the two leaders. The one with the **lower** term is stale.

**Fix:** a stale leader steps down by itself once it fails to reach a majority (check-quorum), so this should clear on its own.
If it does not, restart the stale server; it rejoins as a follower. A leader that keeps doing this points to a one-way network
problem (it can send but not receive): check firewalls between the servers.

## NexusMQServerDown

**Means:** Prometheus has not been able to read a server's `/api/metrics` for a minute. In a cluster the others keep working
while a majority is up.

**Check:**
- Is it running? `Get-Service NexusMQ` / `docker compose ps` / `systemctl status`, and its log.
- Does it answer at all? `curl http://<server>:5680/api/health`.
- If it answers but Prometheus says down: the scrape key (`apiKey`, needs Monitor) was changed or removed, or `stale=true` is
  missing from the scrape (followers then answer 503).

**Fix:** start it again. It catches up from the leader (from the log, or a snapshot if it was away long), with no manual step.
If it keeps crashing, its log says why (disk full, a port in use, a damaged file). Keep its data folder.

## NexusMQQuorumAtRisk

**Means:** the leader reaches exactly a majority of voters (2 of 3, 3 of 5). Everything works, but **one more failure stops
all writes**.

**Check:** `nexusmq … doctor` names the unreachable voters; the dashboard's Servers panel shows each server's health.

**Fix:** bring the missing server back (see [Server down](#nexusmqserverdown)). If it is gone for good, replace it:
`nexusmq … cluster remove <old id>`, then start a new server in join mode and `nexusmq … cluster add <id> <url>`
(see `docs/CLUSTER.md`). Do one change at a time.

## NexusMQFollowerLagging

**Means:** a server has been over 1,000 log entries behind the leader for 2 minutes. It still counts towards the majority once it
catches up, but while behind it cannot help confirm new writes, which brings the cluster closer to [quorum at risk](#nexusmqquorumatrisk).

**Check:** disk and CPU on that server (a slow or full disk is the usual cause), and the network between it and the leader.
`nexusmq … replication status` shows `log`, `committed` and `applied` per server.

**Fix:** remove the bottleneck. A server that falls too far behind is sent a snapshot automatically. If it never catches up,
move it to faster storage (`FlushToDisk` makes disk speed matter most).

## NexusMQFollowerOutOfContact

**Means:** a server has not heard from the leader for over 5 seconds, for a minute. It is cut off from the leader (but still
answers Prometheus), so its stale reads are getting old and it cannot help confirm writes.

**Check:** the network path from the leader to that server (firewall changes, a proxy between servers that does not pass
WebSocket upgrades, DNS). `nexusmq --url <that server> --key … replication status` shows who it thinks leads.

**Fix:** restore the path. With PreVote (on by default) it rejoins without disturbing the cluster once it can reach the others.
If a proxy is in the way, set `Cluster:Transport=Http` or allow WebSocket upgrades on `/api/raft/ws`.

## NexusMQFrequentElections

**Means:** more than 3 elections in 15 minutes. Leaders keep changing, and each change pauses writes for 1–3 seconds. Planned
hand-overs (`cluster transfer`, clean restarts) are not counted.

**Check:** are servers restarting (crash loop, out of memory, an orchestrator killing them)? Is the network between servers
dropping packets? Is a server's CPU starved so heartbeats arrive late?

**Fix:** fix the restarts or the network. If the servers are far apart (tens of ms), raise `Cluster:ElectionTimeoutMs`
(default 1500) on all of them, keeping `HeartbeatMs` well below it.

## NexusMQDeadLetters

**Means:** messages were moved to a dead-letter queue in the last 10 minutes: a consumer abandoned them too many times
(`MaxDeliveryCount`), they expired, or a consumer dead-lettered them on purpose.

**Check:** `nexusmq … deadletters orders` (or the dashboard's **DLQ** button) groups the dead letters by reason and error
(ids and numbers ignored), with a count and when each group started and last grew. A group that started at the time of a
deployment points at that deployment. `nexusmq … peek 'orders/$deadletter'` shows single messages.
`nexusmq_messages_deadlettered_by_reason_total` shows which reason is growing.

**Fix:** fix the consumer or the message, then send a group back:
`nexusmq … deadletters orders resend <group> --dry-run` (count), then without `--dry-run`. Only messages that were in the
group when the command looked are touched, so new failures after a bad fix stay for you to see. Remove a group of messages you
do not want with `deadletters orders delete <group>`. `resubmit orders` (all) and `resend 'orders/$deadletter' <seq>` (one)
still work.

**Find one:** to find a particular customer's or order's dead letter, search instead of paging:
`nexusmq … search orders "customerId = 'C-17'" --dlq`, or `"sys.DeadLetterErrorDescription LIKE '%timeout%'"` on
`orders/$deadletter` (or the dashboard's filter box in the DLQ view). To send back or delete exactly what a filter finds
(rather than a whole group): `nexusmq … search "orders/$deadletter" "customerId = 'C-17'" --resend` (or `--delete --yes`;
`--dry-run` first to count), or **resend matches** / **delete matches** in the dashboard.

**Prevent:** if the reason is `MaxDeliveryCountExceeded` and the cause is a downstream system that was briefly down, the
retries came back too fast to outlast it. Give the queue a back-off (`create queue orders --retry-delay 5s --max-retry-delay 10m`,
or `RetryDelay` in code): failed messages then wait 5 s, 10 s, 20 s … between attempts, shown as RETRYING in `stats` and `+N↻`
on the dashboard, instead of using up their deliveries in a second.

## NexusMQNoConsumers

**Means:** an entity has had messages waiting for 10 minutes and nothing consuming it: no WebSocket subscriber (a processor or
`AddNexusMQHandler`) and no HTTP receive in the last 2 minutes (`NexusMQ:ConsumerActivityWindow`). The messages are safe but
nobody processes them; with a time-to-live they will expire into the dead-letter queue.

**Check:** `nexusmq … consumers` lists every consumer with its key, client (`app@machine`), address, prefetch, messages in
flight and last activity, then the entities that wait with none. The dashboard has the same in its **Consumers** column and panel.
- The app that should consume it is not running, or crashes on start: look at its log.
- It runs but cannot connect: wrong URL, or its key was rotated, deleted or lacks Listen on this entity (the audit log shows
  `denied` entries for it: `nexusmq … audit --result denied`).
- It consumes a different path (a typo, or `topic` instead of `topic/subscriptions/name`).
- A subscription nobody reads any more: delete it, or it keeps collecting copies of every message.

**Fix:** start or fix the consumer. Messages that are waiting are delivered as soon as it connects. If the entity is no longer
used, delete it (`nexusmq … delete queue <name>`).

## NexusMQEntityNearlyFull

**Means:** a queue or subscription with a limit (`MaxSizeInMessages` or `MaxSizeInBytes`) has been at 80% or more of it for 5
minutes. Messages arrive faster than they are processed. When it reaches 100%, its `Overflow` policy applies: new sends are
refused (`RejectNew`, the default), or the oldest waiting messages are deleted (`DropOldest`) or dead-lettered
(`DeadLetterOldest`).

**Check:**
- `nexusmq … stats` (columns SIZE and FULL) or the dashboard's **Full** column: how full, against which limit.
- `nexusmq … consumers <entity>`: are consumers connected, how many messages they hold (`IN FLIGHT`), when they last took one.
  Few or none: see [No consumers](#nexusmqnoconsumers).
- In/s against Out/s on the dashboard: a burst that will drain by itself, or consumers that are slower than the senders for good.

**Fix:** add consumers or make them faster (`MaxConcurrentCalls`, `PrefetchCount`), or raise the limit
(`nexusmq … create queue <name> --max-size n --max-bytes 1GB` updates it). Keep a limit: it is what protects the server's memory
and disk from a backlog without end.

## NexusMQEntityOverflowing

**Means:** in the last 10 minutes an entity was full. The `action` label says what happened:
- `rejected`: sends were refused with `QuotaExceeded` (HTTP 429). Senders got an error: nothing was lost, but their work
  waits or fails, depending on how they handle it. A message bigger than the whole byte limit is always refused.
- `dropped`: the oldest waiting messages were **deleted** to make room (`Overflow: DropOldest`). Meant for data where only the
  latest matters (prices, positions, readings).
- `deadlettered`: the oldest waiting messages were moved to the dead-letter queue (reason `MaxSizeExceeded`).

**Check:** as for [Nearly full](#nexusmqentitynearlyfull); `nexusmq_messages_overflowed_total` shows how many. Dead-lettered
ones: `nexusmq … deadletters <entity>`.

**Fix:** as for [Nearly full](#nexusmqentitynearlyfull). After the backlog is gone, send dead-lettered ones back with
`nexusmq … deadletters <entity> resend <group>`. Dropped messages are gone: if that is not acceptable, use `RejectNew` or
`DeadLetterOldest`.

## NexusMQEntityPaused

**Means:** someone paused a queue or subscription (`nexusmq pause`, the dashboard's **pause** button or `PauseAsync`) more than
an hour ago and it is still paused. Pausing is deliberate, typically while a system the consumers depend on is repaired, but
it is easy to forget to resume:
- **Receives paused:** messages are accepted and kept (they count towards the entity's limits), nothing is delivered. Consumers
  stay connected and idle. Messages already handed out can still be completed. Time-to-live keeps running: messages that
  expire while paused go to the dead-letter queue as usual.
- **Sends paused:** new messages are refused with `EntityDisabled` (HTTP 409), and so is a topic or exchange route or a
  forward into it. Consumers keep emptying it. Subscriptions cannot pause sends (it would fail every send to their topic).

**Check:** `nexusmq … stats` (column PAUSED) or the dashboard (a **paused** tag with the reason and since when) shows what is
paused, why (the `--reason` given) and how many messages wait. The audit log shows who did it: `nexusmq … audit` (action
`POST /api/pause/{**path}`).

**Fix:** when the reason is dealt with, `nexusmq … resume <entity>` (or the dashboard's **resume**). Consumers that are connected
get the waiting messages at once; nothing needs restarting. Resume only one side with `--send` or `--receive`. If the backlog
is large, watch the FULL column and the consumers while it drains. Apps that declare their queues at start-up do not resume
them: only `resume` does.

## NexusMQWebhookFailing

**Means:** an entity pushes its messages to an HTTP endpoint (`nexusmq webhook <entity> set --endpoint …`), and for 10 minutes no request
has succeeded while some failed. NexusMQ keeps trying: 5xx, 408, 429, timeouts and refused connections are retried with
back-off (the endpoint's `Retry-After`, else the entity's retry delay, else 5 s doubling to 10 minutes) and dead-lettered with
reason `WebhookFailed` after the last delivery (`MaxDeliveryCount`). Other 4xx answers and redirects are dead-lettered at once
with reason `WebhookRejected`: the endpoint said the request itself is wrong.

**Check:** `nexusmq … webhooks` shows each webhook's state, counts, last success and last error (status code and the start of
the endpoint's answer); the dashboard's **Webhooks** panel the same. Dead letters say why:
`nexusmq … search "<entity>/$deadletter" "sys.DeadLetterReason LIKE 'Webhook%'"`.
- `Could not reach …` / `No answer within …`: the service is down, unreachable from the NexusMQ server (firewall, DNS) or too
  slow; raise `--timeout` (it must stay below the entity's lock duration) or lower `--concurrency` if it is overloaded.
- `HTTP 401/403`: the service refuses the signature or its own credentials; compare the secret on both sides.
- `HTTP 404`, `HTTP 301/302`: the URL is wrong; set it again with the right one.

**Fix:** repair the service or the URL (`nexusmq … webhook <entity> set --endpoint … [--secret …]`; setting it again changes it
in place). Messages still waiting are delivered as soon as requests succeed. Then send the dead letters back:
`nexusmq … search "<entity>/$deadletter" "sys.DeadLetterReason LIKE 'Webhook%'" --resend`. To stop pushing while the service
is repaired, `nexusmq … pause <entity> --receive` (messages wait) and `resume` afterwards.

## NexusMQBackupTooOld

**Means:** scheduled backups are on (`NexusMQ:Backup:Every`), but the newest backup on any server is more than two intervals
old. The doctor reports the same, and also a server whose last backup failed, or servers with no schedule at all.

**Check:** `nexusmq --url <server> --key … backup status` on each server: `last`, `skipping` and `last failure`.
- A **failure** is usually the backup folder: disk full, no write permission (a Windows service runs as its own account), or
  a network share that went away.
- **Every server skipping:** the leader (or primary) leaves backups to followers (standby) it can reach; if those have the
  schedule off, nobody takes them. Turn the schedule on for every server, or set `Backup:SkipWhereClientsAre=false`.
- No server answers `backup status`: older than 1.25.

**Fix:** fix the folder, then `nexusmq … backup now` on a follower to check it works at once. Copy backups off the
machine too (a backup on the same disk as the data does not survive that disk).

---

## Rebuilding from a backup

**When:** a cluster lost its majority for good (2 of 3 disks gone), or a single server's data is lost or damaged.

1. **Take a backup of what is left**, if any server still runs: a follower answers backups even with no leader.
   `nexusmq --url http://<surviving server>:5680 --key <master> backup --out D:\recovery\`
   Its copy holds everything it had applied: confirmed messages up to the moment it lost contact (`backup inspect` shows
   how long it had not heard from the leader). Otherwise use your latest scheduled backup.
2. **Start a new, empty cluster** (new data folders, same keys in configuration; `docs/CLUSTER.md`) and wait for a leader
   (`nexusmq … doctor`).
3. **Restore:** `nexusmq --url <all new servers> --key <master> restore D:\recovery\<file>.json.gz` (try `--dry-run` first).
4. Point applications at the new servers' URLs if they changed. Stop the old survivor so nothing writes to it.

Messages sent after the backup was taken are not in it. Messages in the backup that were already processed before the
failure may be delivered again: handlers must cope with a repeat (at-least-once).

## Open broker

**Means:** the server answered a request without any key: anyone who can reach it can read, send and delete messages and change
the configuration.

**Fix:** set `NexusMQ:ApiKey` (the master key) or `NexusMQ:AccessKeys` on every server and restart them. Give applications
their own keys with only the rights they need (`nexusmq keys create …`). See README "Access keys".

## Plain HTTP

**Means:** the doctor reached a server that is not on this computer over `http://`. Keys and message bodies cross the network
unencrypted.

**Fix:** serve HTTPS from Kestrel or put a TLS reverse proxy in front (`docs/TLS.md`), and use `https://` URLs in clients.

## Clocks

**Means:** a server's clock differs from this computer's by more than 3 seconds (measured from its HTTP `Date` header). Message
expiry (TTL), scheduled messages, lock expiry and duplicate detection windows use each server's clock, so after a leader change
they can expire early or late.

**Fix:** turn on time synchronisation on every server (Windows: `w32tm /resync`, the Windows Time service; Linux: chrony or
systemd-timesyncd). If only this computer is off, fix this computer.

## Mixed versions

**Means:** the servers run different NexusMQ versions. That is normal **during** a rolling upgrade (servers negotiate what they
support) but should not last.

**Fix:** finish the upgrade, one server at a time: hand over the leader first (`nexusmq … cluster transfer`) or let a clean stop do it.

## Even number of voters

**Means:** 2 or 4 voters. 4 voters need 3 for a majority, so they survive one failure, the same as 3 voters, with one more server
that can fail. 2 voters survive none.

**Fix:** add or remove one server (`nexusmq … cluster add` / `cluster remove`) to get 3 or 5.

## Server not checked

**Means:** the cluster has a member whose URL you did not give the doctor, so it could only see it from the leader's side.
Clients and tools only fail over to URLs they know.

**Fix:** add that server's URL to `--url` here, and to your applications' connection string.

## Key rejected

**Means:** the server answered 401 (key unknown) or 403 (the key lacks the Monitor right).

**Fix:** use a key with Monitor rights (`nexusmq keys create monitoring --rights Monitor`), or the master key. Keys must be the
same on every server of a cluster (`ApiKey` / `AccessKeys` in each server's configuration; runtime keys are replicated).

## Standby

For a primary/standby pair (`docs/HA.md`).

**Means:** the standby is not connected to the primary, has not heard from it recently, or is far behind; or two servers both
say they are primary (after a failover, the old primary came back as primary).

**Fix:** check the standby's `Replication:PrimaryUrl` and `PrimaryKey` (a broker-wide Manage key on the primary) and the network to the primary. With two
primaries, stop the one clients should not use, wipe nothing, and restart it as a standby of the other (`docs/HA.md`, Failover,
"After a failover"). A Raft cluster (`docs/CLUSTER.md`) cannot end up with two working leaders.
