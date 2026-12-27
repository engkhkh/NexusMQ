using System.Text.Json;
using NexusMQ.Cli;
using NexusMQ.Client;

// nexusmq — command-line tool for NexusMQ. Run "nexusmq help" for usage.
var a = new Args(args);
if (a.Has("version")) { Console.WriteLine(typeof(NexusClient).Assembly.GetName().Version); return 0; }

var url = a.Opt("url") ?? Environment.GetEnvironmentVariable("NEXUSMQ_URL") ?? "http://localhost:5680";
var key = a.Opt("key") ?? Environment.GetEnvironmentVariable("NEXUSMQ_KEY");
var json = a.Has("json");
var cmd = a.Next()?.ToLowerInvariant();

if (cmd is null or "help" or "-h" or "--help") { Help.Print(); return 0; }

using var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) => { e.Cancel = true; cts.Cancel(); };
await using var client = new NexusClient(url, key, new NexusClientOptions
{
    AllowUntrustedCertificates = a.Has("insecure"),
    // --stale: let a follower/standby answer stats, topology, metrics and peek from its own copy
    StaleReads = a.Has("stale"),
    MaxStaleness = a.Opt("max-stale-ms") is { } ms ? TimeSpan.FromMilliseconds(long.Parse(ms)) : null
});
var admin = client.Admin;
var jsonOut = new JsonSerializerOptions(JsonSerializerDefaults.Web) { WriteIndented = true, Converters = { new System.Text.Json.Serialization.JsonStringEnumConverter() } };

try
{
    switch (cmd)
    {
        case "demo":
            return await Demo.RunAsync(client, TimeSpan.FromMinutes(double.Parse(a.Opt("minutes") ?? "5")), cts.Token);

        case "stats":
        {
            var stats = await admin.GetStatsAsync(cts.Token);
            if (json) { Out.Json(stats, jsonOut); break; }
            Out.Table(["ENTITY", "KIND", "ACTIVE", "RETRYING", "LOCKED", "SCHEDULED", "DEFERRED", "DLQ", "SESSIONS", "ENQUEUED", "COMPLETED", "SIZE", "FULL", "PAUSED"],
                stats.Select(s => new[] { s.Path, s.Kind, $"{s.Active}", $"{s.Retrying}", $"{s.Locked}", $"{s.Scheduled}", $"{s.Deferred}", $"{s.DeadLetter}", $"{s.LockedSessions}", $"{s.TotalEnqueued}", $"{s.TotalCompleted}",
                    Out.Bytes(s.SizeBytes), s.MaxSizeInMessages > 0 || s.MaxSizeInBytes > 0 ? Math.Round(s.FillRatio * 100).ToString("0", System.Globalization.CultureInfo.InvariantCulture) + "%" + (s.Overflow == "RejectNew" ? "" : $" ({Out.OverflowShort(s.Overflow)})") : "-", PausedText(s) }));
            if (a.Has("stale"))
                Console.WriteLine("(--stale: a follower or standby answers from its own copy; LOCKED, SESSIONS, ENQUEUED and COMPLETED are known only to the leader and show 0)");
            break;
        }

        case "topology":
            Out.Json(await admin.GetTopologyAsync(cts.Token), jsonOut);
            break;

        case "metrics":
            Console.Write(await admin.GetMetricsTextAsync(cts.Token));
            break;

        case "send":
        {
            var entity = a.Required("entity");
            var body = a.Next() ?? a.Opt("body") ?? (Console.IsInputRedirected ? await Console.In.ReadToEndAsync(cts.Token) : null)
                       ?? throw new CliException("Give a body: nexusmq send <entity> <body | @file>, or pipe it in.");
            var bytes = body.StartsWith('@') ? await File.ReadAllBytesAsync(body[1..], cts.Token) : System.Text.Encoding.UTF8.GetBytes(body);
            var count = int.Parse(a.Opt("count") ?? "1");
            var sender = client.CreateSender(entity);
            var props = a.All("prop").Select(p => p.Split('=', 2)).ToDictionary(p => p[0], p => p.Length > 1 ? p[1] : "");
            NexusMessage Build(int i) => new(bytes)
            {
                Subject = a.Opt("subject"),
                SessionId = a.Opt("session"),
                CorrelationId = a.Opt("correlation-id"),
                ContentType = a.Opt("content-type") ?? (LooksLikeJson(bytes) ? "application/json" : "text/plain"),
                MessageId = a.Opt("message-id") is { } id ? (count > 1 ? $"{id}-{i}" : id) : null,
                ApplicationProperties = new Dictionary<string, string>(props),
                ScheduledEnqueueTime = a.Opt("delay") is { } d ? DateTimeOffset.UtcNow.AddSeconds(double.Parse(d)) : null,
                TimeToLive = a.Opt("ttl") is { } t ? TimeSpan.FromSeconds(double.Parse(t)) : null,
                Priority = a.Opt("priority") is { } pr ? int.Parse(pr) : 0
            };
            var delivered = 0;
            if (a.Opt("routing-key") is { } routingKey)
            {
                for (var i = 0; i < count; i++) delivered += (await sender.PublishAsync(routingKey, Build(i), cts.Token)).Delivered;
            }
            else
            {
                for (var i = 0; i < count; i += 500)
                    delivered += (await sender.SendMessagesAsync(Enumerable.Range(i, Math.Min(500, count - i)).Select(Build).ToList(), cts.Token)).Delivered;
            }
            Console.WriteLine($"sent {count} message(s) to {entity}, delivered to {delivered} destination(s)");
            break;
        }

        case "peek":
        {
            var entity = a.Required("entity");
            var msgs = await client.CreateReceiver(entity).PeekMessagesAsync(int.Parse(a.Opt("max") ?? "20"), long.Parse(a.Opt("from") ?? "0"), cts.Token);
            Out.Messages(msgs, json, jsonOut);
            if (!json && msgs.Count == 0) Console.WriteLine("(empty)");
            break;
        }

        case "search":
        {
            // Find messages with a SQL filter in an entity and (--dlq) its dead-letter queue; nothing is locked.
            var entity = a.Required("entity");
            var filter = a.Next() ?? a.Opt("filter") ?? throw new CliException("Give a filter: nexusmq search <entity> \"customerId = 'C-17'\"");
            var max = int.Parse(a.Opt("max") ?? "20");
            var paths = a.Has("dlq") ? new[] { entity, entity.TrimEnd('/') + "/$deadletter" } : [entity];
            NexusBulkAction? action = a.Has("resend") ? NexusBulkAction.Resend : a.Has("move") ? NexusBulkAction.Move
                : a.Has("delete") ? NexusBulkAction.Delete : a.Has("reschedule") ? NexusBulkAction.Reschedule : null;
            var shift = a.Opt("shift") is { } sh ? (sh.StartsWith('-') ? -ParseDuration(sh[1..], "--shift") : ParseDuration(sh.TrimStart('+'), "--shift")) : (TimeSpan?)null;
            var when = shift is null ? When(a) : null;
            if (action == NexusBulkAction.Reschedule && shift is null && when is null)
                throw new CliException("Say when: --at <time>, --in <duration>, --now, or --shift <+/-duration>.");
            if (action is { } act)
            {
                // Dry run first (counts and fixes upTo), then act on exactly those messages.
                var verb = act.ToString().ToLowerInvariant();
                var to = a.Opt("to");
                var exit = 0;
                foreach (var path in paths)
                {
                    var dry = act == NexusBulkAction.Reschedule
                        ? await admin.RescheduleMatchingAsync(path, filter, when, shift, dryRun: true, ct: cts.Token)
                        : await admin.ApplyToMatchingAsync(path, filter, act, to, dryRun: true, ct: cts.Token);
                    var lockedNote = dry.SkippedLocked > 0 ? $", {dry.SkippedLocked} locked (left alone)" : "";
                    if (a.Has("dry-run") || dry.Done == 0 || (act == NexusBulkAction.Delete && !a.Has("yes")))
                    {
                        if (json) { Out.Json(dry, jsonOut); continue; }
                        Console.WriteLine($"{path}: {dry.Matched} match(es) in {dry.Scanned:N0} message(s); would {verb} {dry.Done}{lockedNote}{(dry.More ? " (more after these: run again)" : "")}.");
                        if (act == NexusBulkAction.Delete && !a.Has("dry-run") && dry.Done > 0) Console.WriteLine("  Add --yes to delete them for good.");
                        continue;
                    }
                    var r = act == NexusBulkAction.Reschedule
                        ? await admin.RescheduleMatchingAsync(path, filter, when, shift, upTo: dry.UpTo, ct: cts.Token)
                        : await admin.ApplyToMatchingAsync(path, filter, act, to, upTo: dry.UpTo, ct: cts.Token);
                    if (r.Failed > 0) exit = 1;
                    if (json) { Out.Json(r, jsonOut); continue; }
                    Console.WriteLine($"{path}: {verb} {r.Done} of {r.Matched}{(r.SkippedLocked > 0 ? $", {r.SkippedLocked} locked (left alone)" : "")}"
                        + $"{(r.Failed > 0 ? $", {r.Failed} failed: {r.FirstError}" : "")}{(r.More ? " (more may match: run again)" : "")}.");
                }
                return exit;
            }
            var all = new List<NexusReceivedMessage>();
            var notes = new List<string>();
            foreach (var path in paths)
            {
                var r = client.CreateReceiver(path);
                long from = long.Parse(a.Opt("from") ?? "0");
                int scanned = 0;
                long? next;
                do
                {
                    var page = await r.SearchMessagesAsync(filter, Math.Min(1000, max - all.Count), from, ct: cts.Token);
                    all.AddRange(page.Messages);
                    scanned += page.Scanned;
                    next = page.NextFromSequence;
                    from = next ?? 0;
                } while (next is not null && all.Count < max);
                notes.Add(next is null ? $"{path}: searched all {scanned:N0}" : $"{path}: searched {scanned:N0}, more after --from {next}");
            }
            Out.Messages(all, json, jsonOut);
            if (!json) Console.WriteLine($"{all.Count} match(es){(all.Count >= max ? $" (first {max}; --max for more)" : "")}. {string.Join("; ", notes)}.");
            break;
        }

        case "receive":
        {
            // Peek-lock, print, then complete (default) / abandon (--abandon) / dead-letter (--deadletter).
            var entity = a.Required("entity");
            var receiver = client.CreateReceiver(entity);
            var msgs = await receiver.ReceiveMessagesAsync(int.Parse(a.Opt("max") ?? "1"), TimeSpan.FromSeconds(double.Parse(a.Opt("wait") ?? "5")), cts.Token);
            Out.Messages(msgs, json, jsonOut);
            foreach (var m in msgs)
            {
                if (a.Has("abandon"))
                {
                    if (a.Opt("retry-after") is { } ra) await receiver.AbandonMessageAsync(m, ParseDuration(ra, "--retry-after"), ct: cts.Token);
                    else await receiver.AbandonMessageAsync(m, ct: cts.Token);
                }
                else if (a.Has("deadletter")) await receiver.DeadLetterMessageAsync(m, "ManualDeadLetter", "Dead-lettered with nexusmq CLI", cts.Token);
                else await receiver.CompleteMessageAsync(m, cts.Token);
            }
            if (!json) Console.WriteLine(msgs.Count == 0 ? "(no messages)" : $"{msgs.Count} message(s) {(a.Has("abandon") ? "abandoned" : a.Has("deadletter") ? "dead-lettered" : "completed")}");
            break;
        }

        case "listen":
        {
            // Stream messages until Ctrl+C. Completes each one unless --abandon.
            var entity = a.Required("entity");
            await using var p = client.CreateProcessor(entity, new NexusProcessorOptions
            {
                MaxConcurrentCalls = 1,
                AutoCompleteMessages = !a.Has("abandon"),
                ReceiveMode = a.Has("delete") ? NexusReceiveMode.ReceiveAndDelete : NexusReceiveMode.PeekLock
            });
            p.ProcessMessageAsync += async args =>
            {
                Out.Messages([args.Message], json, jsonOut);
                if (a.Has("abandon")) await args.AbandonMessageAsync();
            };
            p.ProcessErrorAsync += e => { Console.Error.WriteLine("error: " + e.Exception.Message); return Task.CompletedTask; };
            Console.Error.WriteLine($"listening on {entity} (Ctrl+C to stop)...");
            await p.StartProcessingAsync(cts.Token);
            try { await Task.Delay(Timeout.Infinite, cts.Token); } catch (OperationCanceledException) { }
            await p.StopProcessingAsync();
            break;
        }

        case "create":
        {
            var kind = a.Required("kind (queue | topic | subscription | exchange)").ToLowerInvariant();
            switch (kind)
            {
                case "queue":
                {
                    var name = a.Required("name");
                    await admin.CreateQueueAsync(name, QueueOptions(a), cts.Token);
                    Console.WriteLine($"queue {name} ready");
                    break;
                }
                case "topic":
                {
                    var name = a.Required("name");
                    await admin.CreateTopicAsync(name, a.Opt("dedup") is { } d ? TimeSpan.FromSeconds(double.Parse(d)) : null, cts.Token);
                    Console.WriteLine($"topic {name} ready");
                    break;
                }
                case "subscription":
                {
                    var topic = a.Required("topic");
                    var name = a.Required("name");
                    var rule = new NexusSubscriptionRule { Name = "rule", SqlFilter = a.Opt("sql"), SqlAction = a.Opt("action"), SubjectPattern = a.Opt("subject") };
                    var hasRule = rule.SqlFilter is not null || rule.SqlAction is not null || rule.SubjectPattern is not null;
                    await admin.CreateSubscriptionAsync(topic, name, hasRule ? [rule] : null, QueueOptions(a), cts.Token);
                    Console.WriteLine($"subscription {topic}/subscriptions/{name} ready");
                    break;
                }
                case "exchange":
                {
                    var name = a.Required("name");
                    var type = Enum.Parse<NexusExchangeType>(a.Next() ?? a.Opt("type") ?? "Direct", ignoreCase: true);
                    await admin.CreateExchangeAsync(name, type, cts.Token);
                    Console.WriteLine($"{type} exchange {name} ready");
                    break;
                }
                default: throw new CliException($"Unknown kind '{kind}'.");
            }
            break;
        }

        case "delete":
        {
            var kind = a.Required("kind (queue | topic | subscription | exchange)").ToLowerInvariant();
            switch (kind)
            {
                case "queue": await admin.DeleteQueueAsync(a.Required("name"), cts.Token); break;
                case "topic": await admin.DeleteTopicAsync(a.Required("name"), cts.Token); break;
                case "subscription": await admin.DeleteSubscriptionAsync(a.Required("topic"), a.Required("name"), cts.Token); break;
                case "exchange": await admin.DeleteExchangeAsync(a.Required("name"), cts.Token); break;
                default: throw new CliException($"Unknown kind '{kind}'.");
            }
            Console.WriteLine("deleted");
            break;
        }

        case "bind":
        {
            var exchange = a.Required("exchange");
            var destination = a.Required("destination");
            var routingKey = a.Next() ?? a.Opt("routing-key") ?? "";
            await admin.BindAsync(exchange, destination, routingKey, ct: cts.Token);
            Console.WriteLine($"bound exchanges/{exchange} --[{routingKey}]--> {destination}");
            break;
        }

        case "unbind":
            await admin.UnbindAsync(a.Required("exchange"), a.Required("destination"), a.Next() ?? "", cts.Token);
            Console.WriteLine("unbound");
            break;

        case "purge":
            Console.WriteLine($"purged {await admin.PurgeAsync(a.Required("entity"), cts.Token)} message(s)");
            break;

        case "resend":
        {
            var entity = a.Required("entity");
            var seq = long.Parse(a.Required("sequence number"));
            bool? move = a.Has("move") ? true : a.Has("copy") ? false : null;
            var n = await admin.ResendMessageAsync(entity, seq, a.Opt("to"), move, cts.Token);
            Console.WriteLine($"resent message {seq} from {entity} to {a.Opt("to") ?? "its source"} ({n} destination(s))");
            break;
        }

        case "delete-message":
        {
            var entity = a.Required("entity");
            var seq = long.Parse(a.Required("sequence number"));
            await admin.DeleteMessageAsync(entity, seq, cts.Token);
            Console.WriteLine($"deleted message {seq} from {entity}");
            break;
        }

        case "backup":
        {
            var sub = a.Next();
            if (sub is "status")
            {
                var st = await admin.GetBackupStatusAsync(cts.Token);
                if (json) { Out.Json(st, jsonOut); break; }
                Out.BackupStatus(client.CurrentEndpoint.ToString(), st);
                break;
            }
            if (sub is "now")
            {
                var f = await admin.BackupNowAsync(cts.Token);
                if (json) { Out.Json(f, jsonOut); break; }
                Console.WriteLine($"Written on the server: {f.Name} ({f.Bytes / 1024.0:N0} KB)");
                break;
            }
            if (sub is "inspect")
            {
                var file = a.Required("backup file");
                await using var input = File.OpenRead(file);
                var info = NexusBackups.Inspect(input);
                if (json) { Out.Json(info, jsonOut); break; }
                Out.BackupInfo(file, info);
                break;
            }
            var path = a.Opt("out") ?? NexusBackups.DefaultFileName();
            if (path.EndsWith(Path.DirectorySeparatorChar) || path.EndsWith(Path.AltDirectorySeparatorChar)) Directory.CreateDirectory(path);
            if (Directory.Exists(path)) path = Path.Combine(path, NexusBackups.DefaultFileName());
            var tmp = path + ".partial";
            NexusBackupSummary summary;
            await using (var output = File.Create(tmp))
                summary = await admin.BackupAsync(output, cts.Token);
            File.Move(tmp, path, overwrite: true); // a cancelled or failed backup never leaves a half-written file under the real name
            if (json) { Out.Json(new { file = Path.GetFullPath(path), summary }, jsonOut); break; }
            Out.BackupInfo(path, summary);
            break;
        }

        case "restore":
        {
            var file = a.Required("backup file");
            await using var input = File.OpenRead(file);
            var dry = a.Has("dry-run");
            var progress = json ? null : new Progress<string>(line => Console.WriteLine("  " + line));
            var r = await admin.RestoreAsync(input, merge: a.Has("merge"), restoreKeys: !a.Has("no-keys"), dryRun: dry, progress, cts.Token);
            if (json) { Out.Json(r, jsonOut); break; }
            if (dry)
            {
                Out.BackupInfo(file, r.Backup);
                Console.WriteLine($"Dry run: nothing changed. {client.CurrentEndpoint} can take it{(a.Has("merge") ? " (merging)" : "")}.");
                break;
            }
            Console.WriteLine($"Restored {r.Restored.Values.Sum():N0} message(s) into {r.Restored.Count} entit{(r.Restored.Count == 1 ? "y" : "ies")}"
                + (r.KeysAdded + r.KeysSkipped > 0 ? $"; keys: {r.KeysAdded} added, {r.KeysSkipped} already there" : "") + ".");
            break;
        }

        case "doctor":
        {
            // Checks every server given with --url and says what to fix. Exit code 1 on errors (or warnings with --strict).
            var report = await NexusDoctor.CheckAsync([url], key, a.Has("insecure"), ct: cts.Token);
            if (json) Out.Json(new { report.Mode, Worst = report.Worst, report.Findings,
                Servers = report.Servers.Select(s => new { url = s.Url, s.Error, version = s.Status is { } st && st.TryGetProperty("version", out var v) ? v.ToString() : null,
                    clockOffsetSeconds = s.ClockOffset?.TotalSeconds, roundTripMs = (int)s.RoundTrip.TotalMilliseconds }) }, jsonOut);
            else Out.Doctor(report);
            return report.Worst == DoctorSeverity.Error || a.Has("strict") && report.Worst == DoctorSeverity.Warning ? 1 : 0;
        }

        case "alerts":
        {
            var alerts = await admin.GetAlertsAsync(a.Has("firing"), cts.Token);
            if (json) { Out.Json(alerts, jsonOut); break; }
            Out.Table(["STATUS", "SEVERITY", "ALERT", "SUMMARY", "SINCE"],
                alerts.Select(x => new[] { x.Status, x.Severity, x.Name, x.Summary,
                    (x.Status == "firing" ? x.StartsAt : x.EndsAt ?? x.ReceivedAt).ToLocalTime().ToString("g") }));
            foreach (var r in alerts.Where(x => x.Status == "firing" && x.RunbookUrl is not null).DistinctBy(x => x.Name))
                Console.WriteLine($"what to do about {r.Name}: {r.RunbookUrl}");
            if (alerts.Count == 0) Console.WriteLine("(no alerts received)");
            break;
        }

        case "audit":
        {
            var entries = await admin.GetAuditAsync(int.Parse(a.Opt("max") ?? "50"), a.Opt("actor"), a.Opt("result"), cts.Token);
            if (json) { Out.Json(entries, jsonOut); break; }
            Out.Table(["TIME", "RESULT", "ACTOR", "ACTION", "TARGET", "DETAIL"],
                entries.Select(e => new[] { e.TimeUtc.ToLocalTime().ToString("g"), e.Result, e.Actor, e.Action, e.Target ?? "", e.Detail ?? "" }));
            if (entries.Count == 0) Console.WriteLine("(no entries)");
            break;
        }

        case "cluster":
        {
            var sub = a.Next()?.ToLowerInvariant() ?? "members";
            System.Text.Json.JsonElement r;
            switch (sub)
            {
                case "members": r = await admin.GetClusterMembersAsync(cts.Token); break;
                case "add":
                {
                    var id = a.Required("server id");
                    var memberUrl = a.Required("server url (how the other servers reach it)");
                    Console.Error.WriteLine($"adding {id} ({memberUrl}): it catches up first, then becomes a voting member...");
                    r = await admin.AddClusterMemberAsync(id, memberUrl, cts.Token);
                    break;
                }
                case "remove": r = await admin.RemoveClusterMemberAsync(a.Required("server id"), cts.Token); break;
                case "transfer":
                {
                    var to = a.Next();
                    var t = await admin.TransferLeadershipAsync(to, cts.Token);
                    if (json) { Console.WriteLine(t.GetRawText()); return 0; }
                    Console.WriteLine($"{t.GetProperty("leader").GetString()} is now the leader ({t.GetProperty("url").GetString()})");
                    return 0;
                }
                default: throw new CliException($"Unknown cluster command '{sub}'. Use members, add, remove or transfer.");
            }
            if (json) { Console.WriteLine(r.GetRawText()); break; }
            var members = r.ValueKind == JsonValueKind.Array ? r : r.GetProperty("members");
            var leaderId = r.ValueKind == JsonValueKind.Object && r.TryGetProperty("leader", out var l) && l.ValueKind == JsonValueKind.String ? l.GetString() : null;
            foreach (var m in members.EnumerateArray())
            {
                var id = m.GetProperty("id").GetString();
                Console.WriteLine($"{id,-12} {m.GetProperty("url").GetString(),-36} {(id == leaderId ? "leader" : "")}");
            }
            if (r.ValueKind == JsonValueKind.Object && r.TryGetProperty("learners", out var ls))
                foreach (var m in ls.EnumerateArray()) Console.WriteLine($"{m.GetProperty("id").GetString(),-12} {m.GetProperty("url").GetString(),-36} learner (catching up)");
            break;
        }

        case "replication":
        {
            var sub = a.Next()?.ToLowerInvariant() ?? "status";
            if (sub == "promote")
            {
                // Promote the server given by --url (use a single URL here: the standby).
                using var http = new HttpClient();
                if (!string.IsNullOrEmpty(key)) http.DefaultRequestHeaders.Add("X-Api-Key", key);
                var resp = await http.PostAsync(client.CurrentEndpoint + "api/replication/promote", null, cts.Token);
                Console.WriteLine(resp.IsSuccessStatusCode ? $"{client.CurrentEndpoint} is now PRIMARY" : $"promote failed: {(int)resp.StatusCode} {await resp.Content.ReadAsStringAsync(cts.Token)}");
                return resp.IsSuccessStatusCode ? 0 : 1;
            }
            foreach (var endpoint in client.Endpoints)
            {
                await using var one = new NexusClient(endpoint.ToString(), key, new NexusClientOptions { AllowUntrustedCertificates = a.Has("insecure"), FailoverWaitTime = TimeSpan.Zero });
                try
                {
                    var st = await one.Admin.GetReplicationStatusAsync(cts.Token);
                    if (json) { Console.WriteLine(st.GetRawText()); continue; }
                    var role = st.GetProperty("role").GetString();
                    if (st.TryGetProperty("cluster", out var cl) && cl.ValueKind == JsonValueKind.Object)
                    {
                        Console.WriteLine($"{endpoint,-32} {cl.GetProperty("role").GetString(),-9} node={cl.GetProperty("nodeId").GetString()} term={cl.GetProperty("term").GetInt64()}"
                            + $" leader={(cl.TryGetProperty("leaderId", out var lid) && lid.ValueKind == JsonValueKind.String ? lid.GetString() : "-")}"
                            + $" log={cl.GetProperty("lastLogIndex").GetInt64()} committed={cl.GetProperty("commitIndex").GetInt64()} applied={cl.GetProperty("lastApplied").GetInt64()}");
                        continue;
                    }
                    var line = $"{endpoint,-32} {role,-8} position={st.GetProperty("position").GetInt64()}";
                    if (role == "Standby")
                        line += $"  primary={st.GetProperty("primaryUrl").GetString()} connected={st.GetProperty("connectedToPrimary").GetBoolean()}"
                              + (st.TryGetProperty("secondsSinceContact", out var sc) && sc.ValueKind == JsonValueKind.Number ? $" lastContact={sc.GetDouble()}s ago" : "")
                              + $" autoFailover={st.GetProperty("autoFailover").GetBoolean()}";
                    else
                        line += $"  standbys={st.GetProperty("standbys").GetArrayLength()}";
                    Console.WriteLine(line);
                }
                catch (Exception ex) when (ex is HttpRequestException or NexusClientException)
                {
                    Console.WriteLine($"{endpoint,-32} DOWN     {ex.Message}");
                }
            }
            break;
        }

        case "consumers":
        {
            // nexusmq consumers [entity]: who consumes what, and what waits with nobody consuming it
            var report = await admin.GetConsumersAsync(a.Next(), cts.Token);
            if (json) { Out.Json(report, jsonOut); break; }
            Out.Consumers(report);
            break;
        }

        case "archive":
        {
            // nexusmq archive <entity>                          what the archive holds
            // nexusmq archive <entity> set --keep 7d [--max 1000000]
            // nexusmq archive <entity> off
            var entity = a.Required("entity");
            switch (a.Next())
            {
                case null:
                {
                    var s = await admin.GetArchiveAsync(entity, cts.Token);
                    if (json) { Out.Json(s, jsonOut); break; }
                    var keep = s.Archiving ? $"keeps completed messages for {Until(s.Retention!.Value)} (at most {s.MaxMessages:N0})" : "is not archiving";
                    Console.WriteLine($"{s.Entity} {keep}. Archive: {s.Count:N0} message(s)"
                        + (s.Count > 0 ? $", completed {s.OldestUtc!.Value.ToLocalTime():yyyy-MM-dd HH:mm} – {s.NewestUtc!.Value.ToLocalTime():yyyy-MM-dd HH:mm} (local)." : "."));
                    if (s.Count > 0) Console.WriteLine($"  Look: nexusmq peek '{s.Entity}/$archive'   Replay: nexusmq replay {s.Entity} --from 1h --dry-run");
                    break;
                }
                case "set":
                {
                    var keep = ParseDuration(a.Opt("keep") ?? "7d", "--keep");
                    await admin.SetArchiveAsync(entity, new NexusArchiveOptions { Retention = keep, MaxMessages = int.Parse(a.Opt("max") ?? "1000000") }, cts.Token);
                    Console.WriteLine($"{entity} now keeps every completed message for {Until(keep)} in {entity}/$archive.");
                    break;
                }
                case "off":
                    await admin.RemoveArchiveAsync(entity, cts.Token);
                    Console.WriteLine($"{entity} no longer archives; what {entity}/$archive holds stays until its retention ends (purge it to remove it now).");
                    break;
                default: throw new CliException("Use: nexusmq archive <entity> [set --keep 7d [--max n] | off]");
            }
            break;
        }

        case "replay":
        {
            // nexusmq replay <entity> [--from <time|2h>] [--until <time|30m>] [--filter "..."] [--to x] [--dry-run]
            var entity = a.Required("entity");
            var from = TimeOrAgo(a.Opt("from"), "--from");
            var until = TimeOrAgo(a.Opt("until"), "--until");
            var filter = a.Opt("filter");
            var to = a.Opt("to");
            var dry = await admin.ReplayAsync(entity, from, until, filter, to, dryRun: true, ct: cts.Token);
            var where = to ?? entity;
            if (a.Has("dry-run") || dry.Done == 0)
            {
                if (json) { Out.Json(dry, jsonOut); break; }
                Console.WriteLine($"{dry.Matched} archived message(s) match; would replay {dry.Done} to {where}{(dry.More ? " (more after these: run again)" : "")}.");
                break;
            }
            var r = await admin.ReplayAsync(entity, from, until, filter, to, upTo: dry.UpTo, ct: cts.Token);
            if (json) { Out.Json(r, jsonOut); break; }
            Console.WriteLine($"Replayed {r.Done} of {r.Matched} to {where}{(r.Failed > 0 ? $", {r.Failed} failed: {r.FirstError}" : "")}{(r.More ? " (more may match: run again)" : "")}.");
            if (r.Failed > 0) return 1;
            break;
        }

        case "webhooks":
        {
            var hooks = await admin.GetWebhooksAsync(cts.Token);
            if (json) { Out.Json(hooks, jsonOut); break; }
            if (hooks.Count == 0) { Console.WriteLine("No webhooks. Add one: nexusmq webhook <entity> set --endpoint https://..."); break; }
            var now = DateTimeOffset.UtcNow;
            Out.Table(["ENTITY", "URL", "STATE", "DELIVERED", "RETRIED", "REJECTED", "IN FLIGHT", "LAST OK", "LAST ERROR"], hooks.Select(h => new[]
            {
                h.Entity, h.Url + (h.Signed ? "" : " (unsigned)"), h.State, $"{h.Delivered}", $"{h.Retried}", $"{h.Rejected}", $"{h.InFlight}",
                h.LastSuccessUtc is { } ok ? Until(now - ok) + " ago" : "-",
                h.LastError is { } e && h.ConsecutiveFailures > 0 ? (e.Length > 60 ? e[..60] + "…" : e) : ""
            }));
            break;
        }

        case "webhook":
        {
            // nexusmq webhook <entity> set --endpoint <https://...> [--secret s | --new-secret] [--concurrency 4] [--timeout 10s]
            // (not --url: that is the NexusMQ server's address)
            // nexusmq webhook <entity> remove
            var entity = a.Required("entity");
            switch (a.Next())
            {
                case "set":
                {
                    var hookUrl = a.Opt("endpoint") ?? throw new CliException("Give the address: --endpoint https://service.example/hooks/orders");
                    var secret = a.Has("new-secret") ? Convert.ToHexStringLower(System.Security.Cryptography.RandomNumberGenerator.GetBytes(32)) : a.Opt("secret");
                    await admin.SetWebhookAsync(entity, new NexusWebhookOptions
                    {
                        Url = hookUrl, Secret = secret,
                        MaxConcurrency = int.Parse(a.Opt("concurrency") ?? "4"),
                        Timeout = a.Opt("timeout") is { } t ? ParseDuration(t, "--timeout") : TimeSpan.FromSeconds(10)
                    }, cts.Token);
                    Console.WriteLine($"Messages of {entity} now go to {hookUrl}{(secret is null ? " (unsigned: add --new-secret to sign them)" : ", signed")}.");
                    if (a.Has("new-secret"))
                        Console.WriteLine($"Secret (shown once; give it to the receiving service to check X-NexusMQ-Signature): {secret}");
                    break;
                }
                case "remove":
                    await admin.RemoveWebhookAsync(entity, cts.Token);
                    Console.WriteLine($"{entity} no longer pushes to a webhook; consumers can receive its messages.");
                    break;
                default: throw new CliException("Use: nexusmq webhook <entity> set --endpoint <address> [--new-secret] | remove   (nexusmq webhooks lists them)");
            }
            break;
        }

        case "scheduled":
        {
            // nexusmq scheduled <entity>                                    what is coming, by due time
            // nexusmq scheduled <entity> cancel <seq>
            // nexusmq scheduled <entity> reschedule <seq> --at <time> | --in <duration> | --now
            var entity = a.Required("entity");
            var sender = client.CreateSender(entity);
            switch (a.Next())
            {
                case null:
                {
                    var o = await sender.GetScheduledMessagesAsync(int.Parse(a.Opt("max") ?? "20"), cts.Token);
                    if (json) { Out.Json(o, jsonOut); break; }
                    if (o.Count == 0) { Console.WriteLine($"Nothing is scheduled on {entity}."); break; }
                    var now = DateTimeOffset.UtcNow;
                    Out.Table(["SEQ", "DUE (LOCAL)", "IN", "SUBJECT", "BODY"], o.Messages.Select(m => new[]
                    {
                        $"{m.SequenceNumber}", m.ScheduledEnqueueTimeUtc?.ToLocalTime().ToString("yyyy-MM-dd HH:mm:ss") ?? "",
                        m.ScheduledEnqueueTimeUtc is { } due ? Until(due - now) : "", m.Subject ?? "",
                        m.BodyAsString.Length > 50 ? m.BodyAsString[..50] + "…" : m.BodyAsString
                    }));
                    Console.WriteLine($"{o.Count} scheduled; next in {Until(o.NextUtc!.Value - now)}, last in {Until(o.LastUtc!.Value - now)}"
                        + (o.Count > o.Messages.Count ? $" (first {o.Messages.Count} shown; --max for more)." : "."));
                    break;
                }
                case "cancel":
                {
                    var seq = long.Parse(a.Required("sequence number"));
                    await sender.CancelScheduledMessageAsync(seq, cts.Token);
                    Console.WriteLine($"Cancelled scheduled message {seq} on {entity}.");
                    break;
                }
                case "reschedule":
                {
                    var seq = long.Parse(a.Required("sequence number"));
                    var m = await sender.RescheduleMessageAsync(seq, When(a) ?? throw new CliException("Say when: --at <time>, --in <duration> or --now."), cts.Token);
                    Console.WriteLine(m.State == NexusMessageState.Scheduled
                        ? $"Message {seq} on {entity} is now due {m.ScheduledEnqueueTimeUtc!.Value.ToLocalTime():yyyy-MM-dd HH:mm:ss} (in {Until(m.ScheduledEnqueueTimeUtc.Value - DateTimeOffset.UtcNow)})."
                        : $"Message {seq} on {entity} is deliverable now.");
                    break;
                }
                default: throw new CliException("Use: nexusmq scheduled <entity> [cancel <seq> | reschedule <seq> --at <time> | --in <duration> | --now]");
            }
            break;
        }

        case "deadletters":
        {
            // nexusmq deadletters <entity>                     groups by reason and error
            // nexusmq deadletters <entity> resend|delete <id>  [--dry-run] [--all]
            var entity = a.Required("entity");
            var sub = a.Next();
            if (sub is null)
            {
                var groups = await admin.GetDeadLetterGroupsAsync(entity, cts.Token);
                if (json) { Out.Json(groups, jsonOut); break; }
                Out.DeadLetterGroups(entity, groups);
                break;
            }
            if (sub is not ("resend" or "delete")) throw new CliException("Use: nexusmq deadletters <entity> [resend|delete <group id>] [--dry-run]");
            var id = a.Required("group id");
            // Only touch what is there now: messages that fail after this point keep waiting for a second look (--all to include them).
            long? upTo = null;
            if (!a.Has("all"))
            {
                var g = (await admin.GetDeadLetterGroupsAsync(entity, cts.Token)).FirstOrDefault(x => x.Id == id)
                        ?? throw new CliException($"No dead-letter group '{id}' in {entity}. Run 'nexusmq deadletters {entity}'.");
                upTo = g.MaxSequenceNumber;
            }
            var dry = a.Has("dry-run");
            var r = sub == "resend"
                ? await admin.ResendDeadLetterGroupAsync(entity, id, upTo, dry, cts.Token)
                : await admin.DeleteDeadLetterGroupAsync(entity, id, upTo, dry, cts.Token);
            if (json) { Out.Json(r, jsonOut); break; }
            var verb = sub == "resend" ? (dry ? "would resend" : "resent") : (dry ? "would delete" : "deleted");
            Console.WriteLine($"{verb} {r.Done} of {r.Matched} message(s) in group {id}"
                + (r.SkippedLocked > 0 ? $", {r.SkippedLocked} skipped (locked by a receiver)" : "")
                + (r.Failed > 0 ? $", {r.Failed} failed: {r.FirstError}" : ""));
            if (r.Failed > 0) return 1;
            break;
        }

        case "pause":
        case "resume":
        {
            var entity = a.Required("entity");
            var what = a.Has("send") && !a.Has("receive") ? NexusPause.Sends : a.Has("receive") && !a.Has("send") ? NexusPause.Receives : NexusPause.All;
            var s = cmd == "pause"
                ? await admin.PauseAsync(entity, what, a.Opt("reason"), cts.Token)
                : await admin.ResumeAsync(entity, what, cts.Token);
            if (json) { Out.Json(s, jsonOut); break; }
            Console.WriteLine(s.Status == NexusEntityStatus.Active
                ? $"{s.Path} is active: sends and receives work."
                : $"{s.Path} is paused: {PausedText(s)}{(s.StatusReason is { } r ? $" ({r})" : "")}. {s.Active + s.Retrying} message(s) waiting.");
            break;
        }

        case "resubmit":
            Console.WriteLine($"resubmitted {await admin.ResubmitDeadLettersAsync(a.Required("entity"), cts.Token)} dead letter(s)");
            break;

        case "keys":
        {
            var sub = a.Next()?.ToLowerInvariant() ?? "list";
            switch (sub)
            {
                case "list":
                {
                    var keys = await admin.ListKeysAsync(cts.Token);
                    if (json) { Out.Json(keys, jsonOut); break; }
                    Out.Table(["NAME", "RIGHTS", "ENTITIES", "LIMIT", "SOURCE", "LAST USED"],
                        keys.Select(k => new[] { k.Name, k.Rights.ToString(), k.Entities.Count == 0 ? "*" : string.Join(",", k.Entities),
                            k.RequestsPerSecond is { } r ? $"{r}/s" : "-", k.Source, k.LastUsedUtc?.ToLocalTime().ToString("g") ?? "-" }));
                    if (keys.Count == 0) Console.WriteLine("(no keys: the broker is open)");
                    break;
                }
                case "create":
                {
                    var name = a.Required("name");
                    var rights = Enum.Parse<NexusKeyRights>(a.Opt("rights") ?? throw new CliException("--rights is required, e.g. --rights Send,Listen"), ignoreCase: true);
                    var r = await admin.CreateKeyAsync(name, rights, a.All("entity"),
                        a.Opt("rps") is { } rps ? double.Parse(rps, System.Globalization.CultureInfo.InvariantCulture) : null,
                        a.Opt("burst") is { } b ? int.Parse(b) : null, cts.Token);
                    PrintSecret(r);
                    break;
                }
                case "rotate":
                {
                    var name = a.Required("name");
                    var r = await admin.RotateKeyAsync(name, TimeSpan.FromSeconds(double.Parse(a.Opt("grace") ?? "0")), cts.Token);
                    PrintSecret(r);
                    if (r.Key.PreviousKeyExpiresUtc is { } until) Console.Error.WriteLine($"the old secret keeps working until {until.ToLocalTime():T}");
                    break;
                }
                case "delete":
                    await admin.DeleteKeyAsync(a.Required("name"), cts.Token);
                    Console.WriteLine("deleted");
                    break;
                case "limits":
                {
                    var name = a.Required("name");
                    var info = await admin.SetKeyLimitsAsync(name,
                        a.Has("none") ? null : double.Parse(a.Opt("rps") ?? throw new CliException("Give --rps n (and optional --burst n), or --none."), System.Globalization.CultureInfo.InvariantCulture),
                        a.Has("none") ? null : a.Opt("burst") is { } b ? int.Parse(b) : null, cts.Token);
                    Console.WriteLine(info.RequestsPerSecond is { } r ? $"{name}: {r} requests/second, burst {info.Burst?.ToString() ?? "default"}" : $"{name}: unlimited");
                    break;
                }
                default: throw new CliException($"Unknown keys command '{sub}'. Use list, create, rotate, limits or delete.");
            }
            break;
        }

        default:
            throw new CliException($"Unknown command '{cmd}'. Run 'nexusmq help'.");
    }
    return 0;
}
catch (CliException ex)
{
    Console.Error.WriteLine(ex.Message);
    return 2;
}
catch (NexusClientException ex)
{
    Console.Error.WriteLine($"{ex.Code}: {ex.Message}");
    return 1;
}
catch (HttpRequestException ex) when (ex.InnerException is System.Security.Authentication.AuthenticationException)
{
    Console.Error.WriteLine($"TLS certificate of {url} is not trusted: {ex.InnerException.Message}");
    Console.Error.WriteLine("Trust the certificate on this machine, or for a development self-signed certificate add --insecure.");
    return 1;
}
catch (HttpRequestException ex)
{
    Console.Error.WriteLine($"cannot reach NexusMQ at {url}: {ex.Message}");
    return 1;
}
catch (OperationCanceledException)
{
    return 130;
}

void PrintSecret(NexusKeySecret r)
{
    if (json) { Out.Json(r, jsonOut); return; }
    Console.Error.WriteLine($"key '{r.Key.Name}' ({r.Key.Rights}). Copy the secret now; it is not shown again:");
    Console.WriteLine(r.Secret);
}

static NexusQueueOptions? QueueOptions(Args a)
{
    if (!new[] { "session", "max-delivery", "lock", "ttl", "dedup", "max-size", "max-bytes", "overflow", "forward-to", "forward-dlq-to", "max-priority",
            "retry-delay", "retry-backoff", "max-retry-delay", "retry-jitter" }.Any(o => a.Has(o) || a.Opt(o) is not null)) return null;
    var o = new NexusQueueOptions { RequiresSession = a.Has("session") };
    if (a.Opt("max-delivery") is { } md) o.MaxDeliveryCount = int.Parse(md);
    if (a.Opt("lock") is { } l) o.LockDuration = TimeSpan.FromSeconds(double.Parse(l));
    if (a.Opt("ttl") is { } t) o.DefaultTimeToLive = TimeSpan.FromSeconds(double.Parse(t));
    if (a.Opt("dedup") is { } d) o.DuplicateDetectionWindow = TimeSpan.FromSeconds(double.Parse(d));
    if (a.Opt("max-size") is { } ms) o.MaxSizeInMessages = int.Parse(ms);
    if (a.Opt("max-bytes") is { } mb) o.MaxSizeInBytes = ParseBytes(mb);
    if (a.Opt("overflow") is { } of)
        o.Overflow = of.ToLowerInvariant().Replace("-", "") switch
        {
            "reject" or "rejectnew" => NexusOverflowPolicy.RejectNew,
            "drop" or "dropoldest" or "drophead" => NexusOverflowPolicy.DropOldest,
            "deadletter" or "deadletteroldest" or "rejectpublishdlx" => NexusOverflowPolicy.DeadLetterOldest,
            _ => throw new CliException("--overflow is reject, drop-oldest or dead-letter-oldest")
        };
    if (a.Opt("max-priority") is { } mp) o.MaxPriority = int.Parse(mp);
    if (a.Opt("retry-delay") is { } rd) o.RetryDelay = ParseDuration(rd, "--retry-delay");
    if (a.Opt("max-retry-delay") is { } mr) o.MaxRetryDelay = ParseDuration(mr, "--max-retry-delay");
    if (a.Opt("retry-backoff") is { } rb)
        o.RetryBackoff = rb.ToLowerInvariant() switch
        {
            "fixed" => NexusRetryBackoff.Fixed,
            "exponential" or "exp" => NexusRetryBackoff.Exponential,
            _ => throw new CliException("--retry-backoff is fixed or exponential")
        };
    o.RetryJitter = a.Has("retry-jitter");
    o.ForwardTo = a.Opt("forward-to");
    o.ForwardDeadLetteredMessagesTo = a.Opt("forward-dlq-to");
    return o;
}

// --at <time> (local unless it says Z or +hh:mm), --in <duration>, --now
static DateTimeOffset? When(Args a)
{
    if (a.Has("now")) return DateTimeOffset.UtcNow;
    if (a.Opt("in") is { } d) return DateTimeOffset.UtcNow + ParseDuration(d, "--in");
    if (a.Opt("at") is { } t)
        return DateTimeOffset.TryParse(t, System.Globalization.CultureInfo.InvariantCulture, System.Globalization.DateTimeStyles.AssumeLocal, out var at)
            ? at : throw new CliException($"--at '{t}' is not a time: use e.g. 2026-12-24T09:00 (local) or 2026-12-24T06:00Z.");
    return null;
}

// --from 2026-12-27T08:00 (local unless Z/+03:00) or --from 2h (two hours ago)
static DateTimeOffset? TimeOrAgo(string? text, string option)
{
    if (string.IsNullOrWhiteSpace(text)) return null;
    if (char.IsDigit(text[^1]) is false && !text.Contains('T') && !text.Contains('-'))
        return DateTimeOffset.UtcNow - ParseDuration(text, option);
    return DateTimeOffset.TryParse(text, System.Globalization.CultureInfo.InvariantCulture, System.Globalization.DateTimeStyles.AssumeLocal, out var t)
        ? t : throw new CliException($"{option} '{text}' is not a time: use e.g. 2026-12-27T08:00 (local), 2026-12-27T05:00Z, or 2h (ago).");
}

static string Until(TimeSpan t) => t <= TimeSpan.Zero ? "now" : t.TotalSeconds < 90 ? $"{t.TotalSeconds:0}s" : t.TotalMinutes < 90 ? $"{t.TotalMinutes:0}m"
    : t.TotalHours < 48 ? $"{t.TotalHours:0.#}h" : $"{t.TotalDays:0.#}d";

static string PausedText(NexusEntityStats s) => s.Status switch
{
    NexusEntityStatus.SendDisabled => "sends",
    NexusEntityStatus.ReceiveDisabled => "receives",
    NexusEntityStatus.Disabled => "sends+receives",
    _ => ""
};

// 500ms, 30s, 5m, 2h, 1d, or plain seconds (2.5)
static TimeSpan ParseDuration(string s, string option)
{
    s = s.Trim().ToLowerInvariant();
    var (unit, number) = s.EndsWith("ms") ? (0.001, s[..^2]) : s.EndsWith('s') ? (1.0, s[..^1]) : s.EndsWith('m') ? (60.0, s[..^1])
        : s.EndsWith('h') ? (3600.0, s[..^1]) : s.EndsWith('d') ? (86400.0, s[..^1]) : (1.0, s);
    return double.TryParse(number, System.Globalization.NumberStyles.Float, System.Globalization.CultureInfo.InvariantCulture, out var v) && v >= 0
        ? TimeSpan.FromSeconds(v * unit) : throw new CliException($"{option} is a duration like 500ms, 30s, 5m or 2h");
}

// 1048576, 512KB, 10MB, 2GB (1024-based)
static long ParseBytes(string s)
{
    s = s.Trim().ToUpperInvariant().TrimEnd('B');
    long unit = s.EndsWith('K') ? 1L << 10 : s.EndsWith('M') ? 1L << 20 : s.EndsWith('G') ? 1L << 30 : 1;
    if (unit > 1) s = s[..^1];
    return double.TryParse(s, System.Globalization.NumberStyles.Float, System.Globalization.CultureInfo.InvariantCulture, out var v) && v >= 0
        ? (long)(v * unit) : throw new CliException("--max-bytes is a size like 1048576, 512KB, 10MB or 2GB");
}

static bool LooksLikeJson(byte[] b)
{
    var s = System.Text.Encoding.UTF8.GetString(b).TrimStart();
    return s.StartsWith('{') || s.StartsWith('[');
}
