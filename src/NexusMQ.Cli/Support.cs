using System.Text.Json;
using NexusMQ.Client;

namespace NexusMQ.Cli;

internal sealed class CliException(string message) : Exception(message);

/// <summary>Tiny argument parser: positional words, "--name value" options, "--flag" switches, repeatable options.</summary>
internal sealed class Args
{
    private static readonly HashSet<string> Switches =
        ["json", "session", "retry-jitter", "send", "receive", "dlq", "abandon", "deadletter", "delete", "version", "help", "insecure", "stale", "firing", "strict", "merge", "no-keys", "dry-run", "move", "copy", "none", "resend", "yes", "reschedule", "now", "new-secret"];

    private readonly List<string> _positional = [];
    private readonly List<(string Name, string? Value)> _options = [];
    private int _next;

    public Args(string[] args)
    {
        for (var i = 0; i < args.Length; i++)
        {
            var a = args[i];
            if (a.StartsWith("--") && a.Length > 2)
            {
                var name = a[2..];
                string? value = null;
                var eq = name.IndexOf('=');
                if (eq > 0) { value = name[(eq + 1)..]; name = name[..eq]; }
                else if (!Switches.Contains(name) && i + 1 < args.Length && !args[i + 1].StartsWith("--")) value = args[++i];
                _options.Add((name.ToLowerInvariant(), value));
            }
            else _positional.Add(a);
        }
    }

    public string? Next() => _next < _positional.Count ? _positional[_next++] : null;
    public string Required(string what) => Next() ?? throw new CliException($"Missing {what}. Run 'nexusmq help'.");
    public string? Opt(string name) => _options.LastOrDefault(o => o.Name == name && o.Value is not null).Value;
    public bool Has(string name) => _options.Any(o => o.Name == name);
    public List<string> All(string name) => _options.Where(o => o.Name == name && o.Value is not null).Select(o => o.Value!).ToList();
}

internal static class Out
{
    public static void Json<T>(T value, JsonSerializerOptions options) => Console.WriteLine(JsonSerializer.Serialize(value, options));

    public static void Table(string[] headers, IEnumerable<string[]> rows)
    {
        var all = rows.ToList();
        var widths = headers.Select((h, i) => Math.Max(h.Length, all.Count == 0 ? 0 : all.Max(r => r[i].Length))).ToArray();
        Console.WriteLine(string.Join("  ", headers.Select((h, i) => h.PadRight(widths[i]))));
        foreach (var r in all) Console.WriteLine(string.Join("  ", r.Select((c, i) => c.PadRight(widths[i]))));
    }

    public static void BackupInfo(string file, NexusBackupSummary s)
    {
        Console.WriteLine($"{Path.GetFullPath(file)}  ({s.Bytes / 1024.0:N0} KB)");
        Console.WriteLine($"  taken {s.CreatedUtc.ToLocalTime():g} from {(s.NodeId is null ? "" : s.NodeId + ", ")}{s.Role}, version {s.ServerVersion ?? "?"}, position {s.Position:N0}"
            + (s.LeaderContactMs is > 0 ? $" (heard from the leader {s.LeaderContactMs} ms before)" : ""));
        Console.WriteLine($"  {s}");
    }

    public static void BackupStatus(string server, NexusBackupStatus s)
    {
        if (!s.Enabled) Console.WriteLine($"{server}: scheduled backups are off (set NexusMQ:Backup:Every, e.g. 06:00:00).");
        else Console.WriteLine($"{server}: a backup every {TimeSpan.FromSeconds(s.EverySeconds ?? 0)}, keeping {s.Keep}, in {s.Folder}");
        if (s.LastSuccessUtc is { } t) Console.WriteLine($"  last: {t.ToLocalTime():g} ({Ago(t)} ago) {s.LastFile}");
        if (s.Skipped is not null) Console.WriteLine($"  skipping: {s.Skipped}");
        if (s.LastError is not null) Console.WriteLine($"  last failure {s.LastFailureUtc?.ToLocalTime():g}: {s.LastError}");
        if (s.Enabled && s.NextDueUtc is { } n) Console.WriteLine($"  next: {n.ToLocalTime():g}");
        if (s.Files.Count > 0)
            Table(["FILE", "SIZE", "TAKEN"], s.Files.Select(f => new[] { f.Name, $"{f.Bytes / 1024.0:N0} KB", f.CreatedUtc.ToLocalTime().ToString("g") }));
    }

    public static void Consumers(NexusConsumersReport r)
    {
        if (r.Consumers.Count == 0) Console.WriteLine("No consumers.");
        else
            Table(["ENTITY", "VIA", "KEY", "CLIENT", "FROM", "PREFETCH", "IN FLIGHT", "DELIVERED", "LAST"], r.Consumers.Select(c => new[]
            {
                c.Entity + (c.SessionId is { } s ? $" [{Cut(s, 20)}]" : ""), c.Kind + (c.Mode == "ReceiveAndDelete" ? " (r&d)" : ""),
                Cut(c.Key, 20), Cut(c.Client ?? "-", 30), c.RemoteIp ?? "-",
                c.Prefetch?.ToString() ?? "-", c.InFlight?.ToString() ?? (c.Waiting > 0 ? "waiting" : "-"), c.Delivered.ToString(),
                Ago(c.LastActivityUtc) + " ago"
            }));
        var idle = r.Unconsumed.ToList();
        if (idle.Count == 0) return;
        Console.WriteLine();
        Console.WriteLine($"Waiting with no consumer (none connected or receiving in the last {(r.WindowSeconds >= 60 ? $"{r.WindowSeconds / 60:0.#} min" : $"{r.WindowSeconds:0} s")}):");
        foreach (var e in idle) Console.WriteLine($"  {e.Entity}: {e.Active} message(s)");
    }

    public static void DeadLetterGroups(string entity, List<NexusDeadLetterGroup> groups)
    {
        if (groups.Count == 0) { Console.WriteLine($"{entity}: no dead letters."); return; }
        Console.WriteLine($"{entity}: {groups.Sum(g => g.Count)} dead letter(s) in {groups.Count} group(s)");
        Table(["GROUP", "COUNT", "REASON", "SINCE", "LATEST", "ERROR"], groups.Select(g => new[]
        {
            g.Id, g.Locked > 0 ? $"{g.Count} ({g.Locked} locked)" : g.Count.ToString(), Cut(g.Reason, 28),
            Ago(g.FirstUtc) + " ago", Ago(g.LastUtc) + " ago", Cut(g.ErrorPattern.Length == 0 ? "-" : g.ErrorPattern, 60)
        }));
        Console.WriteLine();
        Console.WriteLine($"Resend a group to where it failed: nexusmq deadletters {entity} resend <group> [--dry-run]");
    }

    public static string Bytes(long b) => b switch
    {
        < 1024 => $"{b} B",
        < 1 << 20 => $"{b / 1024.0:0.#} KB",
        < 1 << 30 => $"{b / 1048576.0:0.#} MB",
        _ => $"{b / 1073741824.0:0.##} GB"
    };

    public static string OverflowShort(string policy) => policy switch { "DropOldest" => "drops oldest", "DeadLetterOldest" => "dead-letters oldest", _ => policy };

    private static string Cut(string s, int n) => s.Length <= n ? s : s[..(n - 1)] + "…";

    private static string Ago(DateTimeOffset t)
    {
        var d = DateTimeOffset.UtcNow - t;
        return d.TotalMinutes < 1 ? $"{d.TotalSeconds:0} s" : d.TotalHours < 1 ? $"{d.TotalMinutes:0} min" : d.TotalDays < 2 ? $"{d.TotalHours:0.#} h" : $"{d.TotalDays:0.#} days";
    }

    public static void Doctor(DoctorReport r)
    {
        Console.WriteLine($"NexusMQ doctor: {r.Servers.Count} server(s), {r.Mode}");
        Table(["SERVER", "NODE", "ROLE", "VERSION", "CLOCK", "RTT"], r.Servers.Select(s =>
        {
            if (s.Status is not { } st) return new[] { s.Url.Authority, "-", "DOWN", "-", "-", "-" };
            var c = st.TryGetProperty("cluster", out var cl) && cl.ValueKind == JsonValueKind.Object ? cl : (JsonElement?)null;
            string P(JsonElement e, string n) => e.TryGetProperty(n, out var v) && v.ValueKind is JsonValueKind.String or JsonValueKind.Number ? v.ToString() : "-";
            return new[] { s.Url.Authority, c is { } x ? P(x, "nodeId") : "-", c is { } y ? P(y, "role") : P(st, "role"), P(st, "version"),
                s.ClockOffset is { } o ? o.Duration() <= NexusDoctor.ClockTolerance ? "ok" : $"{o.TotalSeconds:+0;-0;0} s" : "-", $"{s.RoundTrip.TotalMilliseconds:0} ms" };
        }));
        Console.WriteLine();
        foreach (var f in r.Findings)
        {
            var tag = f.Severity switch { DoctorSeverity.Error => "ERROR", DoctorSeverity.Warning => "WARN ", DoctorSeverity.Info => "info ", _ => "ok   " };
            var color = f.Severity switch { DoctorSeverity.Error => ConsoleColor.Red, DoctorSeverity.Warning => ConsoleColor.Yellow, DoctorSeverity.Ok => ConsoleColor.Green, _ => Console.ForegroundColor };
            var old = Console.ForegroundColor;
            if (!Console.IsOutputRedirected) Console.ForegroundColor = color;
            Console.Write(tag);
            if (!Console.IsOutputRedirected) Console.ForegroundColor = old;
            Console.WriteLine($"  {f.Check,-12} {f.Message}");
            if (f.Fix is not null) Console.WriteLine($"{"",20}fix: {f.Fix}");
            if (f.Runbook is not null && f.Severity >= DoctorSeverity.Info) Console.WriteLine($"{"",20}see: {f.Runbook}");
        }
        var counts = r.Findings.GroupBy(f => f.Severity).ToDictionary(g => g.Key, g => g.Count());
        Console.WriteLine();
        Console.WriteLine(r.Worst switch
        {
            DoctorSeverity.Error => $"{counts[DoctorSeverity.Error]} problem(s) need attention now.",
            DoctorSeverity.Warning => $"No errors; {counts[DoctorSeverity.Warning]} warning(s).",
            _ => "Everything checked looks healthy."
        });
    }

    public static void Messages(IEnumerable<NexusReceivedMessage> messages, bool json, JsonSerializerOptions options)
    {
        foreach (var m in messages)
        {
            if (json)
            {
                // One compact JSON object per line (JSON Lines) so output can be piped and parsed line by line.
                Console.WriteLine(JsonSerializer.Serialize(new
                {
                    m.SequenceNumber, m.MessageId, m.Subject, m.CorrelationId, m.SessionId, m.ContentType,
                    Properties = m.ApplicationProperties, m.DeliveryCount, m.Priority, m.EnqueuedTimeUtc, m.State,
                    m.DeadLetterReason, m.DeadLetterErrorDescription, m.RetryAfterUtc, Body = m.BodyAsString
                }, new JsonSerializerOptions(options) { WriteIndented = false }));
                continue;
            }
            var meta = new List<string> { $"#{m.SequenceNumber}", m.MessageId };
            if (m.Subject is not null) meta.Add($"subject={m.Subject}");
            if (m.SessionId is not null) meta.Add($"session={m.SessionId}");
            if (m.DeliveryCount > 0) meta.Add($"deliveries={m.DeliveryCount}");
            if (m.Priority > 0) meta.Add($"priority={m.Priority}");
            if (m.RetryAfterUtc is { } retry) meta.Add($"retry in {Math.Max(0, (retry - DateTimeOffset.UtcNow).TotalSeconds):0}s");
            if (m.State is NexusMessageState.Scheduled or NexusMessageState.Deferred) meta.Add(m.State.ToString().ToLowerInvariant());
            if (m.DeadLetterReason is not null) meta.Add($"dlq={m.DeadLetterReason}");
            foreach (var (k, v) in m.ApplicationProperties) meta.Add($"{k}={v}");
            Console.ForegroundColor = ConsoleColor.DarkGray;
            Console.WriteLine(string.Join("  ", meta));
            Console.ResetColor();
            Console.WriteLine(m.BodyAsString);
        }
    }
}

internal static class Help
{
    public static void Print() => Console.WriteLine("""
        nexusmq — command-line tool for NexusMQ

        Connection (or set NEXUSMQ_URL / NEXUSMQ_KEY):
          --url http://localhost:5680   --key <access key>   --json (machine-readable output)
          --insecure   accept self-signed HTTPS certificates (development only)
          --stale      let a cluster follower or standby answer stats, topology, metrics and peek from its own copy
                       (may lag the leader a little; use with --url of that server). --max-stale-ms N: not older than N ms

        Try it:
          nexusmq demo [--minutes 5]          sample workload (orders, events, dead letters, errors) for the dashboard

        Messages:
          nexusmq send <entity> <body | @file> [--subject s] [--session id] [--prop k=v]... [--count n]
                       [--delay seconds] [--ttl seconds] [--message-id id] [--routing-key key] [--priority n]
                       (entity = queue, topic, or exchanges/<name>; the body can also be piped in)
          nexusmq peek <entity> [--max 20] [--from seq]                  browse without locking
          nexusmq search <entity> "<filter>" [--dlq] [--max 20]          find messages, e.g. "customerId = 'C-17'",
                                              "sys.DeliveryCount > 2", "sys.Body LIKE '%timeout%'"; --dlq also dead letters
             ... --resend [--to x] | --move --to x | --delete --yes  [--dry-run]   act on every match (dead letters go
                                              back to where they failed by default); a dry run counts first
             ... --reschedule --at <time> | --in 2h | --shift -30m | --now   move scheduled matches to another time
          nexusmq archive <entity> [set --keep 7d [--max n] | off]       keep completed messages in <entity>/$archive
          nexusmq replay <entity> [--from 2h|<time>] [--until <time>] [--filter "..."] [--to x] [--dry-run]
                                              send archived messages again (new ids; peek/search '<entity>/$archive')
          nexusmq webhooks                                              webhooks and how they are doing
          nexusmq webhook <entity> set --endpoint <https://...> [--new-secret | --secret s] [--concurrency 4] [--timeout 10s]
                                              push the entity's messages to that address (POST, signed)
          nexusmq webhook <entity> remove
          nexusmq scheduled <entity> [--max 20]                         scheduled messages by due time
          nexusmq scheduled <entity> cancel <seq>
          nexusmq scheduled <entity> reschedule <seq> --at 2026-12-24T09:00 | --in 2h | --now   (--at is local time
                                              unless it ends in Z or +03:00)
          nexusmq receive <entity> [--max 1] [--wait 5] [--abandon [--retry-after 30s] | --deadletter]   lock, print, complete
          nexusmq listen <entity> [--abandon | --delete]                 stream until Ctrl+C
          nexusmq purge <entity>              nexusmq resubmit <entity>  (move all dead letters back)
          nexusmq pause <entity> [--send | --receive] [--reason "text"]   stop sends, deliveries or both (default both;
                                              a subscription pauses deliveries); consumers stay connected
          nexusmq resume <entity> [--send | --receive]                    undo it (default everything)
          nexusmq consumers [entity]          who consumes what (push and recent pulls), and what waits unconsumed
          nexusmq deadletters <entity>        dead letters grouped by reason and error
          nexusmq deadletters <entity> resend|delete <group id> [--dry-run] [--all]
          nexusmq resend <entity> <seq> [--to destination] [--move | --copy]   send one message again
                       (from a $deadletter queue the default is --move back to where it failed)
          nexusmq delete-message <entity> <seq>

          Entity paths: orders   orders/$deadletter   events/subscriptions/billing   exchanges/logs

        Topology:
          nexusmq stats | topology | metrics
          nexusmq create queue <name> [--session] [--max-delivery n] [--lock s] [--ttl s] [--dedup s]
                                      [--max-size n] [--max-bytes 10MB] [--overflow reject|drop-oldest|dead-letter-oldest]
                                      [--forward-to x] [--forward-dlq-to x] [--max-priority n]
                                      [--retry-delay 5s] [--retry-backoff exponential|fixed] [--max-retry-delay 10m] [--retry-jitter]
          nexusmq create topic <name> [--dedup seconds]
          nexusmq create subscription <topic> <name> [--sql "region = 'eu'"] [--action "SET p = 'x'"] [--subject "order.#"]
          nexusmq create exchange <name> <direct | fanout | topic | headers>
          nexusmq bind <exchange> <destination> [routing-key]    nexusmq unbind <exchange> <destination> [routing-key]
          nexusmq delete queue|topic|exchange <name>             nexusmq delete subscription <topic> <name>

        Access keys (needs a broker-wide Manage key):
          nexusmq keys list
          nexusmq keys create <name> --rights Send,Listen,Manage,Monitor [--entity orders]... [--rps 50 --burst 100]
          nexusmq keys limits <name> --rps 50 [--burst 100] | --none
          nexusmq keys rotate <name> [--grace seconds]
          nexusmq keys delete <name>
          nexusmq alerts [--firing]                                     alerts received from Prometheus Alertmanager
          nexusmq backup [--out file-or-folder]                         save everything (messages, topology, keys) to a .json.gz
          nexusmq backup inspect <file>                                 what a backup holds
          nexusmq backup status | now                                   the server's scheduled backups / take one there now
          nexusmq restore <file> [--merge] [--no-keys] [--dry-run]      load a backup into this server or cluster
          nexusmq doctor [--strict]                                     check every --url server and say what to fix
                       (leader, quorum, lag, clocks, versions, keys, HTTPS, alerts, dead letters; docs/RUNBOOK.md)
          nexusmq audit [--max 50] [--actor name] [--result denied]     management actions and denied requests

        High availability (give both servers: --url http://a:5680,http://b:5680):
          nexusmq replication status          role, position and connection of every server
          nexusmq --url http://b:5680 replication promote     make that standby the primary

        Raft cluster membership (on any server; followers redirect to the leader):
          nexusmq cluster members
          nexusmq cluster add <id> <url>      start the new server first with NexusMQ:Cluster:Join=true
          nexusmq cluster remove <id>         then shut that server down
          nexusmq cluster transfer [id]       hand the leader role over (to <id>, or the most up-to-date server)

        Examples:
          nexusmq create queue orders --max-delivery 5
          echo '{"id":42}' | nexusmq send orders --subject order.created --prop region=eu
          nexusmq listen orders
          nexusmq keys create orders-api --rights Send --entity orders
        """);
}
