using System.Diagnostics;
using System.Net;
using System.Net.Http.Json;
using System.Text.Json;

namespace NexusMQ.Client;

/// <summary>How serious a <see cref="DoctorFinding"/> is.</summary>
public enum DoctorSeverity { Ok, Info, Warning, Error }

/// <summary>One thing <see cref="NexusDoctor"/> checked, and what to do if it is not right.</summary>
/// <param name="Severity">Ok (checked, fine), Info, Warning or Error.</param>
/// <param name="Check">Short name of the check (leader, quorum, lag, clock, version, security, …).</param>
/// <param name="Message">What was found.</param>
/// <param name="Fix">What to do, when something is wrong.</param>
/// <param name="Runbook">Link to the section of docs/RUNBOOK.md that explains it.</param>
public sealed record DoctorFinding(DoctorSeverity Severity, string Check, string Message, string? Fix = null, string? Runbook = null);

/// <summary>What one server answered (or did not), as collected by <see cref="NexusDoctor.CheckAsync"/>.</summary>
public sealed class DoctorServer
{
    public required Uri Url { get; init; }
    /// <summary><c>/api/replication/status</c>, when the server answered it.</summary>
    public JsonElement? Status { get; set; }
    /// <summary>Why it could not be checked (no answer, or the key was refused), when <see cref="Status"/> is null.</summary>
    public string? Error { get; set; }
    /// <summary>401 or 403 when the key was refused.</summary>
    public int? AuthStatus { get; set; }
    /// <summary>The server's clock minus this computer's, from the HTTP Date header (whole seconds).</summary>
    public TimeSpan? ClockOffset { get; set; }
    public TimeSpan RoundTrip { get; set; }
    /// <summary>True when it answered a read without any key (anyone can use it); null if that could not be told.</summary>
    public bool? OpenWithoutKey { get; set; }
    /// <summary>Firing alerts it received from Alertmanager (null: none configured, or a server before 1.22).</summary>
    public List<NexusAlertInfo>? Alerts { get; set; }
    public List<NexusEntityStats>? Stats { get; set; }
    /// <summary>Its scheduled backups (null: a server before 1.25).</summary>
    public NexusBackupStatus? Backup { get; set; }
    /// <summary>Its consumers (only the leader / primary knows them; null elsewhere and before 1.29).</summary>
    public NexusConsumersReport? Consumers { get; set; }
    public List<NexusWebhookStatus>? Webhooks { get; set; }

    internal JsonElement? Cluster => Status is { } s && s.TryGetProperty("cluster", out var c) && c.ValueKind == JsonValueKind.Object ? c : null;
    internal string? NodeId => Cluster is { } c ? Str(c, "nodeId") : null;
    internal string? RaftRole => Cluster is { } c ? Str(c, "role") : null;
    internal string? Role => Status is { } s ? Str(s, "role") : null;
    internal string? Version => Status is { } s ? Str(s, "version") : null;
    internal string Name => NodeId is { } id ? $"{id} ({Url.Authority})" : Url.Authority;

    internal static string? Str(JsonElement e, string name) =>
        e.TryGetProperty(name, out var v) ? v.ValueKind switch { JsonValueKind.String => v.GetString(), JsonValueKind.Number => v.GetRawText(), _ => null } : null;
    internal static long Num(JsonElement e, string name) =>
        e.TryGetProperty(name, out var v) && v.ValueKind == JsonValueKind.Number ? v.GetInt64() : 0;
    internal static double? NumOrNull(JsonElement e, string name) =>
        e.TryGetProperty(name, out var v) && v.ValueKind == JsonValueKind.Number ? v.GetDouble() : null;
}

/// <summary>Everything <see cref="NexusDoctor"/> found, most serious first.</summary>
public sealed class DoctorReport
{
    public required List<DoctorServer> Servers { get; init; }
    public required List<DoctorFinding> Findings { get; init; }
    /// <summary>"Raft cluster", "primary/standby", "single server" or "unknown".</summary>
    public required string Mode { get; init; }
    public DoctorSeverity Worst => Findings.Count == 0 ? DoctorSeverity.Ok : Findings.Max(f => f.Severity);
}

/// <summary>
/// Checks a NexusMQ deployment and says what to fix: servers answering, one leader, quorum, lag, contact with the leader, clocks,
/// versions, keys and HTTPS, firing alerts and dead letters. Give it every server's URL and a key with the Monitor right.
/// Used by <c>nexusmq doctor</c>; <see cref="Diagnose"/> is the pure part (no network), for tests and your own tooling.
/// </summary>
public static class NexusDoctor
{
    /// <summary>Where the "what to do" sections live (docs/RUNBOOK.md).</summary>
    public const string RunbookBase = "https://github.com/engkhkh/NexusMQ/blob/main/docs/RUNBOOK.md#";
    /// <summary>A follower more than this many log entries behind is reported.</summary>
    public const long LagEntries = 1000;
    /// <summary>A server not heard from for longer than this is counted as unreachable.</summary>
    public const long ContactMs = 5000;
    /// <summary>Clock differences above this are reported (the Date header has whole seconds).</summary>
    public static readonly TimeSpan ClockTolerance = TimeSpan.FromSeconds(3);

    private static string Rb(string anchor) => RunbookBase + anchor;

    /// <summary>Ask every server, then <see cref="Diagnose"/>.</summary>
    public static async Task<DoctorReport> CheckAsync(IEnumerable<string> urls, string? apiKey, bool allowUntrustedCertificates = false,
        TimeSpan? timeout = null, CancellationToken ct = default)
    {
        var endpoints = urls.SelectMany(u => u.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
            .Select(u => new Uri(u.TrimEnd('/') + "/")).Distinct().ToList();
        if (endpoints.Count == 0) throw new ArgumentException("Give at least one server URL.", nameof(urls));
        using var http = new HttpClient(NexusConnect.CreateHandler(allowUntrustedCertificates, TimeSpan.FromSeconds(3)))
        { Timeout = timeout ?? TimeSpan.FromSeconds(8) };
        var servers = await Task.WhenAll(endpoints.Select(e => ProbeAsync(http, e, apiKey, ct))).ConfigureAwait(false);
        return Diagnose([.. servers]);
    }

    private static async Task<DoctorServer> ProbeAsync(HttpClient http, Uri url, string? key, CancellationToken ct)
    {
        var s = new DoctorServer { Url = url };
        HttpRequestMessage Get(string path, bool withKey = true)
        {
            var r = new HttpRequestMessage(HttpMethod.Get, new Uri(url, path));
            if (withKey && !string.IsNullOrEmpty(key)) r.Headers.Add("X-Api-Key", key);
            return r;
        }
        try
        {
            var sw = Stopwatch.StartNew();
            var before = DateTimeOffset.UtcNow;
            using var resp = await http.SendAsync(Get("api/replication/status"), ct).ConfigureAwait(false);
            s.RoundTrip = sw.Elapsed;
            // The Date header has whole seconds and Kestrel refreshes it once a second, so it reads 0–2 s behind the server's
            // real clock: add the 1 s average back. Differences below ClockTolerance are not reported.
            if (resp.Headers.Date is { } date) s.ClockOffset = date + TimeSpan.FromSeconds(1) - (before + s.RoundTrip / 2);
            if (resp.StatusCode is HttpStatusCode.Unauthorized or HttpStatusCode.Forbidden)
            {
                s.AuthStatus = (int)resp.StatusCode;
                s.Error = resp.StatusCode == HttpStatusCode.Unauthorized ? "the key was not accepted (401)" : "the key lacks the Monitor right (403)";
            }
            else if (!resp.IsSuccessStatusCode) s.Error = $"answered {(int)resp.StatusCode} {resp.ReasonPhrase}";
            else s.Status = (await resp.Content.ReadFromJsonAsync<JsonElement>(ct).ConfigureAwait(false)).Clone();
        }
        catch (Exception ex) when (ex is HttpRequestException or TaskCanceledException or JsonException && !ct.IsCancellationRequested)
        {
            s.Error = ex is TaskCanceledException ? "no answer (timed out)" : ex.InnerException?.Message ?? ex.Message;
            return s;
        }

        // Does it serve reads to anyone? Stats with ?stale=true are answered by followers too (1.20+).
        try
        {
            using var open = await http.SendAsync(Get("api/stats?stale=true", withKey: false), ct).ConfigureAwait(false);
            s.OpenWithoutKey = open.StatusCode switch
            {
                HttpStatusCode.OK => true,
                HttpStatusCode.Unauthorized or HttpStatusCode.Forbidden => false,
                _ => null
            };
        }
        catch (Exception ex) when (ex is HttpRequestException or TaskCanceledException && !ct.IsCancellationRequested) { }

        if (s.Status is null) return s;
        try
        {
            using var alerts = await http.SendAsync(Get("api/alerts?firing=true"), ct).ConfigureAwait(false);
            if (alerts.IsSuccessStatusCode)
                s.Alerts = await alerts.Content.ReadFromJsonAsync<List<NexusAlertInfo>>(NexusJson.Options, ct).ConfigureAwait(false);
            using var backup = await http.SendAsync(Get("api/backup/status"), ct).ConfigureAwait(false);
            if (backup.IsSuccessStatusCode)
                s.Backup = await backup.Content.ReadFromJsonAsync<NexusBackupStatus>(NexusJson.Options, ct).ConfigureAwait(false);
            using var stats = await http.SendAsync(Get("api/stats?stale=true"), ct).ConfigureAwait(false);
            if (stats.IsSuccessStatusCode)
                s.Stats = await stats.Content.ReadFromJsonAsync<List<NexusEntityStats>>(NexusJson.Options, ct).ConfigureAwait(false);
            using var consumers = await http.SendAsync(Get("api/consumers"), ct).ConfigureAwait(false);
            if (consumers.IsSuccessStatusCode)
                s.Consumers = await consumers.Content.ReadFromJsonAsync<NexusConsumersReport>(NexusJson.Options, ct).ConfigureAwait(false);
            using var hooks = await http.SendAsync(Get("api/webhooks"), ct).ConfigureAwait(false); // 1.37+, on the leader
            if (hooks.IsSuccessStatusCode)
                s.Webhooks = await hooks.Content.ReadFromJsonAsync<List<NexusWebhookStatus>>(NexusJson.Options, ct).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is HttpRequestException or TaskCanceledException or JsonException && !ct.IsCancellationRequested) { }
        return s;
    }

    /// <summary>Turn what the servers answered into findings, most serious first. No network.</summary>
    public static DoctorReport Diagnose(IReadOnlyList<DoctorServer> servers)
    {
        var f = new List<DoctorFinding>();
        var up = servers.Where(s => s.Status is not null).ToList();
        var mode = up.Count == 0 ? "unknown"
            : up.Any(s => s.Cluster is not null) ? "Raft cluster"
            : up.Any(s => s.Role == "Standby" || s.Status!.Value.TryGetProperty("standbys", out var sb) && sb.ValueKind == JsonValueKind.Array && sb.GetArrayLength() > 0)
                ? "primary/standby" : up.Count == 1 ? "single server" : "independent servers";

        foreach (var s in servers.Where(s => s.Status is null))
        {
            if (s.AuthStatus is not null)
                f.Add(new(DoctorSeverity.Error, "key", $"{s.Url.Authority}: {s.Error}.",
                    "Use a key with the Monitor right (or the master key); keys must be the same on every server.", Rb("key-rejected")));
            else
                f.Add(new(up.Count == 0 ? DoctorSeverity.Error : DoctorSeverity.Warning, "reachable", $"{s.Url.Authority} did not answer: {s.Error}.",
                    "Is it running (service, container, process)? Is the URL and port right, and open from here?", Rb("nexusmqserverdown")));
        }
        if (up.Count == 0)
            return Done(f, servers, mode);
        if (servers.All(s => s.Status is not null))
            f.Add(new(DoctorSeverity.Ok, "reachable", $"all {servers.Count} server(s) answered"));

        switch (mode)
        {
            case "Raft cluster": Cluster(f, servers, up); break;
            case "primary/standby": Pair(f, up); break;
            case "single server":
                f.Add(new(DoctorSeverity.Info, "availability", "a single server: no failover if it stops",
                    "For failover run 3 servers as a Raft cluster (docs/CLUSTER.md)."));
                break;
        }

        // Versions
        var versions = up.Select(s => s.Version ?? "before 1.23").Distinct().ToList();
        if (versions.Count > 1)
            f.Add(new(DoctorSeverity.Warning, "version", "servers run different versions: " +
                string.Join(", ", up.GroupBy(s => s.Version ?? "before 1.23").Select(g => $"{g.Key} on {string.Join(", ", g.Select(x => x.NodeId ?? x.Url.Authority))}")),
                "Fine during a rolling upgrade; finish it, one server at a time.", Rb("mixed-versions")));
        else
            f.Add(new(DoctorSeverity.Ok, "version", $"all on {versions[0]}"));

        // Clocks
        var skewed = up.Where(s => s.ClockOffset is { } o && o.Duration() > ClockTolerance + s.RoundTrip).ToList();
        foreach (var s in skewed)
            f.Add(new(DoctorSeverity.Warning, "clock", $"{s.Name}: its clock is {Secs(s.ClockOffset!.Value)} {(s.ClockOffset > TimeSpan.Zero ? "ahead of" : "behind")} this computer's",
                "Turn on time synchronisation (Windows Time / chrony) on every server; TTLs, schedules and locks use each server's clock.", Rb("clocks")));
        if (skewed.Count == 0 && up.Any(s => s.ClockOffset is not null))
            f.Add(new(DoctorSeverity.Ok, "clock", $"clocks agree with this computer (within {ClockTolerance.TotalSeconds:0} s)"));

        // Security
        var open = up.Where(s => s.OpenWithoutKey == true).ToList();
        if (open.Count > 0)
            f.Add(new(DoctorSeverity.Error, "security", $"{string.Join(", ", open.Select(s => s.Name))} answered without a key: anyone who can reach it can read, send and delete",
                "Set NexusMQ:ApiKey or AccessKeys on every server.", Rb("open-broker")));
        else if (up.Any(s => s.OpenWithoutKey == false))
            f.Add(new(DoctorSeverity.Ok, "security", "a key is required"));
        var plain = up.Where(s => s.Url.Scheme == Uri.UriSchemeHttp && !s.Url.IsLoopback).ToList();
        if (plain.Count > 0)
            f.Add(new(DoctorSeverity.Warning, "https", $"{string.Join(", ", plain.Select(s => s.Url.Authority))} over plain http: keys and messages are not encrypted on the network",
                "Serve HTTPS (docs/TLS.md) and use https:// URLs.", Rb("plain-http")));

        // Alerts that Alertmanager reported (the same alert reaches every server: show it once)
        foreach (var a in up.SelectMany(s => s.Alerts ?? []).Where(a => a.Status == "firing").DistinctBy(a => a.Fingerprint))
            f.Add(new(a.Severity == "critical" ? DoctorSeverity.Error : a.Severity == "warning" ? DoctorSeverity.Warning : DoctorSeverity.Info,
                "alert", $"{a.Name} is firing: {a.Summary}", string.IsNullOrEmpty(a.Description) ? null : a.Description,
                a.RunbookUrl ?? Rb(a.Name.ToLowerInvariant())));

        Backups(f, up, DateTimeOffset.UtcNow);

        // The leader's or primary's numbers; a follower's copy otherwise
        var stats = up.OrderBy(s => s.RaftRole == "Leader" || s.Role == "Primary" && s.Cluster is null ? 0 : 1).Select(s => s.Stats).FirstOrDefault(x => x is not null);
        var paused = stats?.Where(e => e.Status != NexusEntityStatus.Active).ToList() ?? [];

        // Paused entities: on purpose, but easy to forget
        foreach (var e in paused)
        {
            var since = e.StatusChangedUtc is { } t ? DateTimeOffset.UtcNow - t : TimeSpan.Zero;
            var what = e.Status switch
            {
                NexusEntityStatus.SendDisabled => "sends (new messages are refused)",
                NexusEntityStatus.ReceiveDisabled => $"receives ({e.Active + e.Retrying} message(s) waiting, none delivered)",
                _ => $"sends and receives ({e.Active + e.Retrying} message(s) waiting)"
            };
            f.Add(new(since >= PausedLong ? DoctorSeverity.Warning : DoctorSeverity.Info, "paused",
                $"{e.Path} has been paused for {what} for {Age(since)}{(string.IsNullOrEmpty(e.StatusReason) ? "" : $": {e.StatusReason}")}",
                $"When the reason is dealt with: nexusmq resume {e.Path}", Rb("nexusmqentitypaused")));
        }

        // Messages waiting with nobody to take them (only the server clients use knows its consumers)
        if (up.Select(s => s.Consumers).FirstOrDefault(c => c is not null) is { } cons)
        {
            var window = Age(TimeSpan.FromSeconds(cons.WindowSeconds));
            foreach (var e in cons.Unconsumed.Where(u => !paused.Any(p => p.ReceivePaused && p.Path.Equals(u.Entity, StringComparison.OrdinalIgnoreCase))))
                f.Add(new(DoctorSeverity.Info, "consumers", $"{e.Entity} has {e.Active} message(s) waiting and no consumer (none connected or receiving in the last {window})",
                    $"Start the app that processes {e.Entity}, or check its log and key (nexusmq consumers {e.Entity}).", Rb("nexusmqnoconsumers")));
        }

        // Webhooks that keep failing: messages pile up or end in the dead-letter queue
        foreach (var h in up.Select(s => s.Webhooks).FirstOrDefault(w => w is { Count: > 0 }) ?? [])
        {
            if (h.ConsecutiveFailures < WebhookFailing) continue;
            var lastOk = h.LastSuccessUtc is { } ok ? $"last success {Age(DateTimeOffset.UtcNow - ok)} ago" : "no success yet";
            f.Add(new(DoctorSeverity.Warning, "webhook",
                $"{h.Entity}'s webhook to {h.Url} failed {h.ConsecutiveFailures} times in a row ({lastOk}): {h.LastError}",
                $"Check that service; messages are retried with back-off and dead-lettered after the last try (nexusmq webhooks).", Rb("nexusmqwebhookfailing")));
        }

        // Dead letters
        foreach (var e in stats?.Where(e => e.DeadLetter > 0) ?? [])
            f.Add(new(DoctorSeverity.Info, "dead letters", $"{e.Path}/$deadletter holds {e.DeadLetter} message(s)",
                $"Look at them (nexusmq peek '{e.Path}/$deadletter'), fix the cause, then nexusmq resubmit {e.Path}.", Rb("nexusmqdeadletters")));

        // Entities near their limits (only the broker's own numbers carry sizes)
        foreach (var e in stats?.Where(e => e.FillRatio >= NearlyFull) ?? [])
        {
            var full = e.FillRatio >= 1;
            var then = e.Overflow switch
            {
                "DropOldest" => "its oldest waiting messages are deleted to make room",
                "DeadLetterOldest" => "its oldest waiting messages are moved to the dead-letter queue to make room",
                _ => "new sends are refused (QuotaExceeded)"
            };
            f.Add(new(full ? DoctorSeverity.Error : DoctorSeverity.Warning, "capacity",
                $"{e.Path} is {Percent(e.FillRatio)} full ({Usage(e)}); {(full ? "now" : "when full")} {then}",
                "Speed up or add consumers (nexusmq consumers " + e.Path + "), or raise the limit (MaxSizeInMessages / MaxSizeInBytes).",
                Rb("nexusmqentitynearlyfull")));
        }

        return Done(f, servers, mode);
    }

    /// <summary>A webhook that failed this many times in a row (with no success in between) gets a warning.</summary>
    public const int WebhookFailing = 3;

    /// <summary>Paused this long, the doctor warns instead of informing (as the NexusMQEntityPaused alert does).</summary>
    public static readonly TimeSpan PausedLong = TimeSpan.FromHours(1);

    /// <summary>From this fill ratio on, the doctor warns (as the NexusMQEntityNearlyFull alert does).</summary>
    public const double NearlyFull = 0.8;

    internal static string Percent(double ratio) => Math.Round(ratio * 100).ToString("0", System.Globalization.CultureInfo.InvariantCulture) + "%";

    private static string Usage(NexusEntityStats e) => string.Join(", ", new[]
    {
        e.MaxSizeInMessages > 0 ? $"{e.Active + e.Locked + e.Scheduled + e.Deferred} of {e.MaxSizeInMessages} messages" : null,
        e.MaxSizeInBytes > 0 ? string.Create(System.Globalization.CultureInfo.InvariantCulture, $"{e.SizeBytes:N0} of {e.MaxSizeInBytes:N0} bytes") : null
    }.Where(x => x is not null));

    private static void Cluster(List<DoctorFinding> f, IReadOnlyList<DoctorServer> servers, List<DoctorServer> up)
    {
        var leaders = up.Where(s => s.RaftRole == "Leader").OrderByDescending(s => DoctorServer.Num(s.Cluster!.Value, "term")).ToList();
        if (leaders.Count == 0)
        {
            var reported = up.Select(s => s.Cluster is { } c ? DoctorServer.Str(c, "leaderId") : null).FirstOrDefault(id => id is not null);
            f.Add(reported is null
                ? new(DoctorSeverity.Error, "leader", "no server leads: nothing can be sent or received",
                    "Start enough servers for a majority and make sure they can reach each other.", Rb("nexusmqnoleader"))
                : new(DoctorSeverity.Warning, "leader", $"the servers checked follow {reported}, which was not checked",
                    $"Add {reported}'s URL to --url to check it.", Rb("server-not-checked")));
            if (reported is null) return;
        }
        var leader = leaders.FirstOrDefault();
        foreach (var stale in leaders.Skip(1))
            f.Add(new(DoctorSeverity.Warning, "leader", $"{stale.Name} still says it leads in term {DoctorServer.Num(stale.Cluster!.Value, "term")}, " +
                $"but {leader!.Name} leads in term {DoctorServer.Num(leader.Cluster!.Value, "term")}: it is cut off",
                "It steps down when it cannot reach a majority; if it does not, restart it.", Rb("nexusmqmorethanoneleader")));
        if (leader is null) return;

        var lc = leader.Cluster!.Value;
        var leaderId = DoctorServer.Str(lc, "nodeId");
        var lastLog = DoctorServer.Num(lc, "lastLogIndex");
        var members = Members(lc, "members");
        var learners = Members(lc, "learners");
        var voters = members.Count;
        var majority = voters / 2 + 1;
        var contact = lc.TryGetProperty("peerLastContactMs", out var pc) && pc.ValueKind == JsonValueKind.Object ? pc : default;
        var match = lc.TryGetProperty("peerMatchIndex", out var pm) && pm.ValueKind == JsonValueKind.Object ? pm : default;
        bool Reachable(string id) => id == leaderId ||
            contact.ValueKind == JsonValueKind.Object && contact.TryGetProperty(id, out var ms) && ms.ValueKind == JsonValueKind.Number && ms.GetInt64() <= ContactMs;
        var followers = up.Where(s => s != leader && s.NodeId is not null && members.Any(m => m.Id == s.NodeId)).Select(s => s.NodeId).ToList();
        f.Add(new(DoctorSeverity.Ok, "leader", $"{leader.Name} leads (term {DoctorServer.Num(lc, "term")})" +
            (followers.Count > 0 ? $"; {string.Join(", ", followers)} follow{(followers.Count == 1 ? "s" : "")}" : "")));

        var reachable = members.Where(m => Reachable(m.Id)).ToList();
        var missing = members.Where(m => !Reachable(m.Id)).Select(m => m.Id).ToList();
        if (voters > 1 && reachable.Count < majority)
            f.Add(new(DoctorSeverity.Error, "quorum", $"the leader reaches {reachable.Count} of {voters} voters, below the majority of {majority}: writes stop",
                $"Bring back {string.Join(", ", missing)}.", Rb("nexusmqnoleader")));
        else if (voters > 1 && reachable.Count == majority)
            f.Add(new(DoctorSeverity.Warning, "quorum", $"the leader reaches {reachable.Count} of {voters} voters, exactly the majority: one more failure stops writes" +
                (missing.Count > 0 ? $" ({string.Join(", ", missing)} unreachable)" : ""),
                $"Bring back {string.Join(", ", missing)}, or replace it (cluster remove, then cluster add).", Rb("nexusmqquorumatrisk")));
        else if (voters > 1)
            f.Add(new(DoctorSeverity.Ok, "quorum", $"{reachable.Count} of {voters} voters reachable (majority {majority})"));

        if (voters == 1)
            f.Add(new(DoctorSeverity.Info, "voters", "one voter: the cluster stops if it does", "Add two servers (cluster add) for 3 voters.", Rb("even-number-of-voters")));
        else if (voters % 2 == 0)
            f.Add(new(DoctorSeverity.Warning, "voters", $"{voters} voters survive {(voters - 1) / 2} failure(s), no more than {voters - 1} would",
                $"Add or remove one server to get {voters + 1} or {voters - 1}.", Rb("even-number-of-voters")));

        // Lag, as the leader sees it
        var lagging = false;
        foreach (var m in members.Concat(learners).Where(m => m.Id != leaderId))
        {
            if (match.ValueKind != JsonValueKind.Object || !match.TryGetProperty(m.Id, out var mi) || mi.ValueKind != JsonValueKind.Number) continue;
            var behind = lastLog - mi.GetInt64();
            if (behind > LagEntries && Reachable(m.Id))
            {
                lagging = true;
                f.Add(new(DoctorSeverity.Warning, "lag", $"{m.Id} is {behind:N0} entries behind the leader",
                    "Check its disk and CPU, and the network to the leader.", Rb("nexusmqfollowerlagging")));
            }
        }
        if (!lagging && voters > 1) f.Add(new(DoctorSeverity.Ok, "lag", $"no server more than {LagEntries:N0} entries behind"));

        // Each follower's own view
        foreach (var s in up.Where(s => s != leader && s.Cluster is not null))
        {
            var c = s.Cluster!.Value;
            var id = s.NodeId ?? "?";
            if (!members.Any(m => m.Id == id) && !learners.Any(m => m.Id == id))
            {
                f.Add(new(DoctorSeverity.Info, "membership", $"{s.Name} is not a member of the cluster (removed, or waiting to join)",
                    "If it should be one: nexusmq cluster add <id> <url>. If not, stop it."));
                continue;
            }
            if (DoctorServer.NumOrNull(c, "leaderContactMs") is { } ms && ms > ContactMs)
                f.Add(new(DoctorSeverity.Warning, "contact", $"{s.Name} has not heard from the leader for {ms / 1000:0.#} s",
                    "Check the network from the leader to it.", Rb("nexusmqfolloweroutofcontact")));
            var follows = DoctorServer.Str(c, "leaderId");
            if (follows is not null && follows != leaderId && s.RaftRole != "Leader")
                f.Add(new(DoctorSeverity.Warning, "contact", $"{s.Name} follows {follows}, not {leaderId}",
                    "It is cut off from the current leader; check the network.", Rb("nexusmqfolloweroutofcontact")));
        }

        // Members the doctor could only see from the leader's side
        var checkedIds = up.Select(s => s.NodeId).Where(id => id is not null).ToHashSet();
        var notGiven = members.Concat(learners).Where(m => !checkedIds.Contains(m.Id)).ToList();
        var unanswered = servers.Count(s => s.Status is null);
        if (notGiven.Count > unanswered)
            f.Add(new(DoctorSeverity.Info, "coverage", $"not checked directly: {string.Join(", ", notGiven.Select(m => $"{m.Id} ({m.Url})"))}",
                "Give every server's URL (--url a,b,c) so each is checked, and put them all in your apps' connection strings.", Rb("server-not-checked")));
    }

    private static void Backups(List<DoctorFinding> f, List<DoctorServer> up, DateTimeOffset now)
    {
        var known = up.Where(s => s.Backup is not null).ToList();
        if (known.Count == 0) return; // servers before 1.25 cannot tell
        var on = known.Where(s => s.Backup!.Enabled).ToList();
        if (on.Count == 0)
        {
            f.Add(new(DoctorSeverity.Info, "backups", "no scheduled backups",
                "Set NexusMQ:Backup:Every (e.g. 06:00:00) on the servers, or schedule nexusmq backup.", Rb("nexusmqbackuptooold")));
            return;
        }
        foreach (var s in on.Where(s => s.Backup!.LastError is not null && s.Backup.LastFailureUtc > (s.Backup.LastSuccessUtc ?? DateTimeOffset.MinValue)))
            f.Add(new(DoctorSeverity.Warning, "backups", $"{s.Name}: the last backup failed: {s.Backup!.LastError}",
                $"Check the backup folder ({s.Backup.Folder}): disk space and write permission.", Rb("nexusmqbackuptooold")));
        var every = TimeSpan.FromSeconds(on.Min(s => s.Backup!.EverySeconds ?? 0));
        var newest = on.Where(s => s.Backup!.LastSuccessUtc is not null).OrderByDescending(s => s.Backup!.LastSuccessUtc).FirstOrDefault();
        if (newest is null)
            f.Add(new(DoctorSeverity.Warning, "backups", $"scheduled every {every}, but no backup has been written yet",
                "Wait for the first one (shortly after start), or run nexusmq backup now.", Rb("nexusmqbackuptooold")));
        else if (now - newest.Backup!.LastSuccessUtc!.Value > every * 2 + TimeSpan.FromMinutes(1))
            f.Add(new(DoctorSeverity.Warning, "backups", $"the newest backup is {Age(now - newest.Backup.LastSuccessUtc.Value)} old, but they should come every {every}",
                "See why the servers that should take them do not (nexusmq backup status on each).", Rb("nexusmqbackuptooold")));
        else
            f.Add(new(DoctorSeverity.Ok, "backups", $"newest backup {Age(now - newest.Backup.LastSuccessUtc.Value)} ago on {newest.NodeId ?? newest.Url.Authority} ({newest.Backup.LastFile})"));
    }

    private static string Age(TimeSpan d) =>
        d.TotalMinutes < 1 ? $"{d.TotalSeconds:0} s" : d.TotalHours < 1 ? $"{d.TotalMinutes:0} min" : d.TotalDays < 2 ? $"{d.TotalHours:0.#} h" : $"{d.TotalDays:0.#} days";

    private static void Pair(List<DoctorFinding> f, List<DoctorServer> up)
    {
        var primaries = up.Where(s => s.Role == "Primary").ToList();
        if (primaries.Count > 1)
            f.Add(new(DoctorSeverity.Error, "primary", $"{string.Join(" and ", primaries.Select(s => s.Name))} both act as primary: clients may write to either",
                "Stop the one clients should not use and restart it as a standby of the other (docs/HA.md).", Rb("standby")));
        else if (primaries.Count == 1)
            f.Add(new(DoctorSeverity.Ok, "primary", $"{primaries[0].Name} is the primary"));
        foreach (var s in up.Where(s => s.Role == "Standby"))
        {
            var st = s.Status!.Value;
            var connected = st.TryGetProperty("connectedToPrimary", out var c) && c.ValueKind == JsonValueKind.True;
            var since = DoctorServer.NumOrNull(st, "secondsSinceContact");
            var behind = (long)(DoctorServer.NumOrNull(st, "primaryPosition") ?? 0) - DoctorServer.Num(st, "position");
            if (!connected)
                f.Add(new(DoctorSeverity.Error, "standby", $"{s.Name} is not connected to its primary ({DoctorServer.Str(st, "primaryUrl")})" +
                    (since is { } x ? $", last contact {x:0} s ago" : ""),
                    "Check its PrimaryUrl, PrimaryKey and the network to the primary.", Rb("standby")));
            else if (behind > LagEntries)
                f.Add(new(DoctorSeverity.Warning, "standby", $"{s.Name} is {behind:N0} changes behind the primary", "Check its disk and the network.", Rb("standby")));
            else
                f.Add(new(DoctorSeverity.Ok, "standby", $"{s.Name} follows the primary"));
        }
    }

    private static List<(string Id, string Url)> Members(JsonElement c, string name) =>
        c.TryGetProperty(name, out var arr) && arr.ValueKind == JsonValueKind.Array
            ? [.. arr.EnumerateArray().Select(m => (DoctorServer.Str(m, "id") ?? "", DoctorServer.Str(m, "url") ?? ""))]
            : [];

    private static string Secs(TimeSpan t) => $"{t.Duration().TotalSeconds:0} s";

    private static DoctorReport Done(List<DoctorFinding> f, IReadOnlyList<DoctorServer> servers, string mode) => new()
    {
        Servers = [.. servers],
        Mode = mode,
        Findings = [.. f.Select((x, i) => (x, i)).OrderByDescending(p => p.x.Severity).ThenBy(p => p.i).Select(p => p.x)]
    };
}
