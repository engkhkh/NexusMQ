using System.Text.Json;
using NexusMQ.Client;

namespace NexusMQ.Tests;

/// <summary><see cref="NexusDoctor.Diagnose"/> on what servers answered (no network).</summary>
public class DoctorTests
{
    private static DoctorServer Raft(string id, string role, long term = 3, string? leader = "n1", long log = 100, string version = "1.23.0",
        string? match = null, string? contact = null, long? leaderContact = 50, string members = "n1,n2,n3", double clock = 0)
    {
        var list = string.Join(",", members.Split(',').Select(m => "{\"id\":\"" + m + "\",\"url\":\"http://" + m + ":5680\"}"));
        return new()
        {
        Url = new Uri($"http://localhost:{5680 + id[^1] - '1'}/"),
        ClockOffset = TimeSpan.FromSeconds(clock),
        OpenWithoutKey = false,
        Status = JsonDocument.Parse($$"""
            {"version":"{{version}}","role":"Primary","cluster":{"nodeId":"{{id}}","role":"{{role}}","term":{{term}},
             "leaderId":{{(leader is null ? "null" : $"\"{leader}\"")}},"lastLogIndex":{{log}},"commitIndex":{{log}},"lastApplied":{{log}},
             "members":[{{list}}],"learners":[],
             "peerMatchIndex":{{match ?? "{}"}},"peerLastContactMs":{{contact ?? "{}"}},"leaderContactMs":{{(leaderContact?.ToString() ?? "null")}} } }
            """).RootElement.Clone()
        };
    }

    private static DoctorServer Down(int port) => new() { Url = new Uri($"http://localhost:{port}/"), Error = "connection refused" };

    private static DoctorReport Healthy(params DoctorServer[] extra) => NexusDoctor.Diagnose([
        Raft("n1", "Leader", match: """{"n2":100,"n3":100}""", contact: """{"n2":80,"n3":90}""", leaderContact: null),
        Raft("n2", "Follower"), Raft("n3", "Follower"), .. extra]);

    private static DoctorFinding One(DoctorReport r, string check, DoctorSeverity sev) =>
        Assert.Single(r.Findings, f => f.Check == check && f.Severity == sev);

    [Fact]
    public void A_healthy_cluster_has_nothing_to_fix()
    {
        var r = Healthy();
        Assert.Equal("Raft cluster", r.Mode);
        Assert.Equal(DoctorSeverity.Ok, r.Worst);
        Assert.Contains("n1 (localhost:5680) leads (term 3); n2, n3 follow", One(r, "leader", DoctorSeverity.Ok).Message);
        Assert.Contains("3 of 3 voters", One(r, "quorum", DoctorSeverity.Ok).Message);
        Assert.Equal("all on 1.23.0", One(r, "version", DoctorSeverity.Ok).Message);
    }

    [Fact]
    public void One_server_down_means_quorum_at_risk()
    {
        var r = NexusDoctor.Diagnose([
            Raft("n1", "Leader", match: """{"n2":100,"n3":40}""", contact: """{"n2":80,"n3":null}""", leaderContact: null),
            Raft("n2", "Follower"), Down(5682)]);
        Assert.Equal(DoctorSeverity.Warning, r.Worst);
        Assert.Contains("did not answer", One(r, "reachable", DoctorSeverity.Warning).Message);
        var q = One(r, "quorum", DoctorSeverity.Warning);
        Assert.Contains("2 of 3", q.Message);
        Assert.Contains("n3 unreachable", q.Message);
        Assert.EndsWith("#nexusmqquorumatrisk", q.Runbook);
        Assert.DoesNotContain(r.Findings, f => f.Check == "lag" && f.Severity != DoctorSeverity.Ok); // unreachable: not also "lagging"
        Assert.Equal(DoctorSeverity.Warning, r.Findings[0].Severity); // most serious first
    }

    [Fact]
    public void No_leader_is_an_error()
    {
        var r = NexusDoctor.Diagnose([Raft("n1", "Candidate", leader: null, leaderContact: 9000), Down(5681), Down(5682)]);
        Assert.Equal(DoctorSeverity.Error, r.Worst);
        Assert.EndsWith("#nexusmqnoleader", One(r, "leader", DoctorSeverity.Error).Runbook);
    }

    [Fact]
    public void A_stale_leader_with_a_lower_term_is_named()
    {
        var r = NexusDoctor.Diagnose([
            Raft("n1", "Leader", term: 2, contact: """{"n2":null,"n3":null}"""),
            Raft("n2", "Leader", term: 5, leader: "n2", match: """{"n1":100,"n3":100}""", contact: """{"n1":9000,"n3":50}""", leaderContact: null),
            Raft("n3", "Follower", term: 5, leader: "n2")]);
        var w = One(r, "leader", DoctorSeverity.Warning);
        Assert.StartsWith("n1 (localhost:5680) still says it leads in term 2", w.Message);
        Assert.Contains("n2 (localhost:5681) leads", One(r, "leader", DoctorSeverity.Ok).Message);
    }

    [Fact]
    public void Lag_contact_clock_and_versions_are_reported()
    {
        var r = NexusDoctor.Diagnose([
            Raft("n1", "Leader", log: 9000, match: """{"n2":9000,"n3":2000}""", contact: """{"n2":80,"n3":90}""", leaderContact: null),
            Raft("n2", "Follower", leaderContact: 12000, version: "1.22.0"),
            Raft("n3", "Follower", clock: -9)]);
        Assert.Contains("n3 is 7,000 entries behind", One(r, "lag", DoctorSeverity.Warning).Message);
        Assert.Contains("12 s", One(r, "contact", DoctorSeverity.Warning).Message);
        Assert.Contains("9 s behind", One(r, "clock", DoctorSeverity.Warning).Message);
        Assert.Contains("1.22.0 on n2", One(r, "version", DoctorSeverity.Warning).Message);
    }

    [Fact]
    public void Even_voters_open_broker_plain_http_and_unchecked_members()
    {
        var leader = Raft("n1", "Leader", members: "n1,n2,n3,n4", match: """{"n2":100,"n3":100,"n4":100}""",
            contact: """{"n2":1,"n3":1,"n4":1}""", leaderContact: null);
        leader.OpenWithoutKey = true;
        var remote = new DoctorServer { Url = new Uri("http://mq-2.example.com:5680/"), Status = Raft("n2", "Follower").Status };
        var r = NexusDoctor.Diagnose([leader, remote]);
        Assert.Contains("4 voters survive 1 failure(s)", One(r, "voters", DoctorSeverity.Warning).Message);
        Assert.EndsWith("#open-broker", One(r, "security", DoctorSeverity.Error).Runbook);
        Assert.Contains("mq-2.example.com:5680", One(r, "https", DoctorSeverity.Warning).Message);
        Assert.Contains("n3 (http://n3:5680), n4 (http://n4:5680)", One(r, "coverage", DoctorSeverity.Info).Message);
    }

    [Fact]
    public void Firing_alerts_are_listed_once_with_their_runbook()
    {
        NexusAlertInfo Alert() => new() { Fingerprint = "f", Name = "NexusMQServerDown", Status = "firing", Severity = "warning", Summary = "n3 down",
            RunbookUrl = "https://example/runbook#x" };
        var a = Raft("n1", "Leader", match: """{"n2":100,"n3":100}""", contact: """{"n2":1,"n3":1}""", leaderContact: null);
        var b = Raft("n2", "Follower");
        a.Alerts = [Alert()];
        b.Alerts = [Alert()];
        var r = NexusDoctor.Diagnose([a, b, Raft("n3", "Follower")]);
        Assert.Equal("https://example/runbook#x", One(r, "alert", DoctorSeverity.Warning).Runbook);
    }

    [Fact]
    public void Key_refused_and_nothing_reachable()
    {
        var r = NexusDoctor.Diagnose([new DoctorServer { Url = new Uri("http://localhost:5680/"), Error = "the key lacks the Monitor right (403)", AuthStatus = 403 }]);
        Assert.Equal("unknown", r.Mode);
        Assert.EndsWith("#key-rejected", One(r, "key", DoctorSeverity.Error).Runbook);
    }

    [Fact]
    public void Two_primaries_in_a_pair_is_an_error()
    {
        DoctorServer P(int port, string role, string extra = "") => new()
        {
            Url = new Uri($"http://localhost:{port}/"),
            Status = JsonDocument.Parse($$"""{"version":"1.23.0","role":"{{role}}","position":10,"standbys":[{"id":"x"}]{{extra}}}""").RootElement.Clone()
        };
        var r = NexusDoctor.Diagnose([P(5680, "Primary"), P(5681, "Primary")]);
        Assert.Equal("primary/standby", r.Mode);
        Assert.Contains("both act as primary", One(r, "primary", DoctorSeverity.Error).Message);
        var s = NexusDoctor.Diagnose([P(5680, "Primary"), P(5681, "Standby", ""","connectedToPrimary":false,"primaryUrl":"http://a","secondsSinceContact":40""")]);
        Assert.Contains("not connected", One(s, "standby", DoctorSeverity.Error).Message);
    }

    [Fact]
    public void Dead_letters_come_from_the_leader()
    {
        var a = Raft("n1", "Leader", match: """{"n2":100,"n3":100}""", contact: """{"n2":1,"n3":1}""", leaderContact: null);
        a.Stats = [new NexusEntityStats { Path = "orders", DeadLetter = 4 }];
        var b = Raft("n2", "Follower");
        b.Stats = [new NexusEntityStats { Path = "orders", DeadLetter = 2 }]; // an older copy
        var r = NexusDoctor.Diagnose([b, a, Raft("n3", "Follower")]);
        Assert.Contains("holds 4 message(s)", One(r, "dead letters", DoctorSeverity.Info).Message);
    }

    [Fact]
    public void Backups_off_overdue_failing_and_fine()
    {
        DoctorReport With(params NexusBackupStatus[] b)
        {
            var servers = new[] { Raft("n1", "Leader", match: """{"n2":100,"n3":100}""", contact: """{"n2":1,"n3":1}""", leaderContact: null),
                Raft("n2", "Follower"), Raft("n3", "Follower") };
            for (var i = 0; i < b.Length; i++) servers[i].Backup = b[i];
            return NexusDoctor.Diagnose(servers);
        }
        var now = DateTimeOffset.UtcNow;
        NexusBackupStatus Off() => new() { Enabled = false };
        NexusBackupStatus On(DateTimeOffset? last, string? error = null, DateTimeOffset? failed = null) =>
            new() { Enabled = true, EverySeconds = 3600, LastSuccessUtc = last, LastFile = "f.json.gz", LastError = error, LastFailureUtc = failed, Folder = "D:\\b" };

        Assert.DoesNotContain(NexusDoctor.Diagnose([Raft("n1", "Leader")]).Findings, f => f.Check == "backups"); // older servers: silent
        Assert.Equal("no scheduled backups", One(With(Off(), Off(), Off()), "backups", DoctorSeverity.Info).Message);
        Assert.Contains("1 h ago on n2", One(With(Off(), On(now.AddHours(-1)), On(now.AddHours(-5))), "backups", DoctorSeverity.Ok).Message);
        Assert.Contains("5 h old", One(With(Off(), On(now.AddHours(-5)), On(now.AddHours(-6))), "backups", DoctorSeverity.Warning).Message);
        Assert.Contains("no backup has been written yet", One(With(On(null), On(null)), "backups", DoctorSeverity.Warning).Message);
        var failing = With(Off(), On(now.AddHours(-1)), On(now.AddHours(-3), "disk full", now.AddMinutes(-5)));
        Assert.Contains("n3 (localhost:5682): the last backup failed: disk full", One(failing, "backups", DoctorSeverity.Warning).Message);
        Assert.Single(failing.Findings, f => f.Check == "backups" && f.Severity == DoctorSeverity.Ok); // n2's are fine
    }
}
