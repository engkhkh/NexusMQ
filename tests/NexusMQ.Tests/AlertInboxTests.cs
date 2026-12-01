using NexusMQ.AspNetCore;

namespace NexusMQ.Tests;

public class AlertInboxTests
{
    private static readonly DateTimeOffset T0 = new(2026, 12, 1, 10, 0, 0, TimeSpan.Zero);

    private static AlertmanagerAlert Alert(string name, string status, string severity = "warning", string? fp = null,
        DateTimeOffset? startsAt = null, DateTimeOffset? endsAt = null, string? instance = null) => new()
    {
        Status = status,
        Labels = new() { ["alertname"] = name, ["severity"] = severity, ["instance"] = instance ?? "nexusmq-1:5680" },
        Annotations = new() { ["summary"] = name + " summary", ["description"] = "details" },
        StartsAt = startsAt ?? T0,
        EndsAt = endsAt ?? default,
        Fingerprint = fp
    };

    private static AlertmanagerPayload Payload(params AlertmanagerAlert[] alerts) => new() { Version = "4", Receiver = "dash", Alerts = [.. alerts] };

    [Fact]
    public void Keeps_the_latest_state_of_each_alert()
    {
        var time = new ManualTimeProvider(T0);
        var inbox = new NexusAlertInbox(time);
        Assert.Equal(1, inbox.Receive(Payload(Alert("NexusMQServerDown", "firing", fp: "f1"))));
        var a = Assert.Single(inbox.List());
        Assert.Equal(("NexusMQServerDown", "firing", "warning", "NexusMQServerDown summary", "details", "dash"),
            (a.Name, a.Status, a.Severity, a.Summary, a.Description, a.Receiver));
        Assert.Null(a.EndsAt);

        inbox.Receive(Payload(Alert("NexusMQServerDown", "resolved", fp: "f1", endsAt: T0.AddMinutes(3))));
        a = Assert.Single(inbox.List());
        Assert.Equal("resolved", a.Status);
        Assert.Equal(T0.AddMinutes(3), a.EndsAt);
        Assert.Empty(inbox.List(includeResolved: false));
    }

    [Fact]
    public void A_late_firing_retry_does_not_undo_resolved()
    {
        var inbox = new NexusAlertInbox(new ManualTimeProvider(T0));
        inbox.Receive(Payload(Alert("X", "resolved", fp: "f", endsAt: T0.AddMinutes(1))));
        inbox.Receive(Payload(Alert("X", "firing", fp: "f")));            // same episode, delivered late
        Assert.Equal("resolved", Assert.Single(inbox.List()).Status);
        inbox.Receive(Payload(Alert("X", "firing", fp: "f", startsAt: T0.AddMinutes(10)))); // a new episode
        Assert.Equal("firing", Assert.Single(inbox.List()).Status);
    }

    [Fact]
    public void Without_a_fingerprint_the_labels_identify_the_alert()
    {
        var inbox = new NexusAlertInbox(new ManualTimeProvider(T0));
        inbox.Receive(Payload(Alert("Lag", "firing", instance: "a"), Alert("Lag", "firing", instance: "b")));
        inbox.Receive(Payload(Alert("Lag", "resolved", instance: "a", endsAt: T0.AddMinutes(1))));
        var list = inbox.List();
        Assert.Equal(2, list.Count);
        Assert.Equal(["firing", "resolved"], list.Select(x => x.Status));
        Assert.Equal("b", list[0].Labels["instance"]);
    }

    [Fact]
    public void Firing_critical_first_then_warning_then_resolved()
    {
        var inbox = new NexusAlertInbox(new ManualTimeProvider(T0));
        inbox.Receive(Payload(
            Alert("Old", "resolved", "critical", "1", endsAt: T0.AddMinutes(5)),
            Alert("Warn", "firing", "warning", "2"),
            Alert("Info", "firing", "info", "3"),
            Alert("Crit", "firing", "critical", "4")));
        Assert.Equal(["Crit", "Warn", "Info", "Old"], inbox.List().Select(a => a.Name));
    }

    [Fact]
    public void Resolved_alerts_are_forgotten_after_a_day_firing_ones_are_not()
    {
        var time = new ManualTimeProvider(T0);
        var inbox = new NexusAlertInbox(time);
        inbox.Receive(Payload(Alert("Gone", "resolved", fp: "1", endsAt: T0), Alert("Still", "firing", fp: "2")));
        time.Advance(TimeSpan.FromHours(25));
        Assert.Equal("Still", Assert.Single(inbox.List()).Name);
    }

    [Fact]
    public void Capacity_drops_the_oldest_resolved_first()
    {
        var time = new ManualTimeProvider(T0);
        var inbox = new NexusAlertInbox(time) { Capacity = 3 };
        inbox.Receive(Payload(Alert("R1", "resolved", fp: "r1", endsAt: T0)));
        time.Advance(TimeSpan.FromSeconds(1));
        inbox.Receive(Payload(Alert("F1", "firing", fp: "f1"), Alert("F2", "firing", fp: "f2")));
        time.Advance(TimeSpan.FromSeconds(1));
        inbox.Receive(Payload(Alert("F3", "firing", fp: "f3")));
        Assert.Equal(["F1", "F2", "F3"], inbox.List().Select(a => a.Name).Order());
    }

    [Fact]
    public void An_empty_payload_is_fine() => Assert.Equal(0, new NexusAlertInbox().Receive(new AlertmanagerPayload()));
}
