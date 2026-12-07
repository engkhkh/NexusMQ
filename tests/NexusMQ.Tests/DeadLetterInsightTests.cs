using System.Text;
using NexusMQ.AspNetCore;
using NexusMQ.Core;

namespace NexusMQ.Tests;

/// <summary>Dead-letter insight: grouping by reason and error pattern, group resend/delete with upTo and dry runs, metrics.</summary>
public class DeadLetterInsightTests
{
    private readonly ManualTimeProvider _time = new();
    private Broker New() => new(null, new BrokerOptions { SweepInterval = null }, _time);
    private static OutgoingMessage M(string body) => new() { Body = Encoding.UTF8.GetBytes(body) };

    /// <summary>Receive n messages from the queue and dead-letter each with the given reason and description.</summary>
    private static void Fail(Broker b, string path, int n, string reason, Func<int, string?> description)
    {
        var got = b.GetEntity(path).TryReceive(n, ReceiveMode.PeekLock).Messages;
        Assert.Equal(n, got.Count);
        for (var i = 0; i < got.Count; i++) b.DeadLetter(path, got[i].LockToken!.Value, reason, description(i));
    }

    [Theory]
    [InlineData("Order 17 failed", "Order <n> failed")]
    [InlineData("Customer 3f2504e0-4f89-11d3-9a0c-0305e82c3301 not found", "Customer <guid> not found")]
    [InlineData("Timeout at 2026-12-07T10:15:30.123Z after 30.5 s", "Timeout at <time> after <n> s")]
    [InlineData("hash a1b2c3d4e5f60718293a mismatch", "hash <hex> mismatch")]
    [InlineData("  spaces \n and\tlines  ", "spaces and lines")]
    [InlineData(null, "")]
    public void Patterns_replace_what_changes_between_messages(string? description, string expected) =>
        Assert.Equal(expected, DeadLetterGrouping.Pattern(description));

    [Fact]
    public void Long_errors_are_cut_and_ids_are_stable()
    {
        var p = DeadLetterGrouping.Pattern(new string('x', 1000));
        Assert.Equal(DeadLetterGrouping.MaxPatternLength + 1, p.Length);
        Assert.Equal(DeadLetterGrouping.Id("R", "a <n>"), DeadLetterGrouping.Id("R", "a <n>"));
        Assert.NotEqual(DeadLetterGrouping.Id("R", "a <n>"), DeadLetterGrouping.Id("S", "a <n>"));
        Assert.Matches("^[0-9a-f]{10}$", DeadLetterGrouping.Id("R", "a <n>"));
    }

    [Fact]
    public void Groups_by_reason_and_pattern_with_counts_times_and_samples()
    {
        using var b = New();
        b.CreateQueue("orders");
        b.Send("orders", Enumerable.Range(0, 10).Select(i => M($"m{i}")).ToList());
        Fail(b, "orders", 6, "ValidationFailed", i => $"Order {100 + i} has no customer");
        _time.Advance(TimeSpan.FromMinutes(5));
        Fail(b, "orders", 3, "ValidationFailed", i => $"Price {i}.99 is negative");
        _time.Advance(TimeSpan.FromMinutes(5));
        Fail(b, "orders", 1, "Timeout", _ => null);

        var groups = b.DeadLetterGroups("orders");
        Assert.Equal(3, groups.Count);
        var big = groups[0];
        Assert.Equal(6, big.Count);
        Assert.Equal("ValidationFailed", big.Reason);
        Assert.Equal("Order <n> has no customer", big.ErrorPattern);
        Assert.Equal("Order 105 has no customer", big.ExampleDescription);
        Assert.Equal(["orders"], big.Sources);
        Assert.Equal(big.FirstUtc, big.LastUtc);
        Assert.Equal(5, big.SampleSequenceNumbers.Count);
        Assert.Equal(big.MaxSequenceNumber, big.SampleSequenceNumbers[0]);

        Assert.Equal(3, groups[1].Count);
        Assert.Equal("Price <n> is negative", groups[1].ErrorPattern);
        Assert.Equal(groups[0].FirstUtc + TimeSpan.FromMinutes(5), groups[1].FirstUtc);
        Assert.Equal("", groups[2].ErrorPattern);
        Assert.Equal("Timeout", groups[2].Reason);

        // The same answer for the dead-letter path itself.
        Assert.Equal(groups.Select(g => g.Id), b.DeadLetterGroups("orders/$deadletter").Select(g => g.Id));
    }

    [Fact]
    public void Built_in_reasons_group_too()
    {
        using var b = New();
        b.CreateQueue("q", new QueueOptions { MaxDeliveryCount = 1, DefaultTimeToLive = TimeSpan.FromMinutes(1) });
        b.Send("q", [M("a"), M("b"), M("c")]);
        var got = b.GetEntity("q").TryReceive(1, ReceiveMode.PeekLock).Messages.Single();
        b.GetEntity("q").Abandon(got.LockToken!.Value);
        _time.Advance(TimeSpan.FromMinutes(2));
        b.GetEntity("q").Sweep();
        var groups = b.DeadLetterGroups("q");
        Assert.Contains(groups, g => g.Reason == "MaxDeliveryCountExceeded" && g.Count == 1);
        Assert.Contains(groups, g => g.Reason == "TTLExpiredException" && g.Count == 2);
    }

    [Fact]
    public void Resending_a_group_moves_only_its_messages_up_to_the_limit()
    {
        using var b = New();
        b.CreateQueue("orders");
        b.Send("orders", Enumerable.Range(0, 8).Select(i => M($"m{i}")).ToList());
        Fail(b, "orders", 4, "Bug", i => $"NullReference in step {i}");
        Fail(b, "orders", 2, "Other", _ => "different");
        var group = b.DeadLetterGroups("orders").Single(g => g.Reason == "Bug");

        // Another message fails the same way after the operator looked: upTo leaves it alone.
        Fail(b, "orders", 1, "Bug", _ => "NullReference in step 9");
        Assert.Equal(5, b.DeadLetterGroups("orders").Single(g => g.Id == group.Id).Count);

        var dry = b.ResendDeadLetterGroup("orders", group.Id, group.MaxSequenceNumber, dryRun: true);
        Assert.True(dry.DryRun);
        Assert.Equal(4, dry.Matched);
        Assert.Equal(4, dry.Done);
        Assert.Equal(5, b.DeadLetterGroups("orders").Single(g => g.Id == group.Id).Count); // nothing changed

        var r = b.ResendDeadLetterGroup("orders", group.Id, group.MaxSequenceNumber);
        Assert.Equal(4, r.Done);
        Assert.Equal(0, r.Failed);
        var after = b.DeadLetterGroups("orders");
        Assert.Equal(1, after.Single(g => g.Id == group.Id).Count);       // the late one
        Assert.Equal(2, after.Single(g => g.Reason == "Other").Count);      // other groups untouched
        var back = b.Peek("orders", 0, 100);
        Assert.Equal(5, back.Count); // 1 never received + 4 resent
        Assert.All(back, m => Assert.Null(m.DeadLetterReason));
        Assert.All(back, m => Assert.Equal(0, m.DeliveryCount));

        // Without upTo the rest of the group goes too.
        Assert.Equal(1, b.ResendDeadLetterGroup("orders", group.Id).Done);
        Assert.DoesNotContain(b.DeadLetterGroups("orders"), g => g.Id == group.Id);
    }

    [Fact]
    public void Deleting_a_group_skips_locked_messages_and_supports_dry_runs()
    {
        using var b = New();
        b.CreateQueue("q");
        b.Send("q", Enumerable.Range(0, 5).Select(i => M($"m{i}")).ToList());
        Fail(b, "q", 5, "Poison", i => $"bad payload #{i}");
        var id = b.DeadLetterGroups("q").Single().Id;

        var held = b.GetEntity("q/$deadletter").TryReceive(2, ReceiveMode.PeekLock).Messages;
        Assert.Equal(2, b.DeadLetterGroups("q").Single().Locked);

        var dry = b.DeleteDeadLetterGroup("q", id, dryRun: true);
        Assert.Equal((5, 3, 2), (dry.Matched, dry.Done, dry.SkippedLocked));
        Assert.Equal(5, b.DeadLetterGroups("q").Single().Count);

        var r = b.DeleteDeadLetterGroup("q", id);
        Assert.Equal((5, 3, 2), (r.Matched, r.Done, r.SkippedLocked));
        Assert.Equal(2, b.DeadLetterGroups("q").Single().Count);
        foreach (var h in held) b.GetEntity("q/$deadletter").Abandon(h.LockToken!.Value);
        Assert.Equal(2, b.DeleteDeadLetterGroup("q", id).Done);
        Assert.Empty(b.DeadLetterGroups("q"));
        Assert.Empty(b.Peek("q", 0, 10)); // nothing went back
    }

    [Fact]
    public void An_unknown_group_matches_nothing()
    {
        using var b = New();
        b.CreateQueue("q");
        var r = b.ResendDeadLetterGroup("q", "0000000000");
        Assert.Equal((0, 0), (r.Matched, r.Done));
        Assert.Throws<NexusException>(() => b.DeadLetterGroups("missing"));
    }

    [Fact]
    public void Subscription_dead_letters_go_back_to_the_subscription()
    {
        using var b = New();
        b.CreateTopic("events");
        b.CreateSubscription("events", "audit");
        b.CreateSubscription("events", "mail");
        b.Send("events", [M("e1"), M("e2")]);
        Fail(b, "events/subscriptions/audit", 2, "Crash", i => $"handler {i} crashed");
        var g = b.DeadLetterGroups("events/subscriptions/audit").Single();
        Assert.Equal(["events/subscriptions/audit"], g.Sources);
        Assert.Equal(2, b.ResendDeadLetterGroup("events/subscriptions/audit", g.Id).Done);
        Assert.Equal(2, b.Peek("events/subscriptions/audit", 0, 10).Count);
        Assert.Equal(2, b.Peek("events/subscriptions/mail", 0, 10).Count); // not duplicated elsewhere
    }

    [Fact]
    public void A_failing_resend_keeps_the_message_and_reports_it()
    {
        using var b = New();
        b.CreateQueue("q", new QueueOptions { MaxSizeInMessages = 2 });
        b.Send("q", [M("a"), M("b")]);
        Fail(b, "q", 2, "X", _ => "boom");
        b.Send("q", [M("c"), M("d")]); // the queue is full again
        var id = b.DeadLetterGroups("q").Single().Id;
        var r = b.ResendDeadLetterGroup("q", id);
        Assert.Equal((2, 0, 2), (r.Matched, r.Done, r.Failed));
        Assert.Contains("full", r.FirstError);
        Assert.Equal(2, b.DeadLetterGroups("q").Single().Count);
    }

    [Fact]
    public void Metrics_count_dead_letters_by_reason_with_a_cap()
    {
        using var b = New();
        b.CreateQueue("q");
        b.Send("q", Enumerable.Range(0, 40).Select(i => M($"m{i}")).ToList());
        Fail(b, "q", 3, "Poison", _ => null);
        var got = b.GetEntity("q").TryReceive(37, ReceiveMode.PeekLock).Messages;
        for (var i = 0; i < got.Count; i++) b.DeadLetter("q", got[i].LockToken!.Value, $"custom-{i}", null);

        var byReason = b.Metrics.DeadLetteredByReason;
        Assert.Equal(3, byReason[("q", "Poison")]);
        Assert.Equal(40, byReason.Where(kv => kv.Key.Entity == "q").Sum(kv => kv.Value));
        Assert.True(byReason.Keys.Select(k => k.Reason).Distinct().Count() <= BrokerMetrics.MaxReasonLabels + 1);
        Assert.True(byReason[("q", "other")] > 0);

        var text = PrometheusExporter.Render(b);
        Assert.Contains("nexusmq_messages_deadlettered_by_reason_total{entity=\"q\",reason=\"Poison\"} 3", text);
        Assert.Contains("nexusmq_messages_deadlettered_total{entity=\"q\"} 40", text);
    }
}
