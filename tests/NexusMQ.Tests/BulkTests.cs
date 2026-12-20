using System.Text;
using NexusMQ.Core;

namespace NexusMQ.Tests;

/// <summary>Resend, move or delete every message a filter matches.</summary>
public class BulkTests
{
    private readonly ManualTimeProvider _time = new();
    private Broker New() => new(null, new BrokerOptions { SweepInterval = null }, _time);

    private static OutgoingMessage M(string customer, int n = 0) => new()
    {
        Body = Encoding.UTF8.GetBytes($"{customer}-{n}"),
        ApplicationProperties = new() { ["customerId"] = customer }
    };
    private static List<string> Bodies(Broker b, string path) => b.Peek(path, 0, 10_000).Select(m => Encoding.UTF8.GetString(m.Body!)).ToList();

    [Fact]
    public void A_dry_run_counts_and_changes_nothing_then_delete_takes_only_the_matches()
    {
        using var b = New();
        b.CreateQueue("q");
        b.Send("q", [M("C-17", 1), M("C-18", 2), M("C-17", 3), M("C-17", 4)]);
        var locked = b.GetEntity("q").TryReceive(1, ReceiveMode.PeekLock).Messages[0];   // C-17-1 is being processed

        var dry = b.ApplyToMatching("q", "customerId = 'C-17'", BulkAction.Delete, dryRun: true);
        Assert.Equal((true, 3, 2, 1, 4L, false), (dry.DryRun, dry.Matched, dry.Done, dry.SkippedLocked, dry.UpTo!.Value, dry.More));
        Assert.Equal(4, Bodies(b, "q").Count);

        b.Send("q", [M("C-17", 5)]);                                                       // arrives after the dry run
        var r = b.ApplyToMatching("q", "customerId = 'C-17'", BulkAction.Delete, upTo: dry.UpTo);
        Assert.Equal((3, 2, 1, 0), (r.Matched, r.Done, r.SkippedLocked, r.Failed));
        Assert.Equal(["C-17-1", "C-18-2", "C-17-5"], Bodies(b, "q"));                      // locked one and the newcomer stay
        Assert.NotNull(locked);
    }

    [Fact]
    public void Dead_letters_go_back_to_where_they_failed_by_default()
    {
        using var b = New();
        b.CreateQueue("orders", new QueueOptions { MaxDeliveryCount = 1 });
        b.Send("orders", [M("a"), M("b"), M("c")]);
        var e = b.GetEntity("orders");
        foreach (var reason in new[] { "PaymentDeclined", "Timeout", "PaymentDeclined" })
            e.DeadLetter(e.TryReceive(1, ReceiveMode.PeekLock).Messages[0].LockToken!.Value, reason, null);

        var r = b.ApplyToMatching("orders/$deadletter", "sys.DeadLetterReason = 'PaymentDeclined'", BulkAction.Resend);
        Assert.Equal(2, r.Done);
        Assert.Equal(["b-0"], Bodies(b, "orders/$deadletter"));
        var back = b.Peek("orders", 0, 10);
        Assert.Equal(["a-0", "c-0"], back.Select(m => Encoding.UTF8.GetString(m.Body!)));
        Assert.All(back, m => Assert.Equal((0, null), (m.DeliveryCount, m.DeadLetterReason)));
    }

    [Fact]
    public void Move_takes_the_originals_and_resend_copies_them()
    {
        using var b = New();
        b.CreateQueue("q");
        b.CreateQueue("vip");
        b.Send("q", [M("C-1"), M("C-2"), M("C-1")]);

        Assert.Equal(2, b.ApplyToMatching("q", "customerId = 'C-1'", BulkAction.Resend, to: "vip").Done);
        Assert.Equal(3, Bodies(b, "q").Count);                                              // copies: originals stay
        Assert.Equal(2, b.ApplyToMatching("q", "customerId = 'C-1'", BulkAction.Resend).Done); // a copy in place
        Assert.Equal(5, Bodies(b, "q").Count);                                              // the new copies were not copied again

        var moved = b.ApplyToMatching("q", "customerId = 'C-1'", BulkAction.Move, to: "vip");
        Assert.Equal(4, moved.Done);
        Assert.Equal(["C-2-0"], Bodies(b, "q"));
        Assert.Equal(6, Bodies(b, "vip").Count);
    }

    [Fact]
    public void Refused_copies_keep_their_originals_and_say_why()
    {
        using var b = New();
        b.CreateQueue("q");
        b.CreateQueue("small", new QueueOptions { MaxSizeInMessages = 1 });
        b.CreateQueue("paused");
        b.Pause("paused", send: true, receive: false, reason: "maintenance");
        b.Send("q", [M("x", 1), M("x", 2), M("x", 3)]);

        var r = b.ApplyToMatching("q", "customerId = 'x'", BulkAction.Move, to: "small");
        Assert.Equal((1, 2), (r.Done, r.Failed));
        Assert.Contains("small", r.FirstError);
        Assert.Equal(2, Bodies(b, "q").Count);

        var p = b.ApplyToMatching("q", "customerId = 'x'", BulkAction.Move, to: "paused");
        Assert.Equal((0, 2), (p.Done, p.Failed));
        Assert.Contains("maintenance", p.FirstError);
        Assert.Equal(2, Bodies(b, "q").Count);
    }

    [Fact]
    public void Bad_requests_are_refused_before_anything_happens()
    {
        using var b = New();
        b.CreateQueue("q");
        b.Send("q", [M("x")]);
        NexusErrorCode Code(Action a) => Assert.Throws<NexusException>(a).Code;
        Assert.Equal(NexusErrorCode.BadRequest, Code(() => b.ApplyToMatching("q", "customerId = 'x'", BulkAction.Move)));
        Assert.Equal(NexusErrorCode.BadRequest, Code(() => b.ApplyToMatching("q", "customerId = 'x'", BulkAction.Move, to: "q")));
        Assert.Equal(NexusErrorCode.BadRequest, Code(() => b.ApplyToMatching("q", "customerId = 'x'", BulkAction.Delete, to: "q")));
        Assert.Equal(NexusErrorCode.EntityNotFound, Code(() => b.ApplyToMatching("q", "customerId = 'x'", BulkAction.Resend, to: "nowhere")));
        Assert.Equal(NexusErrorCode.BadRequest, Code(() => b.ApplyToMatching("q", "customerId =", BulkAction.Delete)));
        Assert.Equal(NexusErrorCode.BadRequest, Code(() => b.ApplyToMatching("q", "customerId = 'x'", BulkAction.Delete, max: 0)));
        Assert.Equal(NexusErrorCode.BadRequest, Code(() => b.ApplyToMatching("q", "customerId = 'x'", (BulkAction)9)));
        Assert.Single(Bodies(b, "q"));
    }

    [Fact]
    public void Large_and_limited_runs_page_through_everything()
    {
        using var b = New();
        b.CreateQueue("q");
        b.Send("q", Enumerable.Range(0, 3_000).Select(i => M(i % 2 == 0 ? "even" : "odd", i)).ToList());

        var limited = b.ApplyToMatching("q", "customerId = 'even'", BulkAction.Delete, max: 1_200);  // over one 1000-match page
        Assert.Equal((1_200, 1_200, true), (limited.Matched, limited.Done, limited.More));
        var rest = b.ApplyToMatching("q", "customerId = 'even'", BulkAction.Delete);       // the other 300
        Assert.Equal((300, false), (rest.Done, rest.More));
        var left = b.Peek("q", 0, 10_000);
        Assert.Equal(1_500, left.Count);
        Assert.All(left, m => Assert.Equal("odd", m.ApplicationProperties!["customerId"]));
    }
}
