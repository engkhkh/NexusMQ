using System.Text;
using NexusMQ.Core;
using NexusMQ.Core.Persistence;

namespace NexusMQ.Tests;

/// <summary>Finding messages with a SQL filter, without locking them.</summary>
public class SearchTests
{
    private readonly ManualTimeProvider _time = new();
    private Broker New(IMessageStore? store = null) => new(store, new BrokerOptions { SweepInterval = null }, _time);

    private static OutgoingMessage Order(string customer, decimal total, string? body = null) => new()
    {
        Body = Encoding.UTF8.GetBytes(body ?? $"{{\"customer\":\"{customer}\",\"total\":{total}}}"),
        ApplicationProperties = new() { ["customerId"] = customer, ["total"] = total.ToString(System.Globalization.CultureInfo.InvariantCulture) }
    };

    private static MessageSearchResult Find(Broker b, string path, string filter, long from = 0, int max = 100, int scanLimit = MessageSearch.DefaultScanLimit) =>
        MessageSearch.Run((f, n) => b.Peek(path, f, n), filter, from, max, scanLimit);

    private static List<long> Seqs(MessageSearchResult r) => r.Messages.Select(m => m.SequenceNumber).ToList();

    [Fact]
    public void Finds_by_application_properties_and_system_properties_without_locking()
    {
        using var b = New();
        b.CreateQueue("orders");
        b.Send("orders", [Order("C-17", 40), Order("C-20", 900), Order("C-17", 1200, "{\"note\":\"gateway timeout\"}")]);

        Assert.Equal([1, 3], Seqs(Find(b, "orders", "customerId = 'C-17'")));
        Assert.Equal([2, 3], Seqs(Find(b, "orders", "total > 500")));
        Assert.Equal([3], Seqs(Find(b, "orders", "sys.Body LIKE '%timeout%'")));
        Assert.Equal([2], Seqs(Find(b, "orders", "sys.Size > 30")));   // #2's body is 31 bytes, the others 30 and 26
        Assert.Equal([2], Seqs(Find(b, "orders", "sys.SequenceNumber = 2")));

        var r = Find(b, "orders", "customerId = 'C-17'");
        Assert.Equal((3, (long?)null), (r.Scanned, r.NextFromSequence));
        // nothing was locked: all three are still deliverable, first try
        var got = b.GetEntity("orders").TryReceive(10, ReceiveMode.PeekLock).Messages;
        Assert.Equal(3, got.Count);
        Assert.All(got, m => Assert.Equal(1, m.Message.DeliveryCount));
    }

    [Fact]
    public void Finds_by_state_tries_and_time()
    {
        using var b = New();
        b.CreateQueue("q");
        b.Send("q", [Order("a", 1), Order("b", 2), Order("c", 3)]);
        var e = b.GetEntity("q");
        var first = e.TryReceive(1, ReceiveMode.PeekLock).Messages[0];
        e.Abandon(first.LockToken!.Value);
        var again = e.TryReceive(1, ReceiveMode.PeekLock).Messages[0];     // #1 again: locked, second try
        _time.Advance(TimeSpan.FromMinutes(10));
        b.Send("q", [Order("d", 4)]);
        b.Send("q", [new OutgoingMessage { Body = [1], ScheduledEnqueueTimeUtc = _time.GetUtcNow().AddHours(1) }]);

        Assert.Equal([1], Seqs(Find(b, "q", "sys.State = 'Locked'")));
        Assert.Equal([1], Seqs(Find(b, "q", "sys.DeliveryCount >= 2")));
        Assert.Equal([5], Seqs(Find(b, "q", "sys.State = 'Scheduled'")));
        Assert.Equal([5], Seqs(Find(b, "q", "sys.ScheduledEnqueueTimeUtc IS NOT NULL")));
        var cut = _time.GetUtcNow().AddMinutes(-1).UtcDateTime.ToString("yyyy-MM-dd'T'HH:mm");
        Assert.Equal([4, 5], Seqs(Find(b, "q", $"sys.EnqueuedTimeUtc > '{cut}'")));      // ISO text compares by time
        Assert.Equal([2, 3], Seqs(Find(b, "q", $"sys.EnqueuedTimeUtc < '{cut}' AND sys.State = 'Active'")));
        Assert.NotNull(again);
    }

    [Fact]
    public void Finds_dead_letters_by_reason_and_source()
    {
        using var b = New();
        b.CreateQueue("orders", new QueueOptions { MaxDeliveryCount = 1 });
        b.Send("orders", [Order("C-1", 1), Order("C-2", 2)]);
        var e = b.GetEntity("orders");
        var m1 = e.TryReceive(1, ReceiveMode.PeekLock).Messages[0];
        e.DeadLetter(m1.LockToken!.Value, "PaymentDeclined", "card 4111 declined");
        var m2 = e.TryReceive(1, ReceiveMode.PeekLock).Messages[0];
        e.Abandon(m2.LockToken!.Value);                                  // MaxDeliveryCountExceeded

        var dlq = "orders/$deadletter";
        Assert.Single(Find(b, dlq, "sys.DeadLetterReason = 'PaymentDeclined'").Messages);
        Assert.Single(Find(b, dlq, "sys.DeadLetterErrorDescription LIKE '%declined%'").Messages);
        Assert.Equal(2, Find(b, dlq, "sys.DeadLetterSource = 'orders'").Messages.Count);
        Assert.Equal("C-2", Find(b, dlq, "sys.DeadLetterReason = 'MaxDeliveryCountExceeded'").Messages.Single().ApplicationProperties["customerId"]);
    }

    [Fact]
    public void Pages_by_max_and_by_scan_limit_and_continues_where_it_stopped()
    {
        using var b = New();
        b.CreateQueue("q");
        b.Send("q", Enumerable.Range(1, 2_500).Select(i => Order(i % 10 == 0 ? "hit" : "miss", i)).ToList());

        var first = Find(b, "q", "customerId = 'hit'", max: 100);
        Assert.Equal(100, first.Messages.Count);
        Assert.Equal(1_000, first.Scanned);                       // stopped at the 100th match (#1000)
        Assert.Equal(1_001, first.NextFromSequence);
        var rest = Find(b, "q", "customerId = 'hit'", from: first.NextFromSequence!.Value, max: 1000);
        Assert.Equal(150, rest.Messages.Count);
        Assert.Null(rest.NextFromSequence);

        var limited = Find(b, "q", "customerId = 'hit'", max: 1000, scanLimit: 1_234);
        Assert.Equal((1_234, 123, (long?)1_235), (limited.Scanned, limited.Messages.Count, limited.NextFromSequence));

        // all of it, page by page, finds each match once
        var all = new List<long>();
        long? from = 0;
        while (from is { } f) { var p = Find(b, "q", "customerId = 'hit'", f, max: 7, scanLimit: 333); all.AddRange(Seqs(p)); from = p.NextFromSequence; }
        Assert.Equal(Enumerable.Range(1, 250).Select(i => (long)i * 10), all);
    }

    [Fact]
    public void Bad_requests_are_refused_clearly()
    {
        using var b = New();
        b.CreateQueue("q");
        Assert.Equal(NexusErrorCode.BadRequest, Assert.Throws<NexusException>(() => Find(b, "q", " ")).Code);
        Assert.Equal(NexusErrorCode.BadRequest, Assert.Throws<NexusException>(() => Find(b, "q", "customerId = ")).Code);
        Assert.Equal(NexusErrorCode.BadRequest, Assert.Throws<NexusException>(() => Find(b, "q", "sys.Nonsense = 1")).Code);
        Assert.Equal(NexusErrorCode.BadRequest, Assert.Throws<NexusException>(() => Find(b, "q", "a = 1", max: 0)).Code);
        Assert.Equal(NexusErrorCode.BadRequest, Assert.Throws<NexusException>(() => Find(b, "q", "a = 1", scanLimit: 2_000_000)).Code);
        Assert.Equal(NexusErrorCode.EntityNotFound, Assert.Throws<NexusException>(() => Find(b, "nope", "a = 1")).Code);
    }

    [Fact]
    public void The_filter_cache_stays_bounded()
    {
        for (var i = 0; i < 2_500; i++) SqlFilter.Parse($"customerId = 'C-{i}'");
        var cache = (System.Collections.IDictionary)typeof(SqlFilter)
            .GetField("Cache", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Static)!.GetValue(null)!;
        Assert.InRange(cache.Count, 1, 2_000);
    }

    [Fact]
    public void A_follower_copy_can_be_searched_too()
    {
        var dir = Path.Combine(Path.GetTempPath(), "nexusmq-search-" + Guid.NewGuid().ToString("N"));
        try
        {
            using var store = new FileMessageStore(dir);
            using (var b = New(store))
            {
                b.CreateQueue("orders");
                b.Send("orders", [Order("C-17", 1), Order("C-18", 2), Order("C-17", 3)]);
            }
            var copy = new ReadModelStore(store);
            var r = MessageSearch.Run((f, n) => copy.Peek("orders", f, n), "customerId = 'C-17'");
            Assert.Equal([1, 3], Seqs(r));
        }
        finally { try { Directory.Delete(dir, true); } catch { } }
    }
}
