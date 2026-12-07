using System.Text;
using NexusMQ.AspNetCore;
using NexusMQ.Core;

namespace NexusMQ.Tests;

/// <summary>The consumer registry: push subscriptions, pull activity windows, counts, the report and the metric.</summary>
public class ConsumerRegistryTests
{
    private readonly ManualTimeProvider _time = new();
    private NexusConsumerRegistry New() => new(_time) { Window = TimeSpan.FromMinutes(2) };

    [Fact]
    public void Push_consumers_count_until_removed_and_report_what_they_hold()
    {
        var r = New();
        var inFlight = 3;
        var p = r.AddPush("/orders/", "worker", "OrderApi@WEB-01", "10.0.0.5", "PeekLock", 10, false, () => inFlight, () => null);
        _time.Advance(TimeSpan.FromSeconds(5));
        p.OnDelivered(4);
        var c = r.List().Single();
        Assert.Equal(("orders", "push", "worker", "OrderApi@WEB-01", "10.0.0.5"), (c.Entity, c.Kind, c.Key, c.Client, c.RemoteIp));
        Assert.Equal((10, 3, 4L), (c.Prefetch, c.InFlight, c.Delivered));
        Assert.Equal(c.SinceUtc + TimeSpan.FromSeconds(5), c.LastActivityUtc);

        _time.Advance(TimeSpan.FromHours(3)); // push consumers do not age out: they are connected
        Assert.Single(r.List());
        r.RemovePush(p);
        Assert.Empty(r.List());
    }

    [Fact]
    public void Pull_consumers_count_while_waiting_and_for_the_window_after()
    {
        var r = New();
        var scope = r.BeginPull("orders", "worker", "Cli@PC", "::1", "PeekLock");
        _time.Advance(TimeSpan.FromMinutes(10)); // a long wait: still a consumer while waiting
        var c = r.List().Single();
        Assert.Equal(("pull", 1), (c.Kind, c.Waiting));
        scope.End(2);
        Assert.Equal((0, 2L), (r.List().Single().Waiting, r.List().Single().Delivered));

        _time.Advance(TimeSpan.FromSeconds(119));
        Assert.Single(r.List());
        _time.Advance(TimeSpan.FromSeconds(2));
        Assert.Empty(r.List());
    }

    [Fact]
    public void Repeated_receives_from_the_same_client_are_one_consumer_and_a_new_run_resets_the_count()
    {
        var r = New();
        for (var i = 0; i < 5; i++) { r.BeginPull("orders", "k", "app", "1.2.3.4", "PeekLock").End(1); _time.Advance(TimeSpan.FromSeconds(10)); }
        r.BeginPull("orders", "k", "other-app", "1.2.3.4", "PeekLock").End(0);
        var list = r.List();
        Assert.Equal(2, list.Count);
        Assert.Equal(5, list.Single(c => c.Client == "app").Delivered);

        _time.Advance(TimeSpan.FromMinutes(5));
        r.BeginPull("orders", "k", "app", "1.2.3.4", "PeekLock").End(1);
        var again = r.List().Single();
        Assert.Equal(1, again.Delivered); // after a quiet spell it starts over
        Assert.Equal(_time.GetUtcNow(), again.SinceUtc);
    }

    [Fact]
    public void Counts_and_the_report_show_entities_waiting_with_no_consumer()
    {
        using var b = new Broker(null, new BrokerOptions { SweepInterval = null }, _time);
        b.CreateQueue("orders");
        b.CreateQueue("billing");
        b.CreateQueue("idle");
        b.CreateTopic("events");
        b.CreateSubscription("events", "audit");
        b.Send("orders", [new OutgoingMessage { Body = Encoding.UTF8.GetBytes("a") }]);
        b.Send("billing", [new OutgoingMessage { Body = Encoding.UTF8.GetBytes("b") }]);
        b.Send("events", [new OutgoingMessage { Body = Encoding.UTF8.GetBytes("e") }]);

        var r = New();
        r.AddPush("billing", "k", null, null, "PeekLock", 1, false, () => 0, () => null);
        r.AddPush("billing", "k", null, null, "PeekLock", 1, false, () => 0, () => null);
        r.BeginPull("Events/Subscriptions/Audit", "k", null, null, "PeekLock").End(0);

        Assert.Equal((2, 0), r.Counts()["billing"]);
        var report = r.Report(b);
        Assert.Equal(120, report.WindowSeconds);
        var orders = report.Entities.Single(e => e.Entity == "orders");
        Assert.Equal((1, 0), (orders.Active, orders.Consumers));
        Assert.Equal(1, report.Entities.Single(e => e.Entity == "events/subscriptions/audit").Pull); // case-insensitive
        Assert.Equal(0, report.Entities.Single(e => e.Entity == "idle").Consumers);

        var one = r.Report(b, "billing");
        Assert.Equal(["billing"], one.Entities.Select(e => e.Entity));
        Assert.Equal(2, one.Consumers.Count);
        Assert.Throws<NexusException>(() => r.Report(b, "missing"));

        var text = PrometheusExporter.Render(b, r);
        Assert.Contains("nexusmq_entity_consumers{entity=\"billing\",kind=\"queue\",via=\"push\"} 2", text);
        Assert.Contains("nexusmq_entity_consumers{entity=\"orders\",kind=\"queue\",via=\"push\"} 0", text);
        Assert.Contains("nexusmq_entity_consumers{entity=\"orders\",kind=\"queue\",via=\"pull\"} 0", text);
        Assert.Contains("nexusmq_entity_consumers{entity=\"events/subscriptions/audit\",kind=\"subscription\",via=\"pull\"} 1", text);
        Assert.DoesNotContain("nexusmq_entity_consumers", PrometheusExporter.Render(b)); // no registry: no series (older servers)
    }

    [Fact]
    public void Pull_entries_are_capped()
    {
        var r = New();
        r.MaxPullEntries = 50;
        for (var i = 0; i < 200; i++) r.BeginPull("q", "k", $"client-{i}", null, "PeekLock").End(0);
        Assert.True(r.List().Count <= 51);
    }
}
