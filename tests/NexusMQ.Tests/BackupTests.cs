using System.Text;
using System.Text.Json;
using NexusMQ.Core;

namespace NexusMQ.Tests;

/// <summary>Export a broker (what a backup holds) and import it into a new one.</summary>
public class BackupTests
{
    private readonly ManualTimeProvider _time = new();
    private static OutgoingMessage Msg(string body, string? session = null) =>
        new() { Body = Encoding.UTF8.GetBytes(body), SessionId = session, ApplicationProperties = new() { ["k"] = body } };
    private static string Text(BrokerMessage m) => Encoding.UTF8.GetString(m.Body);

    private Broker New() => new(options: new BrokerOptions { SweepInterval = null }, time: _time);

    /// <summary>A broker with one of everything a backup must carry.</summary>
    private Broker Populated()
    {
        var b = New();
        b.CreateQueue("outbox");
        b.CreateQueue("orders", new QueueOptions { MaxDeliveryCount = 2, ForwardDeadLetteredMessagesTo = null, DuplicateDetectionWindow = TimeSpan.FromHours(1) });
        b.CreateQueue("inbox", new QueueOptions { ForwardTo = "outbox" });
        b.CreateQueue("chat", new QueueOptions { RequiresSession = true });
        b.CreateTopic("events");
        b.CreateSubscription("events", "eu", rules: [new SubscriptionRule { Name = "eu", SqlFilter = "region = 'eu'" }]);
        b.CreateExchange("logs", ExchangeType.Topic);
        b.Bind(new BindingDefinition { Exchange = "logs", Destination = "orders", RoutingKey = "*.error" });

        b.Send("orders", [Msg("o1"), Msg("o2"), Msg("poison"), Msg("later"), Msg("deferred")]);
        var e = b.GetEntity("orders");
        var (got, _) = e.TryReceive(5, ReceiveMode.PeekLock);
        b.Abandon("orders", got.Single(m => Text(m.Message) == "o2").LockToken!.Value);       // delivery count 1, back to active
        b.DeadLetter("orders", got.Single(m => Text(m.Message) == "poison").LockToken!.Value, "Bad", "broken json");
        b.Defer("orders", got.Single(m => Text(m.Message) == "deferred").LockToken!.Value);
        // "o1" and "later" stay locked: a backup must bring them back active
        b.Send("orders", [new OutgoingMessage { Body = "future"u8.ToArray(), ScheduledEnqueueTimeUtc = _time.GetUtcNow().AddHours(2) }]);
        b.Send("events", [new OutgoingMessage { Body = "e1"u8.ToArray(), ApplicationProperties = new() { ["region"] = "eu" } }]);
        b.Send("chat", [Msg("hi", "s1")]);
        var chat = b.GetEntity("chat");
        var (session, _) = chat.TryAcceptSession("s1");
        chat.SetSessionState("s1", session!.SessionLockToken, "step-2"u8.ToArray());
        chat.ReleaseSession("s1", session.SessionLockToken);
        return b;
    }


    private static (TopologySnapshot Topology, Dictionary<string, List<BrokerMessage>> Entities) Export(Broker b)
    {
        var s = b.ExportState(0);
        var opts = new JsonSerializerOptions(JsonSerializerDefaults.Web) { Converters = { new System.Text.Json.Serialization.JsonStringEnumConverter() } };
        return (JsonSerializer.Deserialize<TopologySnapshot>(JsonSerializer.Serialize(s.Topology, opts), opts)!,
            JsonSerializer.Deserialize<Dictionary<string, List<BrokerMessage>>>(JsonSerializer.Serialize(s.Entities, opts), opts)!);
    }

    private static void Import(Broker target, (TopologySnapshot Topology, Dictionary<string, List<BrokerMessage>> Entities) backup)
    {
        target.ImportTopology(backup.Topology);
        foreach (var (path, messages) in backup.Entities.OrderBy(e => e.Key.Contains('$') ? 1 : 0)) target.ImportMessages(path, messages);
    }

    [Fact]
    public void Everything_comes_back_in_a_new_broker()
    {
        using var source = Populated();
        using var target = New();
        Import(target, Export(source));

        var topo = target.GetTopology();
        Assert.Equal(["chat", "inbox", "orders", "outbox"], topo.Queues.Select(q => q.Name).Order());
        Assert.Equal("outbox", topo.Queues.Single(q => q.Name == "inbox").Options.ForwardTo);
        Assert.Equal(2, topo.Queues.Single(q => q.Name == "orders").Options.MaxDeliveryCount);
        Assert.True(topo.Queues.Single(q => q.Name == "chat").Options.RequiresSession);
        Assert.Equal("region = 'eu'", topo.Topics.Single().Subscriptions.Single().Rules.Single().SqlFilter);
        Assert.Equal(ExchangeType.Topic, topo.Exchanges.Single().Type);
        Assert.Equal("*.error", topo.Bindings.Single().RoutingKey);

        var stats = target.GetEntity("orders").GetStats();
        Assert.Equal((3, 0, 1, 1, 1), (stats.Active, stats.Locked, stats.Scheduled, stats.Deferred, stats.DeadLetter)); // locked came back active
        var active = target.Peek("orders", 0, 20).Where(m => m.State == MessageState.Active).ToList();
        Assert.Equal(["o1", "o2", "later"], active.Select(Text));
        Assert.Equal(1, active.Single(m => Text(m) == "o2").DeliveryCount);
        Assert.Equal("o2", active.Single(m => Text(m) == "o2").ApplicationProperties["k"]);
        var dead = target.Peek("orders/$deadletter", 0, 10).Single();
        Assert.Equal(("poison", "Bad", "broken json", "orders"), (Text(dead), dead.DeadLetterReason, dead.DeadLetterErrorDescription, dead.DeadLetterSource));
        Assert.Equal("e1", Text(target.Peek("events/subscriptions/eu", 0, 10).Single()));

        // Session state, and the session's message, are back
        var chat = target.GetEntity("chat");
        var (session, _) = chat.TryAcceptSession("s1");
        Assert.Equal("step-2", Encoding.UTF8.GetString(chat.GetSessionState("s1", session!.SessionLockToken)!));

        // The deferred message can still be received by its (new) sequence number
        var deferred = target.Peek("orders", 0, 20).Single(m => m.State == MessageState.Deferred);
        Assert.Equal("deferred", Text(target.GetEntity("orders").ReceiveDeferred([deferred.SequenceNumber]).Single().Message));
    }

    [Fact]
    public void Scheduled_messages_keep_their_time_and_expired_schedules_become_active()
    {
        using var source = Populated();
        var backup = Export(source);
        using var target = New();
        Import(target, backup);
        Assert.Equal(1, target.GetEntity("orders").GetStats().Scheduled);

        _time.Advance(TimeSpan.FromHours(3)); // restored after the schedule passed
        using var later = New();
        Import(later, backup);
        Assert.Equal(0, later.GetEntity("orders").GetStats().Scheduled);
        Assert.Contains("future", later.Peek("orders", 0, 20).Where(m => m.State == MessageState.Active).Select(Text));
    }

    [Fact]
    public void Imported_messages_get_new_sequence_numbers_after_existing_ones_and_dedup_learns_them()
    {
        using var source = Populated();
        var backup = Export(source);
        using var target = New();
        target.CreateQueue("orders", new QueueOptions { DuplicateDetectionWindow = TimeSpan.FromHours(1) });
        target.Send("orders", [Msg("already-here")]);
        Import(target, backup);
        var seqs = target.Peek("orders", 0, 20).Select(m => m.SequenceNumber).ToList();
        Assert.Equal(seqs.Distinct().Count(), seqs.Count);
        Assert.Equal(1, seqs.Min());

        var resent = backup.Entities["orders"].First(m => Text(m) == "o1");
        var r = target.Send("orders", [new OutgoingMessage { MessageId = resent.MessageId, Body = resent.Body }]);
        Assert.Empty(r.SequenceNumbers); // a client retrying a message from before the backup is still caught as a duplicate
    }

    [Fact]
    public void Importing_into_a_missing_entity_fails_clearly()
    {
        using var target = New();
        var ex = Assert.Throws<NexusException>(() => target.ImportMessages("nowhere", [new BrokerMessage()]));
        Assert.Equal(NexusErrorCode.EntityNotFound, ex.Code);
    }
}
