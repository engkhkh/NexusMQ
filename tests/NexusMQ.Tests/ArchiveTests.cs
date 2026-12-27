using System.Text;
using NexusMQ.AspNetCore;
using NexusMQ.Core;
using NexusMQ.Core.Persistence;

namespace NexusMQ.Tests;

/// <summary>Archiving completed messages and replaying them.</summary>
public class ArchiveTests
{
    private readonly ManualTimeProvider _time = new();
    private Broker New(IMessageStore? store = null) => new(store, new BrokerOptions { SweepInterval = null }, _time);
    private static OutgoingMessage M(string body, string? customer = null, string? id = null) => new()
    {
        Body = Encoding.UTF8.GetBytes(body), MessageId = id,
        ApplicationProperties = customer is null ? null : new() { ["customerId"] = customer }
    };
    private static List<string> Bodies(Broker b, string path) => b.Peek(path, 0, 10_000).Select(m => Encoding.UTF8.GetString(m.Body!)).ToList();
    private static ReceivedMessage? Take(Broker b, string path, ReceiveMode mode = ReceiveMode.PeekLock) =>
        b.GetEntity(path).TryReceive(1, mode).Messages.SingleOrDefault();
    private static void Done(Broker b, string path) => b.Complete(path, Take(b, path)!.LockToken!.Value);

    [Fact]
    public void Only_completed_messages_are_archived_and_only_when_archiving_is_on()
    {
        using var b = New();
        b.CreateQueue("q", new QueueOptions { MaxDeliveryCount = 1 });
        b.Send("q", [M("before")]);
        Done(b, "q");
        Assert.Empty(Bodies(b, "q/$archive"));                                     // off by default

        b.SetArchive("q", new ArchiveOptions { Retention = TimeSpan.FromDays(1) });
        b.Send("q", [M("done", "C-1"), M("auto"), M("failed"), M("deleted"), new OutgoingMessage { Body = Encoding.UTF8.GetBytes("expired"), TimeToLive = TimeSpan.FromSeconds(1) }]);
        Done(b, "q");
        Assert.NotNull(Take(b, "q", ReceiveMode.ReceiveAndDelete));                   // receive-and-delete counts as completed
        b.Abandon("q", Take(b, "q")!.LockToken!.Value);                              // → dead-letter (MaxDeliveryCount 1)
        b.DeleteMessage("q", b.Peek("q", 0, 10).First(m => Encoding.UTF8.GetString(m.Body!) == "deleted").SequenceNumber);
        _time.Advance(TimeSpan.FromSeconds(2));
        b.Sweep();

        Assert.Equal(["done", "auto"], Bodies(b, "q/$archive"));
        var archived = b.Peek("q/$archive", 0, 10)[0];
        Assert.Equal(("C-1", 1), (archived.ApplicationProperties["customerId"], archived.DeliveryCount));
        Assert.NotNull(archived.ArchivedAtUtc);
        Assert.Equal(2, b.GetStats().Single(s => s.Path == "q").Archived);
    }

    [Fact]
    public void An_archive_is_for_looking_and_replaying_not_for_receiving_or_sending()
    {
        using var b = New();
        b.CreateQueue("q");
        b.SetArchive("q", new ArchiveOptions());
        b.Send("q", [M("a", "C-17"), M("b", "C-18")]);
        Done(b, "q"); Done(b, "q");
        Assert.Contains("is an archive", Assert.Throws<NexusException>(() => Take(b, "q/$archive")).Message);
        Assert.Throws<NexusException>(() => b.Send("q/$archive", [M("x")]));        // refused, like sending to q/$deadletter
        var found = MessageSearch.Run((f, n) => b.Peek("q/$archive", f, n), "customerId = 'C-17' AND sys.ArchivedAtUtc IS NOT NULL");
        Assert.Single(found.Messages);
        Assert.Equal(NexusErrorCode.BadRequest, Assert.Throws<NexusException>(() =>
            b.ApplyToMatching("q/$archive", "customerId = 'C-17'", BulkAction.Move, to: "q")).Code);
    }

    [Fact]
    public void Retention_and_the_cap_keep_the_archive_bounded()
    {
        using var b = New();
        b.CreateQueue("q");
        b.SetArchive("q", new ArchiveOptions { Retention = TimeSpan.FromHours(1), MaxMessages = 3 });
        for (var i = 1; i <= 5; i++) { b.Send("q", [M($"m{i}")]); Done(b, "q"); }
        Assert.Equal(["m3", "m4", "m5"], Bodies(b, "q/$archive"));                  // the cap drops the oldest
        _time.Advance(TimeSpan.FromMinutes(30));
        b.Send("q", [M("m6")]); Done(b, "q");
        _time.Advance(TimeSpan.FromMinutes(31));
        b.Sweep();
        Assert.Equal(["m6"], Bodies(b, "q/$archive"));                              // the others passed their hour
        Assert.Empty(Bodies(b, "q/$deadletter"));                                   // dropped, not dead-lettered
    }

    [Fact]
    public void Replay_sends_copies_with_new_ids_to_the_entity_or_elsewhere()
    {
        using var b = New();
        b.CreateQueue("q", new QueueOptions { DuplicateDetectionWindow = TimeSpan.FromHours(1) });
        b.CreateQueue("audit");
        b.SetArchive("q", new ArchiveOptions());
        b.Send("q", [M("early", "C-1", "id-1")]); Done(b, "q");
        _time.Advance(TimeSpan.FromHours(2));
        var cut = _time.GetUtcNow();
        b.Send("q", [M("late-1", "C-1", "id-2"), M("late-2", "C-2", "id-3")]); Done(b, "q"); Done(b, "q");

        var dry = b.Replay("q", from: cut, dryRun: true);
        Assert.Equal((2, 2, true), (dry.Matched, dry.Done, dry.DryRun));
        var r = b.Replay("q", from: cut, upTo: dry.UpTo);
        Assert.Equal((2, 0), (r.Done, r.Failed));                                  // not dropped as duplicates
        var replayed = b.Peek("q", 0, 10);
        Assert.Equal(["late-1", "late-2"], replayed.Select(m => Encoding.UTF8.GetString(m.Body!)));
        Assert.All(replayed, m => Assert.Equal("true", m.ApplicationProperties["nexusmq-replayed"]));
        Assert.Equal("id-2", replayed[0].ApplicationProperties["nexusmq-original-message-id"]);
        Assert.NotEqual("id-2", replayed[0].MessageId);
        Assert.All(replayed, m => Assert.Equal((0, (DateTimeOffset?)null), (m.DeliveryCount, m.ArchivedAtUtc)));
        Assert.Equal(3, Bodies(b, "q/$archive").Count);                             // the archive keeps its copies

        Assert.Equal(1, b.Replay("q", until: cut, filter: "customerId = 'C-1'", to: "audit").Done);
        Assert.Equal(["early"], Bodies(b, "audit"));
        Assert.Equal(NexusErrorCode.BadRequest, Assert.Throws<NexusException>(() => b.Replay("q", from: cut, until: cut)).Code);
    }

    [Fact]
    public void Settings_are_checked_kept_on_redeclare_and_restart_and_followers_count_copies()
    {
        var dir = Path.Combine(Path.GetTempPath(), "nexusmq-archive-" + Guid.NewGuid().ToString("N"));
        try
        {
            using (var store = new FileMessageStore(dir))
            using (var b = New(store))
            {
                b.CreateQueue("q");
                b.CreateTopic("t");
                b.CreateSubscription("t", "s");
                b.SetArchive("q", new ArchiveOptions { Retention = TimeSpan.FromDays(3) });
                b.SetArchive("t/subscriptions/s", new ArchiveOptions());
                b.CreateQueue("q", new QueueOptions { MaxDeliveryCount = 4 });           // an app declaring it again
                Assert.Equal(TimeSpan.FromDays(3), b.GetTopology().Queues.Single().Options.Archive!.Retention);
                b.Send("q", [M("kept")]); Done(b, "q");
                b.Send("t", [M("event")]); Done(b, "t/subscriptions/s");
                Assert.Equal(["event"], Bodies(b, "t/subscriptions/s/$archive"));

                NexusErrorCode Code(Action a) => Assert.Throws<NexusException>(a).Code;
                Assert.Equal(NexusErrorCode.BadRequest, Code(() => b.SetArchive("q", new ArchiveOptions { Retention = TimeSpan.FromSeconds(30) })));
                Assert.Equal(NexusErrorCode.BadRequest, Code(() => b.SetArchive("q", new ArchiveOptions { Retention = TimeSpan.FromDays(400) })));
                Assert.Equal(NexusErrorCode.BadRequest, Code(() => b.SetArchive("q", new ArchiveOptions { MaxMessages = 0 })));
                Assert.Equal(NexusErrorCode.BadRequest, Code(() => b.SetArchive("q/$deadletter", new ArchiveOptions())));
                Assert.Equal(NexusErrorCode.EntityNotFound, Code(() => b.SetArchive("nope", new ArchiveOptions())));
            }
            using (var store = new FileMessageStore(dir))
            {
                Assert.Equal(1, new ReadModelStore(store).GetStats().Single(s => s.Path == "q").Archived);
                using var b = New(store);
                Assert.Equal(["kept"], Bodies(b, "q/$archive"));
                Assert.Contains("nexusmq_entity_archived_messages{entity=\"q\",kind=\"queue\"} 1", PrometheusExporter.Render(b));
                b.SetArchive("q", null);
                b.Send("q", [M("not kept")]); Done(b, "q");
                Assert.Equal(["kept"], Bodies(b, "q/$archive"));                     // off: no new copies, old ones stay
                b.DeleteQueue("q");
                b.CreateQueue("q");
                Assert.Empty(Bodies(b, "q/$archive"));                              // deleting the queue deletes its archive
            }
        }
        finally { try { Directory.Delete(dir, true); } catch { } }
    }
}
