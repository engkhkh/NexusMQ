namespace NexusMQ.Core;

/// <summary>What to do with every message a filter matches.</summary>
public enum BulkAction
{
    /// <summary>Send a copy (from a dead-letter queue: move back to where it failed), like resending one message.</summary>
    Resend,
    /// <summary>Move to another entity (or, from a dead-letter queue, back to where it failed): the original is removed.</summary>
    Move,
    /// <summary>Delete for good.</summary>
    Delete,
    /// <summary>Move scheduled messages to another time (only scheduled ones match); in the past = deliver now.</summary>
    Reschedule
}

/// <summary>An entity's scheduled messages, by due time.</summary>
public sealed class ScheduledOverview
{
    public int Count { get; init; }
    public DateTimeOffset? NextUtc { get; init; }
    public DateTimeOffset? LastUtc { get; init; }
    /// <summary>The first ones by due time (then sequence number).</summary>
    public required List<BrokerMessage> Messages { get; init; }
}

/// <summary>The outcome of <see cref="Broker.ApplyToMatching"/>.</summary>
public sealed class BulkResult
{
    public BulkAction Action { get; init; }
    public bool DryRun { get; init; }
    /// <summary>Messages the filter matched (up to <c>upTo</c> and <c>max</c>).</summary>
    public int Matched { get; init; }
    /// <summary>Done, or for a dry run: would be done.</summary>
    public int Done { get; init; }
    /// <summary>Locked by a receiver at that moment (a move or delete leaves them).</summary>
    public int SkippedLocked { get; init; }
    /// <summary>Refused by the destination (full, paused, duplicate detection, no route); the original is kept.</summary>
    public int Failed { get; init; }
    public string? FirstError { get; init; }
    public int Scanned { get; init; }
    /// <summary>The highest matched sequence number: pass it as <c>upTo</c> to act on exactly what a dry run counted.</summary>
    public long? UpTo { get; init; }
    /// <summary>More messages may match after these (the <c>max</c> or scan limit was reached): run again.</summary>
    public bool More { get; init; }
}

public sealed partial class Broker
{
    public const int MaxBulkMessages = 100_000;
    private static readonly TimeSpan MaxScheduleAhead = TimeSpan.FromDays(3653);

    private void ValidateScheduleTime(DateTimeOffset at)
    {
        if (at > _time.GetUtcNow() + MaxScheduleAhead)
            throw new NexusException(NexusErrorCode.BadRequest, "A message can be scheduled at most 10 years ahead.");
    }

    /// <summary>Move one scheduled message to <paramref name="at"/> (in the past or now: deliver it now).</summary>
    public BrokerMessage Reschedule(string path, long sequenceNumber, DateTimeOffset at)
    {
        ValidateScheduleTime(at);
        return GetEntity(path).Reschedule(sequenceNumber, at, _time.GetUtcNow());
    }

    /// <summary>The entity's scheduled messages by due time: count, next and last due time, and the first <paramref name="max"/>.</summary>
    public ScheduledOverview GetScheduled(string path, int max = 100)
    {
        if (max is < 1 or > 1000) throw new NexusException(NexusErrorCode.BadRequest, "max must be 1 to 1000.");
        return GetEntity(path).GetScheduled(max);
    }

    /// <summary>
    /// Resend, move or delete every message of <paramref name="path"/> that <paramref name="filter"/> matches (the search
    /// language, e.g. <c>customerId = 'C-17'</c>), up to sequence number <paramref name="upTo"/> so that messages arriving after
    /// you looked are left alone. Locked messages are skipped for moves and deletes; a refused copy keeps the original.
    /// <paramref name="dryRun"/> only counts. Each message goes through the normal write path, so in a cluster it is replicated.
    /// A reschedule acts on scheduled matches only, moving them to <paramref name="rescheduleAt"/> or by <paramref name="shiftBy"/>
    /// (negative = earlier; a time that has passed delivers them now).
    /// </summary>
    public BulkResult ApplyToMatching(string path, string filter, BulkAction action, string? to = null, long? upTo = null,
        bool dryRun = false, int max = 10_000, DateTimeOffset? rescheduleAt = null, TimeSpan? shiftBy = null) =>
        ApplyToMatchingCore(path, filter, action, to, upTo, dryRun, max, rescheduleAt, shiftBy, replay: false);

    internal BulkResult ApplyToMatchingCore(string path, string filter, BulkAction action, string? to, long? upTo, bool dryRun, int max,
        DateTimeOffset? rescheduleAt = null, TimeSpan? shiftBy = null, bool replay = false)
    {
        if (!Enum.IsDefined(action)) throw new NexusException(NexusErrorCode.BadRequest, "action must be resend, move, delete or reschedule.");
        if (action == BulkAction.Reschedule)
        {
            if (string.IsNullOrWhiteSpace(filter))
                throw new NexusException(NexusErrorCode.BadRequest, "A filter is needed, e.g. customerId = 'C-17' (or sys.State = 'Scheduled' for all).");
            if (rescheduleAt.HasValue == shiftBy.HasValue)
                throw new NexusException(NexusErrorCode.BadRequest, "Give a new time (at) or a shift, not both.");
            if (to is not null) throw new NexusException(NexusErrorCode.BadRequest, "A reschedule has no destination.");
            if (rescheduleAt is { } at) ValidateScheduleTime(at);
            if (shiftBy is { } sh && sh.Duration() > MaxScheduleAhead)
                throw new NexusException(NexusErrorCode.BadRequest, "The shift can be at most 10 years.");
            filter = $"({filter}) AND sys.State = 'Scheduled'"; // only scheduled messages can be rescheduled
        }
        else if (rescheduleAt is not null || shiftBy is not null)
            throw new NexusException(NexusErrorCode.BadRequest, "A new time or shift only goes with reschedule.");
        if (max is < 1 or > MaxBulkMessages) throw new NexusException(NexusErrorCode.BadRequest, $"max must be 1 to {MaxBulkMessages:N0}.");
        var source = GetEntity(path);
        to = string.IsNullOrWhiteSpace(to) ? null : to.Trim('/');
        if (source.IsArchive)
        {
            if (action is BulkAction.Move or BulkAction.Reschedule)
                throw new NexusException(NexusErrorCode.BadRequest, "From an archive you can replay (resend copies) or delete; archived copies are not moved.");
            if (action == BulkAction.Resend) { to ??= source.Path[..^ArchiveSuffix.Length]; replay = true; }
        }
        if (action == BulkAction.Delete && to is not null)
            throw new NexusException(NexusErrorCode.BadRequest, "A delete has no destination.");
        if (action == BulkAction.Move && to is null && !source.IsDeadLetterQueue)
            throw new NexusException(NexusErrorCode.BadRequest, "Say where to move them (to=...). Only dead letters have a default: where they failed.");
        if (to is not null && to.Equals(source.Path, StringComparison.OrdinalIgnoreCase) && action == BulkAction.Move)
            throw new NexusException(NexusErrorCode.BadRequest, "Moving messages to the entity they are in changes nothing.");
        if (to is not null)
        {
            bool exists;
            lock (_topologyGate) exists = DestinationExistsUnsafe(to);
            if (!exists) { try { GetEntity(to); } catch (NexusException) { throw new NexusException(NexusErrorCode.EntityNotFound, $"Destination '{to}' not found."); } }
        }

        var limit = upTo ?? long.MaxValue;
        // Page through the search (it returns at most 1000 matches per call) until max, the scan limit or the end.
        List<BrokerMessage> Page(long f, int n) => Peek(path, f, n).TakeWhile(m => m.SequenceNumber <= limit).ToList();
        var matched = new List<BrokerMessage>();
        var scanned = 0;
        long? next = 0;
        while (next is { } from && matched.Count < max && scanned < MessageSearch.MaxScanLimit)
        {
            var page = MessageSearch.Run(Page, filter, from, Math.Min(1000, max - matched.Count), MessageSearch.MaxScanLimit - scanned);
            matched.AddRange(page.Messages);
            scanned += page.Scanned;
            next = page.NextFromSequence;
        }
        var more = next is not null;
        var highest = matched.Count == 0 ? (long?)null : matched[^1].SequenceNumber;

        var removes = action == BulkAction.Delete || action == BulkAction.Move || (action == BulkAction.Resend && source.IsDeadLetterQueue && to is null);
        var lockedCount = removes ? matched.Count(m => m.State == MessageState.Locked) : 0;
        if (dryRun)
            return new BulkResult { Action = action, DryRun = true, Matched = matched.Count, Done = matched.Count - lockedCount,
                SkippedLocked = lockedCount, Scanned = scanned, UpTo = highest, More = more };

        int done = 0, skipped = 0, failed = 0;
        string? firstError = null;
        foreach (var m in matched)
        {
            try
            {
                switch (action)
                {
                    case BulkAction.Delete:
                        if (source.DeleteMessage(m.SequenceNumber)) done++;
                        break;
                    case BulkAction.Reschedule:
                        var current = m.ScheduledEnqueueTimeUtc ?? _time.GetUtcNow();
                        var target = rescheduleAt ?? current + shiftBy!.Value;
                        ValidateScheduleTime(target);
                        source.Reschedule(m.SequenceNumber, target, _time.GetUtcNow());
                        done++;
                        break;
                    case BulkAction.Move:
                        if (ResendMessage(source.Path, m.SequenceNumber, to, removeOriginal: true) > 0) done++;
                        break;
                    default:
                        if (ResendMessageCore(source.Path, m.SequenceNumber, to, null, replay) > 0) done++;
                        else { failed++; firstError ??= $"'{to ?? source.Path}' did not accept message {m.SequenceNumber} (duplicate detection or no matching route)."; }
                        break;
                }
            }
            catch (NexusException ex) when (ex.Code is NexusErrorCode.MessageNotFound) { /* settled meanwhile */ }
            catch (NexusException ex) when (ex.Message.Contains("locked", StringComparison.OrdinalIgnoreCase)) { skipped++; }
            catch (NexusException ex) { failed++; firstError ??= ex.Message; }
        }
        return new BulkResult { Action = action, DryRun = false, Matched = matched.Count, Done = done, SkippedLocked = skipped,
            Failed = failed, FirstError = firstError, Scanned = scanned, UpTo = highest, More = more };
    }
}
