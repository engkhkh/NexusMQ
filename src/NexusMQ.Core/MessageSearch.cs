namespace NexusMQ.Core;

/// <summary>The result of <see cref="MessageSearch.Run"/>: matches in sequence order and where to continue.</summary>
public sealed class MessageSearchResult
{
    public required List<BrokerMessage> Messages { get; init; }
    /// <summary>How many messages were looked at.</summary>
    public int Scanned { get; init; }
    /// <summary>Pass as <c>from</c> to continue; null when the whole entity was searched.</summary>
    public long? NextFromSequence { get; init; }
}

/// <summary>
/// Find messages with a SQL filter (the subscriptions' language, plus search-only system properties such as
/// <c>sys.DeliveryCount</c>, <c>sys.State</c>, <c>sys.DeadLetterReason</c> and <c>sys.Body</c>) without locking or removing them.
/// Reads the entity in pages, so it works on a broker and on a follower's copy alike and never holds the entity for long.
/// </summary>
public static class MessageSearch
{
    public const int DefaultScanLimit = 100_000;
    public const int MaxScanLimit = 1_000_000;
    private const int Page = 1_000;

    /// <param name="peek">(from sequence number, max) → messages in sequence order, as Peek returns them.</param>
    /// <param name="filter">A SQL filter, e.g. <c>customerId = 'C-17' AND sys.DeliveryCount &gt; 1</c>.</param>
    /// <param name="fromSequence">Start at this sequence number (a previous result's <see cref="MessageSearchResult.NextFromSequence"/>).</param>
    /// <param name="max">At most this many matches (1–1000).</param>
    /// <param name="scanLimit">Look at no more than this many messages in one call; continue with NextFromSequence.</param>
    public static MessageSearchResult Run(Func<long, int, List<BrokerMessage>> peek, string filter, long fromSequence = 0,
        int max = 100, int scanLimit = DefaultScanLimit)
    {
        if (string.IsNullOrWhiteSpace(filter)) throw new NexusException(NexusErrorCode.BadRequest, "A filter is needed, e.g. customerId = 'C-17'.");
        if (max is < 1 or > 1000) throw new NexusException(NexusErrorCode.BadRequest, "max must be 1 to 1000.");
        if (scanLimit is < 1 or > MaxScanLimit) throw new NexusException(NexusErrorCode.BadRequest, $"scanLimit must be 1 to {MaxScanLimit:N0}.");
        var f = SqlFilter.Parse(filter);

        var found = new List<BrokerMessage>();
        var scanned = 0;
        var next = Math.Max(0, fromSequence);
        while (true)
        {
            var page = peek(next, Math.Min(Page, scanLimit - scanned));
            if (page.Count == 0) return new() { Messages = found, Scanned = scanned, NextFromSequence = null };
            foreach (var m in page)
            {
                scanned++;
                next = m.SequenceNumber + 1;
                if (f.Matches(m) && found.Count < max) found.Add(m);
                if (found.Count == max || scanned == scanLimit)
                    return new() { Messages = found, Scanned = scanned, NextFromSequence = next }; // more may follow
            }
        }
    }
}
