using System.Security.Cryptography;
using System.Text;
using System.Text.RegularExpressions;

namespace NexusMQ.Core;

/// <summary>
/// Dead letters that failed the same way: same reason and the same error text once the parts that change from message to
/// message (ids, numbers, times) are replaced by placeholders.
/// </summary>
public sealed record DeadLetterGroup
{
    /// <summary>Stable short id for the group (a hash of reason and pattern); use it to resend or delete the group.</summary>
    public required string Id { get; init; }
    public required string Reason { get; init; }
    /// <summary>The error description with ids, numbers and times replaced by &lt;guid&gt;, &lt;n&gt;, &lt;time&gt;.</summary>
    public required string ErrorPattern { get; init; }
    /// <summary>One real error description from the group (the most recent).</summary>
    public string? ExampleDescription { get; init; }
    /// <summary>Entities the messages were dead-lettered from (usually one).</summary>
    public required IReadOnlyList<string> Sources { get; init; }
    public required int Count { get; init; }
    /// <summary>How many of them are locked by a receiver right now (group actions skip those).</summary>
    public int Locked { get; init; }
    /// <summary>When the first and the latest message of the group reached the dead-letter queue.</summary>
    public required DateTimeOffset FirstUtc { get; init; }
    public required DateTimeOffset LastUtc { get; init; }
    /// <summary>The highest sequence number in the group now; pass it as upTo so later arrivals are left alone.</summary>
    public required long MaxSequenceNumber { get; init; }
    /// <summary>Up to 5 sequence numbers from the group, newest first.</summary>
    public required IReadOnlyList<long> SampleSequenceNumbers { get; init; }
}

/// <summary>What a group resend or delete did (or, with a dry run, would do).</summary>
public sealed record DeadLetterGroupResult
{
    public required string Id { get; init; }
    public required bool DryRun { get; init; }
    /// <summary>Messages in the group at or below upTo.</summary>
    public required int Matched { get; init; }
    /// <summary>Messages resent or deleted (with a dry run: that would be).</summary>
    public required int Done { get; init; }
    /// <summary>Messages left alone because a receiver holds their lock.</summary>
    public int SkippedLocked { get; init; }
    /// <summary>Messages that could not be resent (for example the source entity is gone); they stay in the dead-letter queue.</summary>
    public int Failed { get; init; }
    public string? FirstError { get; init; }
}

/// <summary>How dead letters are grouped. Pure functions, shared by the broker and tests.</summary>
public static partial class DeadLetterGrouping
{
    public const int MaxPatternLength = 300;

    [GeneratedRegex(@"\b[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\b")]
    private static partial Regex Guid();
    [GeneratedRegex(@"\b\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}(:\d{2}(\.\d+)?)?(Z|[+-]\d{2}:?\d{2})?")]
    private static partial Regex Time();
    [GeneratedRegex(@"\b[0-9a-fA-F]{16,}\b")]
    private static partial Regex Hex();
    [GeneratedRegex(@"\d+(\.\d+)?")]
    private static partial Regex Number();
    [GeneratedRegex(@"\s+")]
    private static partial Regex Spaces();

    /// <summary>Error text with the varying parts replaced, so "order 17 failed" and "order 42 failed" group together.</summary>
    public static string Pattern(string? description)
    {
        if (string.IsNullOrWhiteSpace(description)) return "";
        var s = Guid().Replace(description, "<guid>");
        s = Time().Replace(s, "<time>");
        s = Hex().Replace(s, "<hex>");
        s = Number().Replace(s, "<n>");
        s = Spaces().Replace(s, " ").Trim();
        return s.Length > MaxPatternLength ? s[..MaxPatternLength] + "…" : s;
    }

    public static string Reason(BrokerMessage m) => string.IsNullOrWhiteSpace(m.DeadLetterReason) ? "(none)" : m.DeadLetterReason!;

    public static string Id(string reason, string pattern)
    {
        var hash = SHA256.HashData(Encoding.UTF8.GetBytes(reason + "\n" + pattern));
        return Convert.ToHexString(hash, 0, 5).ToLowerInvariant();
    }

    public static string Id(BrokerMessage m) => Id(Reason(m), Pattern(m.DeadLetterErrorDescription));

    /// <summary>Group dead letters, largest group first.</summary>
    public static List<DeadLetterGroup> Group(IEnumerable<BrokerMessage> messages) =>
        messages
            .GroupBy(m => (Reason: Reason(m), Pattern: Pattern(m.DeadLetterErrorDescription)))
            .Select(g =>
            {
                var newest = g.OrderByDescending(m => m.SequenceNumber).ToList();
                return new DeadLetterGroup
                {
                    Id = Id(g.Key.Reason, g.Key.Pattern),
                    Reason = g.Key.Reason,
                    ErrorPattern = g.Key.Pattern,
                    ExampleDescription = newest[0].DeadLetterErrorDescription,
                    Sources = g.Select(m => m.DeadLetterSource ?? "").Where(s => s.Length > 0)
                               .Distinct(StringComparer.OrdinalIgnoreCase).Take(10).ToList(),
                    Count = newest.Count,
                    Locked = newest.Count(m => m.State == MessageState.Locked),
                    FirstUtc = g.Min(m => m.EnqueuedTimeUtc),
                    LastUtc = g.Max(m => m.EnqueuedTimeUtc),
                    MaxSequenceNumber = newest[0].SequenceNumber,
                    SampleSequenceNumbers = newest.Take(5).Select(m => m.SequenceNumber).ToList()
                };
            })
            .OrderByDescending(g => g.Count).ThenByDescending(g => g.LastUtc)
            .ToList();
}
