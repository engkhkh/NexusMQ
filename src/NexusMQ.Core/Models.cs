namespace NexusMQ.Core;

/// <summary>Lifecycle state of a message inside an entity.</summary>
public enum MessageState
{
    Active,
    Locked,
    Scheduled,
    Deferred
}

/// <summary>How a receiver takes messages from an entity.</summary>
public enum ReceiveMode
{
    /// <summary>Message is locked; the receiver must Complete / Abandon / DeadLetter / Defer it (RabbitMQ manual ack).</summary>
    PeekLock,
    /// <summary>Message is removed as soon as it is handed out (RabbitMQ auto-ack).</summary>
    ReceiveAndDelete
}

/// <summary>RabbitMQ-style exchange types.</summary>
public enum ExchangeType
{
    /// <summary>Routes when the binding key equals the routing key.</summary>
    Direct,
    /// <summary>Routes to every bound destination.</summary>
    Fanout,
    /// <summary>Routes by dotted pattern: '*' = one word, '#' = zero or more words.</summary>
    Topic,
    /// <summary>Routes by application properties; binding argument "x-match" = "all" (default) or "any".</summary>
    Headers
}

/// <summary>A message as stored by the broker.</summary>
public sealed class BrokerMessage
{
    public long SequenceNumber { get; set; }
    /// <summary>Delivery priority (0 lowest). Counts only on entities with <see cref="QueueOptions.MaxPriority"/> set.</summary>
    public int Priority { get; set; }
    public string MessageId { get; set; } = Guid.NewGuid().ToString("N");
    public string? CorrelationId { get; set; }
    /// <summary>Label / routing key (Azure "Subject", RabbitMQ routing key).</summary>
    public string? Subject { get; set; }
    public string? ContentType { get; set; }
    public string? To { get; set; }
    public string? ReplyTo { get; set; }
    public string? SessionId { get; set; }
    public Dictionary<string, string> ApplicationProperties { get; set; } = new();
    public byte[] Body { get; set; } = [];

    public DateTimeOffset EnqueuedTimeUtc { get; set; }
    public DateTimeOffset? ScheduledEnqueueTimeUtc { get; set; }
    public TimeSpan? TimeToLive { get; set; }
    public DateTimeOffset? ExpiresAtUtc { get; set; }
    public int DeliveryCount { get; set; }
    public MessageState State { get; set; }

    public string? DeadLetterReason { get; set; }
    public string? DeadLetterErrorDescription { get; set; }
    public string? DeadLetterSource { get; set; }

    /// <summary>
    /// When a failed message (abandoned, or its lock expired) may be delivered again; null = now. It stays Active in storage,
    /// so a server that does not know this field (before 1.32) simply delivers it at once.
    /// </summary>
    public DateTimeOffset? RetryAfterUtc { get; set; }
    /// <summary>In an archive (<c>entity/$archive</c>): when the message was completed and archived.</summary>
    public DateTimeOffset? ArchivedAtUtc { get; set; }

    /// <summary>Cluster mode: the Raft log index that must be committed before this message may be delivered (0 = none).</summary>
    internal long RequiredCommitIndex { get; set; }

    public BrokerMessage Clone() => new()
    {
        SequenceNumber = SequenceNumber,
        Priority = Priority,
        MessageId = MessageId,
        CorrelationId = CorrelationId,
        Subject = Subject,
        ContentType = ContentType,
        To = To,
        ReplyTo = ReplyTo,
        SessionId = SessionId,
        ApplicationProperties = new Dictionary<string, string>(ApplicationProperties),
        Body = Body,
        EnqueuedTimeUtc = EnqueuedTimeUtc,
        ScheduledEnqueueTimeUtc = ScheduledEnqueueTimeUtc,
        TimeToLive = TimeToLive,
        ExpiresAtUtc = ExpiresAtUtc,
        DeliveryCount = DeliveryCount,
        State = State,
        DeadLetterReason = DeadLetterReason,
        DeadLetterErrorDescription = DeadLetterErrorDescription,
        DeadLetterSource = DeadLetterSource,
        RetryAfterUtc = RetryAfterUtc, ArchivedAtUtc = ArchivedAtUtc
    };
}

/// <summary>A message a producer wants to send.</summary>
public sealed class OutgoingMessage
{
    public string? MessageId { get; set; }
    public string? CorrelationId { get; set; }
    public string? Subject { get; set; }
    public string? ContentType { get; set; }
    public string? To { get; set; }
    public string? ReplyTo { get; set; }
    public string? SessionId { get; set; }
    public Dictionary<string, string>? ApplicationProperties { get; set; }
    public byte[]? Body { get; set; }
    public DateTimeOffset? ScheduledEnqueueTimeUtc { get; set; }
    public TimeSpan? TimeToLive { get; set; }
    /// <summary>Delivery priority (0 lowest). Higher ones are delivered first on entities with <see cref="QueueOptions.MaxPriority"/>.</summary>
    public int Priority { get; set; }
}

/// <summary>A message handed to a consumer.</summary>
public sealed class ReceivedMessage
{
    public required BrokerMessage Message { get; init; }
    /// <summary>Lock token for PeekLock receives (null for ReceiveAndDelete and Peek).</summary>
    public Guid? LockToken { get; init; }
    public DateTimeOffset? LockedUntilUtc { get; init; }
}

/// <summary>Settings shared by queues and subscriptions.</summary>
/// <summary>
/// Push every message of a queue or subscription to an HTTP endpoint: POST with the body as is, the message's properties as
/// headers, and (with a secret) an HMAC-SHA256 signature. 2xx completes it, 4xx (but 408 and 429) dead-letters it, anything
/// else, a timeout or no connection is retried with back-off until MaxDeliveryCount.
/// </summary>
public sealed class WebhookOptions
{
    /// <summary>http:// or https:// address to POST each message to.</summary>
    public string Url { get; set; } = "";
    /// <summary>Signs each request (header X-NexusMQ-Signature: t=&lt;unix time&gt;,v1=&lt;hex HMAC-SHA256 of "t.body"&gt;); none = unsigned.</summary>
    public string? Secret { get; set; }
    /// <summary>Requests in flight at once (1–64).</summary>
    public int MaxConcurrency { get; set; } = 4;
    /// <summary>How long to wait for an answer (1 s – 5 min, and shorter than the entity's lock duration).</summary>
    public TimeSpan Timeout { get; set; } = TimeSpan.FromSeconds(10);

    public WebhookOptions Copy() => (WebhookOptions)MemberwiseClone();
}

/// <summary>
/// Keep a copy of every completed message of a queue or subscription in <c>entity/$archive</c> for <see cref="Retention"/>, so it
/// can be looked at (peek, search) and replayed (<see cref="Broker.Replay"/>) after it was processed.
/// </summary>
public sealed class ArchiveOptions
{
    /// <summary>How long a completed message is kept (1 minute – 365 days).</summary>
    public TimeSpan Retention { get; set; } = TimeSpan.FromDays(7);
    /// <summary>At most this many archived messages (oldest go first); 1 – 10,000,000.</summary>
    public int MaxMessages { get; set; } = 1_000_000;

    public ArchiveOptions Copy() => (ArchiveOptions)MemberwiseClone();
}

/// <summary>Whether a queue or subscription accepts messages and delivers them (like Azure Service Bus entity status).</summary>
public enum EntityStatus
{
    Active,
    /// <summary>New messages are refused (<see cref="NexusErrorCode.EntityDisabled"/>); consumers still receive. Queues only.</summary>
    SendDisabled,
    /// <summary>Messages are accepted and kept, but nothing is delivered; consumers stay connected and get them on resume.</summary>
    ReceiveDisabled,
    /// <summary>Both: nothing in, nothing out. Queues only.</summary>
    Disabled
}

public sealed class QueueOptions
{
    public TimeSpan LockDuration { get; set; } = TimeSpan.FromSeconds(30);
    public int MaxDeliveryCount { get; set; } = 10;
    public TimeSpan? DefaultTimeToLive { get; set; }
    public bool DeadLetterOnExpiration { get; set; } = true;
    /// <summary>When set, a message whose MessageId was seen within this window is silently dropped.</summary>
    public TimeSpan? DuplicateDetectionWindow { get; set; }
    /// <summary>Most messages the entity holds (active, locked, scheduled and deferred). 0 = unlimited.</summary>
    public int MaxSizeInMessages { get; set; }
    /// <summary>
    /// Most bytes of message bodies the entity holds (like RabbitMQ's <c>x-max-length-bytes</c>). 0 = unlimited.
    /// A message bigger than this on its own is always refused.
    /// </summary>
    public long MaxSizeInBytes { get; set; }
    /// <summary>What happens to a send when the entity is full (<see cref="MaxSizeInMessages"/> or <see cref="MaxSizeInBytes"/>).</summary>
    public OverflowPolicy Overflow { get; set; } = OverflowPolicy.RejectNew;
    /// <summary>
    /// Every message must carry a SessionId; receivers lock a whole session and get its messages in order
    /// (Azure Service Bus sessions — FIFO per customer/order/device).
    /// </summary>
    public bool RequiresSession { get; set; }
    /// <summary>Auto-forward: every message arriving here is passed on to this queue, topic or "exchanges/name" instead of being stored.</summary>
    public string? ForwardTo { get; set; }
    /// <summary>Send dead-lettered messages to this queue/topic instead of this entity's own $deadletter queue.</summary>
    public string? ForwardDeadLetteredMessagesTo { get; set; }
    /// <summary>
    /// Message priorities, like RabbitMQ's <c>x-max-priority</c>: 0 (default) = off, plain FIFO; 1–255 = messages with a higher
    /// <see cref="OutgoingMessage.Priority"/> are delivered first, FIFO within a priority. Priorities above this count as this.
    /// Within a session messages stay in order; the priority picks which session is handed out next.
    /// </summary>
    public int MaxPriority { get; set; }

    /// <summary>
    /// How long a failed message (abandoned, or its lock expired) waits before it can be delivered again. Zero (default):
    /// at once, as before. Not for session entities: a delay would let later messages of the session overtake it.
    /// </summary>
    public TimeSpan RetryDelay { get; set; }
    /// <summary><see cref="RetryBackoffKind.Exponential"/> (default): the delay doubles with each failed delivery, up to <see cref="MaxRetryDelay"/>.</summary>
    public RetryBackoffKind RetryBackoff { get; set; } = RetryBackoffKind.Exponential;
    /// <summary>Longest retry delay (default 10 minutes).</summary>
    public TimeSpan MaxRetryDelay { get; set; } = TimeSpan.FromMinutes(10);
    /// <summary>Spread retries: each delay is randomly 0–20% shorter, so many messages failing together do not all come back together.</summary>
    public bool RetryJitter { get; set; }

    /// <summary>
    /// Paused for sends, receives or both. Set by <see cref="Broker.Pause"/> / <see cref="Broker.Resume"/> only: declaring an
    /// existing entity again (as apps do at start-up) keeps its status, so a restarting app cannot resume it by accident.
    /// </summary>
    public EntityStatus Status { get; set; }
    /// <summary>When <see cref="Status"/> last changed.</summary>
    public DateTimeOffset? StatusChangedUtc { get; set; }
    /// <summary>Why it is paused (free text from whoever paused it), shown in stats, the dashboard and the doctor.</summary>
    public string? StatusReason { get; set; }

    /// <summary>
    /// Push messages to an HTTP endpoint instead of waiting for consumers (<see cref="WebhookOptions"/>). Set with
    /// <see cref="Broker.SetWebhook"/>; like the pause status, declaring the entity again keeps it.
    /// </summary>
    public WebhookOptions? Webhook { get; set; }

    /// <summary>
    /// Keep completed messages for replay (<see cref="ArchiveOptions"/>). Set with <see cref="Broker.SetArchive"/>; like the
    /// webhook, declaring the entity again keeps it.
    /// </summary>
    public ArchiveOptions? Archive { get; set; }

    internal QueueOptions Copy() { var o = (QueueOptions)MemberwiseClone(); o.Webhook = Webhook?.Copy(); o.Archive = Archive?.Copy(); return o; }
    internal bool SendPaused => Status is EntityStatus.SendDisabled or EntityStatus.Disabled;
    internal bool ReceivePaused => Status is EntityStatus.ReceiveDisabled or EntityStatus.Disabled;
}

/// <summary>How the retry delay grows with each failed delivery.</summary>
public enum RetryBackoffKind
{
    /// <summary>Always <see cref="QueueOptions.RetryDelay"/>.</summary>
    Fixed,
    /// <summary><see cref="QueueOptions.RetryDelay"/> × 2^(failures − 1), at most <see cref="QueueOptions.MaxRetryDelay"/>.</summary>
    Exponential
}

/// <summary>What a full entity does with a new message (RabbitMQ's <c>x-overflow</c>).</summary>
public enum OverflowPolicy
{
    /// <summary>Refuse the send (HTTP 429 "QuotaExceeded"): the sender slows down or retries. Nothing already stored is lost.</summary>
    RejectNew,
    /// <summary>Make room by deleting the oldest waiting (active) messages. For data where only the latest matters.</summary>
    DropOldest,
    /// <summary>Make room by moving the oldest waiting messages to the dead-letter queue (reason "MaxSizeExceeded").</summary>
    DeadLetterOldest
}

/// <summary>A session lock held by one receiver.</summary>
public sealed class SessionHandle
{
    public required string SessionId { get; init; }
    public required Guid SessionLockToken { get; init; }
    public required DateTimeOffset LockedUntilUtc { get; init; }
}

/// <summary>Azure-style correlation filter. Every non-null field must match. SubjectPattern uses topic wildcards (* and #).</summary>
public sealed class SubscriptionRule
{
    public string Name { get; set; } = "$Default";
    public string? CorrelationId { get; set; }
    public string? Subject { get; set; }
    public string? SubjectPattern { get; set; }
    /// <summary>
    /// Azure-style SQL filter, e.g. <c>region = 'eu' AND amount &gt; 100 OR sys.Subject LIKE 'order.%'</c>.
    /// Combined (AND) with the other fields when both are set.
    /// </summary>
    public string? SqlFilter { get; set; }
    /// <summary>Modifies the delivered copy when the rule matches, e.g. <c>SET priority = 'high'; REMOVE debug</c>.</summary>
    public string? SqlAction { get; set; }
    public string? To { get; set; }
    public string? ContentType { get; set; }
    public Dictionary<string, string>? Properties { get; set; }

    public static SubscriptionRule MatchAll => new() { Name = "$Default" };
}

public sealed class QueueDefinition
{
    public required string Name { get; set; }
    public QueueOptions Options { get; set; } = new();
}

public sealed class SubscriptionDefinition
{
    public required string Name { get; set; }
    public QueueOptions Options { get; set; } = new();
    public List<SubscriptionRule> Rules { get; set; } = [SubscriptionRule.MatchAll];
}

public sealed class TopicDefinition
{
    public required string Name { get; set; }
    public TimeSpan? DuplicateDetectionWindow { get; set; }
    public List<SubscriptionDefinition> Subscriptions { get; set; } = [];
}

public sealed class ExchangeDefinition
{
    public required string Name { get; set; }
    public ExchangeType Type { get; set; } = ExchangeType.Direct;
}

public sealed class BindingDefinition
{
    public required string Exchange { get; set; }
    /// <summary>Destination entity: a queue name, a topic name, or another exchange as "exchanges/{name}".</summary>
    public required string Destination { get; set; }
    public string RoutingKey { get; set; } = "";
    public Dictionary<string, string>? Arguments { get; set; }
}

public sealed class TopologySnapshot
{
    public List<QueueDefinition> Queues { get; set; } = [];
    public List<TopicDefinition> Topics { get; set; } = [];
    public List<ExchangeDefinition> Exchanges { get; set; } = [];
    public List<BindingDefinition> Bindings { get; set; } = [];
}

public sealed class EntityStats
{
    public required string Path { get; init; }
    public required string Kind { get; init; }
    public int Active { get; init; }
    public int Locked { get; init; }
    public int Scheduled { get; init; }
    public int Deferred { get; init; }
    public int DeadLetter { get; init; }
    /// <summary>Completed messages kept in the entity's archive (<c>entity/$archive</c>) for replay.</summary>
    public int Archived { get; init; }
    /// <summary>Sessions currently locked by a receiver.</summary>
    public int LockedSessions { get; init; }
    public long TotalEnqueued { get; init; }
    public long TotalCompleted { get; init; }
    /// <summary>Failed messages waiting for their retry delay (not counted in <see cref="Active"/>). Leader / primary only.</summary>
    public int Retrying { get; init; }
    /// <summary>Bytes of message bodies held (active, locked, scheduled, deferred). Leader / primary only (0 in a follower's copy).</summary>
    public long SizeBytes { get; init; }
    public int MaxSizeInMessages { get; init; }
    public long MaxSizeInBytes { get; init; }
    public string Overflow { get; init; } = nameof(OverflowPolicy.RejectNew);
    /// <summary>How full the entity is against its limits: the larger of messages/max and bytes/max; 0 without limits.</summary>
    public double FillRatio { get; init; }
    /// <summary>Active, SendDisabled, ReceiveDisabled or Disabled.</summary>
    public EntityStatus Status { get; init; }
    public DateTimeOffset? StatusChangedUtc { get; init; }
    public string? StatusReason { get; init; }
}

public sealed class BrokerOptions
{
    /// <summary>How often lock expiry, TTL and scheduled messages are processed. Null disables the background timer (call Sweep manually).</summary>
    public TimeSpan? SweepInterval { get; set; } = TimeSpan.FromSeconds(1);

    /// <summary>
    /// Cluster mode: returns the committed Raft index. When set, a message is delivered only once the log entry that
    /// stored it is committed (call <see cref="Broker.NotifyCommitted"/> when the index moves).
    /// </summary>
    public Func<long>? CommittedIndex { get; set; }
}
