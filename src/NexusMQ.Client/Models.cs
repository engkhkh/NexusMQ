using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace NexusMQ.Client;

public enum NexusReceiveMode { PeekLock, ReceiveAndDelete }

public enum NexusExchangeType { Direct, Fanout, Topic, Headers }

/// <summary>A message to send.</summary>
public sealed class NexusMessage
{
    public NexusMessage() { }
    public NexusMessage(byte[] body) => Body = body;
    public NexusMessage(string body) => Body = Encoding.UTF8.GetBytes(body);

    /// <summary>Create a message whose body is <paramref name="value"/> serialized as JSON.</summary>
    public static NexusMessage FromJson<T>(T value, JsonSerializerOptions? options = null) =>
        new(JsonSerializer.SerializeToUtf8Bytes(value, options ?? NexusJson.Options)) { ContentType = "application/json" };

    /// <summary>
    /// Identifies the message for duplicate detection. Set when the message is created, so a send that is retried (after a
    /// timeout or a failover) carries the same id and a queue with duplicate detection keeps only one copy. Set your own
    /// (e.g. an order number) to make repeated sends of the same business event idempotent.
    /// </summary>
    public string? MessageId { get; set; } = Guid.NewGuid().ToString("N");
    public string? CorrelationId { get; set; }
    /// <summary>Label; also the default routing key when publishing to an exchange.</summary>
    public string? Subject { get; set; }
    public string? ContentType { get; set; }
    public string? To { get; set; }
    public string? ReplyTo { get; set; }
    public string? SessionId { get; set; }
    public Dictionary<string, string> ApplicationProperties { get; set; } = new();
    public byte[] Body { get; set; } = [];
    public DateTimeOffset? ScheduledEnqueueTime { get; set; }
    public TimeSpan? TimeToLive { get; set; }
    /// <summary>
    /// Delivery priority, 0 (default, lowest) and up. On a queue or subscription with <see cref="NexusQueueOptions.MaxPriority"/>,
    /// higher ones are delivered first; elsewhere it is kept but has no effect.
    /// </summary>
    public int Priority { get; set; }
}

public enum NexusMessageState { Active, Locked, Scheduled, Deferred }

/// <summary>A message received from the broker.</summary>
public sealed class NexusReceivedMessage
{
    public long SequenceNumber { get; init; }
    public string MessageId { get; init; } = "";
    public string? CorrelationId { get; init; }
    public string? Subject { get; init; }
    public string? ContentType { get; init; }
    public string? To { get; init; }
    public string? ReplyTo { get; init; }
    public string? SessionId { get; init; }
    [JsonPropertyName("properties")]
    public Dictionary<string, string> ApplicationProperties { get; init; } = new();
    /// <summary>The body as base64 (as sent over JSON). Made on demand when the body arrived as raw bytes.</summary>
    public string BodyBase64
    {
        get => _bodyBase64 ??= _body is null ? "" : Convert.ToBase64String(_body);
        init => (_bodyBase64, _body) = (value, null);
    }
    public DateTimeOffset EnqueuedTimeUtc { get; init; }
    public DateTimeOffset? ScheduledEnqueueTimeUtc { get; init; }
    public DateTimeOffset? ExpiresAtUtc { get; init; }
    public int DeliveryCount { get; init; }
    public int Priority { get; init; }
    public NexusMessageState State { get; init; }
    public string? DeadLetterReason { get; init; }
    public string? DeadLetterErrorDescription { get; init; }
    public string? DeadLetterSource { get; init; }
    /// <summary>Peek: set while a failed message waits for its retry delay (it is not delivered before then).</summary>
    public DateTimeOffset? RetryAfterUtc { get; init; }
    /// <summary>In an archive (entity/$archive): when the message was completed and archived.</summary>
    public DateTimeOffset? ArchivedAtUtc { get; init; }
    public Guid? LockToken { get; init; }
    public DateTimeOffset? LockedUntilUtc { get; set; }

    private string? _bodyBase64;
    private byte[]? _body;

    /// <summary>The message body (decoded once, then reused).</summary>
    [JsonIgnore] public byte[] Body => _body ??= Convert.FromBase64String(_bodyBase64 ?? "");

    /// <summary>Push with binary bodies: the raw body came next to the JSON header.</summary>
    internal void SetBody(byte[] body) => (_body, _bodyBase64) = (body, null);
    [JsonIgnore] public string BodyAsString => Encoding.UTF8.GetString(Body);
    public T? BodyAs<T>(JsonSerializerOptions? options = null) => JsonSerializer.Deserialize<T>(Body, options ?? NexusJson.Options);

    public override string ToString() => $"#{SequenceNumber} {Subject} ({MessageId})";
}

/// <summary>What a full queue or subscription does with a new message (RabbitMQ's <c>x-overflow</c>).</summary>
/// <summary>What to do with the messages a filter matches (<see cref="NexusAdminClient.ApplyToMatchingAsync"/>).</summary>
public enum NexusBulkAction
{
    /// <summary>Send a copy to <c>to</c> or the same entity; from a dead-letter queue, move back to where they failed.</summary>
    Resend,
    /// <summary>Move to <c>to</c> (dead letters: back to where they failed by default); the originals are removed.</summary>
    Move,
    /// <summary>Delete for good.</summary>
    Delete,
    /// <summary>Move scheduled matches to another time: use <see cref="NexusAdminClient.RescheduleMatchingAsync"/>.</summary>
    Reschedule
}

/// <summary>
/// Push an entity's messages to an HTTP endpoint (<see cref="NexusAdminClient.SetWebhookAsync"/>): each message is POSTed with its
/// body as is; 2xx completes it, 4xx (but 408 and 429) dead-letters it, anything else is retried with back-off.
/// </summary>
public sealed class NexusWebhookOptions
{
    /// <summary>http:// or https:// address.</summary>
    public string Url { get; set; } = "";
    /// <summary>Signs each request (check it with <see cref="NexusWebhookSignature.Verify"/>); null = unsigned.</summary>
    public string? Secret { get; set; }
    /// <summary>Requests in flight at once (1–64).</summary>
    public int MaxConcurrency { get; set; } = 4;
    /// <summary>How long to wait for an answer (1 s – 5 min, shorter than the entity's lock duration).</summary>
    public TimeSpan Timeout { get; set; } = TimeSpan.FromSeconds(10);
}

/// <summary>How a webhook is doing (<see cref="NexusAdminClient.GetWebhooksAsync"/>).</summary>
public sealed class NexusWebhookStatus
{
    public string Entity { get; init; } = "";
    /// <summary>Scheme, host and path (query strings are hidden).</summary>
    public string Url { get; init; } = "";
    public bool Signed { get; init; }
    public int MaxConcurrency { get; init; }
    public double TimeoutSeconds { get; init; }
    /// <summary>delivering, idle, failing or paused.</summary>
    public string State { get; init; } = "";
    public long Delivered { get; init; }
    public long Retried { get; init; }
    public long Rejected { get; init; }
    public int InFlight { get; init; }
    public int ConsecutiveFailures { get; init; }
    public DateTimeOffset? LastSuccessUtc { get; init; }
    public DateTimeOffset? LastFailureUtc { get; init; }
    public string? LastError { get; init; }
    public int? LastStatusCode { get; init; }
}

/// <summary>Keep completed messages for replay (<see cref="NexusAdminClient.SetArchiveAsync"/>).</summary>
public sealed class NexusArchiveOptions
{
    /// <summary>How long a completed message is kept (1 minute – 365 days).</summary>
    public TimeSpan Retention { get; set; } = TimeSpan.FromDays(7);
    /// <summary>At most this many (the oldest go first).</summary>
    public int MaxMessages { get; set; } = 1_000_000;
}

/// <summary>What an entity's archive holds.</summary>
public sealed class NexusArchiveSummary
{
    public string Entity { get; init; } = "";
    /// <summary>Completed messages are being archived now.</summary>
    public bool Archiving { get; init; }
    public TimeSpan? Retention { get; init; }
    public int? MaxMessages { get; init; }
    public int Count { get; init; }
    public DateTimeOffset? OldestUtc { get; init; }
    public DateTimeOffset? NewestUtc { get; init; }
}

/// <summary>An entity's scheduled messages by due time (<see cref="NexusSender.GetScheduledMessagesAsync"/>).</summary>
public sealed class NexusScheduledOverview
{
    public int Count { get; init; }
    public DateTimeOffset? NextUtc { get; init; }
    public DateTimeOffset? LastUtc { get; init; }
    public List<NexusReceivedMessage> Messages { get; init; } = [];
}

/// <summary>The outcome of a bulk action, or of its dry run.</summary>
public sealed class NexusBulkResult
{
    public NexusBulkAction Action { get; init; }
    public bool DryRun { get; init; }
    public int Matched { get; init; }
    /// <summary>Done, or for a dry run: would be done.</summary>
    public int Done { get; init; }
    public int SkippedLocked { get; init; }
    /// <summary>Refused by the destination (full, paused, duplicate, no route); those originals are kept.</summary>
    public int Failed { get; init; }
    public string? FirstError { get; init; }
    public int Scanned { get; init; }
    /// <summary>The highest matched sequence number: pass it as upTo to act on exactly what a dry run counted.</summary>
    public long? UpTo { get; init; }
    /// <summary>More messages may match (max or the scan limit was reached): run again.</summary>
    public bool More { get; init; }
}

/// <summary>A page of <see cref="NexusReceiver.SearchMessagesAsync"/> results.</summary>
public sealed class NexusSearchResult
{
    /// <summary>The matches, in sequence-number order (peeked: not locked).</summary>
    public List<NexusReceivedMessage> Messages { get; init; } = [];
    /// <summary>How many messages were looked at.</summary>
    public int Scanned { get; init; }
    /// <summary>Continue from here for more; null when the whole entity has been searched.</summary>
    public long? NextFromSequence { get; init; }
}

/// <summary>Whether a queue or subscription accepts and delivers messages (like Azure Service Bus entity status).</summary>
public enum NexusEntityStatus { Active, SendDisabled, ReceiveDisabled, Disabled }

/// <summary>What to pause or resume.</summary>
public enum NexusPause
{
    /// <summary>Sends and receives (for a subscription: receives, the only thing it can pause).</summary>
    All,
    /// <summary>Refuse new messages; consumers keep receiving what is there. Queues only.</summary>
    Sends,
    /// <summary>Keep accepting messages but deliver nothing until resumed; consumers stay connected.</summary>
    Receives
}

public enum NexusOverflowPolicy
{
    /// <summary>Refuse the send: <see cref="NexusClientException"/> with code "QuotaExceeded" (HTTP 429). Nothing stored is lost.</summary>
    RejectNew,
    /// <summary>Delete the oldest waiting messages to make room (only the latest data matters).</summary>
    DropOldest,
    /// <summary>Move the oldest waiting messages to the dead-letter queue (reason "MaxSizeExceeded") to make room.</summary>
    DeadLetterOldest
}

public sealed class NexusQueueOptions
{
    public TimeSpan LockDuration { get; set; } = TimeSpan.FromSeconds(30);
    public int MaxDeliveryCount { get; set; } = 10;
    public TimeSpan? DefaultTimeToLive { get; set; }
    public bool DeadLetterOnExpiration { get; set; } = true;
    public TimeSpan? DuplicateDetectionWindow { get; set; }
    /// <summary>Most messages it holds (0 = unlimited).</summary>
    public int MaxSizeInMessages { get; set; }
    /// <summary>Most bytes of message bodies it holds (0 = unlimited), like RabbitMQ's <c>x-max-length-bytes</c>.</summary>
    public long MaxSizeInBytes { get; set; }
    /// <summary>When full: refuse new sends (default), or make room by dropping or dead-lettering the oldest waiting messages.</summary>
    public NexusOverflowPolicy Overflow { get; set; } = NexusOverflowPolicy.RejectNew;
    /// <summary>Every message needs a SessionId; consumers lock a session and get its messages in order.</summary>
    public bool RequiresSession { get; set; }
    /// <summary>Auto-forward every arriving message to this queue, topic or "exchanges/name".</summary>
    public string? ForwardTo { get; set; }
    /// <summary>Send dead-lettered messages here instead of this entity's own $deadletter queue.</summary>
    public string? ForwardDeadLetteredMessagesTo { get; set; }
    /// <summary>
    /// Message priorities (RabbitMQ's <c>x-max-priority</c>): 0 = off (FIFO); 1–255 = a higher <see cref="NexusMessage.Priority"/> is
    /// delivered first, FIFO within a priority, priorities above this count as this. Keep it small (10 or fewer).
    /// </summary>
    public int MaxPriority { get; set; }

    /// <summary>
    /// Wait this long before a failed message (abandoned, a handler that threw, or a lock that expired) is delivered again.
    /// Zero (default): at once. Not with <see cref="RequiresSession"/>.
    /// </summary>
    public TimeSpan RetryDelay { get; set; }
    /// <summary>Exponential (default): the delay doubles after each failed delivery, up to <see cref="MaxRetryDelay"/>. Fixed: always <see cref="RetryDelay"/>.</summary>
    public NexusRetryBackoff RetryBackoff { get; set; } = NexusRetryBackoff.Exponential;
    /// <summary>Longest retry delay (default 10 minutes).</summary>
    public TimeSpan MaxRetryDelay { get; set; } = TimeSpan.FromMinutes(10);
    /// <summary>Make each delay randomly up to 20% shorter, so messages that failed together do not all return together.</summary>
    public bool RetryJitter { get; set; }
}

/// <summary>How the retry delay grows with each failed delivery.</summary>
public enum NexusRetryBackoff
{
    /// <summary>Always the same delay.</summary>
    Fixed,
    /// <summary>RetryDelay × 2^(failures − 1), at most MaxRetryDelay: 1 s, 2 s, 4 s, 8 s…</summary>
    Exponential
}

/// <summary>Correlation filter; every non-null field must match. SubjectPattern supports '*' and '#'.</summary>
public sealed class NexusSubscriptionRule
{
    public string Name { get; set; } = "rule";
    public string? CorrelationId { get; set; }
    public string? Subject { get; set; }
    public string? SubjectPattern { get; set; }
    /// <summary>SQL filter, e.g. <c>region = 'eu' AND amount &gt; 100</c>.</summary>
    public string? SqlFilter { get; set; }
    /// <summary>Changes the delivered copy when the rule matches, e.g. <c>SET priority = 'high'; REMOVE debug</c>.</summary>
    public string? SqlAction { get; set; }
    public string? To { get; set; }
    public string? ContentType { get; set; }
    public Dictionary<string, string>? Properties { get; set; }
}

public sealed class NexusBinding
{
    public required string Exchange { get; set; }
    public required string Destination { get; set; }
    public string RoutingKey { get; set; } = "";
    public Dictionary<string, string>? Arguments { get; set; }
}

public sealed class NexusEntityStats
{
    public string Path { get; init; } = "";
    public string Kind { get; init; } = "";
    public int Active { get; init; }
    public int Locked { get; init; }
    public int Scheduled { get; init; }
    /// <summary>Failed messages waiting for their retry delay (not in Active). 0 in a follower's copy and before 1.32.</summary>
    public int Retrying { get; init; }
    public int Deferred { get; init; }
    public int DeadLetter { get; init; }
    /// <summary>Completed messages kept in the entity's archive (entity/$archive) for replay.</summary>
    public int Archived { get; init; }
    public int LockedSessions { get; init; }
    public long TotalEnqueued { get; init; }
    public long TotalCompleted { get; init; }
    /// <summary>Bytes of message bodies held (0 in a follower's copy and before 1.30).</summary>
    public long SizeBytes { get; init; }
    public int MaxSizeInMessages { get; init; }
    public long MaxSizeInBytes { get; init; }
    public string Overflow { get; init; } = "RejectNew";
    /// <summary>How full it is against its limits (0–1; the larger of messages and bytes); 0 without limits.</summary>
    public double FillRatio { get; init; }
    /// <summary>Whether the entity is paused for sends, receives or both (<see cref="NexusAdminClient.PauseAsync"/>).</summary>
    public NexusEntityStatus Status { get; init; }
    /// <summary>When <see cref="Status"/> last changed.</summary>
    public DateTimeOffset? StatusChangedUtc { get; init; }
    /// <summary>Why it was paused, as given by whoever paused it.</summary>
    public string? StatusReason { get; init; }
    /// <summary>Sends are refused (NexusClientException code "EntityDisabled").</summary>
    public bool SendPaused => Status is NexusEntityStatus.SendDisabled or NexusEntityStatus.Disabled;
    /// <summary>Nothing is delivered; consumers stay connected and get the messages on resume.</summary>
    public bool ReceivePaused => Status is NexusEntityStatus.ReceiveDisabled or NexusEntityStatus.Disabled;

    public override string ToString() =>
        $"{Path,-40} active={Active} locked={Locked} scheduled={Scheduled} deferred={Deferred} dlq={DeadLetter}";
}

public sealed class NexusSendResult
{
    public int Accepted { get; init; }
    public int Delivered { get; init; }
    public List<long> SequenceNumbers { get; init; } = [];
}

/// <summary>How a processor gets messages from the server.</summary>
public enum NexusTransport
{
    /// <summary>Server pushes messages over a WebSocket as soon as they arrive (lowest latency). Default.</summary>
    WebSocket,
    /// <summary>HTTP long-polling. Works through any proxy that blocks WebSockets.</summary>
    LongPolling
}

/// <summary>Settlement operations shared by HTTP receivers and WebSocket subscriptions.</summary>
internal interface IMessageSettler
{
    Task CompleteAsync(NexusReceivedMessage m, CancellationToken ct);
    Task AbandonAsync(NexusReceivedMessage m, IDictionary<string, string>? properties, TimeSpan? retryAfter, CancellationToken ct);
    Task DeadLetterAsync(NexusReceivedMessage m, string? reason, string? description, CancellationToken ct);
    Task DeferAsync(NexusReceivedMessage m, CancellationToken ct);
    Task<DateTimeOffset> RenewAsync(NexusReceivedMessage m, CancellationToken ct);
}

/// <summary>Client settings.</summary>
public sealed class NexusClientOptions
{
    /// <summary>HTTP request timeout (long-poll waits must fit inside it).</summary>
    public TimeSpan RequestTimeout { get; set; } = TimeSpan.FromSeconds(100);
    /// <summary>How many times a call that hits the key's rate limit is retried after the server's Retry-After. 0 = fail at once.</summary>
    public int MaxRateLimitRetries { get; set; } = 3;
    /// <summary>
    /// Move message bodies as raw bytes instead of base64 inside JSON, which is much cheaper for large bodies: sends go as a
    /// binary batch (<c>application/vnd.nexusmq.batch</c>) and push delivers binary frames. Safe to leave on with older
    /// servers: before 1.11 push simply stays JSON, and a server before 1.12 answers a binary send with 415, after which this
    /// client sends JSON to it (and tries binary again 5 minutes later).
    /// </summary>
    public bool BinaryBodies { get; set; } = true;

    /// <summary>
    /// How this client names itself to the server (header <c>X-NexusMQ-Client</c>), shown next to its key in
    /// <c>nexusmq consumers</c> and the dashboard, so you can tell which app and machine a consumer is.
    /// Default: the app's name and the machine name ("OrderApi@WEB-01"). Set to "" to send nothing.
    /// </summary>
    public string? ClientName { get; set; } = DefaultClientName();

    internal static string DefaultClientName()
    {
        try { return $"{System.Reflection.Assembly.GetEntryAssembly()?.GetName().Name ?? "app"}@{Environment.MachineName}"; }
        catch { return "app"; }
    }

    /// <summary>
    /// Let the server this client is talking to answer read-only calls (stats, topology, metrics, peek) from its own copy,
    /// even if it is a cluster follower or a standby: sends <c>?stale=true</c>. Use it for dashboards and monitoring, so they
    /// don't all load the leader. The answer can lag the leader a little; locked counts and enqueue/complete totals are only
    /// known to the leader (0 in such answers). Default off: reads go to the leader. Servers before 1.20 ignore it and answer only as the leader.
    /// </summary>
    public bool StaleReads { get; set; }

    /// <summary>With <see cref="StaleReads"/>: a server whose copy may be older than this sends the client on to the leader.</summary>
    public TimeSpan? MaxStaleness { get; set; }
    /// <summary>
    /// DEVELOPMENT ONLY: accept any TLS certificate (self-signed, wrong host name). Never enable in production:
    /// it removes protection against someone intercepting the connection.
    /// </summary>
    public bool AllowUntrustedCertificates { get; set; }
    /// <summary>
    /// When every server is unreachable or a standby (a failover in progress), keep retrying for this long before failing.
    /// Default: 30 s when several server URLs are given, 0 for a single server.
    /// </summary>
    public TimeSpan? FailoverWaitTime { get; set; }
}

public sealed class NexusClientException(string code, int statusCode, string message) : Exception(message)
{
    public string Code { get; } = code;
    public int StatusCode { get; } = statusCode;
    /// <summary>For RateLimited: how long the server asked to wait.</summary>
    public TimeSpan? RetryAfter { get; init; }
    public bool IsLockLost => Code is "MessageLockLost" or "SessionLockLost";
}

internal static class NexusJson
{
    public static readonly JsonSerializerOptions Options = new(JsonSerializerDefaults.Web)
    {
        DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull,
        Converters = { new JsonStringEnumConverter() }
    };
}

/// <summary>What an access key may do.</summary>
[Flags]
public enum NexusKeyRights
{
    None = 0,
    Send = 1,
    Listen = 2,
    Manage = 4,
    Monitor = 8,
    All = Send | Listen | Manage | Monitor
}

public sealed class NexusAccessKeyInfo
{
    public string Name { get; init; } = "";
    public NexusKeyRights Rights { get; init; }
    public List<string> Entities { get; init; } = [];
    /// <summary>"config" or "api".</summary>
    public string Source { get; init; } = "";
    public DateTimeOffset? CreatedUtc { get; init; }
    public DateTimeOffset? RotatedUtc { get; init; }
    public DateTimeOffset? PreviousKeyExpiresUtc { get; init; }
    public DateTimeOffset? LastUsedUtc { get; init; }
    public double? RequestsPerSecond { get; init; }
    public int? Burst { get; init; }

    public override string ToString() =>
        $"{Name,-24} {Rights,-28} {(Entities.Count == 0 ? "*" : string.Join(",", Entities)),-30} {Source}";
}

/// <summary>A newly created or rotated key. <see cref="Secret"/> is returned only once; store it safely.</summary>
public sealed class NexusKeySecret
{
    public NexusAccessKeyInfo Key { get; init; } = new();
    public string Secret { get; init; } = "";
}

/// <summary>One entry of the server's audit log.</summary>
/// <summary>A server's scheduled backups (<see cref="NexusAdminClient.GetBackupStatusAsync"/>).</summary>
public sealed class NexusBackupStatus
{
    public bool Enabled { get; set; }
    public double? EverySeconds { get; set; }
    public string? Folder { get; set; }
    public int Keep { get; set; }
    public DateTimeOffset? LastSuccessUtc { get; set; }
    public string? LastFile { get; set; }
    public long? LastBytes { get; set; }
    public long? LastDurationMs { get; set; }
    public DateTimeOffset? LastFailureUtc { get; set; }
    public string? LastError { get; set; }
    /// <summary>Why this server leaves the backups to another (it is the leader or primary).</summary>
    public string? Skipped { get; set; }
    public DateTimeOffset? NextDueUtc { get; set; }
    public long Failures { get; set; }
    public List<NexusBackupFileInfo> Files { get; set; } = [];
}

public sealed class NexusBackupFileInfo
{
    public string Name { get; set; } = "";
    public long Bytes { get; set; }
    public DateTimeOffset CreatedUtc { get; set; }
}

/// <summary>An alert received from Prometheus Alertmanager (<see cref="NexusAdminClient.GetAlertsAsync"/>).</summary>
public sealed class NexusAlertInfo
{
    public string Fingerprint { get; set; } = "";
    public string Name { get; set; } = "";
    /// <summary><c>firing</c> or <c>resolved</c>.</summary>
    public string Status { get; set; } = "";
    public string Severity { get; set; } = "";
    public string Summary { get; set; } = "";
    public string Description { get; set; } = "";
    /// <summary>What to do about it (docs/RUNBOOK.md for NexusMQ's own alerts).</summary>
    public string? RunbookUrl { get; set; }
    public Dictionary<string, string> Labels { get; set; } = new();
    public DateTimeOffset StartsAt { get; set; }
    public DateTimeOffset? EndsAt { get; set; }
    public DateTimeOffset ReceivedAt { get; set; }
}

public sealed class NexusAuditEntry
{
    public DateTimeOffset TimeUtc { get; init; }
    public string Actor { get; init; } = "";
    public string Action { get; init; } = "";
    public string? Target { get; init; }
    /// <summary>"ok", "denied" or "error:Code".</summary>
    public string Result { get; init; } = "";
    public string? Detail { get; init; }
    public string? RemoteIp { get; init; }

    public override string ToString() => $"{TimeUtc.ToLocalTime():T} {Result,-8} {Actor,-20} {Action} {Target}";
}

/// <summary>
/// Dead letters that failed the same way: same reason, and the same error once ids, numbers and times are replaced by
/// placeholders (&lt;guid&gt;, &lt;n&gt;, &lt;time&gt;, &lt;hex&gt;).
/// </summary>
public sealed class NexusDeadLetterGroup
{
    /// <summary>Stable short id: pass it to ResendDeadLetterGroupAsync / DeleteDeadLetterGroupAsync.</summary>
    public string Id { get; set; } = "";
    public string Reason { get; set; } = "";
    public string ErrorPattern { get; set; } = "";
    /// <summary>The most recent real error description in the group.</summary>
    public string? ExampleDescription { get; set; }
    public List<string> Sources { get; set; } = [];
    public int Count { get; set; }
    /// <summary>Messages a receiver holds right now; group actions skip them.</summary>
    public int Locked { get; set; }
    /// <summary>When the first and the latest message of the group were dead-lettered.</summary>
    public DateTimeOffset FirstUtc { get; set; }
    public DateTimeOffset LastUtc { get; set; }
    /// <summary>Pass as upTo so that messages failing after you looked are left alone.</summary>
    public long MaxSequenceNumber { get; set; }
    public List<long> SampleSequenceNumbers { get; set; } = [];
}

/// <summary>What a group resend or delete did (with a dry run: would do).</summary>
public sealed class NexusDeadLetterGroupResult
{
    public string Id { get; set; } = "";
    public bool DryRun { get; set; }
    public int Matched { get; set; }
    public int Done { get; set; }
    public int SkippedLocked { get; set; }
    public int Failed { get; set; }
    public string? FirstError { get; set; }
}

/// <summary>One consumer of an entity, as the server sees it (see <see cref="NexusAdminClient.GetConsumersAsync"/>).</summary>
public sealed class NexusConsumer
{
    public string Entity { get; set; } = "";
    /// <summary>"push" (WebSocket subscription, e.g. a processor) or "pull" (HTTP receives).</summary>
    public string Kind { get; set; } = "";
    /// <summary>The access key it uses.</summary>
    public string Key { get; set; } = "";
    /// <summary>The client's <see cref="NexusClientOptions.ClientName"/>, if it sent one.</summary>
    public string? Client { get; set; }
    public string? RemoteIp { get; set; }
    public string Mode { get; set; } = "";
    public int? Prefetch { get; set; }
    /// <summary>Push: messages it holds now (delivered, not yet settled).</summary>
    public int? InFlight { get; set; }
    public bool Sessions { get; set; }
    public string? SessionId { get; set; }
    public DateTimeOffset SinceUtc { get; set; }
    public DateTimeOffset LastActivityUtc { get; set; }
    public long Delivered { get; set; }
    /// <summary>Pull: receive calls waiting for messages now.</summary>
    public int Waiting { get; set; }
}

/// <summary>An entity's waiting messages and how many consumers it has.</summary>
public sealed class NexusEntityConsumers
{
    public string Entity { get; set; } = "";
    public string Kind { get; set; } = "";
    public int Active { get; set; }
    public int Push { get; set; }
    public int Pull { get; set; }
    public int Consumers { get; set; }
}

public sealed class NexusConsumersReport
{
    /// <summary>HTTP receivers count as consumers for this long after their last receive.</summary>
    public double WindowSeconds { get; set; }
    public List<NexusConsumer> Consumers { get; set; } = [];
    public List<NexusEntityConsumers> Entities { get; set; } = [];

    /// <summary>Entities with messages waiting and nobody consuming them.</summary>
    public IEnumerable<NexusEntityConsumers> Unconsumed => Entities.Where(e => e.Active > 0 && e.Consumers == 0);
}
