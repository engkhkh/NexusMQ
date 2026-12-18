namespace NexusMQ.Client;

/// <summary>Pulls messages from a queue, subscription or dead-letter queue (like <c>ServiceBusReceiver</c>).</summary>
public sealed class NexusReceiver : IMessageSettler
{
    private readonly NexusClient _client;
    private readonly string _encodedPath;

    internal NexusReceiver(NexusClient client, string entityPath, NexusReceiveMode mode)
    {
        _client = client;
        EntityPath = entityPath;
        ReceiveMode = mode;
        _encodedPath = NexusClient.Encode(entityPath);
    }

    public string EntityPath { get; }
    public NexusReceiveMode ReceiveMode { get; }
    internal NexusClient Client => _client;

    Task IMessageSettler.CompleteAsync(NexusReceivedMessage m, CancellationToken ct) => CompleteMessageAsync(m, ct);
    Task IMessageSettler.AbandonAsync(NexusReceivedMessage m, IDictionary<string, string>? p, TimeSpan? retryAfter, CancellationToken ct) =>
        SettleCore(m, "Abandon", null, null, p, ct, retryAfter);
    Task IMessageSettler.DeadLetterAsync(NexusReceivedMessage m, string? r, string? d, CancellationToken ct) => DeadLetterMessageAsync(m, r, d, ct);
    Task IMessageSettler.DeferAsync(NexusReceivedMessage m, CancellationToken ct) => DeferMessageAsync(m, ct);
    Task<DateTimeOffset> IMessageSettler.RenewAsync(NexusReceivedMessage m, CancellationToken ct) => RenewMessageLockAsync(m, ct);

    /// <summary>Receive one message, waiting up to <paramref name="maxWaitTime"/> (default 30 s). Returns null if none arrived.</summary>
    public async Task<NexusReceivedMessage?> ReceiveMessageAsync(TimeSpan? maxWaitTime = null, CancellationToken ct = default) =>
        (await ReceiveMessagesAsync(1, maxWaitTime, ct).ConfigureAwait(false)).FirstOrDefault();

    /// <summary>Long-poll for up to <paramref name="maxMessages"/> messages.</summary>
    public Task<List<NexusReceivedMessage>> ReceiveMessagesAsync(int maxMessages, TimeSpan? maxWaitTime = null, CancellationToken ct = default)
    {
        var wait = (int)Math.Ceiling((maxWaitTime ?? TimeSpan.FromSeconds(30)).TotalSeconds);
        return _client.SendAsync<List<NexusReceivedMessage>>(HttpMethod.Post,
            $"api/receive/{_encodedPath}?max={maxMessages}&wait={wait}&mode={ReceiveMode}", null, ct);
    }

    /// <summary>Browse messages without locking them.</summary>
    public Task<List<NexusReceivedMessage>> PeekMessagesAsync(int maxMessages = 50, long fromSequenceNumber = 0, CancellationToken ct = default) =>
        _client.SendAsync<List<NexusReceivedMessage>>(HttpMethod.Get,
            NexusClient.WithQuery($"api/peek/{_encodedPath}?max={maxMessages}&from={fromSequenceNumber}", _client.StaleQuery), null, ct);

    /// <summary>
    /// Find messages with a SQL filter, without locking or removing them (like peek): the subscriptions' language over
    /// application properties, plus <c>sys.DeliveryCount</c>, <c>sys.State</c>, <c>sys.EnqueuedTimeUtc</c>, <c>sys.DeadLetterReason</c>,
    /// <c>sys.Size</c>, <c>sys.Body</c> and the other system properties. Example: <c>customerId = 'C-17' AND sys.DeliveryCount &gt; 1</c>.
    /// One call looks at up to <paramref name="scanLimit"/> messages; continue from <see cref="NexusSearchResult.NextFromSequence"/>
    /// (or use <see cref="SearchAllMessagesAsync"/>). For dead letters, create the receiver for "entity/$deadletter". Needs Listen.
    /// </summary>
    public Task<NexusSearchResult> SearchMessagesAsync(string filter, int maxMessages = 100, long fromSequenceNumber = 0,
        int scanLimit = 100_000, CancellationToken ct = default) =>
        _client.SendAsync<NexusSearchResult>(HttpMethod.Get, NexusClient.WithQuery(
            $"api/search/{_encodedPath}?filter={Uri.EscapeDataString(filter)}&max={maxMessages}&from={fromSequenceNumber}&scanLimit={scanLimit}",
            _client.StaleQuery), null, ct);

    /// <summary>Every message that matches <paramref name="filter"/>, searching the whole entity page by page.</summary>
    public async IAsyncEnumerable<NexusReceivedMessage> SearchAllMessagesAsync(string filter,
        [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken ct = default)
    {
        long? from = 0;
        while (from is { } f)
        {
            var page = await SearchMessagesAsync(filter, 1000, f, ct: ct).ConfigureAwait(false);
            foreach (var m in page.Messages) yield return m;
            from = page.NextFromSequence;
        }
    }

    public Task<List<NexusReceivedMessage>> ReceiveDeferredMessagesAsync(IEnumerable<long> sequenceNumbers, CancellationToken ct = default) =>
        _client.SendAsync<List<NexusReceivedMessage>>(HttpMethod.Post, $"api/deferred/{_encodedPath}", sequenceNumbers.ToList(), ct);

    /// <summary>Acknowledge and remove the message.</summary>
    public Task CompleteMessageAsync(NexusReceivedMessage message, CancellationToken ct = default) =>
        Settle(message, "Complete", null, null, null, ct);

    /// <summary>Release the lock so the message is redelivered (counts towards MaxDeliveryCount).</summary>
    public Task AbandonMessageAsync(NexusReceivedMessage message, IDictionary<string, string>? propertiesToModify = null, CancellationToken ct = default) =>
        Settle(message, "Abandon", null, null, propertiesToModify, ct);

    /// <summary>
    /// Release the lock, but deliver the message again only after <paramref name="retryAfter"/> (instead of the entity's
    /// RetryDelay), e.g. when a downstream service said "try again in 30 seconds". Up to 7 days; not for session entities.
    /// Counts towards MaxDeliveryCount like any abandon.
    /// </summary>
    public async Task AbandonMessageAsync(NexusReceivedMessage message, TimeSpan retryAfter, IDictionary<string, string>? propertiesToModify = null, CancellationToken ct = default) =>
        await SettleCore(message, "Abandon", null, null, propertiesToModify, ct, retryAfter).ConfigureAwait(false);

    public Task DeadLetterMessageAsync(NexusReceivedMessage message, string? reason = null, string? description = null, CancellationToken ct = default) =>
        Settle(message, "DeadLetter", reason, description, null, ct);

    /// <summary>Set aside; retrieve later with <see cref="ReceiveDeferredMessagesAsync"/> using the sequence number.</summary>
    public Task DeferMessageAsync(NexusReceivedMessage message, CancellationToken ct = default) =>
        Settle(message, "Defer", null, null, null, ct);

    public async Task<DateTimeOffset> RenewMessageLockAsync(NexusReceivedMessage message, CancellationToken ct = default)
    {
        var r = await SettleCore(message, "Renew", null, null, null, ct).ConfigureAwait(false);
        message.LockedUntilUtc = r.LockedUntilUtc;
        return r.LockedUntilUtc ?? DateTimeOffset.UtcNow;
    }

    private async Task Settle(NexusReceivedMessage m, string action, string? reason, string? description,
        IDictionary<string, string>? props, CancellationToken ct) =>
        await SettleCore(m, action, reason, description, props, ct).ConfigureAwait(false);

    private sealed class SettleResponse
    {
        public DateTimeOffset? LockedUntilUtc { get; set; }
        public long? SequenceNumber { get; set; }
    }

    private Task<SettleResponse> SettleCore(NexusReceivedMessage m, string action, string? reason, string? description,
        IDictionary<string, string>? props, CancellationToken ct, TimeSpan? retryAfter = null)
    {
        if (m.LockToken is null)
            throw new InvalidOperationException("This message has no lock token (it was received in ReceiveAndDelete mode or peeked).");
        return _client.SendAsync<SettleResponse>(HttpMethod.Post, $"api/settle/{_encodedPath}", new
        {
            LockToken = m.LockToken.Value,
            Action = action,
            Reason = reason,
            Description = description,
            Properties = props,
            RetryAfterMs = retryAfter is { } r ? (long?)Math.Round(r.TotalMilliseconds) : null
        }, ct);
    }
}
