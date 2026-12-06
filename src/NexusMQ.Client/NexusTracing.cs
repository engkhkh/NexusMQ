using System.Diagnostics;

namespace NexusMQ.Client;

/// <summary>
/// Distributed tracing (W3C Trace Context, OpenTelemetry). A send carries the current trace on every message (application
/// property <c>traceparent</c>, plus <c>tracestate</c>), and processors run each handler in a <c>process {entity}</c> activity
/// that continues that trace, so one trace shows the request that sent a message, the server and the handler that processed it.
/// Activities come from <see cref="ActivitySource"/> <c>"NexusMQ.Client"</c>: with the OpenTelemetry SDK add
/// <c>.AddSource("NexusMQ.Client")</c>. Nothing is recorded unless something listens; the context is passed on either way.
/// </summary>
public static class NexusTracing
{
    public const string ClientSourceName = "NexusMQ.Client";
    public const string ServerSourceName = "NexusMQ.Server";
    /// <summary>Application property holding the W3C <c>traceparent</c> of the code that sent the message.</summary>
    public const string TraceParentProperty = "traceparent";
    public const string TraceStateProperty = "tracestate";
    /// <summary>Azure Service Bus' name for the same thing; read when there is no <c>traceparent</c>.</summary>
    public const string DiagnosticIdProperty = "Diagnostic-Id";

    internal static readonly ActivitySource Source = new(ClientSourceName,
        typeof(NexusTracing).Assembly.GetName().Version?.ToString(3));

    /// <summary>Starts the <c>send {entity}</c> activity (null when nobody listens).</summary>
    internal static Activity? StartSend(string entity, IReadOnlyList<NexusMessage> messages)
    {
        var a = Source.StartActivity($"send {entity}", ActivityKind.Producer);
        if (a is null) return null;
        a.SetTag("messaging.system", "nexusmq");
        a.SetTag("messaging.operation.type", "send");
        a.SetTag("messaging.destination.name", entity);
        if (messages.Count == 1) a.SetTag("messaging.message.id", messages[0].MessageId);
        else a.SetTag("messaging.batch.message_count", messages.Count);
        return a;
    }

    /// <summary>
    /// The application properties to send for <paramref name="m"/>: its own, plus the current trace context unless it already
    /// carries one (a message forwarded on keeps the trace it started in). The message itself is not changed.
    /// </summary>
    internal static Dictionary<string, string>? PropertiesWithTrace(NexusMessage m)
    {
        var current = Activity.Current;
        if (current is null || current.IdFormat != ActivityIdFormat.W3C || m.ApplicationProperties.ContainsKey(TraceParentProperty))
            return m.ApplicationProperties.Count > 0 ? m.ApplicationProperties : null;
        var props = new Dictionary<string, string>(m.ApplicationProperties) { [TraceParentProperty] = current.Id! };
        if (!string.IsNullOrEmpty(current.TraceStateString)) props[TraceStateProperty] = current.TraceStateString;
        return props;
    }

    /// <summary>The trace context a message was sent in (<c>traceparent</c>, or Azure's <c>Diagnostic-Id</c>).</summary>
    public static bool TryGetTraceContext(NexusReceivedMessage message, out ActivityContext context) =>
        TryGetTraceContext(message.ApplicationProperties, out context);

    internal static bool TryGetTraceContext(IReadOnlyDictionary<string, string> properties, out ActivityContext context)
    {
        context = default;
        var parent = properties.GetValueOrDefault(TraceParentProperty) ?? properties.GetValueOrDefault(DiagnosticIdProperty);
        return parent is not null && ActivityContext.TryParse(parent, properties.GetValueOrDefault(TraceStateProperty), isRemote: true, out context);
    }

    /// <summary>
    /// Start a <c>process {entity}</c> activity for a message you received yourself (processors do this for you); dispose it when
    /// done. It continues the sender's trace. Null when nobody listens.
    /// </summary>
    public static Activity? StartProcessActivity(NexusReceivedMessage message, string entityPath)
    {
        if (!Source.HasListeners()) return null;
        var a = TryGetTraceContext(message, out var parent)
            ? Source.StartActivity($"process {entityPath}", ActivityKind.Consumer, parent)
            : Source.StartActivity($"process {entityPath}", ActivityKind.Consumer);
        if (a is null) return null;
        a.SetTag("messaging.system", "nexusmq");
        a.SetTag("messaging.operation.type", "process");
        a.SetTag("messaging.destination.name", entityPath);
        a.SetTag("messaging.message.id", message.MessageId);
        if (message.CorrelationId is not null) a.SetTag("messaging.message.conversation_id", message.CorrelationId);
        a.SetTag("messaging.nexusmq.sequence_number", message.SequenceNumber);
        a.SetTag("messaging.nexusmq.delivery_count", message.DeliveryCount);
        if (message.SessionId is not null) a.SetTag("messaging.nexusmq.session_id", message.SessionId);
        return a;
    }

    internal static void Failed(Activity? a, Exception ex)
    {
        if (a is null) return;
        a.SetStatus(ActivityStatusCode.Error, ex.Message);
        a.AddException(ex);
    }
}
