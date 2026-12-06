using System.IO.Compression;
using System.Text;
using System.Text.Json;

namespace NexusMQ.Client;

/// <summary>What a backup holds (from <see cref="NexusAdminClient.BackupAsync"/> or <see cref="NexusBackups.Inspect"/>).</summary>
public sealed class NexusBackupSummary
{
    public DateTimeOffset CreatedUtc { get; init; }
    public string? ServerVersion { get; init; }
    /// <summary>Cluster member it was taken from (null outside a cluster).</summary>
    public string? NodeId { get; init; }
    public string Role { get; init; } = "";
    /// <summary>Raft log index or replication position it is at.</summary>
    public long Position { get; init; }
    /// <summary>Taken from a follower: how long it had not heard from the leader (how old its copy could be).</summary>
    public long? LeaderContactMs { get; init; }
    public int Queues { get; init; }
    public int Topics { get; init; }
    public int Subscriptions { get; init; }
    public int Exchanges { get; init; }
    public int Bindings { get; init; }
    /// <summary>Messages, dead letters not included.</summary>
    public long Messages { get; init; }
    public long DeadLetters { get; init; }
    public long SessionStates { get; init; }
    public int Keys { get; init; }
    /// <summary>Size of the backup file (gzipped).</summary>
    public long Bytes { get; init; }

    public override string ToString() =>
        $"{Queues} queue(s), {Topics} topic(s) with {Subscriptions} subscription(s), {Exchanges} exchange(s), {Bindings} binding(s), " +
        $"{Messages:N0} message(s), {DeadLetters:N0} dead letter(s), {SessionStates:N0} session state(s), {Keys} runtime key(s)";
}

/// <summary>What <see cref="NexusAdminClient.RestoreAsync"/> did (or, with dryRun, would do).</summary>
public sealed class NexusRestoreResult
{
    public required NexusBackupSummary Backup { get; init; }
    /// <summary>Messages added per entity path.</summary>
    public Dictionary<string, int> Restored { get; } = new();
    public int KeysAdded { get; set; }
    /// <summary>Keys left alone because one with that name already exists on the target.</summary>
    public int KeysSkipped { get; set; }
    public bool DryRun { get; init; }
}

/// <summary>Reading and writing backup files (gzipped JSON, <c>.json.gz</c>).</summary>
public static class NexusBackups
{
    /// <summary>Messages per restore request at most (also kept under about 4 MB per request).</summary>
    public const int BatchSize = 500;
    private const int BatchBytes = 4 * 1024 * 1024;
    internal const string DeadLetterSuffix = "/$deadletter";
    internal const string SessionStateSuffix = "/$sessionstate";

    /// <summary>A file name like <c>nexusmq-backup-20261206-091500.json.gz</c> (local time).</summary>
    public static string DefaultFileName() => $"nexusmq-backup-{DateTime.Now:yyyyMMdd-HHmmss}.json.gz";

    /// <summary>Read a backup file (gzipped or plain JSON) and check it is one.</summary>
    public static JsonDocument Read(Stream source)
    {
        var buffered = new MemoryStream();
        source.CopyTo(buffered);
        buffered.Position = 0;
        var gzip = buffered.Length >= 2 && buffered.GetBuffer()[0] == 0x1f && buffered.GetBuffer()[1] == 0x8b;
        using var input = gzip ? (Stream)new GZipStream(buffered, CompressionMode.Decompress) : buffered;
        JsonDocument doc;
        try { doc = JsonDocument.Parse(input); }
        catch (Exception ex) when (ex is JsonException or InvalidDataException)
        {
            throw new InvalidDataException("This is not a NexusMQ backup (not JSON, or the file is damaged): " + ex.Message, ex);
        }
        var root = doc.RootElement;
        if (root.ValueKind != JsonValueKind.Object || Str(root, "format") != "nexusmq-backup")
        {
            doc.Dispose();
            throw new InvalidDataException("This is not a NexusMQ backup (format is not \"nexusmq-backup\").");
        }
        if (root.TryGetProperty("formatVersion", out var v) && v.GetInt32() > 1)
        {
            doc.Dispose();
            throw new InvalidDataException($"This backup was written in format {v.GetInt32()} by a newer NexusMQ; update this tool.");
        }
        return doc;
    }

    /// <summary>What a backup file holds, without restoring anything.</summary>
    public static NexusBackupSummary Inspect(Stream source)
    {
        var bytes = source.CanSeek ? source.Length - source.Position : 0;
        using var doc = Read(source);
        return Summarize(doc.RootElement, bytes);
    }

    internal static NexusBackupSummary Summarize(JsonElement root, long bytes)
    {
        var topo = root.TryGetProperty("topology", out var t) ? t : default;
        int Count(string name) => topo.ValueKind == JsonValueKind.Object && topo.TryGetProperty(name, out var a) && a.ValueKind == JsonValueKind.Array ? a.GetArrayLength() : 0;
        long messages = 0, dead = 0, states = 0;
        foreach (var (path, list) in Entities(root))
        {
            var n = list.GetArrayLength();
            if (path.EndsWith(SessionStateSuffix, StringComparison.OrdinalIgnoreCase)) states += n;
            else if (path.EndsWith(DeadLetterSuffix, StringComparison.OrdinalIgnoreCase)) dead += n;
            else messages += n;
        }
        var subs = topo.ValueKind == JsonValueKind.Object && topo.TryGetProperty("topics", out var ts) && ts.ValueKind == JsonValueKind.Array
            ? ts.EnumerateArray().Sum(x => x.TryGetProperty("subscriptions", out var s) && s.ValueKind == JsonValueKind.Array ? s.GetArrayLength() : 0) : 0;
        var keys = Str(root, "keys") is { Length: > 0 } k ? JsonDocument.Parse(k).RootElement.GetArrayLength() : 0;
        return new NexusBackupSummary
        {
            CreatedUtc = root.TryGetProperty("createdUtc", out var c) && c.ValueKind == JsonValueKind.String ? c.GetDateTimeOffset() : default,
            ServerVersion = Str(root, "serverVersion"),
            NodeId = Str(root, "nodeId"),
            Role = Str(root, "role") ?? "",
            Position = root.TryGetProperty("position", out var p) && p.ValueKind == JsonValueKind.Number ? p.GetInt64() : 0,
            LeaderContactMs = root.TryGetProperty("leaderContactMs", out var l) && l.ValueKind == JsonValueKind.Number ? l.GetInt64() : null,
            Queues = Count("queues"), Topics = Count("topics"), Subscriptions = subs, Exchanges = Count("exchanges"), Bindings = Count("bindings"),
            Messages = messages, DeadLetters = dead, SessionStates = states, Keys = keys, Bytes = bytes
        };
    }

    /// <summary>Entity paths with messages, the entity itself before its dead letters and session state.</summary>
    internal static IEnumerable<(string Path, JsonElement Messages)> Entities(JsonElement root) =>
        root.TryGetProperty("entities", out var e) && e.ValueKind == JsonValueKind.Object
            ? e.EnumerateObject().Where(p => p.Value.ValueKind == JsonValueKind.Array && p.Value.GetArrayLength() > 0)
                .Select(p => (p.Name, p.Value))
                .OrderBy(x => x.Name.EndsWith(SessionStateSuffix, StringComparison.OrdinalIgnoreCase) ? 2 : x.Name.EndsWith(DeadLetterSuffix, StringComparison.OrdinalIgnoreCase) ? 1 : 0)
                .ThenBy(x => x.Name, StringComparer.Ordinal)
            : [];

    /// <summary>Split an entity's messages into JSON arrays of at most <see cref="BatchSize"/> messages and about 4 MB.</summary>
    internal static IEnumerable<string> Batches(JsonElement messages)
    {
        var sb = new StringBuilder("[");
        var n = 0;
        foreach (var m in messages.EnumerateArray())
        {
            var raw = m.GetRawText();
            if (n > 0 && (n >= BatchSize || sb.Length + raw.Length > BatchBytes))
            {
                yield return sb.Append(']').ToString();
                sb.Clear().Append('[');
                n = 0;
            }
            if (n > 0) sb.Append(',');
            sb.Append(raw);
            n++;
        }
        if (n > 0) yield return sb.Append(']').ToString();
    }

    internal static string? Str(JsonElement e, string name) =>
        e.TryGetProperty(name, out var v) && v.ValueKind == JsonValueKind.String ? v.GetString() : null;
}
