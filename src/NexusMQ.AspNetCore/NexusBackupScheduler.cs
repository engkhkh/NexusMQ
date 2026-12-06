using System.Globalization;
using System.IO.Compression;
using System.Text;
using System.Text.Json;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using NexusMQ.Core.Cluster;

namespace NexusMQ.AspNetCore;

/// <summary>Scheduled backups (<c>NexusMQ:Backup</c>). Off unless <see cref="Every"/> is set.</summary>
public sealed class NexusBackupOptions
{
    /// <summary>How often to take a backup, e.g. "06:00:00" (6 hours) or "1.00:00:00" (a day). Null: no scheduled backups.</summary>
    public TimeSpan? Every { get; set; }
    /// <summary>Where to write them. Relative paths are under the data folder. Default: "backups" in the data folder.</summary>
    public string Folder { get; set; } = "backups";
    /// <summary>How many of this server's backups to keep (the oldest are deleted). Default 7.</summary>
    public int Keep { get; set; } = 7;
    /// <summary>
    /// Leave backups to the other servers when they have a copy (default true): a cluster leader skips while it reaches another
    /// voter, and a primary skips while a standby is connected, so backups never load the server clients use. Each follower
    /// (or the standby) keeps its own backups on its own disk.
    /// </summary>
    public bool SkipWhereClientsAre { get; set; } = true;
}

/// <summary>What the scheduler has done (<c>GET {api}/backup/status</c>).</summary>
public sealed class NexusBackupSchedulerStatus
{
    public bool Enabled { get; init; }
    public double? EverySeconds { get; init; }
    public string? Folder { get; init; }
    public int Keep { get; init; }
    public DateTimeOffset? LastSuccessUtc { get; init; }
    public string? LastFile { get; init; }
    public long? LastBytes { get; init; }
    public long? LastDurationMs { get; init; }
    public DateTimeOffset? LastFailureUtc { get; init; }
    public string? LastError { get; init; }
    /// <summary>Why the last due backup was not taken here (e.g. this server is the leader and a follower takes them).</summary>
    public string? Skipped { get; init; }
    public DateTimeOffset? NextDueUtc { get; init; }
    public long Failures { get; init; }
    /// <summary>This server's backup files, newest first.</summary>
    public List<NexusBackupFileEntry> Files { get; init; } = [];
}

public sealed record NexusBackupFileEntry(string Name, long Bytes, DateTimeOffset CreatedUtc);

/// <summary>
/// Takes a backup every <see cref="NexusBackupOptions.Every"/> into a folder on this server and keeps the newest
/// <see cref="NexusBackupOptions.Keep"/>. Uses the same export as <c>GET {api}/backup</c> (a cluster member's committed state, a
/// standby's copy, otherwise the broker), written as gzipped JSON to a temporary name and renamed when complete. The schedule
/// follows the newest file already in the folder, so a restart does not take an extra backup.
/// </summary>
public sealed class NexusBackupScheduler : BackgroundService
{
    private readonly NexusNode _node;
    private readonly NexusBackupOptions _opts;
    private readonly JsonSerializerOptions _json;
    private readonly ILogger<NexusBackupScheduler> _log;
    private readonly TimeProvider _time;
    private readonly SemaphoreSlim _running = new(1, 1);
    private readonly object _gate = new();
    private DateTimeOffset? _lastSuccess, _lastFailure, _nextDue;
    private string? _lastFile, _lastError, _skipped;
    private long? _lastBytes, _lastDuration;
    private long _failures;

    /// <summary>Folder the backups go to (absolute).</summary>
    public string Folder { get; }

    public NexusBackupScheduler(NexusNode node, IOptions<NexusServerOptions> options, IHostEnvironment? env,
        IOptions<Microsoft.AspNetCore.Http.Json.JsonOptions> json, ILogger<NexusBackupScheduler> log, TimeProvider? time = null)
    {
        _node = node;
        _opts = options.Value.Backup;
        _json = json.Value.SerializerOptions;
        _log = log;
        _time = time ?? TimeProvider.System;
        var data = NexusBrokerExtensions.ResolveDataDirectory(env?.ContentRootPath, options.Value.DataDirectory);
        Folder = Path.IsPathRooted(_opts.Folder) ? _opts.Folder : Path.Combine(data, _opts.Folder);
    }

    public bool Enabled => _opts.Every is { } e && e > TimeSpan.Zero;

    private string NodeName => _node.Raft?.Status().NodeId is { Length: > 0 } id ? id : "server";
    private string Prefix => $"nexusmq-backup-{Safe(NodeName)}-";
    private static string Safe(string s) => string.Concat(s.Select(c => char.IsLetterOrDigit(c) || c is '-' or '_' ? c : '_'));

    public NexusBackupSchedulerStatus Status()
    {
        lock (_gate)
            return new NexusBackupSchedulerStatus
            {
                Enabled = Enabled,
                EverySeconds = _opts.Every?.TotalSeconds,
                Folder = Folder,
                Keep = _opts.Keep,
                LastSuccessUtc = _lastSuccess ?? Files().FirstOrDefault()?.CreatedUtc,
                LastFile = _lastFile ?? Files().FirstOrDefault()?.Name,
                LastBytes = _lastBytes,
                LastDurationMs = _lastDuration,
                LastFailureUtc = _lastFailure,
                LastError = _lastError,
                Skipped = _skipped,
                NextDueUtc = Enabled ? _nextDue : null,
                Failures = _failures,
                Files = Files()
            };
    }

    /// <summary>This server's backup files, newest first.</summary>
    public List<NexusBackupFileEntry> Files()
    {
        if (!Directory.Exists(Folder)) return [];
        return [.. new DirectoryInfo(Folder).GetFiles(Prefix + "*.json.gz")
            .Select(f => new NexusBackupFileEntry(f.Name, f.Length, new DateTimeOffset(f.LastWriteTimeUtc, TimeSpan.Zero)))
            .OrderByDescending(f => f.CreatedUtc).ThenByDescending(f => f.Name, StringComparer.Ordinal)];
    }

    /// <summary>Why this server should not take the backup now (null: it should).</summary>
    public string? SkipReason()
    {
        if (!_opts.SkipWhereClientsAre) return null;
        if (_node.Raft is { } raft)
        {
            var st = raft.Status();
            if (st.Role != RaftRole.Leader) return null;
            var others = st.Members.Where(m => m.Id != st.NodeId).ToList();
            return others.Any(m => st.PeerLastContactMs.TryGetValue(m.Id, out var ms) && ms is <= 5000)
                ? "this server is the leader; its followers take the backups" : null;
        }
        return _node.Role == NexusRole.Primary && !_node.Standbys.IsEmpty ? "this server is the primary; its standby takes the backups" : null;
    }

    /// <summary>Take a backup now (also when this server would skip it). Returns the file written.</summary>
    public async Task<NexusBackupFileEntry> RunNowAsync(CancellationToken ct = default)
    {
        await _running.WaitAsync(ct);
        var start = _time.GetTimestamp();
        try
        {
            Directory.CreateDirectory(Folder);
            var backup = await _node.ExportBackupAsync(ct);
            var stamp = backup.CreatedUtc.UtcDateTime.ToString("yyyyMMdd-HHmmss", CultureInfo.InvariantCulture);
            var path = Path.Combine(Folder, $"{Prefix}{stamp}.json.gz");
            for (var n = 2; File.Exists(path); n++) path = Path.Combine(Folder, $"{Prefix}{stamp}-{n}.json.gz");
            var tmp = path + ".partial";
            await using (var file = File.Create(tmp))
            await using (var gzip = new GZipStream(file, CompressionLevel.Optimal))
                await JsonSerializer.SerializeAsync(gzip, backup, _json, ct);
            File.Move(tmp, path);
            var info = new FileInfo(path);
            lock (_gate)
            {
                _lastSuccess = backup.CreatedUtc;
                _lastFile = info.Name;
                _lastBytes = info.Length;
                _lastDuration = (long)_time.GetElapsedTime(start).TotalMilliseconds;
                _lastError = null;
                _skipped = null;
            }
            Prune();
            _log.LogInformation("Backup written: {File} ({Bytes:N0} bytes, {Messages:N0} messages)", info.Name, info.Length,
                backup.Entities.Values.Sum(l => l.Count));
            return new NexusBackupFileEntry(info.Name, info.Length, backup.CreatedUtc);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !ct.IsCancellationRequested)
        {
            lock (_gate)
            {
                _lastFailure = _time.GetUtcNow();
                _lastError = ex.Message;
                _failures++;
            }
            _log.LogError(ex, "Backup failed");
            foreach (var partial in Directory.Exists(Folder) ? Directory.GetFiles(Folder, Prefix + "*.partial") : [])
                try { File.Delete(partial); } catch (IOException) { }
            throw;
        }
        finally { _running.Release(); }
    }

    private void Prune()
    {
        foreach (var old in Files().Skip(Math.Max(1, _opts.Keep)))
            try { File.Delete(Path.Combine(Folder, old.Name)); }
            catch (IOException ex) { _log.LogWarning(ex, "Could not delete old backup {File}", old.Name); }
    }

    protected override async Task ExecuteAsync(CancellationToken stop)
    {
        if (!Enabled) return;
        var every = _opts.Every!.Value;
        var firstDelay = TimeSpan.FromTicks(Math.Min(every.Ticks, TimeSpan.FromSeconds(20).Ticks)); // let a cluster elect first
        var newest = Files().FirstOrDefault()?.CreatedUtc;
        var now = _time.GetUtcNow();
        lock (_gate) _nextDue = newest is { } n && n + every > now + firstDelay ? n + every : now + firstDelay;
        _log.LogInformation("Scheduled backups every {Every} to {Folder} (keeping {Keep}); next at {Next:u}", every, Folder, _opts.Keep, _nextDue);

        while (!stop.IsCancellationRequested)
        {
            DateTimeOffset due;
            lock (_gate) due = _nextDue!.Value;
            var wait = due - _time.GetUtcNow();
            if (wait > TimeSpan.Zero)
            {
                try { await Task.Delay(wait < TimeSpan.FromMinutes(1) ? wait : TimeSpan.FromMinutes(1), _time, stop); }
                catch (OperationCanceledException) { return; }
                continue;
            }
            var retry = TimeSpan.FromTicks(Math.Min(every.Ticks, TimeSpan.FromMinutes(1).Ticks));
            if (SkipReason() is { } reason)
            {
                lock (_gate) { _skipped = reason; _nextDue = _time.GetUtcNow() + retry; } // check again: roles change
                continue;
            }
            try
            {
                await RunNowAsync(stop);
                lock (_gate) _nextDue = _time.GetUtcNow() + every;
            }
            catch (OperationCanceledException) when (stop.IsCancellationRequested) { return; }
            catch (Exception)
            {
                lock (_gate) _nextDue = _time.GetUtcNow() + TimeSpan.FromTicks(Math.Min(every.Ticks, TimeSpan.FromMinutes(5).Ticks));
            }
        }
    }

    /// <summary>Prometheus lines for this server's scheduled backups (nothing when they are off).</summary>
    public string RenderMetrics()
    {
        if (!Enabled) return "";
        var s = Status();
        var sb = new StringBuilder();
        void Gauge(string name, string help, string type, double value)
        {
            sb.Append("# HELP ").Append(name).Append(' ').Append(help).Append('\n');
            sb.Append("# TYPE ").Append(name).Append(' ').Append(type).Append('\n');
            sb.Append(name).Append(' ').Append(value.ToString(CultureInfo.InvariantCulture)).Append('\n');
        }
        Gauge("nexusmq_backup_interval_seconds", "How often this server is set to take a backup.", "gauge", s.EverySeconds ?? 0);
        Gauge("nexusmq_backup_last_success_timestamp_seconds", "When this server last wrote a backup (Unix time, 0 if never).", "gauge",
            s.LastSuccessUtc?.ToUnixTimeSeconds() ?? 0);
        Gauge("nexusmq_backup_last_size_bytes", "Size of the newest backup file.", "gauge", s.LastBytes ?? s.Files.FirstOrDefault()?.Bytes ?? 0);
        Gauge("nexusmq_backup_failures_total", "Scheduled or manual backups that failed on this server.", "counter", s.Failures);
        Gauge("nexusmq_backup_skipping", "1 while this server leaves backups to another server (leader or primary).", "gauge",
            SkipReason() is null ? 0 : 1);
        return sb.ToString();
    }
}
