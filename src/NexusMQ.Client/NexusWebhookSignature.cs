using System.Security.Cryptography;
using System.Text;

namespace NexusMQ.Client;

/// <summary>
/// Signs and checks NexusMQ webhook requests. The header is <c>X-NexusMQ-Signature: t=&lt;unix seconds&gt;,v1=&lt;hex&gt;</c>, where the
/// hex is HMAC-SHA256(secret, "&lt;t&gt;." + body bytes). Check it in the service that receives webhooks:
/// <code>
/// app.MapPost("/hooks/orders", async (HttpRequest req) =>
/// {
///     using var ms = new MemoryStream(); await req.Body.CopyToAsync(ms);
///     if (!NexusWebhookSignature.Verify(secret, req.Headers["X-NexusMQ-Signature"], ms.ToArray())) return Results.Unauthorized();
///     ... // 2xx = done; 4xx = dead-letter; 5xx, 429 or no answer = retried later
///     return Results.Ok();
/// });
/// </code>
/// </summary>
public static class NexusWebhookSignature
{
    public const string Header = "X-NexusMQ-Signature";

    public static string Sign(string secret, ReadOnlySpan<byte> body, DateTimeOffset time)
    {
        var t = time.ToUnixTimeSeconds();
        return $"t={t},v1={Convert.ToHexStringLower(Mac(secret, t, body))}";
    }

    /// <summary>
    /// True when <paramref name="header"/> carries a valid signature of <paramref name="body"/> made with <paramref name="secret"/>
    /// no more than <paramref name="tolerance"/> (default 5 minutes) from now, which stops old requests from being replayed.
    /// </summary>
    public static bool Verify(string secret, string? header, ReadOnlySpan<byte> body, TimeSpan? tolerance = null, DateTimeOffset? now = null)
    {
        if (string.IsNullOrEmpty(header)) return false;
        long? t = null;
        var given = new List<byte[]>();
        foreach (var part in header.Split(','))
        {
            var kv = part.Trim().Split('=', 2);
            if (kv.Length != 2) continue;
            if (kv[0] == "t" && long.TryParse(kv[1], out var v)) t = v;
            else if (kv[0] == "v1")
                try { given.Add(Convert.FromHexString(kv[1])); } catch (FormatException) { }
        }
        if (t is null || given.Count == 0) return false;
        var age = (now ?? DateTimeOffset.UtcNow) - DateTimeOffset.FromUnixTimeSeconds(t.Value);
        if (age.Duration() > (tolerance ?? TimeSpan.FromMinutes(5))) return false;
        var expected = Mac(secret, t.Value, body);
        return given.Any(g => CryptographicOperations.FixedTimeEquals(g, expected));
    }

    private static byte[] Mac(string secret, long t, ReadOnlySpan<byte> body)
    {
        var prefix = Encoding.UTF8.GetBytes($"{t}.");
        var data = new byte[prefix.Length + body.Length];
        prefix.CopyTo(data, 0);
        body.CopyTo(data.AsSpan(prefix.Length));
        return HMACSHA256.HashData(Encoding.UTF8.GetBytes(secret), data);
    }
}
