using System.Text.RegularExpressions;

namespace NexusMQ.Tests;

/// <summary>
/// The dashboard's Arabic version: every text the page shows through t('...') or in its static markup has an Arabic entry,
/// so an edit that adds English text without a translation fails here instead of showing English in the Arabic page.
/// </summary>
public class DashboardTranslationTests
{
    private static string Page()
    {
        using var s = typeof(NexusMQ.AspNetCore.NexusBrokerExtensions).Assembly.GetManifestResourceStream("NexusMQ.Dashboard.index.html")!;
        return new StreamReader(s).ReadToEnd();
    }

    private static string Unescape(string s) => s.Replace("\\'", "'").Replace("\\n", "\n");

    private static HashSet<string> ArabicKeys(string page)
    {
        var start = page.IndexOf("const AR = {", StringComparison.Ordinal);
        var end = page.IndexOf("function t(s", start, StringComparison.Ordinal);
        Assert.True(start > 0 && end > start, "the AR dictionary was not found");
        return Regex.Matches(page[start..end], @"'((?:[^'\\]|\\.)*)':\s*'").Select(m => Unescape(m.Groups[1].Value)).ToHashSet();
    }

    [Fact]
    public void Every_translated_call_has_an_arabic_entry()
    {
        var page = Page();
        var keys = ArabicKeys(page);
        var calls = Regex.Matches(page, @"\bt\('((?:[^'\\]|\\.)*)'").Select(m => Unescape(m.Groups[1].Value)).Distinct().ToList();
        Assert.True(calls.Count > 80, $"only {calls.Count} t('...') calls found");
        Assert.Empty(calls.Where(c => !keys.Contains(c)));
    }

    [Fact]
    public void Every_static_text_has_an_arabic_entry()
    {
        var page = Page();
        var keys = ArabicKeys(page);
        var bodyStart = page.IndexOf("<body>", StringComparison.Ordinal);
        var body = page[bodyStart..page.IndexOf("<script>", bodyStart, StringComparison.Ordinal)];
        string[] untranslated = ["NexusMQ", "Direct", "Fanout", "Topic", "Headers", "{\"hello\":\"world\"}"]; // names and sample data
        var texts = Regex.Matches(body, ">([^<>]+)<")
            .Select(m => Regex.Replace(m.Groups[1].Value, @"\s+", " ").Trim().Replace("&amp;", "&"))
            .Where(t => t.Length > 0 && !Regex.IsMatch(t, @"^[#\d\s.,·:/()–-]*$") && !untranslated.Contains(t))
            .Distinct().ToList();
        Assert.True(texts.Count > 60, $"only {texts.Count} texts found");
        Assert.Empty(texts.Where(t => !keys.Contains(t)));

        var titles = Regex.Matches(body, "title=\"([^\"]+)\"").Select(m => m.Groups[1].Value).ToList();
        Assert.Empty(titles.Where(t => !keys.Contains(t)));
    }

    [Fact]
    public void The_page_switches_direction_and_language()
    {
        var page = Page();
        Assert.Contains("document.documentElement.dir = lang === 'ar' ? 'rtl' : 'ltr'", page);
        Assert.Contains("switchLang()", page);
        Assert.Contains("ar-u-ca-gregory-nu-latn", page); // Gregorian dates, Western digits
        // Each duration helper is defined once (three functions named ago() used to shadow each other).
        Assert.Single(Regex.Matches(page, @"function agoMs\("));
        Assert.DoesNotMatch(@"function ago\(", page);
    }
}
