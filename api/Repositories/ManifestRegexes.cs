using System.Text.RegularExpressions;

namespace LunaApiOrchestrator.Repositories;

internal static partial class ManifestRegexes
{
    [GeneratedRegex("^[a-z0-9][a-z0-9-]*$", RegexOptions.IgnoreCase | RegexOptions.CultureInvariant)]
    public static partial Regex GetSlugRegex();
}
