using System.Text.Json;
using System.Text.RegularExpressions;
using Luna.NetCore.Results;
using LunaApiOrchestrator.Models;
using Microsoft.Extensions.Options;

namespace LunaApiOrchestrator.Repositories;

public sealed partial class FileModuleManifestRepository : IModuleManifestRepository
{
    private const string ReservedPrefix = "/api/orchestrator";

    private static readonly JsonSerializerOptions JsonOpts = new()
    {
        PropertyNameCaseInsensitive = true,
        ReadCommentHandling = JsonCommentHandling.Skip,
        AllowTrailingCommas = true
    };

    private readonly ILogger<FileModuleManifestRepository> _logger;

    public string ModulesDirectory { get; }

    public FileModuleManifestRepository(
        IOptions<OrchestratorHostOptions> options,
        IHostEnvironment env,
        ILogger<FileModuleManifestRepository> logger)
    {
        _logger = logger;
        ModulesDirectory = options.Value.ResolvePath(options.Value.ModulesDir, env.ContentRootPath);
    }

    public async Task<ManifestScanResult> ScanAsync(CancellationToken ct = default)
    {
        var modules = new List<DiscoveredModule>();
        var errors = new List<string>();
        var seenIds = new HashSet<string>(StringComparer.OrdinalIgnoreCase);

        if (!Directory.Exists(ModulesDirectory))
        {
            _logger.LogWarning("Modules directory does not exist: {ModulesDirectory}", ModulesDirectory);
            return new ManifestScanResult(modules, errors);
        }

        foreach (var dir in Directory.GetDirectories(ModulesDirectory).OrderBy(d => d, StringComparer.OrdinalIgnoreCase))
        {
            ct.ThrowIfCancellationRequested();
            var manifestPath = Path.Combine(dir, "manifest.json");
            if (!File.Exists(manifestPath)) continue;

            try
            {
                await using var stream = File.OpenRead(manifestPath);
                var manifest = await JsonSerializer.DeserializeAsync<ModuleManifest>(stream, JsonOpts, ct);
                if (manifest is null)
                {
                    var err = $"Manifest '{manifestPath}' deserialized to null.";
                    errors.Add(err);
                    _logger.LogWarning("{Error}", err);
                    continue;
                }

                var validation = ValidateManifest(manifest, seenIds);
                if (!validation.IsSuccess)
                {
                    var err = $"Manifest '{manifestPath}' rejected: {validation.Error.Value.Message}";
                    errors.Add(err);
                    _logger.LogWarning("{Error}", err);
                    continue;
                }

                manifest.Id = manifest.Id.Trim().ToLowerInvariant();
                seenIds.Add(manifest.Id);
                modules.Add(new DiscoveredModule(manifest, dir, manifestPath));
            }
            catch (Exception ex)
            {
                var err = $"Failed to load manifest '{manifestPath}': {ex.Message}";
                errors.Add(err);
                _logger.LogWarning(ex, "Failed to load manifest {ManifestPath}", manifestPath);
            }
        }

        return new ManifestScanResult(modules, errors);
    }

    public static LunaResult ValidateManifest(ModuleManifest manifest, IReadOnlySet<string>? existingIds = null)
    {
        var id = manifest.Id?.Trim();
        if (string.IsNullOrWhiteSpace(id) || !ManifestRegexes.GetSlugRegex().IsMatch(id))
        {
            return LunaError.Validation($"Invalid module id '{manifest.Id}'. Must match ^[a-z0-9][a-z0-9-]*$.");
        }

        if (existingIds is not null && existingIds.Contains(id))
        {
            return LunaError.Conflict($"Duplicate module id '{id}'.");
        }

        if (string.IsNullOrWhiteSpace(manifest.Name))
        {
            return LunaError.Validation($"Module '{id}' must specify a non-empty name.");
        }

        if (manifest.Routing.Prefixes.Count == 0)
        {
            return LunaError.Validation($"Module '{id}' must declare at least one routing prefix.");
        }

        foreach (var rawPrefix in manifest.Routing.Prefixes)
        {
            var prefix = rawPrefix?.Trim() ?? string.Empty;
            if (!prefix.StartsWith('/'))
            {
                return LunaError.Validation($"Module '{id}' prefix '{rawPrefix}' must start with '/'.");
            }

            var normalized = prefix.TrimEnd('/');
            if (normalized.Equals(ReservedPrefix, StringComparison.OrdinalIgnoreCase)
                || normalized.StartsWith(ReservedPrefix + "/", StringComparison.OrdinalIgnoreCase))
            {
                return LunaError.Validation($"Module '{id}' cannot claim reserved prefix '{rawPrefix}'.");
            }
        }

        if (string.IsNullOrWhiteSpace(manifest.Local.Command))
        {
            return LunaError.Validation($"Module '{id}' must declare local.command.");
        }

        return LunaResult.Success();
    }
}
