using LunaApiOrchestrator.Models;

namespace LunaApiOrchestrator.Repositories;

public sealed record ManifestScanResult(
    IReadOnlyList<DiscoveredModule> Modules,
    IReadOnlyList<string> Errors);

public interface IModuleManifestRepository
{
    string ModulesDirectory { get; }
    Task<ManifestScanResult> ScanAsync(CancellationToken ct = default);
}
