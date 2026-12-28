using Luna.NetCore.Results;

namespace LunaApiOrchestrator.Services;

/// <summary>
/// Rebuilds and re-stages a managed module binary in local development mode.
/// </summary>
public interface IModuleRebuilder
{
    bool IsAvailable { get; }

    Task<LunaResult> RebuildAsync(string moduleId, string runtimeRoot, CancellationToken ct = default);
}
