using LunaApiOrchestrator.Models;

namespace LunaApiOrchestrator.Repositories;

public interface IOrchestratorStateRepository
{
    Task<IReadOnlyDictionary<string, ModuleOverrideRecord>> ListAllAsync(CancellationToken ct = default);
    Task<ModuleOverrideRecord?> GetAsync(string moduleId, CancellationToken ct = default);
    Task<ModuleOverrideRecord> UpsertAsync(ModuleOverrideRecord record, CancellationToken ct = default);
    Task DeleteAsync(string moduleId, CancellationToken ct = default);
}
