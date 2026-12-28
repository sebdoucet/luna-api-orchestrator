using Luna.NetCore.Results;
using LunaApiOrchestrator.Models;

namespace LunaApiOrchestrator.Drivers;

public sealed record ModuleStartContext(
    DiscoveredModule Discovered,
    int EffectivePort,
    IReadOnlyDictionary<string, string> EffectiveEnv,
    string DataDirectory,
    string BusWsUrl,
    string? BusModuleSecret = null);

public sealed record ModuleStartResult(
    ModuleOwnership Ownership,
    string Endpoint,
    int? Pid,
    DateTimeOffset StartedAtUtc);

public sealed record ModuleDriverProcessStatus(
    bool IsRunning,
    ModuleOwnership Ownership,
    string? Endpoint,
    int? Pid,
    DateTimeOffset? StartedAtUtc);

public interface IModuleRuntimeDriver : IAsyncDisposable
{
    string Mode { get; }
    bool SupportsScaling { get; }

    event Action<string, int?, string?>? OnProcessExited;

    Task<LunaResult<ModuleStartResult>> StartAsync(ModuleStartContext context, CancellationToken ct = default);
    Task<LunaResult> StopAsync(string moduleId, CancellationToken ct = default);
    Task<LunaResult> ScaleAsync(string moduleId, int replicas, CancellationToken ct = default);
    ModuleDriverProcessStatus? GetStatus(string moduleId);
}
