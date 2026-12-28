namespace LunaApiOrchestrator.Models;

public enum ModuleLifecycleState
{
    Discovered,
    Stopped,
    Starting,
    Healthy,
    Degraded,
    Stopping,
    Failed,
    Disabled
}

public enum ModuleOwnership
{
    None,
    Managed
}

public sealed record ModuleOverrideRecord(
    string ModuleId,
    bool? Enabled,
    bool? AutoStart,
    int? PreferredPortOverride,
    IReadOnlyDictionary<string, string> EnvOverrides,
    DateTimeOffset UpdatedAtUtc);

public sealed record ModuleRuntimeSnapshot(
    DiscoveredModule Discovered,
    ModuleOverrideRecord? Overrides,
    ModuleLifecycleState State,
    ModuleOwnership Ownership,
    string? Endpoint,
    int? Pid,
    DateTimeOffset? StartedAtUtc,
    DateTimeOffset? LastHealthCheckUtc,
    bool? LastHealthOk,
    string? LastError,
    int RestartCount,
    int ConsecutiveFailures,
    string BusLogLevel,
    IReadOnlyDictionary<string, string> EffectiveEnv)
{
    public string Id => Discovered.Manifest.Id;
    public bool EffectiveEnabled => Overrides?.Enabled ?? true;
    public bool EffectiveAutoStart => Overrides?.AutoStart ?? Discovered.Manifest.AutoStart;
    public int EffectivePort => Overrides?.PreferredPortOverride is > 0
        ? Overrides.PreferredPortOverride.Value
        : Discovered.Manifest.Local.PreferredPort;
}
