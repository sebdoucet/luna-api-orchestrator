using LunaApiOrchestrator.Models;

namespace LunaApiOrchestrator.Dtos;

public sealed record OrchestratorInfoDto(
    string RuntimeMode,
    string Version,
    DateTimeOffset StartedAtUtc,
    double UptimeSeconds,
    IReadOnlyList<string> Capabilities,
    IReadOnlyList<ActiveRouteDto> Routes);

public sealed record ActiveRouteDto(
    string RouteId,
    string ClusterId,
    string ModuleId,
    string Prefix,
    int Priority,
    string TargetEndpoint,
    bool Streaming,
    string State,
    string Ownership,
    string HealthPath);

public sealed record ModuleSummaryDto(
    string Id,
    string Name,
    string Version,
    string Description,
    string State,
    string Ownership,
    bool Enabled,
    bool AutoStart,
    int PreferredPort,
    string? Endpoint,
    int? Pid,
    DateTimeOffset? StartedAtUtc,
    double? UptimeSeconds,
    DateTimeOffset? LastHealthCheckUtc,
    bool? LastHealthOk,
    string? LastError,
    int RestartCount,
    string BusLogLevel,
    IReadOnlyList<string> Prefixes,
    bool Streaming,
    IReadOnlyList<string> Capabilities);

public sealed record ModuleDetailDto(
    ModuleSummaryDto Summary,
    ModuleRoutingConfig Routing,
    ModuleHealthConfig Health,
    ModuleBusConfig Bus,
    IReadOnlyList<ModuleSettingField> SettingsSchema,
    IReadOnlyDictionary<string, string> EffectiveEnv,
    IReadOnlyDictionary<string, string> EnvOverrides,
    int? PreferredPortOverride,
    string ManifestPath);

public sealed record PatchModuleConfigRequestDto(
    bool? Enabled,
    bool? AutoStart,
    int? PreferredPortOverride,
    Dictionary<string, string?>? EnvOverrides);

public sealed record ScaleModuleRequestDto(int Replicas);

public sealed record SetLogLevelRequestDto(string MinLevel);

public sealed record BusPeerDto(
    string ConnectionId,
    string PeerId,
    string Kind,
    DateTimeOffset ConnectedAtUtc,
    double UptimeSeconds,
    long MessagesSent,
    long MessagesReceived);
