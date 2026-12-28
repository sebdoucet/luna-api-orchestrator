using LunaApiOrchestrator.Dtos;
using LunaApiOrchestrator.Models;

namespace LunaApiOrchestrator.Extensions;

public static class OrchestratorMappingExtensions
{
    public static ModuleSummaryDto ToSummaryDto(this ModuleRuntimeSnapshot snap)
    {
        var manifest = snap.Discovered.Manifest;
        double? uptime = snap.StartedAtUtc is not null
            ? Math.Max(0, (DateTimeOffset.UtcNow - snap.StartedAtUtc.Value).TotalSeconds)
            : null;

        return new ModuleSummaryDto(
            Id: manifest.Id,
            Name: manifest.Name,
            Version: manifest.Version,
            Description: manifest.Description,
            State: snap.State.ToString(),
            Ownership: snap.Ownership.ToString().ToLowerInvariant(),
            Enabled: snap.EffectiveEnabled,
            AutoStart: snap.EffectiveAutoStart,
            PreferredPort: snap.EffectivePort,
            Endpoint: snap.Endpoint,
            Pid: snap.Pid,
            StartedAtUtc: snap.StartedAtUtc,
            UptimeSeconds: uptime,
            LastHealthCheckUtc: snap.LastHealthCheckUtc,
            LastHealthOk: snap.LastHealthOk,
            LastError: snap.LastError,
            RestartCount: snap.RestartCount,
            BusLogLevel: snap.BusLogLevel,
            Prefixes: manifest.Routing.Prefixes,
            Streaming: manifest.Routing.Streaming,
            Capabilities: manifest.Capabilities);
    }

    public static ModuleDetailDto ToDetailDto(this ModuleRuntimeSnapshot snap)
    {
        var manifest = snap.Discovered.Manifest;
        return new ModuleDetailDto(
            Summary: snap.ToSummaryDto(),
            Routing: manifest.Routing,
            Health: manifest.Health,
            Bus: manifest.Bus,
            SettingsSchema: manifest.SettingsSchema,
            EffectiveEnv: snap.EffectiveEnv,
            EnvOverrides: snap.Overrides?.EnvOverrides ?? new Dictionary<string, string>(),
            PreferredPortOverride: snap.Overrides?.PreferredPortOverride,
            ManifestPath: snap.Discovered.ManifestPath);
    }

    public static BusPeerDto ToDto(this BusPeerInfo peer) => new(
        ConnectionId: peer.ConnectionId,
        PeerId: peer.PeerId,
        Kind: peer.Kind,
        ConnectedAtUtc: peer.ConnectedAtUtc,
        UptimeSeconds: Math.Max(0, (DateTimeOffset.UtcNow - peer.ConnectedAtUtc).TotalSeconds),
        MessagesSent: peer.MessagesSent,
        MessagesReceived: peer.MessagesReceived);
}
