using System.Collections.Concurrent;
using Luna.NetCore.Observability;
using Luna.NetCore.Results;
using LunaApiOrchestrator.Bus;
using LunaApiOrchestrator.Drivers;
using LunaApiOrchestrator.Dtos;
using LunaApiOrchestrator.Models;
using LunaApiOrchestrator.Proxy;
using LunaApiOrchestrator.Repositories;
using Microsoft.Extensions.Options;

namespace LunaApiOrchestrator.Services;

public sealed class ModuleRegistryService : IDisposable
{
    private const int MaxRapidCrashes = 5;
    private static readonly TimeSpan RapidCrashUptimeThreshold = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan HealthyResetThreshold = TimeSpan.FromSeconds(60);
    private static readonly int[] BackoffSeconds = [1, 2, 4, 8, 16, 30];

    private sealed class ModuleEntry
    {
        public readonly SemaphoreSlim OpLock = new(1, 1);
        public required DiscoveredModule Discovered;
        public ModuleOverrideRecord? Overrides;
        public ModuleLifecycleState State = ModuleLifecycleState.Discovered;
        public ModuleOwnership Ownership = ModuleOwnership.None;
        public string? Endpoint;
        public int? Pid;
        public DateTimeOffset? StartedAtUtc;
        public DateTimeOffset? HealthySinceUtc;
        public DateTimeOffset? LastHealthCheckUtc;
        public bool? LastHealthOk;
        public string? LastError;
        public int RestartCount;
        public int ConsecutiveFailures;
        public int RapidCrashCount;
        public DateTimeOffset? NextAutoRestartAtUtc;
        public bool SuppressAutoRestart;
        public string BusLogLevel = "Information";
        public Dictionary<string, string> EffectiveEnv = new(StringComparer.Ordinal);
    }

    private readonly IModuleManifestRepository _manifestRepo;
    private readonly IOrchestratorStateRepository _stateRepo;
    private readonly IModuleRuntimeDriver _driver;
    private readonly ModuleHealthProber _healthProber;
    private readonly DynamicYarpConfigProvider _yarpProvider;
    private readonly OrchestratorBusHub _busHub;
    private readonly OrchestratorEventBroadcaster _events;
    private readonly IOptions<OrchestratorHostOptions> _options;
    private readonly IHostEnvironment _env;
    private readonly ILogger<ModuleRegistryService> _logger;
    private readonly IModuleRebuilder? _rebuilder;

    private readonly ConcurrentDictionary<string, ModuleEntry> _entries = new(StringComparer.OrdinalIgnoreCase);
    private string? _resolvedBusWsBaseUrl;

    public DateTimeOffset StartedAtUtc { get; } = DateTimeOffset.UtcNow;
    public string RuntimeMode => _options.Value.RuntimeMode;
    public bool SupportsScaling => _driver.SupportsScaling;
    public bool SupportsDevRebuild => _rebuilder?.IsAvailable == true;

    public ModuleRegistryService(
        IModuleManifestRepository manifestRepo,
        IOrchestratorStateRepository stateRepo,
        IModuleRuntimeDriver driver,
        ModuleHealthProber healthProber,
        DynamicYarpConfigProvider yarpProvider,
        OrchestratorBusHub busHub,
        OrchestratorEventBroadcaster events,
        IOptions<OrchestratorHostOptions> options,
        IHostEnvironment env,
        ILogger<ModuleRegistryService> logger,
        IModuleRebuilder? rebuilder = null)
    {
        _manifestRepo = manifestRepo;
        _stateRepo = stateRepo;
        _driver = driver;
        _healthProber = healthProber;
        _yarpProvider = yarpProvider;
        _busHub = busHub;
        _events = events;
        _options = options;
        _env = env;
        _logger = logger;
        _rebuilder = rebuilder;

        _driver.OnProcessExited += HandleDriverProcessExited;
    }

    public void SetResolvedBusWsBaseUrl(string wsBaseUrl) => _resolvedBusWsBaseUrl = wsBaseUrl;

    public async Task<ManifestScanResult> ReloadManifestsAsync(CancellationToken ct = default)
    {
        var scan = await _manifestRepo.ScanAsync(ct);
        var overridesMap = await _stateRepo.ListAllAsync(ct);
        var discoveredIds = new HashSet<string>(StringComparer.OrdinalIgnoreCase);

        foreach (var discovered in scan.Modules)
        {
            var id = discovered.Manifest.Id;
            discoveredIds.Add(id);
            overridesMap.TryGetValue(id, out var ov);

            var entry = _entries.GetOrAdd(id, _ => new ModuleEntry { Discovered = discovered });
            entry.Discovered = discovered;
            entry.Overrides = ov;
            entry.EffectiveEnv = BuildEffectiveEnv(discovered, ov);

            if (entry.State == ModuleLifecycleState.Discovered)
            {
                var enabled = ov?.Enabled ?? true;
                entry.State = enabled ? ModuleLifecycleState.Stopped : ModuleLifecycleState.Disabled;
            }
        }

        // Remove modules whose manifests disappeared (only if not currently running)
        foreach (var existingId in _entries.Keys.ToArray())
        {
            if (!discoveredIds.Contains(existingId) && _entries.TryGetValue(existingId, out var entry))
            {
                if (entry.State is ModuleLifecycleState.Stopped or ModuleLifecycleState.Disabled or ModuleLifecycleState.Failed or ModuleLifecycleState.Discovered)
                {
                    _entries.TryRemove(existingId, out _);
                }
            }
        }

        SyncYarpAndBroadcastRoutes();
        EmitEvent(new OrchestratorEvent("manifests.reloaded", DateTimeOffset.UtcNow, Message: $"Discovered {scan.Modules.Count} module(s)."));
        return scan;
    }

    public IReadOnlyList<ModuleRuntimeSnapshot> ListSnapshots() =>
        _entries.Values
            .OrderBy(e => e.Discovered.Manifest.Id, StringComparer.OrdinalIgnoreCase)
            .Select(ToSnapshot)
            .ToList();

    public ModuleRuntimeSnapshot? GetSnapshot(string moduleId) =>
        _entries.TryGetValue(moduleId.Trim(), out var entry) ? ToSnapshot(entry) : null;

    public ModuleRuntimeSnapshot? FindModuleByRequestPath(string requestPath)
    {
        ModuleRuntimeSnapshot? best = null;
        var bestPriority = int.MinValue;
        var bestLength = -1;

        foreach (var entry in _entries.Values)
        {
            var routing = entry.Discovered.Manifest.Routing;
            foreach (var rawPrefix in routing.Prefixes)
            {
                var prefix = DynamicYarpConfigProvider.NormalizePrefix(rawPrefix);
                if (string.IsNullOrEmpty(prefix)) continue;

                var matches = requestPath.Equals(prefix, StringComparison.OrdinalIgnoreCase)
                    || requestPath.StartsWith(prefix + "/", StringComparison.OrdinalIgnoreCase);

                if (!matches) continue;

                if (routing.Priority > bestPriority || (routing.Priority == bestPriority && prefix.Length > bestLength))
                {
                    bestPriority = routing.Priority;
                    bestLength = prefix.Length;
                    best = ToSnapshot(entry);
                }
            }
        }

        return best;
    }

    public async Task<LunaResult<ModuleRuntimeSnapshot>> StartModuleAsync(string moduleId, CancellationToken ct = default)
    {
        if (!_entries.TryGetValue(moduleId.Trim(), out var entry))
        {
            return LunaError.NotFound($"Module '{moduleId}' not found.");
        }

        await entry.OpLock.WaitAsync(ct);
        try
        {
            var enabled = entry.Overrides?.Enabled ?? true;
            if (!enabled)
            {
                return LunaError.Conflict($"Module '{entry.Discovered.Manifest.Id}' is disabled. Enable it in configuration before starting.");
            }

            if (entry.State is ModuleLifecycleState.Healthy && !string.IsNullOrWhiteSpace(entry.Endpoint))
            {
                return ToSnapshot(entry);
            }

            entry.SuppressAutoRestart = false;
            entry.NextAutoRestartAtUtc = null;
            entry.LastError = null;
            entry.ConsecutiveFailures = 0;
            TransitionState(entry, ModuleLifecycleState.Starting, "Starting module");

            var effectivePort = entry.Overrides?.PreferredPortOverride is > 0
                ? entry.Overrides.PreferredPortOverride.Value
                : entry.Discovered.Manifest.Local.PreferredPort;

            var dataDir = ResolveModuleDataDir(entry.Discovered);
            entry.EffectiveEnv = BuildEffectiveEnv(entry.Discovered, entry.Overrides);

            var busWsUrl = BuildModuleBusWsUrl(entry.Discovered.Manifest.Id);
            var startCtx = new ModuleStartContext(
                entry.Discovered,
                effectivePort,
                entry.EffectiveEnv,
                dataDir,
                busWsUrl,
                _busHub.ModuleSecret);

            var startResult = await _driver.StartAsync(startCtx, ct);
            if (!startResult.IsSuccess)
            {
                entry.LastError = startResult.Error.Value.Message;
                entry.Ownership = ModuleOwnership.None;
                entry.Endpoint = null;
                entry.Pid = null;
                TransitionState(entry, ModuleLifecycleState.Failed, entry.LastError);
                return startResult.Error.Value;
            }

            var started = startResult.Value;
            entry.Ownership = started.Ownership;
            entry.Endpoint = started.Endpoint;
            entry.Pid = started.Pid;
            entry.StartedAtUtc = started.StartedAtUtc;

            // Wait for managed binary to pass health probe within startupTimeoutSeconds
            var startupTimeout = TimeSpan.FromSeconds(Math.Clamp(entry.Discovered.Manifest.Health.StartupTimeoutSeconds, 3, 180));
            var deadline = DateTimeOffset.UtcNow + startupTimeout;
            HealthProbeOutcome? lastProbe = null;

            while (DateTimeOffset.UtcNow < deadline && !ct.IsCancellationRequested)
            {
                var status = _driver.GetStatus(entry.Discovered.Manifest.Id);
                if (status is not { IsRunning: true })
                {
                    entry.LastError = "Module process exited before passing startup health check.";
                    entry.Ownership = ModuleOwnership.None;
                    entry.Endpoint = null;
                    entry.Pid = null;
                    TransitionState(entry, ModuleLifecycleState.Failed, entry.LastError);
                    SyncYarpAndBroadcastRoutes();
                    return LunaError.BadGateway(entry.LastError);
                }

                lastProbe = await _healthProber.ProbeAsync(started.Endpoint, entry.Discovered.Manifest.Health, ct);
                entry.LastHealthCheckUtc = DateTimeOffset.UtcNow;
                entry.LastHealthOk = lastProbe.IsHealthy;

                if (lastProbe.IsHealthy)
                {
                    entry.HealthySinceUtc = DateTimeOffset.UtcNow;
                    entry.ConsecutiveFailures = 0;
                    entry.LastError = null;
                    entry.State = ModuleLifecycleState.Healthy;
                    SyncYarpAndBroadcastRoutes();
                    TransitionState(entry, ModuleLifecycleState.Healthy, $"Healthy at {started.Endpoint}", forceBroadcast: true);
                    return ToSnapshot(entry);
                }

                await Task.Delay(250, ct);
            }

            entry.LastError = lastProbe?.Error ?? $"Startup health probe timed out after {startupTimeout.TotalSeconds:0}s.";
            await _driver.StopAsync(entry.Discovered.Manifest.Id, CancellationToken.None);
            entry.Ownership = ModuleOwnership.None;
            entry.Endpoint = null;
            entry.Pid = null;
            TransitionState(entry, ModuleLifecycleState.Failed, entry.LastError);
            SyncYarpAndBroadcastRoutes();
            return LunaError.BadGateway(entry.LastError);
        }
        finally
        {
            entry.OpLock.Release();
        }
    }

    public async Task<LunaResult<ModuleRuntimeSnapshot>> StopModuleAsync(string moduleId, CancellationToken ct = default)
    {
        if (!_entries.TryGetValue(moduleId.Trim(), out var entry))
        {
            return LunaError.NotFound($"Module '{moduleId}' not found.");
        }

        await entry.OpLock.WaitAsync(ct);
        try
        {
            entry.SuppressAutoRestart = true;
            entry.NextAutoRestartAtUtc = null;
            entry.RapidCrashCount = 0;

            if (entry.State is ModuleLifecycleState.Stopped or ModuleLifecycleState.Disabled)
            {
                return ToSnapshot(entry);
            }

            TransitionState(entry, ModuleLifecycleState.Stopping, "Stopping module");
            SyncYarpAndBroadcastRoutes();

            var stopRes = await _driver.StopAsync(entry.Discovered.Manifest.Id, ct);
            if (!stopRes.IsSuccess)
            {
                return stopRes.Error.Value;
            }

            entry.Ownership = ModuleOwnership.None;
            entry.Endpoint = null;
            entry.Pid = null;
            entry.StartedAtUtc = null;
            entry.HealthySinceUtc = null;
            entry.ConsecutiveFailures = 0;
            entry.LastError = null;

            var enabled = entry.Overrides?.Enabled ?? true;
            TransitionState(entry, enabled ? ModuleLifecycleState.Stopped : ModuleLifecycleState.Disabled, "Module stopped");
            SyncYarpAndBroadcastRoutes();
            return ToSnapshot(entry);
        }
        finally
        {
            entry.OpLock.Release();
        }
    }

    public async Task<LunaResult<ModuleRuntimeSnapshot>> RestartModuleAsync(string moduleId, CancellationToken ct = default)
    {
        if (!_entries.TryGetValue(moduleId.Trim(), out var entry))
        {
            return LunaError.NotFound($"Module '{moduleId}' not found.");
        }

        var stopRes = await StopModuleAsync(moduleId, ct);
        if (!stopRes.IsSuccess) return stopRes;

        entry.RestartCount++;
        return await StartModuleAsync(moduleId, ct);
    }

    public async Task<LunaResult<ModuleRuntimeSnapshot>> RebuildModuleAsync(string moduleId, CancellationToken ct = default)
    {
        if (!SupportsDevRebuild || _rebuilder is null)
        {
            return LunaError.Validation("Dev module rebuild is only available in local development mode.");
        }

        if (!_entries.TryGetValue(moduleId.Trim(), out var entry))
        {
            return LunaError.NotFound($"Module '{moduleId}' not found.");
        }

        var canonicalId = entry.Discovered.Manifest.Id;
        var enabled = entry.Overrides?.Enabled ?? true;
        var runtimeRoot = Path.GetFullPath(Path.Combine(entry.Discovered.ModuleDirectory, "..", ".."));

        EmitEvent(new OrchestratorEvent(
            "module.rebuilding",
            DateTimeOffset.UtcNow,
            canonicalId,
            entry.State.ToString(),
            entry.Ownership.ToString().ToLowerInvariant(),
            $"Rebuilding module '{canonicalId}'..."));

        var stopRes = await StopModuleAsync(canonicalId, ct);
        if (!stopRes.IsSuccess) return stopRes;

        var buildRes = await _rebuilder.RebuildAsync(canonicalId, runtimeRoot, ct);
        if (!buildRes.IsSuccess)
        {
            entry.LastError = buildRes.Error!.Value.Message;
            TransitionState(entry, ModuleLifecycleState.Failed, entry.LastError, forceBroadcast: true);
            return buildRes.Error.Value;
        }

        await ReloadManifestsAsync(ct);

        EmitEvent(new OrchestratorEvent(
            "module.rebuilt",
            DateTimeOffset.UtcNow,
            canonicalId,
            entry.State.ToString(),
            entry.Ownership.ToString().ToLowerInvariant(),
            $"Rebuilt module '{canonicalId}'."));

        if (!enabled)
        {
            return ToSnapshot(entry);
        }

        entry.RestartCount++;
        return await StartModuleAsync(canonicalId, ct);
    }

    public async Task<LunaResult<ModuleRuntimeSnapshot>> ScaleModuleAsync(string moduleId, int replicas, CancellationToken ct = default)
    {
        if (!_entries.TryGetValue(moduleId.Trim(), out var entry))
        {
            return LunaError.NotFound($"Module '{moduleId}' not found.");
        }

        if (replicas < 0)
        {
            return LunaError.Validation("Replicas must be >= 0.");
        }

        var res = await _driver.ScaleAsync(entry.Discovered.Manifest.Id, replicas, ct);
        if (!res.IsSuccess) return res.Error.Value;
        return ToSnapshot(entry);
    }

    public async Task<LunaResult<ModuleRuntimeSnapshot>> UpdateConfigAsync(
        string moduleId,
        PatchModuleConfigRequestDto patch,
        bool applyImmediately,
        CancellationToken ct = default)
    {
        if (!_entries.TryGetValue(moduleId.Trim(), out var entry))
        {
            return LunaError.NotFound($"Module '{moduleId}' not found.");
        }

        if (patch.PreferredPortOverride is < 0 or > 65535)
        {
            return LunaError.Validation("PreferredPortOverride must be between 0 (reset) and 65535.");
        }

        var existing = entry.Overrides;
        var mergedEnv = new Dictionary<string, string>(
            existing?.EnvOverrides ?? new Dictionary<string, string>(),
            StringComparer.Ordinal);

        if (patch.EnvOverrides is not null)
        {
            foreach (var kv in patch.EnvOverrides)
            {
                if (string.IsNullOrWhiteSpace(kv.Key)) continue;
                if (kv.Value is null)
                {
                    mergedEnv.Remove(kv.Key.Trim());
                }
                else
                {
                    mergedEnv[kv.Key.Trim()] = kv.Value;
                }
            }
        }

        int? nextPort = patch.PreferredPortOverride switch
        {
            null => existing?.PreferredPortOverride,
            0 => null,
            var p => p
        };

        var updatedRecord = new ModuleOverrideRecord(
            ModuleId: entry.Discovered.Manifest.Id,
            Enabled: patch.Enabled ?? existing?.Enabled,
            AutoStart: patch.AutoStart ?? existing?.AutoStart,
            PreferredPortOverride: nextPort,
            EnvOverrides: mergedEnv,
            UpdatedAtUtc: DateTimeOffset.UtcNow);

        var persisted = await _stateRepo.UpsertAsync(updatedRecord, ct);
        entry.Overrides = persisted;
        entry.EffectiveEnv = BuildEffectiveEnv(entry.Discovered, persisted);

        var effectiveEnabled = persisted.Enabled ?? true;
        if (!effectiveEnabled)
        {
            if (entry.Ownership == ModuleOwnership.Managed && entry.State is ModuleLifecycleState.Healthy or ModuleLifecycleState.Degraded or ModuleLifecycleState.Starting)
            {
                await StopModuleAsync(moduleId, ct);
            }
            else if (entry.State is ModuleLifecycleState.Stopped or ModuleLifecycleState.Failed)
            {
                TransitionState(entry, ModuleLifecycleState.Disabled, "Module disabled");
            }
        }
        else if (entry.State == ModuleLifecycleState.Disabled)
        {
            TransitionState(entry, ModuleLifecycleState.Stopped, "Module enabled");
        }

        EmitEvent(new OrchestratorEvent("module.config-updated", DateTimeOffset.UtcNow, entry.Discovered.Manifest.Id, entry.State.ToString(), entry.Ownership.ToString().ToLowerInvariant(), "Configuration saved"));

        if (applyImmediately
            && effectiveEnabled
            && entry.Ownership == ModuleOwnership.Managed
            && entry.State is ModuleLifecycleState.Healthy or ModuleLifecycleState.Degraded or ModuleLifecycleState.Starting)
        {
            return await RestartModuleAsync(moduleId, ct);
        }

        return ToSnapshot(entry);
    }

    public LunaResult<ModuleRuntimeSnapshot> SetBusLogLevel(string moduleId, string minLevel)
    {
        if (!_entries.TryGetValue(moduleId.Trim(), out var entry))
        {
            return LunaError.NotFound($"Module '{moduleId}' not found.");
        }

        var validator = new LunaLogLevelController();
        if (!validator.TrySetLevel(minLevel, out var parsed))
        {
            return LunaError.Validation($"Invalid log level '{minLevel}'. Expected Trace, Debug, Information, Warning, Error, Critical, or None.");
        }

        entry.BusLogLevel = parsed.ToString();
        _busHub.PublishFromOrchestrator(
            LunaBusLoggerProvider.ControlExchange,
            $"logs.{entry.Discovered.Manifest.Id}.set-level",
            new LunaSetLogLevelCommand(parsed.ToString()),
            targetKind: "module");

        EmitEvent(new OrchestratorEvent(
            "module.log-level-changed",
            DateTimeOffset.UtcNow,
            entry.Discovered.Manifest.Id,
            entry.State.ToString(),
            entry.Ownership.ToString().ToLowerInvariant(),
            $"Bus log level set to {parsed}"));

        return ToSnapshot(entry);
    }

    public async Task StartAutoStartModulesAsync(CancellationToken ct = default)
    {
        var tasks = _entries.Values
            .Where(e => (e.Overrides?.Enabled ?? true) && (e.Overrides?.AutoStart ?? e.Discovered.Manifest.AutoStart))
            .Select(e => StartModuleSafelyAsync(e.Discovered.Manifest.Id, ct));

        await Task.WhenAll(tasks);
    }

    public async Task RunHealthAndBackoffTickAsync(CancellationToken ct = default)
    {
        var now = DateTimeOffset.UtcNow;

        foreach (var entry in _entries.Values)
        {
            if (ct.IsCancellationRequested) break;

            // 1. Auto-restart backoff for Failed managed modules
            if (entry.State == ModuleLifecycleState.Failed
                && !entry.SuppressAutoRestart
                && entry.NextAutoRestartAtUtc is not null
                && now >= entry.NextAutoRestartAtUtc.Value
                && (entry.Overrides?.Enabled ?? true)
                && (entry.Overrides?.AutoStart ?? entry.Discovered.Manifest.AutoStart))
            {
                entry.NextAutoRestartAtUtc = null;
                entry.RestartCount++;
                _logger.LogInformation("Auto-restarting module {ModuleId} (attempt {RestartCount})", entry.Discovered.Manifest.Id, entry.RestartCount);
                _ = StartModuleSafelyAsync(entry.Discovered.Manifest.Id, ct);
                continue;
            }

            // 2. Periodic health probes for Healthy / Degraded modules
            if (entry.State is not (ModuleLifecycleState.Healthy or ModuleLifecycleState.Degraded)
                || string.IsNullOrWhiteSpace(entry.Endpoint))
            {
                continue;
            }

            var interval = TimeSpan.FromSeconds(Math.Clamp(entry.Discovered.Manifest.Health.IntervalSeconds, 2, 120));
            if (entry.LastHealthCheckUtc is not null && (now - entry.LastHealthCheckUtc.Value) < interval)
            {
                continue;
            }

            var outcome = await _healthProber.ProbeAsync(entry.Endpoint, entry.Discovered.Manifest.Health, ct);
            entry.LastHealthCheckUtc = DateTimeOffset.UtcNow;
            entry.LastHealthOk = outcome.IsHealthy;

            if (outcome.IsHealthy)
            {
                entry.ConsecutiveFailures = 0;
                entry.LastError = null;
                if (entry.State == ModuleLifecycleState.Degraded)
                {
                    entry.HealthySinceUtc = DateTimeOffset.UtcNow;
                    TransitionState(entry, ModuleLifecycleState.Healthy, "Health probe recovered");
                    SyncYarpAndBroadcastRoutes();
                }
                else if (entry.HealthySinceUtc is not null && (DateTimeOffset.UtcNow - entry.HealthySinceUtc.Value) >= HealthyResetThreshold)
                {
                    entry.RapidCrashCount = 0;
                }
            }
            else
            {
                entry.ConsecutiveFailures++;
                entry.LastError = outcome.Error;

                if (entry.ConsecutiveFailures >= 3)
                {
                    await _driver.StopAsync(entry.Discovered.Manifest.Id, CancellationToken.None);
                    entry.Ownership = ModuleOwnership.None;
                    entry.Endpoint = null;
                    entry.Pid = null;
                    ScheduleBackoffAfterFailure(entry, $"3 consecutive health check failures: {outcome.Error}");
                    SyncYarpAndBroadcastRoutes();
                }
                else if (entry.State == ModuleLifecycleState.Healthy)
                {
                    TransitionState(entry, ModuleLifecycleState.Degraded, outcome.Error);
                }
            }
        }
    }

    private void HandleDriverProcessExited(string moduleId, int? exitCode, string? error)
    {
        if (!_entries.TryGetValue(moduleId, out var entry)) return;
        if (entry.State is ModuleLifecycleState.Stopping or ModuleLifecycleState.Stopped or ModuleLifecycleState.Disabled)
        {
            return;
        }

        entry.Ownership = ModuleOwnership.None;
        entry.Endpoint = null;
        entry.Pid = null;
        ScheduleBackoffAfterFailure(entry, error ?? $"Exited with code {exitCode}");
        SyncYarpAndBroadcastRoutes();
    }

    private void ScheduleBackoffAfterFailure(ModuleEntry entry, string error)
    {
        var uptime = entry.StartedAtUtc is not null ? DateTimeOffset.UtcNow - entry.StartedAtUtc.Value : TimeSpan.Zero;
        if (uptime < RapidCrashUptimeThreshold)
        {
            entry.RapidCrashCount++;
        }
        else
        {
            entry.RapidCrashCount = 1;
        }

        entry.StartedAtUtc = null;
        entry.HealthySinceUtc = null;
        entry.LastError = error;

        if (!entry.SuppressAutoRestart
            && (entry.Overrides?.Enabled ?? true)
            && (entry.Overrides?.AutoStart ?? entry.Discovered.Manifest.AutoStart)
            && entry.RapidCrashCount <= MaxRapidCrashes)
        {
            var backoffIdx = Math.Clamp(entry.RapidCrashCount - 1, 0, BackoffSeconds.Length - 1);
            var waitSec = BackoffSeconds[backoffIdx];
            entry.NextAutoRestartAtUtc = DateTimeOffset.UtcNow.AddSeconds(waitSec);
            TransitionState(entry, ModuleLifecycleState.Failed, $"{error} (restarting in {waitSec}s)");
        }
        else
        {
            entry.NextAutoRestartAtUtc = null;
            var msg = entry.RapidCrashCount > MaxRapidCrashes
                ? $"{error} (auto-restart paused after {MaxRapidCrashes} rapid crashes)"
                : error;
            TransitionState(entry, ModuleLifecycleState.Failed, msg);
        }
    }

    private async Task StartModuleSafelyAsync(string moduleId, CancellationToken ct)
    {
        try
        {
            var res = await StartModuleAsync(moduleId, ct);
            if (!res.IsSuccess)
            {
                _logger.LogWarning("Auto-start failed for module {ModuleId}: {Error}", moduleId, res.Error.Value.Message);
            }
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Unhandled exception auto-starting module {ModuleId}", moduleId);
        }
    }

    private void TransitionState(ModuleEntry entry, ModuleLifecycleState nextState, string? reason, bool forceBroadcast = false)
    {
        var prev = entry.State;
        entry.State = nextState;
        if (!forceBroadcast && prev == nextState && string.IsNullOrWhiteSpace(reason)) return;

        var id = entry.Discovered.Manifest.Id;
        var ownership = entry.Ownership.ToString().ToLowerInvariant();
        var evt = new OrchestratorEvent(
            Type: "module.state-changed",
            TimestampUtc: DateTimeOffset.UtcNow,
            ModuleId: id,
            State: nextState.ToString(),
            Ownership: ownership,
            Message: reason);

        EmitEvent(evt);
        _busHub.PublishFromOrchestrator(
            "shell.events",
            "orchestrator.module.state-changed",
            new
            {
                moduleId = id,
                previousState = prev.ToString(),
                state = nextState.ToString(),
                ownership,
                endpoint = entry.Endpoint,
                pid = entry.Pid,
                message = reason
            });
    }

    private void SyncYarpAndBroadcastRoutes()
    {
        var snapshots = ListSnapshots();
        _yarpProvider.UpdateFromSnapshots(snapshots);
        var routes = _yarpProvider.GetActiveRoutes();

        EmitEvent(new OrchestratorEvent(
            Type: "routes.reloaded",
            TimestampUtc: DateTimeOffset.UtcNow,
            Message: $"{routes.Count} active route(s)"));

        _busHub.PublishFromOrchestrator(
            "shell.events",
            "orchestrator.routes.reloaded",
            new { count = routes.Count, routes });
    }

    private void EmitEvent(OrchestratorEvent evt) => _events.Publish(evt);

    private string ResolveModuleDataDir(DiscoveredModule discovered) =>
        Path.GetFullPath(Path.Combine(discovered.ModuleDirectory, "data"));

    private string BuildModuleBusWsUrl(string moduleId)
    {
        var baseUrl = !string.IsNullOrWhiteSpace(_resolvedBusWsBaseUrl)
            ? _resolvedBusWsBaseUrl
            : (!string.IsNullOrWhiteSpace(_options.Value.BusPublicUrl)
                ? _options.Value.BusPublicUrl
                : "ws://127.0.0.1:5000/api/orchestrator/bus/ws");

        var sep = baseUrl.Contains('?') ? "&" : "?";
        return $"{baseUrl}{sep}peer={Uri.EscapeDataString(moduleId)}&kind=module";
    }

    private Dictionary<string, string> BuildEffectiveEnv(DiscoveredModule discovered, ModuleOverrideRecord? overrides)
    {
        var dataDir = ResolveModuleDataDir(discovered);
        var moduleDir = discovered.ModuleDirectory;
        var runtimeRoot = Path.GetFullPath(Path.Combine(discovered.ModuleDirectory, "..", ".."));
        var result = new Dictionary<string, string>(StringComparer.Ordinal);

        void Apply(IReadOnlyDictionary<string, string>? source)
        {
            if (source is null) return;
            foreach (var kv in source)
            {
                var hadPathToken = kv.Value.Contains("{dataDir}", StringComparison.Ordinal)
                    || kv.Value.Contains("{moduleDir}", StringComparison.Ordinal)
                    || kv.Value.Contains("{runtimeRoot}", StringComparison.Ordinal);

                var expanded = kv.Value
                    .Replace("{dataDir}", dataDir, StringComparison.Ordinal)
                    .Replace("{moduleDir}", moduleDir, StringComparison.Ordinal)
                    .Replace("{runtimeRoot}", runtimeRoot, StringComparison.Ordinal);

                if (hadPathToken && Path.IsPathRooted(expanded))
                {
                    expanded = Path.GetFullPath(expanded);
                }

                result[kv.Key] = expanded;
            }
        }

        Apply(discovered.Manifest.Local.Env);
        if (_options.Value.ModuleEnvDefaults.TryGetValue(discovered.Manifest.Id, out var defaults))
        {
            Apply(defaults);
        }
        Apply(overrides?.EnvOverrides);

        return result;
    }

    private static ModuleRuntimeSnapshot ToSnapshot(ModuleEntry e) => new(
        Discovered: e.Discovered,
        Overrides: e.Overrides,
        State: e.State,
        Ownership: e.Ownership,
        Endpoint: e.Endpoint,
        Pid: e.Pid,
        StartedAtUtc: e.StartedAtUtc,
        LastHealthCheckUtc: e.LastHealthCheckUtc,
        LastHealthOk: e.LastHealthOk,
        LastError: e.LastError,
        RestartCount: e.RestartCount,
        ConsecutiveFailures: e.ConsecutiveFailures,
        BusLogLevel: e.BusLogLevel,
        EffectiveEnv: new Dictionary<string, string>(e.EffectiveEnv, StringComparer.Ordinal));

    public void Dispose()
    {
        _driver.OnProcessExited -= HandleDriverProcessExited;
        foreach (var entry in _entries.Values)
        {
            entry.OpLock.Dispose();
        }
    }
}
