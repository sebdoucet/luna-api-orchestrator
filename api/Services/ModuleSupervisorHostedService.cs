using LunaApiOrchestrator.Drivers;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;

namespace LunaApiOrchestrator.Services;

public sealed class ModuleSupervisorHostedService(
    ModuleRegistryService registry,
    IModuleRuntimeDriver driver,
    IServer server,
    IHostApplicationLifetime lifetime,
    ILogger<ModuleSupervisorHostedService> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        // Wait briefly for Kestrel to bind its listening address so ephemeral ports (:0) resolve accurately
        var startedTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var reg = lifetime.ApplicationStarted.Register(() => startedTcs.TrySetResult());
        using var cancelReg = stoppingToken.Register(() => startedTcs.TrySetCanceled(stoppingToken));

        try
        {
            await startedTcs.Task;
        }
        catch (OperationCanceledException)
        {
            return;
        }

        ResolveAndPublishBusUrl();

        var scan = await registry.ReloadManifestsAsync(stoppingToken);
        logger.LogInformation("Orchestrator discovered {Count} module(s) ({Errors} error(s))", scan.Modules.Count, scan.Errors.Count);

        await registry.StartAutoStartModulesAsync(stoppingToken);

        using var timer = new PeriodicTimer(TimeSpan.FromSeconds(2));
        try
        {
            while (await timer.WaitForNextTickAsync(stoppingToken))
            {
                await registry.RunHealthAndBackoffTickAsync(stoppingToken);
            }
        }
        catch (OperationCanceledException)
        {
            // Normal host shutdown
        }
    }

    public override async Task StopAsync(CancellationToken cancellationToken)
    {
        logger.LogInformation("Orchestrator shutting down; terminating managed modules...");
        await base.StopAsync(cancellationToken);
        await driver.DisposeAsync();
    }

    private void ResolveAndPublishBusUrl()
    {
        var addresses = server.Features.Get<IServerAddressesFeature>()?.Addresses;
        var first = addresses?.FirstOrDefault(a => a.StartsWith("http://", StringComparison.OrdinalIgnoreCase)
            || a.StartsWith("https://", StringComparison.OrdinalIgnoreCase));

        if (string.IsNullOrWhiteSpace(first)) return;

        var wsBase = first
            .Replace("https://", "wss://", StringComparison.OrdinalIgnoreCase)
            .Replace("http://", "ws://", StringComparison.OrdinalIgnoreCase)
            .Replace("://localhost", "://127.0.0.1", StringComparison.OrdinalIgnoreCase)
            .Replace("://+", "://127.0.0.1", StringComparison.OrdinalIgnoreCase)
            .Replace("://0.0.0.0", "://127.0.0.1", StringComparison.OrdinalIgnoreCase)
            .TrimEnd('/');

        registry.SetResolvedBusWsBaseUrl($"{wsBase}/api/orchestrator/bus/ws");
    }
}
