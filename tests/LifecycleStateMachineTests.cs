using System.Net;
using Luna.NetCore.Results;
using Luna.NetCore.Sqlite;
using LunaApiOrchestrator.Bus;
using LunaApiOrchestrator.Drivers;
using LunaApiOrchestrator.Dtos;
using LunaApiOrchestrator.Models;
using LunaApiOrchestrator.Proxy;
using LunaApiOrchestrator.Repositories;
using LunaApiOrchestrator.Services;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.FileProviders;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Xunit;

namespace LunaApiOrchestrator.Tests;

public sealed class LifecycleStateMachineTests
{
    static LifecycleStateMachineTests()
    {
        Environment.SetEnvironmentVariable("DOTNET_HOSTBUILDER__RELOADCONFIGONCHANGE", "false");
    }

    private sealed class StubHostEnvironment : IHostEnvironment
    {
        public string EnvironmentName { get; set; } = Environments.Development;
        public string ApplicationName { get; set; } = "Tests";
        public string ContentRootPath { get; set; } = Path.GetTempPath();
        public IFileProvider ContentRootFileProvider { get; set; } = new NullFileProvider();
    }

    private sealed class StubManifestRepo(IReadOnlyList<DiscoveredModule> modules) : IModuleManifestRepository
    {
        public string ModulesDirectory => Path.GetTempPath();
        public Task<ManifestScanResult> ScanAsync(CancellationToken ct = default) =>
            Task.FromResult(new ManifestScanResult(modules, []));
    }

    private sealed class FakeDriver(string targetEndpoint) : IModuleRuntimeDriver
    {
        public string Mode => "local";
        public bool SupportsScaling => false;
        public bool IsRunning { get; private set; }
        public event Action<string, int?, string?>? OnProcessExited;

        public Task<LunaResult<ModuleStartResult>> StartAsync(ModuleStartContext context, CancellationToken ct = default)
        {
            IsRunning = true;
            return Task.FromResult(LunaResult<ModuleStartResult>.Success(
                new ModuleStartResult(ModuleOwnership.Managed, targetEndpoint, 12345, DateTimeOffset.UtcNow)));
        }

        public Task<LunaResult> StopAsync(string moduleId, CancellationToken ct = default)
        {
            IsRunning = false;
            return Task.FromResult(LunaResult.Success());
        }

        public Task<LunaResult> ScaleAsync(string moduleId, int replicas, CancellationToken ct = default) =>
            Task.FromResult<LunaResult>(LunaError.Validation("Not supported locally."));

        public ModuleDriverProcessStatus? GetStatus(string moduleId) =>
            IsRunning ? new ModuleDriverProcessStatus(true, ModuleOwnership.Managed, targetEndpoint, 12345, DateTimeOffset.UtcNow) : null;

        public void SimulateCrash(string moduleId)
        {
            IsRunning = false;
            OnProcessExited?.Invoke(moduleId, 137, "Simulated crash");
        }

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    [Fact]
    public async Task StateMachine_Transitions_Stopped_Starting_Healthy_Degraded_Failed_And_Disabled()
    {
        var healthy = true;
        var backendBuilder = WebApplication.CreateBuilder();
        backendBuilder.WebHost.UseUrls("http://127.0.0.1:0");
        backendBuilder.Logging.ClearProviders();
        await using var backendApp = backendBuilder.Build();
        backendApp.MapGet("/api/demo/health", () => healthy ? Results.Ok(new { ok = true }) : Results.StatusCode((int)HttpStatusCode.ServiceUnavailable));
        await backendApp.StartAsync();
        var endpoint = backendApp.Services.GetRequiredService<IServer>().Features.Get<IServerAddressesFeature>()!.Addresses.First();

        try
        {
            var manifest = new ModuleManifest
            {
                Id = "demo",
                Name = "Demo",
                AutoStart = false,
                Routing = new ModuleRoutingConfig { Prefixes = ["/api/demo"], Priority = 100 },
                Health = new ModuleHealthConfig { Path = "/api/demo/health", IntervalSeconds = 2, TimeoutSeconds = 2, StartupTimeoutSeconds = 5 },
                Local = new ModuleLocalConfig { Command = "./api/Demo", PreferredPort = 5999 }
            };

            var services = new ServiceCollection();
            services.AddLogging();
            services.AddHttpClient(ModuleHealthProber.HttpClientName);
            services.AddLunaSqlite(o => o.DatabasePath = ":memory:").AddMigration<OrchestratorSchemaMigration>();
            services.AddSingleton<IOrchestratorStateRepository, SqliteOrchestratorStateRepository>();
            await using var sp = services.BuildServiceProvider();

            var driver = new FakeDriver(endpoint);
            var yarp = new DynamicYarpConfigProvider();
            var logStore = new ModuleLogStore();
            var busHub = new OrchestratorBusHub(logStore, Options.Create(new OrchestratorHostOptions()), NullLogger<OrchestratorBusHub>.Instance);
            var events = new OrchestratorEventBroadcaster();
            var prober = new ModuleHealthProber(sp.GetRequiredService<IHttpClientFactory>());

            using var registry = new ModuleRegistryService(
                new StubManifestRepo([new DiscoveredModule(manifest, Path.GetTempPath(), "manifest.json")]),
                sp.GetRequiredService<IOrchestratorStateRepository>(),
                driver,
                prober,
                yarp,
                busHub,
                events,
                Options.Create(new OrchestratorHostOptions()),
                new StubHostEnvironment(),
                NullLogger<ModuleRegistryService>.Instance);

            await registry.ReloadManifestsAsync();
            Assert.Equal(ModuleLifecycleState.Stopped, registry.GetSnapshot("demo")!.State);
            Assert.Empty(yarp.GetActiveRoutes());

            // Stopped -> Healthy
            var startRes = await registry.StartModuleAsync("demo");
            Assert.True(startRes.IsSuccess);
            Assert.Equal(ModuleLifecycleState.Healthy, startRes.Value!.State);
            Assert.Single(yarp.GetActiveRoutes());

            // Simulate crash -> Failed & route removed
            driver.SimulateCrash("demo");
            Assert.Equal(ModuleLifecycleState.Failed, registry.GetSnapshot("demo")!.State);
            Assert.Empty(yarp.GetActiveRoutes());

            // Restart -> Healthy again, then fail health probe -> Degraded
            var restartRes = await registry.StartModuleAsync("demo");
            Assert.True(restartRes.IsSuccess);
            healthy = false;
            await Task.Delay(2100);
            await registry.RunHealthAndBackoffTickAsync();
            Assert.Equal(ModuleLifecycleState.Degraded, registry.GetSnapshot("demo")!.State);

            // Disable -> stops and transitions to Disabled
            var disableRes = await registry.UpdateConfigAsync("demo", new PatchModuleConfigRequestDto(Enabled: false, null, null, null), false);
            Assert.True(disableRes.IsSuccess);
            Assert.Equal(ModuleLifecycleState.Disabled, disableRes.Value!.State);
            Assert.Empty(yarp.GetActiveRoutes());

            // Starting a Disabled module returns 409 Conflict
            var blockedStart = await registry.StartModuleAsync("demo");
            Assert.False(blockedStart.IsSuccess);
            Assert.Equal(LunaErrorKind.Conflict, blockedStart.Error!.Value.Kind);

            // Rebuilding without a dev rebuilder returns 400 Validation
            Assert.False(registry.SupportsDevRebuild);
            var blockedRebuild = await registry.RebuildModuleAsync("demo");
            Assert.False(blockedRebuild.IsSuccess);
            Assert.Equal(LunaErrorKind.Validation, blockedRebuild.Error!.Value.Kind);
        }
        finally
        {
            await backendApp.StopAsync();
        }
    }

    private sealed class FakeRebuilder(bool available, bool succeed = true) : IModuleRebuilder
    {
        public bool IsAvailable => available;
        public List<string> RebuiltModules { get; } = [];

        public Task<LunaResult> RebuildAsync(string moduleId, string runtimeRoot, CancellationToken ct = default)
        {
            RebuiltModules.Add(moduleId);
            return Task.FromResult<LunaResult>(succeed
                ? LunaResult.Success()
                : LunaError.Internal("Simulated build failure"));
        }
    }

    [Fact]
    public async Task DevRebuild_Stops_Rebuilds_Reloads_And_Restarts_ManagedModule()
    {
        var backendBuilder = WebApplication.CreateBuilder();
        backendBuilder.WebHost.UseUrls("http://127.0.0.1:0");
        backendBuilder.Logging.ClearProviders();
        await using var backendApp = backendBuilder.Build();
        backendApp.MapGet("/api/demo/health", () => Results.Ok(new { ok = true }));
        await backendApp.StartAsync();
        var endpoint = backendApp.Services.GetRequiredService<IServer>().Features.Get<IServerAddressesFeature>()!.Addresses.First();

        try
        {
            var manifest = new ModuleManifest
            {
                Id = "demo",
                Name = "Demo",
                AutoStart = false,
                Routing = new ModuleRoutingConfig { Prefixes = ["/api/demo"], Priority = 100 },
                Health = new ModuleHealthConfig { Path = "/api/demo/health", IntervalSeconds = 10, TimeoutSeconds = 2, StartupTimeoutSeconds = 5 },
                Local = new ModuleLocalConfig { Command = "./api/Demo", PreferredPort = 5999 }
            };

            var services = new ServiceCollection();
            services.AddLogging();
            services.AddHttpClient(ModuleHealthProber.HttpClientName);
            services.AddLunaSqlite(o => o.DatabasePath = ":memory:").AddMigration<OrchestratorSchemaMigration>();
            services.AddSingleton<IOrchestratorStateRepository, SqliteOrchestratorStateRepository>();
            await using var sp = services.BuildServiceProvider();

            var driver = new FakeDriver(endpoint);
            var yarp = new DynamicYarpConfigProvider();
            var logStore = new ModuleLogStore();
            var busHub = new OrchestratorBusHub(logStore, Options.Create(new OrchestratorHostOptions()), NullLogger<OrchestratorBusHub>.Instance);
            var events = new OrchestratorEventBroadcaster();
            var prober = new ModuleHealthProber(sp.GetRequiredService<IHttpClientFactory>());
            var rebuilder = new FakeRebuilder(available: true, succeed: true);

            using var registry = new ModuleRegistryService(
                new StubManifestRepo([new DiscoveredModule(manifest, Path.GetTempPath(), "manifest.json")]),
                sp.GetRequiredService<IOrchestratorStateRepository>(),
                driver,
                prober,
                yarp,
                busHub,
                events,
                Options.Create(new OrchestratorHostOptions()),
                new StubHostEnvironment(),
                NullLogger<ModuleRegistryService>.Instance,
                rebuilder);

            await registry.ReloadManifestsAsync();
            Assert.True(registry.SupportsDevRebuild);

            var startRes = await registry.StartModuleAsync("demo");
            Assert.True(startRes.IsSuccess);
            Assert.Equal(0, startRes.Value!.RestartCount);

            var rebuildRes = await registry.RebuildModuleAsync("demo");
            Assert.True(rebuildRes.IsSuccess);
            Assert.Equal(ModuleLifecycleState.Healthy, rebuildRes.Value!.State);
            Assert.Equal(1, rebuildRes.Value.RestartCount);
            Assert.Single(rebuilder.RebuiltModules, "demo");
            Assert.Single(yarp.GetActiveRoutes());
        }
        finally
        {
            await backendApp.StopAsync();
        }
    }
}
