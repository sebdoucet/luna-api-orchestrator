using Luna.NetCore.Http;
using Luna.NetCore.Sqlite;
using LunaApiOrchestrator.Bus;
using LunaApiOrchestrator.Drivers;
using LunaApiOrchestrator.Models;
using LunaApiOrchestrator.Proxy;
using LunaApiOrchestrator.Repositories;
using LunaApiOrchestrator.Services;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Yarp.ReverseProxy.Configuration;

namespace LunaApiOrchestrator.Extensions;

public static class ServiceCollectionExtensions
{
    public static IServiceCollection AddOrchestratorServices(
        this IServiceCollection services,
        IConfiguration configuration,
        IHostEnvironment env,
        Action<OrchestratorHostOptions>? configureOptions = null)
    {
        services.AddLunaCors();

        var hostOpts = new OrchestratorHostOptions();
        configuration.GetSection(OrchestratorHostOptions.SectionName).Bind(hostOpts);
        configureOptions?.Invoke(hostOpts);

        services.Configure<OrchestratorHostOptions>(opts =>
        {
            configuration.GetSection(OrchestratorHostOptions.SectionName).Bind(opts);
            configureOptions?.Invoke(opts);
        });

        var resolvedDbPath = hostOpts.DatabasePath.Equals(":memory:", StringComparison.OrdinalIgnoreCase)
            ? ":memory:"
            : hostOpts.ResolvePath(hostOpts.DatabasePath, env.ContentRootPath);

        services.AddLunaSqlite(sqlite =>
        {
            sqlite.DatabasePath = resolvedDbPath;
        })
        .AddMigration<OrchestratorSchemaMigration>();

        services.AddHttpClient(ModuleHealthProber.HttpClientName)
            .ConfigurePrimaryHttpMessageHandler(() => new HttpClientHandler
            {
                AllowAutoRedirect = false,
                UseProxy = false
            });

        services.TryAddSingleton<IOrchestratorStateRepository, SqliteOrchestratorStateRepository>();
        services.TryAddSingleton<IModuleManifestRepository, FileModuleManifestRepository>();
        services.TryAddSingleton<ModuleLogStore>();
        services.TryAddSingleton<OrchestratorBusHub>();
        services.TryAddSingleton<OrchestratorEventBroadcaster>();
        services.TryAddSingleton<ModuleHealthProber>();
        services.TryAddSingleton<IOrchestratorAuthHook, NoOpOrchestratorAuthHook>();
        services.TryAddSingleton<DynamicYarpConfigProvider>();
        services.AddSingleton<IProxyConfigProvider>(sp => sp.GetRequiredService<DynamicYarpConfigProvider>());
        services.TryAddSingleton<IModuleRuntimeDriver, LocalProcessDriver>();
        services.TryAddSingleton<IModuleRebuilder, DevModuleRebuilder>();
        services.TryAddSingleton<ModuleRegistryService>();
        services.AddHostedService<ModuleSupervisorHostedService>();

        services.AddReverseProxy();

        return services;
    }
}
