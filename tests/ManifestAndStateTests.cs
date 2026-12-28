using Luna.NetCore.Sqlite;
using LunaApiOrchestrator.Models;
using LunaApiOrchestrator.Repositories;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.FileProviders;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Xunit;

namespace LunaApiOrchestrator.Tests;

public sealed class ManifestAndStateTests
{
    private sealed class StubHostEnvironment(string root) : IHostEnvironment
    {
        public string EnvironmentName { get; set; } = Environments.Development;
        public string ApplicationName { get; set; } = "Tests";
        public string ContentRootPath { get; set; } = root;
        public IFileProvider ContentRootFileProvider { get; set; } = new NullFileProvider();
    }

    [Fact]
    public async Task ManifestRepository_Validates_RejectsDuplicates_AndReservedPrefix()
    {
        var tempRoot = Path.Combine(Path.GetTempPath(), $"luna-orch-test-{Guid.NewGuid():N}");
        var modulesDir = Path.Combine(tempRoot, "modules");
        Directory.CreateDirectory(Path.Combine(modulesDir, "alpha"));
        Directory.CreateDirectory(Path.Combine(modulesDir, "alpha-dup"));
        Directory.CreateDirectory(Path.Combine(modulesDir, "reserved"));

        try
        {
            await File.WriteAllTextAsync(Path.Combine(modulesDir, "alpha", "manifest.json"), """
                {
                  "id": "workflow",
                  "name": "Workflow",
                  "routing": { "prefixes": ["/api/workflow"], "priority": 100 },
                  "health": { "path": "/api/workflow/health" },
                  "local": { "command": "./api/LunaWorkflowApi", "preferredPort": 5095 }
                }
                """);

            await File.WriteAllTextAsync(Path.Combine(modulesDir, "alpha-dup", "manifest.json"), """
                {
                  "id": "workflow",
                  "name": "Duplicate Workflow",
                  "routing": { "prefixes": ["/api/workflow2"], "priority": 90 },
                  "health": { "path": "/api/workflow2/health" },
                  "local": { "command": "./api/LunaWorkflowApi", "preferredPort": 5096 }
                }
                """);

            await File.WriteAllTextAsync(Path.Combine(modulesDir, "reserved", "manifest.json"), """
                {
                  "id": "hijack",
                  "name": "Hijack",
                  "routing": { "prefixes": ["/api/orchestrator/evil"], "priority": 999 },
                  "health": { "path": "/health" },
                  "local": { "command": "./api/Evil", "preferredPort": 5099 }
                }
                """);

            var opts = Options.Create(new OrchestratorHostOptions { ModulesDir = modulesDir });
            var repo = new FileModuleManifestRepository(opts, new StubHostEnvironment(tempRoot), NullLogger<FileModuleManifestRepository>.Instance);

            var scan = await repo.ScanAsync();
            Assert.Single(scan.Modules);
            Assert.Equal("workflow", scan.Modules[0].Manifest.Id);
            Assert.Equal(2, scan.Errors.Count);
            Assert.Contains(scan.Errors, e => e.Contains("Duplicate module id", StringComparison.OrdinalIgnoreCase));
            Assert.Contains(scan.Errors, e => e.Contains("reserved prefix", StringComparison.OrdinalIgnoreCase));
        }
        finally
        {
            if (Directory.Exists(tempRoot)) Directory.Delete(tempRoot, recursive: true);
        }
    }

    [Fact]
    public async Task SqliteOrchestratorStateRepository_CrudAndMigration()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddLunaSqlite(opts => opts.DatabasePath = ":memory:")
            .AddMigration<OrchestratorSchemaMigration>();
        services.AddSingleton<IOrchestratorStateRepository, SqliteOrchestratorStateRepository>();

        await using var sp = services.BuildServiceProvider();
        var repo = sp.GetRequiredService<IOrchestratorStateRepository>();

        Assert.Empty(await repo.ListAllAsync());

        var saved = await repo.UpsertAsync(new ModuleOverrideRecord(
            ModuleId: "Workflow",
            Enabled: true,
            AutoStart: false,
            PreferredPortOverride: 5195,
            EnvOverrides: new Dictionary<string, string> { ["Workflow__DatabasePath"] = "/tmp/w.db" },
            UpdatedAtUtc: DateTimeOffset.UtcNow));

        Assert.Equal("workflow", saved.ModuleId);

        var loaded = await repo.GetAsync("workflow");
        Assert.NotNull(loaded);
        Assert.True(loaded!.Enabled);
        Assert.False(loaded.AutoStart);
        Assert.Equal(5195, loaded.PreferredPortOverride);
        Assert.Equal("/tmp/w.db", loaded.EnvOverrides["Workflow__DatabasePath"]);

        await repo.UpsertAsync(loaded with { AutoStart = true, PreferredPortOverride = null });
        var updated = await repo.GetAsync("workflow");
        Assert.True(updated!.AutoStart);
        Assert.Null(updated.PreferredPortOverride);

        await repo.DeleteAsync("workflow");
        Assert.Null(await repo.GetAsync("workflow"));
    }
}
