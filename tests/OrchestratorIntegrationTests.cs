using System.Net;
using System.Net.Http.Json;
using System.Net.WebSockets;
using System.Text;
using System.Text.Json;
using Luna.NetCore.Bus;
using Luna.NetCore.Http;
using Luna.NetCore.Observability;
using Luna.NetCore.Results;
using LunaApiOrchestrator.Drivers;
using LunaApiOrchestrator.Dtos;
using LunaApiOrchestrator.Extensions;
using LunaApiOrchestrator.Models;
using LunaApiOrchestrator.Proxy;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Xunit;

namespace LunaApiOrchestrator.Tests;

public sealed class OrchestratorIntegrationTests
{
    static OrchestratorIntegrationTests()
    {
        Environment.SetEnvironmentVariable("DOTNET_HOSTBUILDER__RELOADCONFIGONCHANGE", "false");
    }

    private sealed class InProcessManagedDriver(string targetEndpoint) : IModuleRuntimeDriver
    {
        public string Mode => "local";
        public bool SupportsScaling => false;
        private readonly HashSet<string> _running = new(StringComparer.OrdinalIgnoreCase);

        public event Action<string, int?, string?>? OnProcessExited { add { } remove { } }

        public Task<LunaResult<ModuleStartResult>> StartAsync(ModuleStartContext context, CancellationToken ct = default)
        {
            var id = context.Discovered.Manifest.Id;
            if (!id.Equals("managedmod", StringComparison.OrdinalIgnoreCase))
            {
                return Task.FromResult<LunaResult<ModuleStartResult>>(LunaError.NotFound("Binary missing."));
            }
            _running.Add(id);
            return Task.FromResult(LunaResult<ModuleStartResult>.Success(
                new ModuleStartResult(ModuleOwnership.Managed, targetEndpoint, 4242, DateTimeOffset.UtcNow)));
        }

        public Task<LunaResult> StopAsync(string moduleId, CancellationToken ct = default)
        {
            _running.Remove(moduleId);
            return Task.FromResult(LunaResult.Success());
        }

        public Task<LunaResult> ScaleAsync(string moduleId, int replicas, CancellationToken ct = default) =>
            Task.FromResult<LunaResult>(LunaError.Validation("Replica scaling is only supported in Kubernetes runtime mode."));

        public ModuleDriverProcessStatus? GetStatus(string moduleId) =>
            _running.Contains(moduleId)
                ? new ModuleDriverProcessStatus(true, ModuleOwnership.Managed, targetEndpoint, 4242, DateTimeOffset.UtcNow)
                : null;

        public ValueTask DisposeAsync()
        {
            _running.Clear();
            return ValueTask.CompletedTask;
        }
    }

    [Fact]
    public async Task LiveOrchestrator_RoutesHeadersAndSse_Returns503Offline_And_BridgesBusLogs()
    {
        var tempRoot = Path.Combine(Path.GetTempPath(), $"luna-orch-int-{Guid.NewGuid():N}");
        var modulesDir = Path.Combine(tempRoot, "modules");
        Directory.CreateDirectory(Path.Combine(modulesDir, "managedmod"));
        Directory.CreateDirectory(Path.Combine(modulesDir, "offlinemod"));

        // 1. Spin up an isolated dummy backend on an ephemeral port (127.0.0.1:0)
        var backendBuilder = WebApplication.CreateBuilder();
        backendBuilder.WebHost.UseUrls("http://127.0.0.1:0");
        backendBuilder.Logging.ClearProviders();
        await using var backendApp = backendBuilder.Build();

        backendApp.MapGet("/api/managed/health", () => Results.Ok(new { ok = true }));
        backendApp.MapGet("/api/managed/echo", (HttpContext ctx) =>
        {
            ctx.Response.Headers["X-Luna-Config-Version"] = "7";
            return Results.Ok(new
            {
                auth = ctx.Request.Headers.Authorization.ToString(),
                custom = ctx.Request.Headers["X-Luna-Test"].ToString()
            });
        });
        backendApp.MapGet("/api/managed/stream", () => LunaSseResults.Stream(async (_, writer, ct) =>
        {
            await writer.WriteEventAsync(new { chunk = 1 }, ct);
            await writer.WriteEventAsync(new { chunk = 2 }, ct);
        }));

        await backendApp.StartAsync();
        var backendAddr = backendApp.Services.GetRequiredService<IServer>().Features.Get<IServerAddressesFeature>()!.Addresses.First();
        var backendPort = new Uri(backendAddr).Port;

        try
        {
            await File.WriteAllTextAsync(Path.Combine(modulesDir, "managedmod", "manifest.json"), $$"""
                {
                  "id": "managedmod",
                  "name": "Managed Module",
                  "autoStart": true,
                  "routing": { "prefixes": ["/api/managed"], "priority": 100, "streaming": true },
                  "health": {
                    "path": "/api/managed/health",
                    "intervalSeconds": 10,
                    "timeoutSeconds": 2,
                    "startupTimeoutSeconds": 5
                  },
                  "local": { "command": "./api/ManagedApi", "preferredPort": {{backendPort}} }
                }
                """);

            await File.WriteAllTextAsync(Path.Combine(modulesDir, "offlinemod", "manifest.json"), """
                {
                  "id": "offlinemod",
                  "name": "Offline Module",
                  "autoStart": false,
                  "routing": { "prefixes": ["/api/offline"], "priority": 90, "streaming": false },
                  "health": { "path": "/api/offline/health" },
                  "local": { "command": "./api/Missing", "preferredPort": 59991 }
                }
                """);

            // 2. Boot orchestrator on ephemeral 127.0.0.1:0 with in-memory SQLite
            var orchBuilder = WebApplication.CreateBuilder();
            orchBuilder.WebHost.UseUrls("http://127.0.0.1:0");
            orchBuilder.Logging.ClearProviders();
            orchBuilder.Services.AddSingleton<IModuleRuntimeDriver>(new InProcessManagedDriver(backendAddr));
            orchBuilder.Services.AddOrchestratorServices(orchBuilder.Configuration, orchBuilder.Environment, opts =>
            {
                opts.ModulesDir = modulesDir;
                opts.DatabasePath = ":memory:";
            });

            await using var orchApp = orchBuilder.Build();
            orchApp.UseCors();
            orchApp.UseWebSockets();
            orchApp.UseMiddleware<ModuleOfflineMiddleware>();
            orchApp.MapOrchestratorEndpoints();
            orchApp.MapReverseProxy();

            await orchApp.StartAsync();
            var orchAddr = orchApp.Services.GetRequiredService<IServer>().Features.Get<IServerAddressesFeature>()!.Addresses.First();
            using var http = new HttpClient { BaseAddress = new Uri(orchAddr) };

            // Wait for startup discovery + managed start + active YARP route registration
            await WaitUntilAsync(async () =>
            {
                var list = await http.GetFromJsonAsync<List<ModuleSummaryDto>>("/api/orchestrator/modules");
                var info = await http.GetFromJsonAsync<OrchestratorInfoDto>("/api/orchestrator/info");
                return list is not null
                    && list.Any(m => m.Id == "managedmod" && m.State == "Healthy" && m.Ownership == "managed")
                    && info is not null
                    && info.Routes.Any(r => r.ModuleId == "managedmod");
            }, TimeSpan.FromSeconds(5));

            // 3. Verify 400 on scale in local mode
            var scaleResp = await http.PostAsJsonAsync("/api/orchestrator/modules/managedmod/scale", new ScaleModuleRequestDto(2));
            Assert.Equal(HttpStatusCode.BadRequest, scaleResp.StatusCode);

            // 4. Verify YARP routing + Authorization & X-Luna-* header passthrough
            using var echoReq = new HttpRequestMessage(HttpMethod.Get, "/api/managed/echo");
            echoReq.Headers.TryAddWithoutValidation("Authorization", "Bearer test-token");
            echoReq.Headers.TryAddWithoutValidation("X-Luna-Test", "hello-luna");
            using var echoResp = await http.SendAsync(echoReq);
            Assert.Equal(HttpStatusCode.OK, echoResp.StatusCode);
            Assert.Equal("7", echoResp.Headers.GetValues("X-Luna-Config-Version").Single());
            var echoBody = await echoResp.Content.ReadAsStringAsync();
            Assert.Contains("Bearer test-token", echoBody);
            Assert.Contains("hello-luna", echoBody);

            // 5. Verify unbuffered SSE streaming passthrough
            var sseText = await http.GetStringAsync("/api/managed/stream");
            Assert.Contains("\"chunk\":1", sseText);
            Assert.Contains("\"chunk\":2", sseText);

            // 6. Verify structured 503 JSON for offline module prefix
            var offlineResp = await http.GetAsync("/api/offline/items");
            Assert.Equal(HttpStatusCode.ServiceUnavailable, offlineResp.StatusCode);
            var offlineJson = await offlineResp.Content.ReadAsStringAsync();
            Assert.Contains("module_unavailable", offlineJson);
            Assert.Contains("offlinemod", offlineJson);

            // 7. Verify WebSocket Bus Hub: pod publishes observability.logs -> browser receives live + REST /logs + PUT /logs/level reaches pod
            var busHub = orchApp.Services.GetRequiredService<LunaApiOrchestrator.Bus.OrchestratorBusHub>();
            var wsBase = orchAddr.Replace("http://", "ws://", StringComparison.OrdinalIgnoreCase);
            using var browserWs = new ClientWebSocket();
            using var podWs = new ClientWebSocket();
            podWs.Options.SetRequestHeader(LunaBusHeaders.ModuleSecretHeader, busHub.ModuleSecret);
            await browserWs.ConnectAsync(new Uri($"{wsBase}/api/orchestrator/bus/ws?peer=browser-1&kind=browser"), CancellationToken.None);
            await podWs.ConnectAsync(new Uri($"{wsBase}/api/orchestrator/bus/ws?peer=managedmod&kind=module"), CancellationToken.None);

            var peers = await http.GetFromJsonAsync<List<BusPeerDto>>("/api/orchestrator/bus/peers");
            Assert.NotNull(peers);
            Assert.Contains(peers!, p => p.PeerId == "browser-1" && p.Kind == "browser");
            Assert.Contains(peers!, p => p.PeerId == "managedmod" && p.Kind == "module");

            var logBatchMsg = new LunaBusMessage
            {
                Id = Guid.NewGuid().ToString("D"),
                Exchange = LunaBusLoggerProvider.LogsExchange,
                RoutingKey = "logs.managedmod.info",
                Payload = LunaBusMessage.ToJsonElement(new LunaLogBatchPayload([
                    new LunaLogRecord
                    {
                        SeverityText = "INFO",
                        SeverityNumber = 9,
                        ServiceName = "managedmod",
                        InstanceId = "managedmod-4242",
                        Category = "ManagedService",
                        Body = "Hello structured bus log!"
                    }
                ])),
                SourceId = "managedmod-4242",
                Ttl = 4
            };

            var logBytes = Encoding.UTF8.GetBytes(JsonSerializer.Serialize(logBatchMsg, LunaBusJson.SerializerOptions));
            await podWs.SendAsync(logBytes, WebSocketMessageType.Text, true, CancellationToken.None);

            var browserBuf = new byte[8192];
            var browserRecv = await browserWs.ReceiveAsync(browserBuf, new CancellationTokenSource(TimeSpan.FromSeconds(3)).Token);
            var browserJson = Encoding.UTF8.GetString(browserBuf, 0, browserRecv.Count);
            Assert.Contains("Hello structured bus log!", browserJson);

            var storedLogs = await http.GetFromJsonAsync<List<LunaLogRecord>>("/api/orchestrator/modules/managedmod/logs?tail=50");
            Assert.NotNull(storedLogs);
            Assert.Contains(storedLogs!, r => r.Body == "Hello structured bus log!" && r.SeverityNumber == 9);

            var levelResp = await http.PutAsJsonAsync("/api/orchestrator/modules/managedmod/logs/level", new SetLogLevelRequestDto("Debug"));
            Assert.Equal(HttpStatusCode.OK, levelResp.StatusCode);

            var podBuf = new byte[8192];
            var podRecv = await podWs.ReceiveAsync(podBuf, new CancellationTokenSource(TimeSpan.FromSeconds(3)).Token);
            var podJson = Encoding.UTF8.GetString(podBuf, 0, podRecv.Count);
            Assert.Contains("logs.managedmod.set-level", podJson);
            Assert.Contains("Debug", podJson);

            // 7b. Verify ORCHESTRATOR-003: module auth spoofing downgrade, browser-only sandbox.signals, and terminal-origin ban on shell.events
            using var spoofedWs = new ClientWebSocket();
            await spoofedWs.ConnectAsync(new Uri($"{wsBase}/api/orchestrator/bus/ws?peer=sandbox&kind=module"), CancellationToken.None);
            var peersAfterSpoof = await http.GetFromJsonAsync<List<BusPeerDto>>("/api/orchestrator/bus/peers");
            Assert.Contains(peersAfterSpoof!, p => p.PeerId == "sandbox" && p.Kind == "browser");

            using var realSandboxWs = new ClientWebSocket();
            realSandboxWs.Options.SetRequestHeader(LunaBusHeaders.ModuleSecretHeader, busHub.ModuleSecret);
            await realSandboxWs.ConnectAsync(new Uri($"{wsBase}/api/orchestrator/bus/ws?peer=sandbox&kind=module"), CancellationToken.None);

            // Spoofed (unauthenticated) peer cannot publish on sandbox.signals
            var spoofSignal = new LunaBusMessage
            {
                Id = Guid.NewGuid().ToString("D"),
                Exchange = LunaBusExchanges.SandboxSignals,
                RoutingKey = "sandbox.signal.attention",
                Payload = LunaBusMessage.ToJsonElement(new { spoofed = true }),
                SourceId = "sandbox-spoof",
                Ttl = 4
            };
            await spoofedWs.SendAsync(Encoding.UTF8.GetBytes(JsonSerializer.Serialize(spoofSignal, LunaBusJson.SerializerOptions)), WebSocketMessageType.Text, true, CancellationToken.None);

            // Terminal-originated message on shell.events is BANNED (must not reach podWs or browserWs)
            var bannedBackendEvent = new LunaBusMessage
            {
                Id = Guid.NewGuid().ToString("D"),
                Exchange = LunaBusExchanges.ShellEvents,
                RoutingKey = "workspace.config.updated",
                Payload = LunaBusMessage.ToJsonElement(new { origin = "terminal", banned = true }),
                SourceId = "sandbox-real",
                Ttl = 4,
                Headers = new Dictionary<string, JsonElement>
                {
                    [LunaBusHeaders.Origin] = LunaBusMessage.ToJsonElement("terminal")!.Value,
                    [LunaBusHeaders.FrontendOnly] = LunaBusMessage.ToJsonElement(true)!.Value
                }
            };
            await realSandboxWs.SendAsync(Encoding.UTF8.GetBytes(JsonSerializer.Serialize(bannedBackendEvent, LunaBusJson.SerializerOptions)), WebSocketMessageType.Text, true, CancellationToken.None);

            // Legitimate authenticated sandbox signal on sandbox.signals reaches browserWs ONLY (never podWs)
            var realSignal = new LunaBusMessage
            {
                Id = Guid.NewGuid().ToString("D"),
                Exchange = LunaBusExchanges.SandboxSignals,
                RoutingKey = "sandbox.signal.attention",
                Payload = LunaBusMessage.ToJsonElement(new { signalId = "sig-ok", origin = "terminal", frontendOnly = true }),
                SourceId = "sandbox-real",
                Ttl = 4
            };
            await realSandboxWs.SendAsync(Encoding.UTF8.GetBytes(JsonSerializer.Serialize(realSignal, LunaBusJson.SerializerOptions)), WebSocketMessageType.Text, true, CancellationToken.None);

            var sigRecv = await browserWs.ReceiveAsync(browserBuf, new CancellationTokenSource(TimeSpan.FromSeconds(3)).Token);
            var sigJson = Encoding.UTF8.GetString(browserBuf, 0, sigRecv.Count);
            Assert.Contains("sig-ok", sigJson);
            Assert.DoesNotContain("spoofed", sigJson);
            Assert.DoesNotContain("banned", sigJson);

            // Confirm podWs (backend module) did NOT receive either the sandbox.signal or the banned terminal event
            using var noMsgCts = new CancellationTokenSource(TimeSpan.FromMilliseconds(250));
            await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
                await podWs.ReceiveAsync(podBuf, noMsgCts.Token));

            // 8. Stop managed module -> transitions to Stopped and returns 503 on its prefix
            var stopResp = await http.PostAsync("/api/orchestrator/modules/managedmod/stop", null);
            Assert.Equal(HttpStatusCode.OK, stopResp.StatusCode);
            var afterStopResp = await http.GetAsync("/api/managed/echo");
            Assert.Equal(HttpStatusCode.ServiceUnavailable, afterStopResp.StatusCode);

            await orchApp.StopAsync();
        }
        finally
        {
            await backendApp.StopAsync();
            if (Directory.Exists(tempRoot)) Directory.Delete(tempRoot, recursive: true);
        }
    }

    private static async Task WaitUntilAsync(Func<Task<bool>> predicate, TimeSpan timeout)
    {
        var deadline = DateTime.UtcNow + timeout;
        while (DateTime.UtcNow < deadline)
        {
            if (await predicate()) return;
            await Task.Delay(50);
        }
        Assert.True(await predicate(), "Timed out waiting for async condition.");
    }
}
