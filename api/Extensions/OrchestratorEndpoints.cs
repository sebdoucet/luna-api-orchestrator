using Luna.NetCore.Http;
using Luna.NetCore.Results;
using LunaApiOrchestrator.Bus;
using LunaApiOrchestrator.Dtos;
using LunaApiOrchestrator.Proxy;
using LunaApiOrchestrator.Services;

namespace LunaApiOrchestrator.Extensions;

public static class OrchestratorEndpoints
{
    public static WebApplication MapOrchestratorEndpoints(this WebApplication app)
    {
        var group = app.MapGroup("/api/orchestrator");

        group.MapGet("/health", () =>
            TypedResults.Ok(new { ok = true, service = "luna-api-orchestrator" }));

        group.MapGet("/info", (ModuleRegistryService registry, DynamicYarpConfigProvider yarp) =>
        {
            var caps = new List<string> { "reverse-proxy", "bus-hub", "structured-logs", "live-log-level" };
            if (registry.SupportsScaling) caps.Add("scaling");
            if (registry.SupportsDevRebuild) caps.Add("dev-rebuild");

            return TypedResults.Ok(new OrchestratorInfoDto(
                RuntimeMode: registry.RuntimeMode,
                Version: "0.1.0",
                StartedAtUtc: registry.StartedAtUtc,
                UptimeSeconds: Math.Max(0, (DateTimeOffset.UtcNow - registry.StartedAtUtc).TotalSeconds),
                Capabilities: caps,
                Routes: yarp.GetActiveRoutes()));
        });

        group.MapGet("/modules", (ModuleRegistryService registry) =>
            TypedResults.Ok(registry.ListSnapshots().Select(s => s.ToSummaryDto()).ToList()));

        group.MapGet("/modules/{id}", (string id, ModuleRegistryService registry) =>
        {
            var snap = registry.GetSnapshot(id);
            return snap is null
                ? LunaError.NotFound($"Module '{id}' not found.").ToHttpResult()
                : TypedResults.Ok(snap.ToDetailDto());
        });

        group.MapPost("/modules/{id}/start", async (string id, ModuleRegistryService registry, CancellationToken ct) =>
            (await registry.StartModuleAsync(id, ct)).Map(s => s.ToSummaryDto()).ToHttpResult());

        group.MapPost("/modules/{id}/stop", async (string id, ModuleRegistryService registry, CancellationToken ct) =>
            (await registry.StopModuleAsync(id, ct)).Map(s => s.ToSummaryDto()).ToHttpResult());

        group.MapPost("/modules/{id}/restart", async (string id, ModuleRegistryService registry, CancellationToken ct) =>
            (await registry.RestartModuleAsync(id, ct)).Map(s => s.ToSummaryDto()).ToHttpResult());

        group.MapPost("/modules/{id}/rebuild", async (string id, ModuleRegistryService registry, CancellationToken ct) =>
            (await registry.RebuildModuleAsync(id, ct)).Map(s => s.ToSummaryDto()).ToHttpResult());

        group.MapPost("/modules/{id}/scale", async (string id, ScaleModuleRequestDto req, ModuleRegistryService registry, CancellationToken ct) =>
            (await registry.ScaleModuleAsync(id, req.Replicas, ct)).Map(s => s.ToSummaryDto()).ToHttpResult());

        group.MapPatch("/modules/{id}/config", async (
            string id,
            PatchModuleConfigRequestDto req,
            bool? applyImmediately,
            ModuleRegistryService registry,
            CancellationToken ct) =>
            (await registry.UpdateConfigAsync(id, req, applyImmediately ?? false, ct))
                .Map(s => s.ToDetailDto())
                .ToHttpResult());

        group.MapPost("/modules/reload", async (ModuleRegistryService registry, CancellationToken ct) =>
        {
            var scan = await registry.ReloadManifestsAsync(ct);
            return TypedResults.Ok(new
            {
                discovered = scan.Modules.Count,
                errors = scan.Errors,
                modules = registry.ListSnapshots().Select(s => s.ToSummaryDto()).ToList()
            });
        });

        group.MapGet("/modules/{id}/logs", (
            string id,
            int? tail,
            string? minLevel,
            string? q,
            ModuleRegistryService registry,
            ModuleLogStore logStore) =>
        {
            if (registry.GetSnapshot(id) is null)
            {
                return LunaError.NotFound($"Module '{id}' not found.").ToHttpResult();
            }

            var records = logStore.Query(id, tail ?? 200, minLevel, q);
            return TypedResults.Ok(records);
        });

        group.MapGet("/modules/{id}/logs/stream", (
            string id,
            int? tail,
            ModuleRegistryService registry,
            ModuleLogStore logStore) =>
        {
            if (registry.GetSnapshot(id) is null)
            {
                return LunaError.NotFound($"Module '{id}' not found.").ToHttpResult();
            }

            return LunaSseResults.Stream(async (_, writer, streamCt) =>
            {
                var (initial, reader, sub) = logStore.Subscribe(id, tail ?? 100);
                using (sub)
                {
                    foreach (var rec in initial)
                    {
                        await writer.WriteEventAsync(rec, streamCt);
                    }

                    using var heartbeat = new PeriodicTimer(TimeSpan.FromSeconds(15));
                    var readTask = reader.WaitToReadAsync(streamCt).AsTask();
                    var tickTask = heartbeat.WaitForNextTickAsync(streamCt).AsTask();

                    while (!streamCt.IsCancellationRequested)
                    {
                        var completed = await Task.WhenAny(readTask, tickTask);
                        if (completed == readTask)
                        {
                            if (!await readTask) break;
                            while (reader.TryRead(out var next))
                            {
                                await writer.WriteEventAsync(next, streamCt);
                            }
                            readTask = reader.WaitToReadAsync(streamCt).AsTask();
                        }
                        else
                        {
                            if (!await tickTask) break;
                            await writer.WriteCommentAsync("heartbeat", streamCt);
                            tickTask = heartbeat.WaitForNextTickAsync(streamCt).AsTask();
                        }
                    }
                }
            });
        });

        group.MapPut("/modules/{id}/logs/level", (string id, SetLogLevelRequestDto req, ModuleRegistryService registry) =>
            registry.SetBusLogLevel(id, req.MinLevel).Map(s => s.ToSummaryDto()).ToHttpResult());

        group.MapGet("/events/stream", (OrchestratorEventBroadcaster events) =>
            LunaSseResults.Stream(async (_, writer, streamCt) =>
            {
                var (reader, sub) = events.Subscribe();
                using (sub)
                {
                    await writer.WriteCommentAsync("connected", streamCt);

                    using var heartbeat = new PeriodicTimer(TimeSpan.FromSeconds(15));
                    var readTask = reader.WaitToReadAsync(streamCt).AsTask();
                    var tickTask = heartbeat.WaitForNextTickAsync(streamCt).AsTask();

                    while (!streamCt.IsCancellationRequested)
                    {
                        var completed = await Task.WhenAny(readTask, tickTask);
                        if (completed == readTask)
                        {
                            if (!await readTask) break;
                            while (reader.TryRead(out var evt))
                            {
                                await writer.WriteEventAsync(evt, streamCt);
                            }
                            readTask = reader.WaitToReadAsync(streamCt).AsTask();
                        }
                        else
                        {
                            if (!await tickTask) break;
                            await writer.WriteCommentAsync("heartbeat", streamCt);
                            tickTask = heartbeat.WaitForNextTickAsync(streamCt).AsTask();
                        }
                    }
                }
            }));

        group.MapGet("/bus/peers", (OrchestratorBusHub busHub) =>
            TypedResults.Ok(busHub.ListPeers().Select(p => p.ToDto()).ToList()));

        group.Map("/bus/ws", (HttpContext ctx, OrchestratorBusHub busHub) =>
            busHub.HandleWebSocketAsync(ctx, ctx.RequestAborted));

        return app;
    }
}
