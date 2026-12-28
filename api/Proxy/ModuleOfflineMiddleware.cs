using LunaApiOrchestrator.Models;
using LunaApiOrchestrator.Services;

namespace LunaApiOrchestrator.Proxy;

/// <summary>
/// Intercepts gateway requests before YARP to run <see cref="IOrchestratorAuthHook"/>
/// and return a structured <c>503 Service Unavailable</c> JSON payload when a requested
/// module prefix belongs to a discovered module that is currently offline.
/// </summary>
public sealed class ModuleOfflineMiddleware(
    RequestDelegate next,
    ModuleRegistryService registry,
    IOrchestratorAuthHook authHook)
{
    public async Task InvokeAsync(HttpContext context)
    {
        var path = context.Request.Path.Value ?? string.Empty;

        var isControlPlane = path.Equals("/api/orchestrator", StringComparison.OrdinalIgnoreCase)
            || path.StartsWith("/api/orchestrator/", StringComparison.OrdinalIgnoreCase);

        if (path.StartsWith("/api/", StringComparison.OrdinalIgnoreCase)
            || path.Equals("/api", StringComparison.OrdinalIgnoreCase))
        {
            var authorized = await authHook.AuthorizeAsync(context, isControlPlane, context.RequestAborted);
            if (!authorized)
            {
                context.Response.StatusCode = StatusCodes.Status403Forbidden;
                await context.Response.WriteAsJsonAsync(new
                {
                    error = "forbidden",
                    message = "Gateway authorization denied."
                }, context.RequestAborted);
                return;
            }
        }

        if (!isControlPlane && path.StartsWith("/api/", StringComparison.OrdinalIgnoreCase))
        {
            var match = registry.FindModuleByRequestPath(path);
            if (match is not null && match.State is not (ModuleLifecycleState.Healthy or ModuleLifecycleState.Degraded))
            {
                context.Response.StatusCode = StatusCodes.Status503ServiceUnavailable;
                context.Response.ContentType = "application/json; charset=utf-8";
                await context.Response.WriteAsJsonAsync(new
                {
                    error = "module_unavailable",
                    moduleId = match.Id,
                    state = match.State.ToString(),
                    message = $"Module '{match.Id}' is currently {match.State.ToString().ToLowerInvariant()}. Start it from Settings -> Modules & APIs."
                }, context.RequestAborted);
                return;
            }
        }

        await next(context);
    }
}
