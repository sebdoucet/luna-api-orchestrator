namespace LunaApiOrchestrator.Proxy;

/// <summary>
/// ARCH-001 team-readiness hook for gateway authentication & Level-0 Platform Admin authorization.
/// Default local implementation is a pass-through no-op.
/// </summary>
public interface IOrchestratorAuthHook
{
    ValueTask<bool> AuthorizeAsync(HttpContext context, bool isControlPlane, CancellationToken ct = default);
}

public sealed class NoOpOrchestratorAuthHook : IOrchestratorAuthHook
{
    public ValueTask<bool> AuthorizeAsync(HttpContext context, bool isControlPlane, CancellationToken ct = default) =>
        ValueTask.FromResult(true);
}
