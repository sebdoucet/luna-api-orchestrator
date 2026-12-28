using LunaApiOrchestrator.Models;

namespace LunaApiOrchestrator.Services;

public sealed record HealthProbeOutcome(
    bool IsHealthy,
    int? StatusCode,
    string? MatchedPath,
    string? Error);

public sealed class ModuleHealthProber(IHttpClientFactory httpClientFactory)
{
    public const string HttpClientName = "orchestrator-health-probe";

    public async Task<HealthProbeOutcome> ProbeAsync(
        string baseEndpoint,
        ModuleHealthConfig health,
        CancellationToken ct = default)
    {
        var rawPath = string.IsNullOrWhiteSpace(health.Path) ? "/health" : health.Path;
        var normalizedPath = rawPath.StartsWith('/') ? rawPath : "/" + rawPath;
        var url = baseEndpoint.TrimEnd('/') + normalizedPath;
        var timeout = TimeSpan.FromSeconds(Math.Clamp(health.TimeoutSeconds, 1, 30));
        var client = httpClientFactory.CreateClient(HttpClientName);

        using var probeCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        probeCts.CancelAfter(timeout);

        try
        {
            using var req = new HttpRequestMessage(HttpMethod.Get, url);
            using var resp = await client.SendAsync(req, HttpCompletionOption.ResponseHeadersRead, probeCts.Token);
            var status = (int)resp.StatusCode;
            if (status >= 200 && status < 300)
            {
                return new HealthProbeOutcome(true, status, normalizedPath, null);
            }
            return new HealthProbeOutcome(false, status, null, $"HTTP {status} from {normalizedPath}");
        }
        catch (OperationCanceledException) when (!ct.IsCancellationRequested)
        {
            return new HealthProbeOutcome(false, null, null, $"Health probe timed out after {timeout.TotalSeconds:0.#}s on {normalizedPath}");
        }
        catch (Exception ex)
        {
            return new HealthProbeOutcome(false, null, null, ex.Message);
        }
    }
}
