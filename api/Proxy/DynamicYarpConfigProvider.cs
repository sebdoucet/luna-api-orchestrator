using LunaApiOrchestrator.Dtos;
using LunaApiOrchestrator.Models;
using Microsoft.Extensions.Primitives;
using Yarp.ReverseProxy.Configuration;
using Yarp.ReverseProxy.Forwarder;

namespace LunaApiOrchestrator.Proxy;

/// <summary>
/// Thread-safe dynamic YARP <see cref="IProxyConfigProvider"/> that atomically reloads
/// routes and clusters whenever modules enter or leave routable states (<c>Healthy</c>/<c>Degraded</c>).
/// </summary>
public sealed class DynamicYarpConfigProvider : IProxyConfigProvider
{
    private readonly object _lock = new();
    private volatile InMemoryProxyConfig _current = new([], []);
    private volatile IReadOnlyList<ActiveRouteDto> _activeRoutes = [];

    public IProxyConfig GetConfig() => _current;

    public IReadOnlyList<ActiveRouteDto> GetActiveRoutes() => _activeRoutes;

    public void UpdateFromSnapshots(IEnumerable<ModuleRuntimeSnapshot> snapshots)
    {
        var routable = snapshots
            .Where(s => (s.State is ModuleLifecycleState.Healthy or ModuleLifecycleState.Degraded)
                && !string.IsNullOrWhiteSpace(s.Endpoint))
            .ToList();

        var clusters = new List<ClusterConfig>(routable.Count);
        var routeDescriptors = new List<(ModuleRuntimeSnapshot Snapshot, string Prefix, string ClusterId)>();

        foreach (var snap in routable)
        {
            var manifest = snap.Discovered.Manifest;
            var clusterId = $"cluster-{manifest.Id}";

            var requestConfig = manifest.Routing.Streaming
                ? new ForwarderRequestConfig
                {
                    ActivityTimeout = Timeout.InfiniteTimeSpan,
                    AllowResponseBuffering = false
                }
                : new ForwarderRequestConfig
                {
                    ActivityTimeout = TimeSpan.FromSeconds(Math.Max(5, manifest.Routing.TimeoutSeconds))
                };

            clusters.Add(new ClusterConfig
            {
                ClusterId = clusterId,
                Destinations = new Dictionary<string, DestinationConfig>(StringComparer.OrdinalIgnoreCase)
                {
                    ["primary"] = new DestinationConfig
                    {
                        Address = snap.Endpoint!
                    }
                },
                HttpRequest = requestConfig
            });

            foreach (var rawPrefix in manifest.Routing.Prefixes)
            {
                var normalized = NormalizePrefix(rawPrefix);
                if (!string.IsNullOrEmpty(normalized))
                {
                    routeDescriptors.Add((snap, normalized, clusterId));
                }
            }
        }

        // Order by priority descending, then prefix length descending, then alphabetical
        var ordered = routeDescriptors
            .OrderByDescending(d => d.Snapshot.Discovered.Manifest.Routing.Priority)
            .ThenByDescending(d => d.Prefix.Length)
            .ThenBy(d => d.Prefix, StringComparer.OrdinalIgnoreCase)
            .ToList();

        var routes = new List<RouteConfig>(ordered.Count);
        var dtos = new List<ActiveRouteDto>(ordered.Count);

        for (var i = 0; i < ordered.Count; i++)
        {
            var (snap, prefix, clusterId) = ordered[i];
            var manifest = snap.Discovered.Manifest;
            var routeId = $"route-{manifest.Id}-{i}";

            routes.Add(new RouteConfig
            {
                RouteId = routeId,
                ClusterId = clusterId,
                Order = i + 1,
                Match = new RouteMatch
                {
                    Path = $"{prefix}/{{**catch-all}}"
                },
                Transforms =
                [
                    new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
                    {
                        ["RequestHeadersCopy"] = "true"
                    },
                    new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
                    {
                        ["ResponseHeadersCopy"] = "true"
                    }
                ]
            });

            dtos.Add(new ActiveRouteDto(
                RouteId: routeId,
                ClusterId: clusterId,
                ModuleId: manifest.Id,
                Prefix: prefix,
                Priority: manifest.Routing.Priority,
                TargetEndpoint: snap.Endpoint!,
                Streaming: manifest.Routing.Streaming,
                State: snap.State.ToString(),
                Ownership: snap.Ownership.ToString().ToLowerInvariant(),
                HealthPath: manifest.Health.Path));
        }

        lock (_lock)
        {
            var previous = _current;
            _current = new InMemoryProxyConfig(routes, clusters);
            _activeRoutes = dtos;
            previous.SignalChange();
        }
    }

    internal static string NormalizePrefix(string raw)
    {
        var trimmed = raw.Trim();
        if (string.IsNullOrEmpty(trimmed)) return string.Empty;
        if (!trimmed.StartsWith('/')) trimmed = "/" + trimmed;
        return trimmed.Length > 1 ? trimmed.TrimEnd('/') : trimmed;
    }

    private sealed class InMemoryProxyConfig : IProxyConfig
    {
        private readonly CancellationTokenSource _cts = new();

        public IReadOnlyList<RouteConfig> Routes { get; }
        public IReadOnlyList<ClusterConfig> Clusters { get; }
        public IChangeToken ChangeToken { get; }

        public InMemoryProxyConfig(IReadOnlyList<RouteConfig> routes, IReadOnlyList<ClusterConfig> clusters)
        {
            Routes = routes;
            Clusters = clusters;
            ChangeToken = new CancellationChangeToken(_cts.Token);
        }

        public void SignalChange()
        {
            try { _cts.Cancel(); } catch { /* ignore */ }
        }
    }
}
