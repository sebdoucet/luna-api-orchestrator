using System.Collections.Concurrent;
using System.Net.WebSockets;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Threading.Channels;
using Luna.NetCore.Bus;
using Luna.NetCore.Observability;
using LunaApiOrchestrator.Models;
using Microsoft.Extensions.Options;

namespace LunaApiOrchestrator.Bus;

/// <summary>
/// WebSocket Bus Hub (<c>/api/orchestrator/bus/ws</c>) bridging browser <c>@aster-js/bus</c>
/// peers and authenticated backend <c>LunaBusClient</c> pods with loop prevention, TTL decrement,
/// 2,048-entry deduplication, module secret authentication, terminal/AI origin taint filtering,
/// browser-only <c>sandbox.signals</c> isolation, and <c>observability.logs</c> interception.
/// </summary>
public sealed class OrchestratorBusHub
{
    public const string HubSourceId = "luna-api-orchestrator";
    private const int DedupCapacity = 2048;

    private readonly ModuleLogStore _logStore;
    private readonly ILogger<OrchestratorBusHub> _logger;
    private readonly byte[] _moduleSecretBytes;

    public string ModuleSecret { get; }

    public OrchestratorBusHub(
        ModuleLogStore logStore,
        IOptions<OrchestratorHostOptions> options,
        ILogger<OrchestratorBusHub> logger)
    {
        _logStore = logStore;
        _logger = logger;

        var configuredSecret = options.Value.BusModuleSecret;
        if (string.IsNullOrWhiteSpace(configuredSecret))
        {
            configuredSecret = Environment.GetEnvironmentVariable("LUNA_BUS_SECRET");
        }
        ModuleSecret = !string.IsNullOrWhiteSpace(configuredSecret)
            ? configuredSecret.Trim()
            : Convert.ToHexString(RandomNumberGenerator.GetBytes(32)).ToLowerInvariant();
        _moduleSecretBytes = Encoding.UTF8.GetBytes(ModuleSecret);
    }

    private sealed class PeerConnection
    {
        public required string ConnectionId { get; init; }
        public required string PeerId { get; init; }
        public required string Kind { get; init; } // "browser" | "module"
        public required DateTimeOffset ConnectedAtUtc { get; init; }
        public required WebSocket Socket { get; init; }
        public required Channel<byte[]> Outbound { get; init; }
        public long MessagesSent;
        public long MessagesReceived;
    }

    private readonly ConcurrentDictionary<string, PeerConnection> _peers = new(StringComparer.Ordinal);
    private readonly object _dedupLock = new();
    private readonly HashSet<string> _seenIds = new(StringComparer.Ordinal);
    private readonly Queue<string> _seenOrder = new();

    public IReadOnlyList<BusPeerInfo> ListPeers() =>
        _peers.Values
            .OrderBy(p => p.Kind, StringComparer.Ordinal)
            .ThenBy(p => p.PeerId, StringComparer.OrdinalIgnoreCase)
            .Select(p => new BusPeerInfo(
                p.ConnectionId,
                p.PeerId,
                p.Kind,
                p.ConnectedAtUtc,
                Interlocked.Read(ref p.MessagesSent),
                Interlocked.Read(ref p.MessagesReceived)))
            .ToList();

    public async Task HandleWebSocketAsync(HttpContext context, CancellationToken ct)
    {
        if (!context.WebSockets.IsWebSocketRequest)
        {
            context.Response.StatusCode = StatusCodes.Status400BadRequest;
            await context.Response.WriteAsJsonAsync(new { error = "WebSocket upgrade required." }, ct);
            return;
        }

        var peerId = context.Request.Query["peer"].ToString();
        var requestedKind = context.Request.Query["kind"].ToString().Trim();
        var suppliedSecret = context.Request.Headers[LunaBusHeaders.ModuleSecretHeader].ToString();
        var isAuthenticatedModule = IsValidModuleSecret(suppliedSecret);

        // Unauthenticated clients are unconditionally downgraded to "browser" (prevents ?peer=sandbox&kind=module spoofing)
        var kind = isAuthenticatedModule && string.Equals(requestedKind, "module", StringComparison.OrdinalIgnoreCase)
            ? "module"
            : "browser";

        if (!isAuthenticatedModule && string.Equals(requestedKind, "module", StringComparison.OrdinalIgnoreCase))
        {
            _logger.LogWarning(
                "Downgraded unauthenticated module peer claim for {PeerId} to browser",
                string.IsNullOrWhiteSpace(peerId) ? "(anonymous)" : peerId.Trim());
        }

        var connectionId = Guid.NewGuid().ToString("N")[..12];
        if (string.IsNullOrWhiteSpace(peerId))
        {
            peerId = $"{kind}-{connectionId}";
        }

        using var socket = await context.WebSockets.AcceptWebSocketAsync();
        var peer = new PeerConnection
        {
            ConnectionId = connectionId,
            PeerId = peerId.Trim(),
            Kind = kind,
            ConnectedAtUtc = DateTimeOffset.UtcNow,
            Socket = socket,
            Outbound = Channel.CreateBounded<byte[]>(new BoundedChannelOptions(512)
            {
                FullMode = BoundedChannelFullMode.DropOldest,
                SingleReader = true,
                SingleWriter = false
            })
        };

        _peers[connectionId] = peer;
        _logger.LogInformation("Bus peer connected: {PeerId} ({Kind}, {ConnectionId})", peer.PeerId, peer.Kind, connectionId);

        using var sessionCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var sendTask = PumpOutboundAsync(peer, sessionCts.Token);
        var recvTask = PumpInboundAsync(peer, sessionCts.Token);

        try
        {
            await Task.WhenAny(sendTask, recvTask);
        }
        finally
        {
            await sessionCts.CancelAsync();
            peer.Outbound.Writer.TryComplete();
            _peers.TryRemove(connectionId, out _);

            try { await Task.WhenAll(sendTask, recvTask); } catch { /* expected */ }

            if (socket.State == WebSocketState.Open)
            {
                try
                {
                    using var closeCts = new CancellationTokenSource(TimeSpan.FromSeconds(1));
                    await socket.CloseAsync(WebSocketCloseStatus.NormalClosure, "closing", closeCts.Token);
                }
                catch { /* ignore */ }
            }

            _logger.LogInformation("Bus peer disconnected: {PeerId} ({Kind}, {ConnectionId})", peer.PeerId, peer.Kind, connectionId);
        }
    }

    public void PublishFromOrchestrator(
        string exchange,
        string routingKey,
        object? payload,
        IReadOnlyDictionary<string, object?>? headers = null,
        string? targetKind = null,
        string? targetId = null)
    {
        var headerMap = new Dictionary<string, JsonElement>(StringComparer.Ordinal);
        if (headers is not null)
        {
            foreach (var kv in headers)
            {
                if (kv.Value is not null)
                {
                    headerMap[kv.Key] = LunaBusMessage.ToJsonElement(kv.Value)!.Value;
                }
            }
        }

        var message = new LunaBusMessage
        {
            Id = Guid.NewGuid().ToString("D"),
            Exchange = exchange,
            RoutingKey = routingKey,
            Payload = LunaBusMessage.ToJsonElement(payload),
            SourceId = HubSourceId,
            TargetId = targetId,
            Timestamp = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
            Ttl = 4,
            Headers = headerMap
        };

        RememberSeenId(message.Id);
        FanOut(message, originConnectionId: null, targetKind: targetKind);
    }

    private async Task PumpInboundAsync(PeerConnection peer, CancellationToken ct)
    {
        var buffer = new byte[32 * 1024];
        using var ms = new MemoryStream();

        while (!ct.IsCancellationRequested && peer.Socket.State == WebSocketState.Open)
        {
            ms.SetLength(0);
            WebSocketReceiveResult result;
            try
            {
                do
                {
                    result = await peer.Socket.ReceiveAsync(buffer, ct);
                    if (result.MessageType == WebSocketMessageType.Close) return;
                    if (result.Count > 0)
                    {
                        ms.Write(buffer, 0, result.Count);
                    }
                }
                while (!result.EndOfMessage);
            }
            catch (OperationCanceledException) { return; }
            catch (WebSocketException) { return; }

            if (result.MessageType != WebSocketMessageType.Text || ms.Length == 0)
            {
                continue;
            }

            LunaBusMessage? msg;
            try
            {
                ms.Position = 0;
                msg = JsonSerializer.Deserialize<LunaBusMessage>(ms, LunaBusJson.SerializerOptions);
            }
            catch
            {
                continue;
            }

            if (msg is null || string.IsNullOrWhiteSpace(msg.Id) || string.IsNullOrWhiteSpace(msg.Exchange))
            {
                continue;
            }

            Interlocked.Increment(ref peer.MessagesReceived);

            if (!RememberSeenId(msg.Id))
            {
                continue;
            }

            var currentTtl = msg.Ttl ?? 4;
            if (currentTtl <= 0)
            {
                continue;
            }

            // 1. Dedicated browser-only sandbox.signals exchange (authenticated sandbox module -> browser peers ONLY)
            if (string.Equals(msg.Exchange, LunaBusExchanges.SandboxSignals, StringComparison.Ordinal))
            {
                if (!IsAuthorizedSandboxSignalPublisher(peer)
                    || !msg.RoutingKey.StartsWith(LunaBusExchanges.SandboxSignalPrefix, StringComparison.Ordinal))
                {
                    _logger.LogWarning(
                        "Dropped unauthorized sandbox.signals frame from peer {PeerId} ({Kind}) with key {RoutingKey}",
                        peer.PeerId, peer.Kind, msg.RoutingKey);
                    continue;
                }

                var enrichedHeaders = new Dictionary<string, JsonElement>(msg.Headers, StringComparer.Ordinal)
                {
                    [LunaBusHeaders.Origin] = LunaBusMessage.ToJsonElement("terminal")!.Value,
                    [LunaBusHeaders.FrontendOnly] = LunaBusMessage.ToJsonElement(true)!.Value
                };

                var forwardedSignal = msg with
                {
                    Ttl = currentTtl - 1,
                    TargetId = null, // Never target a backend module peer
                    Headers = enrichedHeaders
                };
                if (forwardedSignal.Ttl > 0)
                {
                    FanOut(forwardedSignal, originConnectionId: peer.ConnectionId, targetKind: "browser");
                }
                continue;
            }

            // 2. Global terminal/AI origin taint ban: terminal-flagged events are BANNED on all non-sandbox.signals exchanges
            if (msg.IsTerminalOriginated())
            {
                _logger.LogWarning(
                    "Banned terminal-originated event from {PeerId} ({Kind}) on exchange {Exchange} key {RoutingKey}",
                    peer.PeerId, peer.Kind, msg.Exchange, msg.RoutingKey);
                continue;
            }

            // 3. Intercept observability.logs -> persist into ModuleLogStore and fan out ONLY to browser peers
            if (string.Equals(msg.Exchange, LunaBusLoggerProvider.LogsExchange, StringComparison.Ordinal))
            {
                var ingested = HandleObservabilityLogMessage(peer, msg);
                if (ingested is not null)
                {
                    var enriched = msg with
                    {
                        Payload = LunaBusMessage.ToJsonElement(new LunaLogBatchPayload(ingested)),
                        Ttl = currentTtl - 1
                    };
                    if (enriched.Ttl > 0)
                    {
                        FanOut(enriched, originConnectionId: peer.ConnectionId, targetKind: "browser");
                    }
                }
                continue;
            }

            var forwarded = msg with { Ttl = currentTtl - 1 };
            if (forwarded.Ttl > 0)
            {
                FanOut(forwarded, originConnectionId: peer.ConnectionId, targetKind: null);
            }
        }
    }

    private bool IsValidModuleSecret(string? supplied)
    {
        if (string.IsNullOrWhiteSpace(supplied)) return false;
        var suppliedBytes = Encoding.UTF8.GetBytes(supplied.Trim());
        return suppliedBytes.Length == _moduleSecretBytes.Length
            && CryptographicOperations.FixedTimeEquals(suppliedBytes, _moduleSecretBytes);
    }

    private static bool IsAuthorizedSandboxSignalPublisher(PeerConnection peer)
    {
        if (!string.Equals(peer.Kind, "module", StringComparison.Ordinal)) return false;
        return string.Equals(peer.PeerId, "sandbox", StringComparison.OrdinalIgnoreCase)
            || string.Equals(peer.PeerId, "luna-sandbox", StringComparison.OrdinalIgnoreCase)
            || peer.PeerId.StartsWith("sandbox-", StringComparison.OrdinalIgnoreCase)
            || peer.PeerId.StartsWith("luna-sandbox-", StringComparison.OrdinalIgnoreCase);
    }

    private IReadOnlyList<LunaLogRecord>? HandleObservabilityLogMessage(PeerConnection peer, LunaBusMessage msg)
    {
        var batch = msg.DeserializePayload<LunaLogBatchPayload>();
        if (batch?.Records is { Count: > 0 })
        {
            var moduleId = ResolveLogModuleId(peer, msg, batch.Records[0].ServiceName);
            return _logStore.AppendBatch(moduleId, batch.Records);
        }

        // Also accept single-record payloads defensively
        var single = msg.DeserializePayload<LunaLogRecord>();
        if (single is not null && !string.IsNullOrWhiteSpace(single.Body))
        {
            var moduleId = ResolveLogModuleId(peer, msg, single.ServiceName);
            return [_logStore.Append(moduleId, single)];
        }

        return null;
    }

    private static string ResolveLogModuleId(PeerConnection peer, LunaBusMessage msg, string? recordService)
    {
        if (!string.IsNullOrWhiteSpace(recordService)) return recordService.Trim().ToLowerInvariant();
        if (msg.RoutingKey.StartsWith("logs.", StringComparison.OrdinalIgnoreCase))
        {
            var parts = msg.RoutingKey.Split('.', StringSplitOptions.RemoveEmptyEntries);
            if (parts.Length >= 2) return parts[1].ToLowerInvariant();
        }
        return peer.PeerId.Trim().ToLowerInvariant();
    }

    private void FanOut(LunaBusMessage message, string? originConnectionId, string? targetKind)
    {
        var bytes = Encoding.UTF8.GetBytes(JsonSerializer.Serialize(message, LunaBusJson.SerializerOptions));

        if (!string.IsNullOrWhiteSpace(message.TargetId))
        {
            var deliveredToTarget = false;
            foreach (var peer in _peers.Values)
            {
                if (originConnectionId is not null && string.Equals(peer.ConnectionId, originConnectionId, StringComparison.Ordinal))
                {
                    continue;
                }
                if (!string.Equals(peer.PeerId, message.TargetId, StringComparison.Ordinal))
                {
                    continue;
                }
                if (targetKind is not null && !string.Equals(peer.Kind, targetKind, StringComparison.OrdinalIgnoreCase))
                {
                    continue;
                }
                if (peer.Socket.State != WebSocketState.Open) continue;

                if (peer.Outbound.Writer.TryWrite(bytes))
                {
                    Interlocked.Increment(ref peer.MessagesSent);
                    deliveredToTarget = true;
                }
            }

            if (deliveredToTarget)
            {
                return;
            }
        }

        foreach (var peer in _peers.Values)
        {
            if (originConnectionId is not null && string.Equals(peer.ConnectionId, originConnectionId, StringComparison.Ordinal))
            {
                continue;
            }
            if (targetKind is not null && !string.Equals(peer.Kind, targetKind, StringComparison.OrdinalIgnoreCase))
            {
                continue;
            }
            if (peer.Socket.State != WebSocketState.Open) continue;

            if (peer.Outbound.Writer.TryWrite(bytes))
            {
                Interlocked.Increment(ref peer.MessagesSent);
            }
        }
    }

    private static async Task PumpOutboundAsync(PeerConnection peer, CancellationToken ct)
    {
        try
        {
            await foreach (var frame in peer.Outbound.Reader.ReadAllAsync(ct))
            {
                if (peer.Socket.State != WebSocketState.Open) break;
                await peer.Socket.SendAsync(frame, WebSocketMessageType.Text, endOfMessage: true, ct);
            }
        }
        catch (OperationCanceledException) { }
        catch (WebSocketException) { }
    }

    private bool RememberSeenId(string id)
    {
        lock (_dedupLock)
        {
            if (!_seenIds.Add(id)) return false;
            _seenOrder.Enqueue(id);
            while (_seenOrder.Count > DedupCapacity)
            {
                var evicted = _seenOrder.Dequeue();
                _seenIds.Remove(evicted);
            }
            return true;
        }
    }
}
