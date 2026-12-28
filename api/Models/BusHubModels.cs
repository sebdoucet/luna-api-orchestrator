namespace LunaApiOrchestrator.Models;

public sealed record BusPeerInfo(
    string ConnectionId,
    string PeerId,
    string Kind,
    DateTimeOffset ConnectedAtUtc,
    long MessagesSent,
    long MessagesReceived);

public sealed record OrchestratorEvent(
    string Type,
    DateTimeOffset TimestampUtc,
    string? ModuleId = null,
    string? State = null,
    string? Ownership = null,
    string? Message = null,
    object? Payload = null);
