using System.Collections.Concurrent;
using System.Threading.Channels;
using LunaApiOrchestrator.Models;

namespace LunaApiOrchestrator.Services;

public sealed class OrchestratorEventBroadcaster
{
    private readonly ConcurrentDictionary<Guid, Channel<OrchestratorEvent>> _subscribers = new();

    public void Publish(OrchestratorEvent evt)
    {
        foreach (var channel in _subscribers.Values)
        {
            channel.Writer.TryWrite(evt);
        }
    }

    public (ChannelReader<OrchestratorEvent> Reader, IDisposable Subscription) Subscribe()
    {
        var id = Guid.NewGuid();
        var channel = Channel.CreateBounded<OrchestratorEvent>(new BoundedChannelOptions(128)
        {
            FullMode = BoundedChannelFullMode.DropOldest,
            SingleReader = true,
            SingleWriter = false
        });
        _subscribers[id] = channel;
        return (channel.Reader, new SubscriptionHandle(_subscribers, id, channel));
    }

    private sealed class SubscriptionHandle(
        ConcurrentDictionary<Guid, Channel<OrchestratorEvent>> map,
        Guid id,
        Channel<OrchestratorEvent> channel) : IDisposable
    {
        public void Dispose()
        {
            map.TryRemove(id, out _);
            channel.Writer.TryComplete();
        }
    }
}
