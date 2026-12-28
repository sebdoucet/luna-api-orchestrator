using System.Collections.Concurrent;
using System.Threading.Channels;
using Luna.NetCore.Observability;

namespace LunaApiOrchestrator.Bus;

/// <summary>
/// Centralized per-module ring buffer (1,000 entries/module) of OTel-aligned
/// <see cref="LunaLogRecord"/> entries with live multi-subscriber SSE fan-out.
/// </summary>
public sealed class ModuleLogStore
{
    public const int DefaultMaxEntriesPerModule = 1000;

    private sealed class ModuleBuffer
    {
        public readonly object Lock = new();
        public readonly LinkedList<LunaLogRecord> Entries = new();
        public long NextSequence;
        public readonly ConcurrentDictionary<Guid, Channel<LunaLogRecord>> Subscribers = new();
    }

    private readonly int _maxEntries;
    private readonly ConcurrentDictionary<string, ModuleBuffer> _buffers = new(StringComparer.OrdinalIgnoreCase);

    public ModuleLogStore(int maxEntriesPerModule = DefaultMaxEntriesPerModule)
    {
        _maxEntries = Math.Max(50, maxEntriesPerModule);
    }

    public LunaLogRecord Append(string moduleId, LunaLogRecord record)
    {
        var key = moduleId.Trim().ToLowerInvariant();
        var buf = _buffers.GetOrAdd(key, _ => new ModuleBuffer());

        LunaLogRecord stored;
        lock (buf.Lock)
        {
            var seq = ++buf.NextSequence;
            stored = record with
            {
                Sequence = seq,
                ServiceName = string.IsNullOrWhiteSpace(record.ServiceName) ? key : record.ServiceName
            };
            buf.Entries.AddLast(stored);
            while (buf.Entries.Count > _maxEntries)
            {
                buf.Entries.RemoveFirst();
            }
        }

        foreach (var ch in buf.Subscribers.Values)
        {
            ch.Writer.TryWrite(stored);
        }

        return stored;
    }

    public IReadOnlyList<LunaLogRecord> AppendBatch(string moduleId, IEnumerable<LunaLogRecord> records)
    {
        var added = new List<LunaLogRecord>();
        foreach (var rec in records)
        {
            added.Add(Append(moduleId, rec));
        }
        return added;
    }

    public IReadOnlyList<LunaLogRecord> Query(
        string moduleId,
        int tail = 200,
        string? minLevel = null,
        string? search = null)
    {
        var key = moduleId.Trim().ToLowerInvariant();
        if (!_buffers.TryGetValue(key, out var buf))
        {
            return [];
        }

        var minSeverity = LunaLogRecord.ParseSeverityFloor(minLevel);
        var hasSearch = !string.IsNullOrWhiteSpace(search);
        var query = search?.Trim();
        var limit = Math.Clamp(tail, 1, _maxEntries);

        List<LunaLogRecord> snapshot;
        lock (buf.Lock)
        {
            snapshot = [.. buf.Entries];
        }

        IEnumerable<LunaLogRecord> filtered = snapshot;
        if (minSeverity > 0)
        {
            filtered = filtered.Where(r => r.SeverityNumber >= minSeverity);
        }
        if (hasSearch && query is not null)
        {
            filtered = filtered.Where(r =>
                r.Body.Contains(query, StringComparison.OrdinalIgnoreCase)
                || r.Category.Contains(query, StringComparison.OrdinalIgnoreCase)
                || (r.Exception?.Contains(query, StringComparison.OrdinalIgnoreCase) ?? false)
                || (r.TraceId?.Contains(query, StringComparison.OrdinalIgnoreCase) ?? false));
        }

        var list = filtered.ToList();
        return list.Count <= limit ? list : list.Skip(list.Count - limit).ToList();
    }

    public (IReadOnlyList<LunaLogRecord> Tail, ChannelReader<LunaLogRecord> Reader, IDisposable Subscription) Subscribe(
        string moduleId,
        int tail = 100)
    {
        var key = moduleId.Trim().ToLowerInvariant();
        var buf = _buffers.GetOrAdd(key, _ => new ModuleBuffer());
        var subId = Guid.NewGuid();
        var channel = Channel.CreateBounded<LunaLogRecord>(new BoundedChannelOptions(256)
        {
            FullMode = BoundedChannelFullMode.DropOldest,
            SingleReader = true,
            SingleWriter = false
        });

        List<LunaLogRecord> initial;
        lock (buf.Lock)
        {
            buf.Subscribers[subId] = channel;
            var limit = Math.Clamp(tail, 0, _maxEntries);
            initial = limit == 0
                ? []
                : buf.Entries.Skip(Math.Max(0, buf.Entries.Count - limit)).ToList();
        }

        var disposable = new SubscriptionHandle(buf.Subscribers, subId, channel);
        return (initial, channel.Reader, disposable);
    }

    public void Clear(string moduleId)
    {
        var key = moduleId.Trim().ToLowerInvariant();
        if (_buffers.TryGetValue(key, out var buf))
        {
            lock (buf.Lock)
            {
                buf.Entries.Clear();
            }
        }
    }

    private sealed class SubscriptionHandle(
        ConcurrentDictionary<Guid, Channel<LunaLogRecord>> subscribers,
        Guid id,
        Channel<LunaLogRecord> channel) : IDisposable
    {
        public void Dispose()
        {
            subscribers.TryRemove(id, out _);
            channel.Writer.TryComplete();
        }
    }
}
