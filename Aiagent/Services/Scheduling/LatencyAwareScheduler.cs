using Aiagent.Models;
using Microsoft.Extensions.Options;

namespace Aiagent.Services.Scheduling;

/// <summary>
/// زمان‌بند دوصفی با اولویت هزینه و جلوگیری از گرسنگی صف کند.
/// درخواست‌های ارزان معمولاً زودتر پذیرفته می‌شوند، اما Aging و سهمیه‌ی پذیرش
/// مانع می‌شوند درخواست‌های سنگین برای همیشه پشت صف سریع بمانند.
/// </summary>
public sealed class LatencyAwareScheduler : IRequestScheduler
{
    private readonly ILogger<LatencyAwareScheduler> _logger;
    private readonly SchedulingOptions _options;
    private readonly object _lock = new();
    private readonly LinkedList<ConversationState> _fast = new();
    private readonly LinkedList<ConversationState> _slow = new();
    private readonly Dictionary<string, LinkedListNode<ConversationState>> _index = new();
    private long _totalAdmitted;
    private long _totalRejected;
    private int _consecutiveFastAdmissions;

    public LatencyAwareScheduler(ILogger<LatencyAwareScheduler> logger, IOptions<SchedulingOptions> options)
    {
        _logger = logger;
        _options = options.Value;
    }

    public int PendingCount { get { lock (_lock) return _fast.Count + _slow.Count; } }
    public long TotalAdmitted => Interlocked.Read(ref _totalAdmitted);
    public long TotalRejected => Interlocked.Read(ref _totalRejected);

    public void Enqueue(ConversationState state)
    {
        state.EnqueuedAt ??= DateTimeOffset.UtcNow;
        lock (_lock)
        {
            if (_index.ContainsKey(state.ConnectionId))
                return;

            if (_fast.Count + _slow.Count >= Math.Max(1, _options.MaxPendingQueueSize))
            {
                Interlocked.Increment(ref _totalRejected);
                _logger.LogWarning("صف پر است؛ درخواست {ConnectionId} رد شد (queue={Q})",
                    state.ConnectionId, _fast.Count + _slow.Count);
                RejectState(state, "صف سرویس پر است؛ لطفاً کمی بعد تلاش کنید.");
                return;
            }

            var target = state.Cost.IsFast ? _fast : _slow;
            var node = target.AddLast(state);
            _index[state.ConnectionId] = node;
            _logger.LogDebug("صف‌بندی {ConnectionId}: {Tier} (score={Score:F1}, heavy={Heavy})",
                state.ConnectionId, state.Cost.IsFast ? "FAST" : "SLOW", state.Cost.Score, state.Cost.IsHeavy);
        }
    }

    public IReadOnlyList<ConversationState> DequeueAdmittable(int availableSlots, int maxHeavyPrefills)
    {
        if (availableSlots <= 0) return Array.Empty<ConversationState>();

        var admitted = new List<ConversationState>(Math.Min(availableSlots, 64));
        var now = DateTimeOffset.UtcNow;
        var timeout = _options.PendingTimeoutSeconds > 0
            ? TimeSpan.FromSeconds(_options.PendingTimeoutSeconds)
            : Timeout.InfiniteTimeSpan;

        lock (_lock)
        {
            ExpireTimedOut(now, timeout);
            var heavyCount = 0;
            var maxFastStreak = Math.Max(1, _options.MaxConsecutiveFastAdmissions);
            var aging = TimeSpan.FromSeconds(Math.Max(0, _options.SlowQueueAgingSeconds));

            while (admitted.Count < availableSlots)
            {
                var slowIsAged = _slow.First is { } slowFirst &&
                                 slowFirst.Value.EnqueuedAt is { } enqueuedAt &&
                                 aging > TimeSpan.Zero && now - enqueuedAt >= aging;
                var forceSlowTurn = _slow.Count > 0 &&
                                    (slowIsAged || _consecutiveFastAdmissions >= maxFastStreak);

                var preferred = forceSlowTurn ? _slow : _fast;
                var secondary = forceSlowTurn ? _fast : _slow;
                var node = FindEligibleNode(preferred, heavyCount, maxHeavyPrefills);
                var selectedQueue = preferred;

                if (node is null)
                {
                    node = FindEligibleNode(secondary, heavyCount, maxHeavyPrefills);
                    selectedQueue = secondary;
                }

                if (node is null)
                    break;

                var state = node.Value;
                selectedQueue.Remove(node);
                _index.Remove(state.ConnectionId);
                admitted.Add(state);

                if (ReferenceEquals(selectedQueue, _fast))
                    _consecutiveFastAdmissions++;
                else
                    _consecutiveFastAdmissions = 0;

                if (state.Cost.IsHeavy)
                    heavyCount++;
            }
        }

        Interlocked.Add(ref _totalAdmitted, admitted.Count);
        return admitted;
    }

    private static LinkedListNode<ConversationState>? FindEligibleNode(
        LinkedList<ConversationState> queue, int heavyCount, int maxHeavyPrefills)
    {
        for (var node = queue.First; node is not null; node = node.Next)
        {
            if (!node.Value.Cost.IsHeavy || heavyCount < Math.Max(0, maxHeavyPrefills))
                return node;
        }
        return null;
    }

    public void Remove(string connectionId)
    {
        lock (_lock)
        {
            if (_index.TryGetValue(connectionId, out var node))
            {
                node.List?.Remove(node);
                _index.Remove(connectionId);
            }
        }
    }

    public SchedulerSnapshot Snapshot()
    {
        lock (_lock)
        {
            var now = DateTimeOffset.UtcNow;
            var oldestFast = _fast.First?.Value.EnqueuedAt;
            var oldestSlow = _slow.First?.Value.EnqueuedAt;
            var oldest = new[] { oldestFast, oldestSlow }
                .Where(x => x.HasValue)
                .Select(x => x!.Value)
                .DefaultIfEmpty(now)
                .Min();
            var oldestMs = (_fast.Count + _slow.Count) == 0 ? 0 : Math.Max(0, (now - oldest).TotalMilliseconds);

            return new SchedulerSnapshot(
                FastCount: _fast.Count,
                SlowCount: _slow.Count,
                TotalPending: _fast.Count + _slow.Count,
                TotalAdmitted: Interlocked.Read(ref _totalAdmitted),
                TotalRejected: Interlocked.Read(ref _totalRejected),
                OldestPendingMs: oldestMs);
        }
    }

    private void ExpireTimedOut(DateTimeOffset now, TimeSpan timeout)
    {
        if (timeout == Timeout.InfiniteTimeSpan) return;
        ExpireFrom(_fast);
        ExpireFrom(_slow);

        void ExpireFrom(LinkedList<ConversationState> queue)
        {
            var node = queue.First;
            while (node is not null)
            {
                var next = node.Next;
                if (node.Value.EnqueuedAt is { } enqueuedAt && now - enqueuedAt > timeout)
                {
                    queue.Remove(node);
                    _index.Remove(node.Value.ConnectionId);
                    Interlocked.Increment(ref _totalRejected);
                    RejectState(node.Value, "زمان انتظار در صف به پایان رسید.");
                    _logger.LogWarning("درخواست {ConnectionId} به دلیل timeout از صف حذف شد.", node.Value.ConnectionId);
                }
                node = next;
            }
        }
    }

    private static void RejectState(ConversationState state, string message)
    {
        state.ErrorMessage = message;
        state.IsCompleted = true;
        state.IsAdmitted = false;
        try { state.TokenChannel.Writer.TryComplete(); } catch { }
    }
}
