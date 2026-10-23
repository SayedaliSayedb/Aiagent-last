using System.Collections.Concurrent;
using System.Diagnostics;
using Aiagent.Models;

namespace Aiagent.Services.Metrics;

public sealed record GenerationCompletionMetric
{
    public DateTimeOffset CompletedAt { get; init; }
    public int OutputTokens { get; init; }
    public double ServerTtftMs { get; init; }
    public double GenerationDurationMs { get; init; }
    public double TpotMs { get; init; }
    public double RequestTps { get; init; }
}

public interface IMetricsCollector
{
    void RecordTtft(double ms);
    void RecordItl(double ms);
    void RecordTokens(int count);
    void RecordCompletion(GenerationCompletionMetric completion);
    IReadOnlyList<GenerationCompletionMetric> GetRecentCompletions(int count = 25);
    void RecordNoKvSlot();
    void RecordTimeout();
    void RecordBatch();
    MetricSample Snapshot();
    event Action<MetricSample>? OnSample;
}

public sealed class MetricsCollector : IMetricsCollector, IDisposable
{
    private const int WindowSize = 500;
    private const int MaxRecentCompletions = 500;
    private static readonly long FiveSecondsTicks = 5L * Stopwatch.Frequency;
    private static readonly long TenSecondsTicks = 10L * Stopwatch.Frequency;

    private readonly ConcurrentQueue<double> _ttft = new();
    private readonly ConcurrentQueue<double> _itl = new();
    private readonly ConcurrentQueue<double> _tpotAverages = new();
    private readonly ConcurrentQueue<(long Timestamp, int Count)> _tokensPerSecWindow = new();
    private readonly ConcurrentQueue<long> _batchesPerSecWindow = new();
    private readonly object _completionLock = new();
    private readonly List<GenerationCompletionMetric> _recentCompletions = new();

    private int _noKvSlotCount;
    private int _timeoutCount;
    private long _totalTokens;
    private long _completedResponses;
    private double _peakTokensPerSecond;
    private double _peakResponseTps;
    private GenerationCompletionMetric? _maxCompletion;
    private readonly long _startTimestamp = Stopwatch.GetTimestamp();
    private readonly DateTimeOffset _startedAtUtc = DateTimeOffset.UtcNow;
    private readonly Timer _sampler;
    private readonly ILogger<MetricsCollector> _logger;
    private readonly IGpuMonitor _gpu;

    public Func<int>? ActiveConversationsProvider { get; set; }
    public Func<int>? ActiveSequencesProvider { get; set; }
    public Func<int>? MaxSequencesProvider { get; set; }
    public Func<int>? QueuedRequestsProvider { get; set; }
    public Func<double>? KvCacheUsageProvider { get; set; }
    public Func<double>? TargetTtftMsProvider { get; set; }
    public Func<double>? TargetTpotMsProvider { get; set; }

    public event Action<MetricSample>? OnSample;

    public MetricsCollector(IGpuMonitor gpu, ILogger<MetricsCollector> logger)
    {
        _gpu = gpu;
        _logger = logger;
        _sampler = new Timer(_ => Sample(), null, TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(1));
    }

    public void RecordTtft(double ms)
    {
        if (!double.IsFinite(ms) || ms < 0) return;
        _ttft.Enqueue(ms);
        TrimQueue(_ttft);
    }

    public void RecordItl(double ms)
    {
        if (!double.IsFinite(ms) || ms < 0) return;
        _itl.Enqueue(ms);
        TrimQueue(_itl);
    }

    public void RecordTokens(int count)
    {
        if (count <= 0) return;
        Interlocked.Add(ref _totalTokens, count);
        _tokensPerSecWindow.Enqueue((Stopwatch.GetTimestamp(), count));
    }

    public void RecordCompletion(GenerationCompletionMetric completion)
    {
        if (completion is null) return;

        lock (_completionLock)
        {
            _completedResponses++;
            _recentCompletions.Add(completion);
            if (_recentCompletions.Count > MaxRecentCompletions)
                _recentCompletions.RemoveRange(0, _recentCompletions.Count - MaxRecentCompletions);

            if (completion.TpotMs > 0)
            {
                _tpotAverages.Enqueue(completion.TpotMs);
                while (_tpotAverages.Count > WindowSize) _tpotAverages.TryDequeue(out _);
            }

            if (_maxCompletion is null || completion.OutputTokens >= _maxCompletion.OutputTokens)
                _maxCompletion = completion;
            if (double.IsFinite(completion.RequestTps) && completion.RequestTps > _peakResponseTps)
                _peakResponseTps = completion.RequestTps;
        }
    }

    public IReadOnlyList<GenerationCompletionMetric> GetRecentCompletions(int count = 25)
    {
        count = Math.Clamp(count, 1, MaxRecentCompletions);
        lock (_completionLock)
        {
            return _recentCompletions
                .TakeLast(count)
                .Reverse()
                .ToArray();
        }
    }

    public void RecordNoKvSlot() => Interlocked.Increment(ref _noKvSlotCount);
    public void RecordTimeout() => Interlocked.Increment(ref _timeoutCount);
    public void RecordBatch() => _batchesPerSecWindow.Enqueue(Stopwatch.GetTimestamp());

    public MetricSample Snapshot()
    {
        var ttftArr = _ttft.ToArray();
        var itlArr = _itl.ToArray();
        var tpotArr = _tpotAverages.ToArray();
        var gpu = _gpu.Read();
        var nowTimestamp = Stopwatch.GetTimestamp();
        var uptimeSeconds = Math.Max(0.1, (nowTimestamp - _startTimestamp) / (double)Stopwatch.Frequency);

        var sample = new MetricSample
        {
            Timestamp = DateTimeOffset.UtcNow,
            TtftP50 = Percentile(ttftArr, 50),
            TtftP95 = Percentile(ttftArr, 95),
            TtftP99 = Percentile(ttftArr, 99),
            TtftSampleCount = ttftArr.Length,

            ItlP50 = Percentile(itlArr, 50),
            ItlP95 = Percentile(itlArr, 95),
            ItlP99 = Percentile(itlArr, 99),
            ItlSampleCount = itlArr.Length,

            TpotP50 = Percentile(tpotArr, 50),
            TpotP95 = Percentile(tpotArr, 95),
            TpotP99 = Percentile(tpotArr, 99),
            TpotSampleCount = tpotArr.Length,

            NoKvSlotCount = Volatile.Read(ref _noKvSlotCount),
            TimeoutCount = Volatile.Read(ref _timeoutCount),
            GpuUtilizationPercent = gpu?.UtilizationPercent ?? 0,
            GpuMemoryUsedMb = gpu?.MemoryUsedMb ?? 0,
            GpuMemoryTotalMb = gpu?.MemoryTotalMb ?? 0,
            GpuTemperature = gpu?.Temperature ?? 0,
            ProcessRamMb = GC.GetTotalMemory(false) / (1024.0 * 1024.0),
            ActiveConversations = ActiveConversationsProvider?.Invoke() ?? 0,
            ActiveSequences = ActiveSequencesProvider?.Invoke() ?? 0,
            MaxSequences = MaxSequencesProvider?.Invoke() ?? 0,
            QueuedRequests = QueuedRequestsProvider?.Invoke() ?? 0,
            KvCacheUsagePercent = KvCacheUsageProvider?.Invoke() ?? 0,
            TotalOutputTokens = Interlocked.Read(ref _totalTokens),
            UptimeSeconds = uptimeSeconds,
            AverageTokensPerSecond = Interlocked.Read(ref _totalTokens) / uptimeSeconds,
            StartedAt = _startedAtUtc
        };

        var tokensInWindow = _tokensPerSecWindow.ToArray()
            .Where(e => nowTimestamp - e.Timestamp < FiveSecondsTicks)
            .Sum(e => (long)e.Count);
        var elapsedWindowSeconds = Math.Clamp(uptimeSeconds, 0.1, 5.0);
        sample.TokensPerSecond = tokensInWindow / elapsedWindowSeconds;
        sample.BatchesPerSecond = _batchesPerSecWindow.Count(t => nowTimestamp - t < FiveSecondsTicks) / elapsedWindowSeconds;

        var ttftLimit = TargetTtftMsProvider?.Invoke() ?? 3000;
        var tpotLimit = TargetTpotMsProvider?.Invoke() ?? 150;

        lock (_completionLock)
        {
            sample.CompletedResponses = _completedResponses;
            if (_maxCompletion is not null)
            {
                sample.MaxOutputTokensPerResponse = _maxCompletion.OutputTokens;
                sample.MaxOutputTokensAt = _maxCompletion.CompletedAt;
                sample.MaxOutputTokensRequestTps = _maxCompletion.RequestTps;
                sample.MaxOutputTokensServerTtftMs = _maxCompletion.ServerTtftMs;
                sample.MaxOutputTokensGenerationDurationMs = _maxCompletion.GenerationDurationMs;
                sample.MaxOutputTokensTpotMs = _maxCompletion.TpotMs;
            }
            sample.MaxResponseTps = _peakResponseTps;
            if (sample.TokensPerSecond > _peakTokensPerSecond)
                _peakTokensPerSecond = sample.TokensPerSecond;
            sample.PeakTokensPerSecond = _peakTokensPerSecond;

            var cutoff = DateTimeOffset.UtcNow.AddSeconds(-60);
            var recent = _recentCompletions.Where(c => c.CompletedAt >= cutoff).ToList();
            var successfulInWindow = recent.Count(c => c.ServerTtftMs <= ttftLimit && c.TpotMs <= tpotLimit);

            sample.SuccessfulWithinSlo = successfulInWindow;
            sample.GoodputRps = successfulInWindow / 60.0;
            sample.SloPassRate = recent.Count > 0 ? (successfulInWindow * 100.0 / recent.Count) : 0;
        }

        while (_tokensPerSecWindow.TryPeek(out var tokenEvent)
               && nowTimestamp - tokenEvent.Timestamp > TenSecondsTicks)
            _tokensPerSecWindow.TryDequeue(out _);
        while (_batchesPerSecWindow.TryPeek(out var batchTimestamp)
               && nowTimestamp - batchTimestamp > TenSecondsTicks)
            _batchesPerSecWindow.TryDequeue(out _);

        sample.SloViolated = sample.TtftP95 > 2000 || sample.TpotP95 > 500;
        return sample;
    }

    private void Sample()
    {
        try
        {
            var sample = Snapshot();
            OnSample?.Invoke(sample);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "خطا در نمونه‌برداری متریک");
        }
    }

    private static void TrimQueue(ConcurrentQueue<double> queue)
    {
        while (queue.Count > WindowSize) queue.TryDequeue(out _);
    }

    private static double Percentile(double[] values, int percentile)
    {
        if (values.Length == 0) return 0;
        Array.Sort(values);
        var rank = (percentile / 100.0) * (values.Length - 1);
        var low = (int)Math.Floor(rank);
        var high = (int)Math.Ceiling(rank);
        if (low == high) return values[low];
        return values[low] + (values[high] - values[low]) * (rank - low);
    }

    public void Dispose() => _sampler.Dispose();
}