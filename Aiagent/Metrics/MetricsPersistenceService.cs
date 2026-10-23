using Aiagent.Models;
using Aiagent.Services.Storage;
using Parquet;
using Parquet.Serialization;

namespace Aiagent.Services.Metrics;

public class MetricsPersistenceService : BackgroundService
{
    private readonly IMetricsCollector _collector;
    private readonly IStorageService _storage;
    private readonly ILogger<MetricsPersistenceService> _logger;

    private readonly List<MetricSample> _buffer = new();
    private readonly SemaphoreSlim _lock = new(1, 1);

    private static readonly TimeSpan FlushInterval = TimeSpan.FromMinutes(1);
    private const int MaxBufferSize = 720;

    public MetricsPersistenceService(
        IMetricsCollector collector,
        IStorageService storage,
        ILogger<MetricsPersistenceService> logger)
    {
        _collector = collector;
        _storage = storage;
        _logger = logger;
        _collector.OnSample += OnSample;
    }

    private void OnSample(MetricSample sample)
    {
        _ = Task.Run(async () =>
        {
            await _lock.WaitAsync();
            try
            {
                _buffer.Add(sample);
                if (_buffer.Count >= MaxBufferSize)
                    await FlushInternalAsync();
            }
            finally { _lock.Release(); }
        });
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await Task.Delay(FlushInterval, stoppingToken);
                await FlushAsync(stoppingToken);
            }
            catch (OperationCanceledException) { break; }
            catch (Exception ex)
            {
                _logger.LogError(ex, "خطا در ذخیره‌سازی متریک");
            }
        }

        await FlushAsync(CancellationToken.None);
    }

    private async Task FlushAsync(CancellationToken ct)
    {
        await _lock.WaitAsync(ct);
        try { await FlushInternalAsync(); }
        finally { _lock.Release(); }
    }

    private async Task FlushInternalAsync()
    {
        if (_buffer.Count == 0) return;

        var timestamp = DateTime.UtcNow.ToString("yyyy-MM-dd/HH");
        var fileName = $"metrics/{timestamp}/{Guid.NewGuid():N}.parquet";

        try
        {
            var records = _buffer.Select(s => new MetricSampleRecord
            {
                Timestamp = s.Timestamp.UtcDateTime,
                ActiveConversations = s.ActiveConversations,
                ActiveSequences = s.ActiveSequences,
                QueuedRequests = s.QueuedRequests,
                MaxSequences = s.MaxSequences,
                TtftP50 = s.TtftP50,
                TtftP95 = s.TtftP95,
                TtftP99 = s.TtftP99,
                TtftSampleCount = s.TtftSampleCount,
                ItlP50 = s.ItlP50,
                ItlP95 = s.ItlP95,
                ItlP99 = s.ItlP99,
                ItlSampleCount = s.ItlSampleCount,
                TpotP50 = s.TpotP50,
                TpotP95 = s.TpotP95,
                TpotP99 = s.TpotP99,
                TpotSampleCount = s.TpotSampleCount,
                TokensPerSecond = s.TokensPerSecond,
                BatchesPerSecond = s.BatchesPerSecond,
                GoodputRps = s.GoodputRps,
                SloPassRate = s.SloPassRate,
                SuccessfulWithinSlo = s.SuccessfulWithinSlo,
                TotalOutputTokens = s.TotalOutputTokens,
                CompletedResponses = s.CompletedResponses,
                MaxOutputTokensPerResponse = s.MaxOutputTokensPerResponse,
                MaxOutputTokensAt = s.MaxOutputTokensAt?.UtcDateTime,
                MaxOutputTokensRequestTps = s.MaxOutputTokensRequestTps,
                MaxOutputTokensServerTtftMs = s.MaxOutputTokensServerTtftMs,
                MaxOutputTokensGenerationDurationMs = s.MaxOutputTokensGenerationDurationMs,
                MaxOutputTokensTpotMs = s.MaxOutputTokensTpotMs,
                MaxResponseTps = s.MaxResponseTps,
                PeakTokensPerSecond = s.PeakTokensPerSecond,
                AverageTokensPerSecond = s.AverageTokensPerSecond,
                UptimeSeconds = s.UptimeSeconds,
                StartedAt = s.StartedAt.UtcDateTime,
                NoKvSlotCount = s.NoKvSlotCount,
                TimeoutCount = s.TimeoutCount,
                FailedRequests = s.FailedRequests,
                GpuUtilizationPercent = s.GpuUtilizationPercent,
                GpuMemoryUsedMb = s.GpuMemoryUsedMb,
                GpuMemoryTotalMb = s.GpuMemoryTotalMb,
                GpuTemperature = s.GpuTemperature,
                CpuUtilizationPercent = s.CpuUtilizationPercent,
                ProcessRamMb = s.ProcessRamMb,
                KvCacheUsagePercent = s.KvCacheUsagePercent,
                SloViolated = s.SloViolated
            }).ToList();

            using var ms = new MemoryStream();

            await ParquetSerializer.SerializeAsync(
                records, ms,
                new ParquetOptions
                {
                    CompressionMethod = CompressionMethod.Gzip
                });

            await _storage.WriteBytesAsync(fileName, ms.ToArray());

            _logger.LogInformation(
                "✅ {Count} نمونه‌ی متریک در {File} ذخیره شد ({Size} KB)",
                records.Count, fileName, ms.Length / 1024);

            _buffer.Clear();
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "خطا در نوشتن Parquet");
            _buffer.Clear();
        }
    }
}