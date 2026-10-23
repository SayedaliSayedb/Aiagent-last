namespace Aiagent.Services.Metrics;

public sealed class MetricSampleRecord
{
    public DateTime Timestamp { get; set; }
    public int ActiveConversations { get; set; }
    public int ActiveSequences { get; set; }
    public int QueuedRequests { get; set; }
    public int MaxSequences { get; set; }

    public double TtftP50 { get; set; }
    public double TtftP95 { get; set; }
    public double TtftP99 { get; set; }
    public int TtftSampleCount { get; set; }

    public double ItlP50 { get; set; }
    public double ItlP95 { get; set; }
    public double ItlP99 { get; set; }
    public int ItlSampleCount { get; set; }

    public double TpotP50 { get; set; }
    public double TpotP95 { get; set; }
    public double TpotP99 { get; set; }
    public int TpotSampleCount { get; set; }

    public double TokensPerSecond { get; set; }
    public double BatchesPerSecond { get; set; }
    public double GoodputRps { get; set; }
    public double SloPassRate { get; set; }
    public long SuccessfulWithinSlo { get; set; }

    public long TotalOutputTokens { get; set; }
    public long CompletedResponses { get; set; }
    public int MaxOutputTokensPerResponse { get; set; }
    public DateTime? MaxOutputTokensAt { get; set; }
    public double MaxOutputTokensRequestTps { get; set; }
    public double MaxOutputTokensServerTtftMs { get; set; }
    public double MaxOutputTokensGenerationDurationMs { get; set; }
    public double MaxOutputTokensTpotMs { get; set; }
    public double MaxResponseTps { get; set; }
    public double PeakTokensPerSecond { get; set; }
    public double AverageTokensPerSecond { get; set; }
    public double UptimeSeconds { get; set; }
    public DateTime StartedAt { get; set; }

    public int NoKvSlotCount { get; set; }
    public int TimeoutCount { get; set; }
    public int FailedRequests { get; set; }

    public double GpuUtilizationPercent { get; set; }
    public double GpuMemoryUsedMb { get; set; }
    public double GpuMemoryTotalMb { get; set; }
    public double GpuTemperature { get; set; }
    public double CpuUtilizationPercent { get; set; }
    public double ProcessRamMb { get; set; }

    public double KvCacheUsagePercent { get; set; }
    public bool SloViolated { get; set; }
}