using Aiagent.Services.LoadTesting;
using Aiagent.Services.Adaptive.models;

namespace Aiagent.Services.Adaptive.models;

public enum AutoTuneStatus { Idle, Running, Completed, Failed, Cancelled }

public sealed record AutoTuneMachineProfile
{
    public string MachineName { get; init; } = Environment.MachineName;
    public string OperatingSystem { get; init; } = Environment.OSVersion.ToString();
    public string Runtime { get; init; } = System.Runtime.InteropServices.RuntimeInformation.FrameworkDescription;
    public string Architecture { get; init; } = System.Runtime.InteropServices.RuntimeInformation.ProcessArchitecture.ToString();
    public int LogicalProcessors { get; init; } = Environment.ProcessorCount;
    public string ProcessorIdentifier { get; init; } = Environment.GetEnvironmentVariable("PROCESSOR_IDENTIFIER") ?? "Unknown";
    public long AvailableMemoryBytes { get; init; }
    public long TotalPhysicalMemoryBytes { get; init; }
    public long ProcessWorkingSetBytes { get; init; }
    public string ModelPath { get; init; } = string.Empty;
    public long ModelSizeBytes { get; init; }
    public int ContextSize { get; init; }
    public int EngineSequenceLimit { get; init; }
    public int SchedulerConcurrencyLimit { get; init; }
    public int HardConcurrencyLimit { get; init; }
    public int BatchSize { get; init; }
    public int UBatchSize { get; init; }
    public int GpuLayers { get; init; }
    public bool CudaRequested { get; init; }
    public GpuTelemetrySnapshot Gpu { get; init; } = GpuTelemetrySnapshot.Unavailable(0);
}

public sealed record AutoTuneMeasurement
{
    public required string Phase { get; init; }
    public required string Policy { get; init; }
    public string WorkloadProfile { get; init; } = "unknown";
    public double AveragePromptCharacters { get; init; }
    public double P95PromptCharacters { get; init; }
    public int MaxPromptCharacters { get; init; }
    public DateTimeOffset StartedAtUtc { get; init; }
    public DateTimeOffset CompletedAtUtc { get; init; }
    public int Concurrency { get; init; }
    public double ArrivalRatePerSecond { get; init; }
    public int TotalRequests { get; init; }
    public int CompletedRequests { get; init; }
    public int SuccessfulRequests { get; init; }
    public int FailedRequests { get; init; }
    public int SloPassedRequests { get; init; }
    public double ErrorRate { get; init; }
    public double SloPassRate { get; init; }
    public double GoodputRps { get; init; }
    public double ThroughputRps { get; init; }
    public double ThroughputTokensPerSecond { get; init; }
    public double? TtftP50Ms { get; init; }
    /// <summary>Client-visible TTFT: dispatch to first streamed text chunk.</summary>
    public double? TtftP95Ms { get; init; }
    public double? TtftP99Ms { get; init; }
    /// <summary>Server TTFT: prompt submission to first sampled model token; aligns with controller telemetry.</summary>
    public double? ServerTtftP95Ms { get; init; }
    public double? TpotP50Ms { get; init; }
    public double? TpotP95Ms { get; init; }
    public double? TpotP99Ms { get; init; }
    public double? E2EP95Ms { get; init; }
    public double AverageServerQueueWaitMs { get; init; }
    public double AverageInferenceTtftMs { get; init; }
    public double AverageGeneratorDelayMs { get; init; }
    public double DrainWaitMs { get; init; }
    public int ResidualActiveConversations { get; init; }
    public int ResidualQueuedRequests { get; init; }
    public double? GpuMemoryUsedRatio { get; init; }
    public double? GpuUtilizationPercent { get; init; }
    public double? GpuTemperatureCelsius { get; init; }
    public double? GpuPowerDrawWatts { get; init; }
    public bool Stable { get; init; }
    public string StabilityReason { get; init; } = string.Empty;
    public Dictionary<string, int> ErrorsByKind { get; init; } = new();
    public IReadOnlyList<LoadTestResult> Requests { get; init; } = Array.Empty<LoadTestResult>();
}

public sealed class AutoTuneRun
{
    private readonly object _gate = new();
    private readonly List<AutoTuneMeasurement> _measurements = new();

    public required string RunId { get; init; }
    public AutoTuneStatus Status { get; set; } = AutoTuneStatus.Idle;
    public string Stage { get; set; } = "در حال آماده‌سازی";
    public string? CurrentTest { get; set; }
    public int ProgressPercent { get; set; }
    public DateTimeOffset StartedAtUtc { get; init; } = DateTimeOffset.UtcNow;
    public DateTimeOffset? CompletedAtUtc { get; set; }
    public bool FinalizationComplete { get; set; }
    public AutoTuneMachineProfile? MachineProfile { get; set; }
    public double? DerivedTargetTtftMs { get; set; }
    public double? DerivedTargetTpotMs { get; set; }
    public string TargetDerivationDescription { get; set; } = "";
    public int? SafeMaxConcurrency { get; set; }
    public int? OptimalConcurrency { get; set; }
    public bool RlsModelReady { get; set; }
    public string? RecommendedPolicy { get; set; }
    public string RecommendationNote { get; set; } = string.Empty;
    public Dictionary<string, AutoTunePolicyScore> PolicyScores { get; set; } = new(StringComparer.OrdinalIgnoreCase);
    public string? Error { get; set; }
    internal CancellationTokenSource? Cts { get; set; }

    public IReadOnlyList<AutoTuneMeasurement> Measurements
    {
        get { lock (_gate) return _measurements.ToArray(); }
    }

    public void AddMeasurement(AutoTuneMeasurement measurement)
    {
        lock (_gate) _measurements.Add(measurement);
    }
}

public sealed record AutoTunePolicyScore
{
    public string Policy { get; init; } = string.Empty;
    public double CompositeScore { get; init; }
    public double AverageGoodputRps { get; init; }
    public double AverageSloPassRate { get; init; }
    public double AverageErrorRate { get; init; }
    public double AverageTtftP95Ms { get; init; }
    public double AverageServerTtftP95Ms { get; init; }
    public double AverageTpotP95Ms { get; init; }
    public int StableRuns { get; init; }
    public int TotalRuns { get; init; }
    public bool Eligible { get; init; }
    public string Reason { get; init; } = string.Empty;
}
