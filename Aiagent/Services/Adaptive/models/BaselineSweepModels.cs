namespace Aiagent.Services.Adaptive.models;

public enum BaselineSweepStatus { Idle, Running, Completed, Failed, Cancelled }

public sealed record BaselineSweepRequest
{
    public int MinLevel { get; init; } = 1;
    public int MaxLevel { get; init; } = 4;
    public int RequestsPerLevel { get; init; } = 40;
    public int PerRequestTimeoutSeconds { get; init; } = 60;
    public string? SystemPrompt { get; init; }
    public IReadOnlyList<string>? Prompts { get; init; }
    public bool EnableScheduling { get; init; } = true;
    public bool EnableKvCachePolicy { get; init; } = true;
    public bool EnableChunkedPrefill { get; init; } = true;
    public bool RestorePreviousMode { get; init; } = true;
}

public sealed record BaselineLevelResult
{
    public int Concurrency { get; init; }
    public int PlannedRequests { get; init; }
    public int CompletedRequests { get; init; }
    public int Successful { get; init; }
    public int Failed { get; init; }
    public double DurationSeconds { get; init; }
    public double Rps { get; init; }
    public double TtftP50 { get; init; }
    public double TtftP95 { get; init; }
    public double TtftP99 { get; init; }
    public double ServerTtftP50 { get; init; }
    public double ServerTtftP95 { get; init; }
    public double TpotP50 { get; init; }
    public double TpotP95 { get; init; }
    public double TpotP99 { get; init; }
    public double E2eP50 { get; init; }
    public double E2eP95 { get; init; }
    public double SloPassRate { get; init; }
    public double GoodputRps { get; init; }
    public double ErrorRate { get; init; }
    public string? Error { get; init; }
}

public sealed class BaselineSweepRun
{
    public required string SweepId { get; init; }
    public required BaselineSweepRequest Request { get; init; }
    public BaselineSweepStatus Status { get; set; } = BaselineSweepStatus.Idle;
    public DateTimeOffset StartedAt { get; init; } = DateTimeOffset.UtcNow;
    public DateTimeOffset? CompletedAt { get; set; }
    public string? Error { get; set; }
    public int CurrentLevel { get; set; }
    public int CurrentLevelCompletedRequests { get; set; }
    public int CurrentLevelTotalRequests { get; set; }
    public List<BaselineLevelResult> Results { get; } = new();
    public int? EstimatedSaturationConcurrency { get; set; }
    public int? EstimatedMaxGoodputLevel { get; set; }
    public double? EstimatedMaxGoodputRps { get; set; }
    internal CancellationTokenSource? Cts { get; set; }
}