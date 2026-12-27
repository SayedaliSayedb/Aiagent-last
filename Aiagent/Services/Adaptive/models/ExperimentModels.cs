namespace Aiagent.Services.Adaptive.models;

public enum ExperimentStatus { Idle, Running, Completed, Failed, Cancelled }

public sealed record ExperimentRequest
{
    public int Concurrency { get; init; } = 6;
    public int RequestsPerUser { get; init; } = 10;
    public int TimeoutSeconds { get; init; } = 60;
    public int FixedTarget { get; init; } = 4;
    public double WarmupFraction { get; init; } = 0.15;
    public string? SystemPrompt { get; init; }
}

public sealed record ScenarioResult
{
    public required string ScenarioName { get; init; }
    public int TotalRequests { get; init; }
    public int MeasuredRequests { get; init; }
    public int Successful { get; init; }
    public int Failed { get; init; }

    public double TtftP50 { get; init; }
    public double TtftP95 { get; init; }
    public double TtftP99 { get; init; }
    public double TpotP50 { get; init; }
    public double TpotP95 { get; init; }
    public double TpotP99 { get; init; }

    public double GoodputRps { get; init; }
    public double SloPassRate { get; init; }
    public long ControlChanges { get; init; } // <-- از int به long تغییر کرد
}

public sealed class ExperimentRun
{
    public required string RunId { get; init; }
    public required ExperimentRequest Request { get; init; }
    public ExperimentStatus Status { get; set; } = ExperimentStatus.Idle;
    public DateTimeOffset StartedAt { get; init; } = DateTimeOffset.UtcNow;
    public DateTimeOffset? CompletedAt { get; set; }
    public string? Error { get; set; }
    public string? CurrentScenario { get; set; }
    public List<ScenarioResult> Results { get; } = new();
    internal CancellationTokenSource? Cts { get; set; }
}