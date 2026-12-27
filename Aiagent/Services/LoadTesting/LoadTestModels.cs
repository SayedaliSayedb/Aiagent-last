using System.Text.Json.Serialization;

namespace Aiagent.Services.LoadTesting;

// درخواست شروع آزمون
public sealed class LoadTestRequest
{
    public int Concurrency { get; set; } = 4;
    public int RequestsPerUser { get; set; } = 1;
    public int TimeoutSeconds { get; set; } = 120;
    public int TotalRequestCount { get; set; }
    public double ArrivalRatePerSecond { get; set; }
    public int RandomSeed { get; set; }

    public bool EnableScheduling { get; set; }
    public bool EnableKvCachePolicy { get; set; }
    public bool EnableChunkedPrefill { get; set; }

    public string VariantName { get; set; } = "custom";
    public List<string> Prompts { get; set; } = new();
    public string? SystemPrompt { get; set; }
}

// یک اجرای کامل آزمون
public sealed class LoadTestRun
{
    public required string RunId { get; init; }
    public required LoadTestRequest Request { get; init; }
    public required int TotalRequests { get; init; }

    public DateTimeOffset StartedAt { get; init; } = DateTimeOffset.UtcNow;
    public DateTimeOffset? CompletedAt { get; set; }
    public LoadTestStatus Status { get; set; } = LoadTestStatus.Running;
    public string? Error { get; set; }
    internal CancellationTokenSource? Cts { get; set; }

    public int CompletedRequests;
    public List<LoadTestResult> Results { get; } = new();
}

public enum LoadTestStatus { Running, Completed, Failed, Cancelled }

// معیارهای یک درخواست. TTFT و E2E سمت کلاینت و با ساعت monotonic/زمان‌بندی کلاینت اندازه‌گیری می‌شوند؛
// تعداد توکن و TPOT از موتور مدل سمت سرور گزارش می‌شوند.
public sealed class LoadTestResult
{
    public int UserIndex { get; init; }
    public int RequestIndex { get; init; }
    public required string Prompt { get; init; }
    public DateTimeOffset? ScheduledAt { get; set; }
    public DateTimeOffset SentAt { get; set; }
    public DateTimeOffset? CompletedAt { get; set; }
    /// <summary>Delay between the scheduled Poisson arrival and client-side dispatch; not server queue time.</summary>
    public double GeneratorDelayMs { get; set; }
    public double ServerQueueWaitMs { get; set; }
    public double InferenceTtftMs { get; set; }
    public bool WasDispatched { get; set; }

    [JsonPropertyName("ttftMs")]
    public double TtftMs { get; set; }

    [JsonPropertyName("tpotMs")]
    public double TpotMs { get; set; }

    [JsonPropertyName("e2eMs")]
    public double E2EMs { get; set; }

    [JsonPropertyName("serverTtftMs")]
    public double ServerTtftMs { get; set; }

    [JsonPropertyName("generationDurationMs")]
    public double GenerationDurationMs { get; set; }

    [JsonPropertyName("outputTokens")]
    public int OutputTokens { get; set; }

    /// <summary>اگر false باشد، شمارش توکن به دلیل timeout/قطع اتصال فقط حداقل مشاهده‌شده است.</summary>
    [JsonPropertyName("outputTokenCountComplete")]
    public bool OutputTokenCountComplete { get; set; }

    /// <summary>توکن بر ثانیه‌ی تولید پایدار برای همین درخواست: (N-1)/(آخرین-اولین توکن).</summary>
    [JsonPropertyName("requestTps")]
    public double RequestTps { get; set; }

    /// <summary>تعداد قطعه‌های SignalR فقط برای تشخیص رفتار استریم؛ این عدد توکن نیست.</summary>
    [JsonPropertyName("chunkCount")]
    public int ChunkCount { get; set; }

    public bool Success { get; set; }
    public string? ErrorKind { get; set; }
    public string? ErrorMessage { get; set; }
}

// خلاصه‌ی آماری اجرای آزمون
public sealed class LoadTestSummary
{
    public required string RunId { get; init; }
    public required string VariantName { get; init; }
    public int Concurrency { get; init; }
    public int TotalRequests { get; init; }
    public int CompletedRequests { get; init; }
    public int Successful { get; init; }
    public int Failed { get; init; }
    public int Pending { get; init; }
    public double DurationSeconds { get; init; }
    public double ThroughputRps { get; init; }

    /// <summary>مجموع توکن‌های دقیق و مقادیر حداقلِ مشاهده‌شده تقسیم بر بازه‌ی واقعی workload.</summary>
    public double ThroughputTps { get; init; }
    public long TotalOutputTokens { get; init; }
    public bool TotalOutputTokenCountComplete { get; init; }
    public double AverageOutputTokensPerRequest { get; init; }
    public int MaxOutputTokens { get; init; }
    public int MaxOutputTokensUserIndex { get; init; }
    public int MaxOutputTokensRequestIndex { get; init; }
    public bool MaxOutputTokenCountComplete { get; init; }
    public int IncompleteTokenCountRequests { get; init; }
    public double MaxRequestTps { get; init; }
    public double AverageRequestTps { get; init; }

    [JsonPropertyName("ttft")]
    public Percentiles Ttft { get; init; }

    [JsonPropertyName("serverTtft")]
    public Percentiles ServerTtft { get; init; }

    [JsonPropertyName("tpot")]
    public Percentiles Tpot { get; init; }

    [JsonPropertyName("e2e")]
    public Percentiles E2E { get; init; }

    public Dictionary<string, int> ErrorsByKind { get; init; } = new();
}

public readonly record struct Percentiles(
    double P50, double P95, double P99, double Mean, double Max);
