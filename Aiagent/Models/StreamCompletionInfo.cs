namespace Aiagent.Models;

/// <summary>متریک واقعی نوبت تولید که از سمت موتور مدل به کلاینت ارسال می‌شود.</summary>
public sealed class StreamCompletionInfo
{
    public int OutputTokens { get; init; }
    public string? ErrorMessage { get; init; }
    /// <summary>زمان از ثبت prompt روی سرور تا اولین توکن نمونه‌گیری‌شده، بر حسب میلی‌ثانیه.</summary>
    public double ServerTtftMs { get; init; }
    /// <summary>زمان واقعی انتظار در صف زمان‌بند، از ورود درخواست تا پذیرش توسط موتور.</summary>
    public double QueueWaitMs { get; init; }
    /// <summary>زمان از پذیرش توسط موتور تا اولین توکن تولیدشده.</summary>
    public double InferenceTtftMs { get; init; }
    /// <summary>فاصله زمانی بین اولین و آخرین توکن خروجی مدل، بر حسب میلی‌ثانیه.</summary>
    public double GenerationDurationMs { get; init; }
    /// <summary>میانگین فاصله بین توکن‌ها = duration / (N-1).</summary>
    public double TpotMs { get; init; }
    public DateTimeOffset CompletedAt { get; init; } = DateTimeOffset.UtcNow;
}
