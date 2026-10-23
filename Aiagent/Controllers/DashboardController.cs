using Aiagent.Models;
using Aiagent.Services.Metrics;
using Aiagent.Services.Storage;
using Microsoft.AspNetCore.Mvc;
using System.Globalization;
using System.Text;
using System.Text.Json;

namespace Aiagent.Controllers;

public class DashboardController : Controller
{
    private readonly IMetricsCollector _collector;
    private readonly IStorageService _storage;

    public DashboardController(IMetricsCollector collector, IStorageService storage)
    {
        _collector = collector;
        _storage = storage;
    }

    public IActionResult Index() => View();

    /// <summary>Snapshot لحظه‌ای برای داشبورد زنده.</summary>
    [HttpGet("/api/dashboard/snapshot")]
    public IActionResult Snapshot() => Ok(_collector.Snapshot());

    /// <summary>آخرین پاسخ‌های تکمیل‌شده، بدون نگهداری محتوای محرمانه‌ی prompt/پاسخ.</summary>
    [HttpGet("/api/dashboard/completions")]
    public IActionResult Completions([FromQuery] int count = 25)
        => Ok(_collector.GetRecentCompletions(Math.Clamp(count, 1, 500)));

    /// <summary>گزارش دانلودی JSON یا CSV از snapshot و حداکثر ۵۰۰ پاسخ اخیر.</summary>
    [HttpGet("/api/dashboard/export")]
    public IActionResult Export([FromQuery] string format = "csv", [FromQuery] int count = 500)
    {
        count = Math.Clamp(count, 1, 500);
        var snapshot = _collector.Snapshot();
        var completions = _collector.GetRecentCompletions(count);
        var stamp = DateTimeOffset.UtcNow.ToString("yyyyMMdd-HHmmss", CultureInfo.InvariantCulture);

        if (string.Equals(format, "json", StringComparison.OrdinalIgnoreCase))
        {
            var report = new
            {
                generatedAt = DateTimeOffset.UtcNow,
                note = "این گزارش از آمار فرایند فعلی برنامه و حداکثر ۵۰۰ پاسخ تکمیل‌شده‌ی اخیر تهیه شده است.",
                snapshot,
                completions
            };
            var json = JsonSerializer.Serialize(report, new JsonSerializerOptions { WriteIndented = true, PropertyNamingPolicy = JsonNamingPolicy.CamelCase });
            return File(Encoding.UTF8.GetBytes(json), "application/json; charset=utf-8", $"llm-dashboard-{stamp}.json");
        }

        if (!string.Equals(format, "csv", StringComparison.OrdinalIgnoreCase))
            return BadRequest("پارامتر format باید csv یا json باشد.");

        var csv = new StringBuilder();
        csv.AppendLine("RecordType,CompletedAt,OutputTokens,RequestTPS,ServerTTFTMs,GenerationDurationMs,TPOTMs,TotalOutputTokens,CompletedResponses,MaxOutputTokensPerResponse,MaxOutputTokensAt,MaxOutputTokensRequestTPS,MaxOutputTokensServerTTFTMs,MaxOutputTokensGenerationDurationMs,MaxOutputTokensTPOTMs,MaxResponseTPS,PeakTokensPerSecond,AverageTokensPerSecond,UptimeSeconds,GpuUtilizationPercent,GpuMemoryUsedMb,GpuMemoryTotalMb,ActiveConversations,QueuedRequests,TimeoutCount,NoKvSlotCount");
        csv.AppendLine(string.Join(",", new[]
        {
            "Summary", Csv(snapshot.Timestamp.ToString("O", CultureInfo.InvariantCulture)), "", "", "", "", "",
            Num(snapshot.TotalOutputTokens), Num(snapshot.CompletedResponses), Num(snapshot.MaxOutputTokensPerResponse),
            Csv(snapshot.MaxOutputTokensAt?.ToString("O", CultureInfo.InvariantCulture) ?? ""),
            Num(snapshot.MaxOutputTokensRequestTps), Num(snapshot.MaxOutputTokensServerTtftMs),
            Num(snapshot.MaxOutputTokensGenerationDurationMs), Num(snapshot.MaxOutputTokensTpotMs), Num(snapshot.MaxResponseTps),
            Num(snapshot.PeakTokensPerSecond), Num(snapshot.AverageTokensPerSecond), Num(snapshot.UptimeSeconds),
            Num(snapshot.GpuUtilizationPercent), Num(snapshot.GpuMemoryUsedMb), Num(snapshot.GpuMemoryTotalMb),
            Num(snapshot.ActiveConversations), Num(snapshot.QueuedRequests), Num(snapshot.TimeoutCount), Num(snapshot.NoKvSlotCount)
        }));

        foreach (var item in completions)
        {
            var fields = new[]
            {
                "Completion", Csv(item.CompletedAt.ToString("O", CultureInfo.InvariantCulture)), Num(item.OutputTokens),
                Num(item.RequestTps), Num(item.ServerTtftMs), Num(item.GenerationDurationMs), Num(item.TpotMs)
            }.Concat(Enumerable.Repeat(string.Empty, 19));
            csv.AppendLine(string.Join(",", fields));
        }

        // BOM باعث شناسایی درست UTF-8 توسط Excel می‌شود.
        var bytes = Encoding.UTF8.GetPreamble().Concat(Encoding.UTF8.GetBytes(csv.ToString())).ToArray();
        return File(bytes, "text/csv; charset=utf-8", $"llm-dashboard-{stamp}.csv");
    }

    private static string Num(double value)
        => value.ToString("0.###", CultureInfo.InvariantCulture);

    private static string Num(long value)
        => value.ToString(CultureInfo.InvariantCulture);

    private static string Num(int value)
        => value.ToString(CultureInfo.InvariantCulture);

    private static string Csv(string value)
        => "\"" + value.Replace("\"", "\"\"") + "\"";

    /// <summary>پایه‌ی endpoint داده‌های تاریخی؛ خواندن Parquet هنوز جداگانه باید پیاده‌سازی شود.</summary>
    [HttpGet("/api/dashboard/history")]
    public async Task<IActionResult> History([FromQuery] DateTimeOffset? from, [FromQuery] DateTimeOffset? to)
    {
        _ = from ?? DateTimeOffset.UtcNow.AddHours(-1);
        _ = to ?? DateTimeOffset.UtcNow;
        _ = await _storage.ListAsync("metrics/");
        return Ok(Array.Empty<object>());
    }
}
