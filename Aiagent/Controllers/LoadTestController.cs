using Aiagent.Services.LoadTesting;
using Microsoft.AspNetCore.Mvc;
using System.Globalization;
using System.Text;
using System.Text.Json;

namespace Aiagent.Controllers;

public class LoadTestController : Controller
{
    private readonly LoadTestService _service;

    public LoadTestController(LoadTestService service) => _service = service;

    [HttpGet("/loadtest")]
    public IActionResult Index() => View();

    [HttpPost("/api/loadtest/start")]
    public async Task<IActionResult> Start([FromBody] LoadTestRequest req, CancellationToken ct)
    {
        if (req is null)
            return BadRequest(new { error = "بدنه درخواست معتبر نیست." });

        try
        {
            var baseUrl = $"{Request.Scheme}://{Request.Host}";
            var run = await _service.StartAsync(req, baseUrl, ct);
            return Ok(new
            {
                runId = run.RunId,
                totalRequests = run.TotalRequests,
                startedAt = run.StartedAt
            });
        }
        catch (InvalidOperationException ex)
        {
            return Conflict(new { error = ex.Message });
        }
        catch (ArgumentException ex)
        {
            return BadRequest(new { error = ex.Message });
        }
    }

    [HttpGet("/api/loadtest/status/{runId}")]
    public IActionResult Status(string runId)
    {
        var run = _service.GetRun(runId);
        if (run == null) return NotFound();

        return Ok(new
        {
            runId = run.RunId,
            status = run.Status.ToString(),
            completed = run.CompletedRequests,
            total = run.TotalRequests,
            startedAt = run.StartedAt,
            completedAt = run.CompletedAt,
            error = run.Error
        });
    }

    [HttpGet("/api/loadtest/runs")]
    public IActionResult Runs()
    {
        var runs = _service.GetAllRuns().Take(50).Select(run => new
        {
            runId = run.RunId,
            status = run.Status.ToString(),
            startedAt = run.StartedAt,
            completedAt = run.CompletedAt,
            variantName = run.Request.VariantName,
            concurrency = run.Request.Concurrency,
            totalRequests = run.TotalRequests,
            completedRequests = run.CompletedRequests,
            summary = _service.GetSummary(run.RunId)
        });
        return Ok(runs);
    }

    [HttpGet("/api/loadtest/summary/{runId}")]
    public IActionResult Summary(string runId)
    {
        var summary = _service.GetSummary(runId);
        if (summary == null) return NotFound();
        return Ok(summary);
    }

    [HttpGet("/api/loadtest/results/{runId}")]
    public IActionResult Results(string runId)
    {
        var run = _service.GetRun(runId);
        if (run == null) return NotFound();

        LoadTestResult[] snapshot;
        lock (run.Results) snapshot = run.Results.OrderBy(r => r.UserIndex).ThenBy(r => r.RequestIndex).ToArray();
        return Ok(snapshot);
    }

    /// <summary>خروجی استاندارد گزارش در قالب JSON یا CSV قابل بازکردن در Excel.</summary>
    [HttpGet("/api/loadtest/export/{runId}")]
    public IActionResult Export(string runId, [FromQuery] string format = "csv")
    {
        var run = _service.GetRun(runId);
        if (run == null) return NotFound(new { error = "اجرای آزمون پیدا نشد." });

        var summary = _service.GetSummary(runId);
        if (summary == null) return NotFound();

        LoadTestResult[] results;
        lock (run.Results) results = run.Results.OrderBy(r => r.UserIndex).ThenBy(r => r.RequestIndex).ToArray();

        if (string.Equals(format, "json", StringComparison.OrdinalIgnoreCase))
        {
            var report = new
            {
                reportVersion = 1,
                exportedAt = DateTimeOffset.UtcNow,
                status = run.Status.ToString(),
                error = run.Error,
                startedAt = run.StartedAt,
                completedAt = run.CompletedAt,
                configuration = new
                {
                    run.Request.VariantName,
                    run.Request.Concurrency,
                    run.Request.RequestsPerUser,
                    run.Request.TimeoutSeconds,
                    run.Request.EnableScheduling,
                    run.Request.EnableKvCachePolicy,
                    run.Request.EnableChunkedPrefill,
                    run.Request.SystemPrompt
                },
                summary,
                results
            };
            var json = JsonSerializer.SerializeToUtf8Bytes(report, new JsonSerializerOptions(JsonSerializerDefaults.Web)
            {
                WriteIndented = true
            });
            return File(json, "application/json; charset=utf-8", $"llm-loadtest-{runId}.json");
        }

        if (!string.Equals(format, "csv", StringComparison.OrdinalIgnoreCase))
            return BadRequest(new { error = "فرمت پشتیبانی‌شده csv یا json است." });

        var csv = new StringBuilder();
        void Row(params object?[] values) => csv.AppendLine(string.Join(",", values.Select(CsvCell)));
        Row("LLM Load Test Report", "Value");
        Row("Report version", 1);
        Row("Run ID", run.RunId);
        Row("Status", run.Status);
        Row("Variant", run.Request.VariantName);
        Row("Started at UTC", run.StartedAt.ToString("O", CultureInfo.InvariantCulture));
        Row("Completed at UTC", run.CompletedAt?.ToString("O", CultureInfo.InvariantCulture) ?? "");
        Row("Concurrency", run.Request.Concurrency);
        Row("Requests per user", run.Request.RequestsPerUser);
        Row("Timeout seconds", run.Request.TimeoutSeconds);
        Row("Scheduling enabled", run.Request.EnableScheduling);
        Row("KV cache policy enabled", run.Request.EnableKvCachePolicy);
        Row("Chunked prefill enabled", run.Request.EnableChunkedPrefill);
        Row("System prompt", run.Request.SystemPrompt ?? "");
        Row("Operating system", Environment.OSVersion.ToString());
        Row(".NET runtime", Environment.Version.ToString());
        Row("Logical processors", Environment.ProcessorCount);
        Row("Metric definition: aggregate TPS", "sum of model-reported output tokens divided by request workload window; incomplete requests contribute observed lower bounds");
        Row("Metric definition: request TPS", "(output tokens - 1) divided by first-to-last sampled output-token duration; excludes TTFT");
        Row("Metric definition: client TTFT", "client request-dispatch to first visible SignalR text chunk");
        Row("Metric definition: server TTFT", "server prompt submission, including queue/admission time, to first sampled output token");
        Row("Metric definition: TPOT", "time between first and last sampled output token divided by output-token count minus one");
        Row("Metric definition: output tokens", "non-EOG/EOS tokens sampled by the model; SignalR chunks are not tokens");
        Row("Total requests (planned)", summary.TotalRequests);
        Row("Completed requests", summary.CompletedRequests);
        Row("Successful requests", summary.Successful);
        Row("Failed requests", summary.Failed);
        Row("Pending requests", summary.Pending);
        Row("Duration seconds", summary.DurationSeconds);
        Row("Successful requests per second", summary.ThroughputRps);
        Row("Aggregate output tokens per second", summary.ThroughputTps);
        Row("Total output tokens (complete plus observed lower-bounds)", summary.TotalOutputTokens);
        Row("Total output token count is complete", summary.TotalOutputTokenCountComplete);
        Row("Average output tokens per request", summary.AverageOutputTokensPerRequest);
        Row("Maximum output tokens in one request", summary.MaxOutputTokens);
        Row("Maximum token count is complete", summary.MaxOutputTokenCountComplete);
        Row("Requests with incomplete token counts", summary.IncompleteTokenCountRequests);
        Row("Max-token request user index (zero-based)", summary.MaxOutputTokensUserIndex);
        Row("Max-token request index (zero-based)", summary.MaxOutputTokensRequestIndex);
        Row("Maximum per-request steady-state TPS", summary.MaxRequestTps);
        Row("Average per-request steady-state TPS", summary.AverageRequestTps);
        Row("Client TTFT P50 ms", summary.Ttft.P50);
        Row("Client TTFT P95 ms", summary.Ttft.P95);
        Row("Client TTFT P99 ms", summary.Ttft.P99);
        Row("Client TTFT mean ms", summary.Ttft.Mean);
        Row("Client TTFT max ms", summary.Ttft.Max);
        Row("Server TTFT P50 ms", summary.ServerTtft.P50);
        Row("Server TTFT P95 ms", summary.ServerTtft.P95);
        Row("Server TTFT P99 ms", summary.ServerTtft.P99);
        Row("Server TTFT mean ms", summary.ServerTtft.Mean);
        Row("Server TTFT max ms", summary.ServerTtft.Max);
        Row("TPOT P50 ms", summary.Tpot.P50);
        Row("TPOT P95 ms", summary.Tpot.P95);
        Row("TPOT P99 ms", summary.Tpot.P99);
        Row("TPOT mean ms", summary.Tpot.Mean);
        Row("TPOT max ms", summary.Tpot.Max);
        Row("E2E P50 ms", summary.E2E.P50);
        Row("E2E P95 ms", summary.E2E.P95);
        Row("E2E P99 ms", summary.E2E.P99);
        Row("E2E mean ms", summary.E2E.Mean);
        Row("E2E max ms", summary.E2E.Max);
        if (!string.IsNullOrWhiteSpace(run.Error)) Row("Run error", run.Error);
        Row();
        Row("Request details");
        Row("UserIndex", "RequestIndex", "WasDispatched", "SentAtUtc", "CompletedAtUtc", "Success", "OutputTokens",
            "OutputTokenCountComplete", "RequestTPS", "ClientTTFT_ms", "ServerTTFT_ms", "TPOT_ms", "GenerationDuration_ms",
            "E2E_ms", "SignalRChunks_DiagnosticOnly", "ErrorKind", "ErrorMessage", "Prompt");

        foreach (var result in results)
        {
            Row(result.UserIndex, result.RequestIndex, result.WasDispatched,
                result.SentAt.ToString("O", CultureInfo.InvariantCulture),
                result.CompletedAt?.ToString("O", CultureInfo.InvariantCulture) ?? "", result.Success,
                result.OutputTokens, result.OutputTokenCountComplete, result.RequestTps,
                result.TtftMs, result.ServerTtftMs, result.TpotMs, result.GenerationDurationMs,
                result.E2EMs, result.ChunkCount, result.ErrorKind, result.ErrorMessage, result.Prompt);
        }

        // BOM برای نمایش صحیح فارسی در Excel
        var bytes = Encoding.UTF8.GetPreamble().Concat(Encoding.UTF8.GetBytes(csv.ToString())).ToArray();
        return File(bytes, "text/csv; charset=utf-8", $"llm-loadtest-{runId}.csv");
    }

    private static string CsvCell(object? value)
    {
        var text = value switch
        {
            null => string.Empty,
            IFormattable f => f.ToString(null, CultureInfo.InvariantCulture) ?? string.Empty,
            _ => value.ToString() ?? string.Empty
        };
        return "\"" + text.Replace("\"", "\"\"") + "\"";
    }
}
