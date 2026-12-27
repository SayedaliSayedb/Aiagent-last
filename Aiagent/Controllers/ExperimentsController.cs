using Aiagent.Services.Adaptive;
using Aiagent.Services.Adaptive.models;
using Microsoft.AspNetCore.Mvc;

namespace Aiagent.Controllers;

[Route("experiments")]
public sealed class ExperimentsController : Controller
{
    private readonly AdaptiveExperimentRunner _runner;
    private readonly AdaptiveAutoTuningService _autoTuner;
    private readonly ILogger<ExperimentsController> _logger;

    public ExperimentsController(
        AdaptiveExperimentRunner runner,
        AdaptiveAutoTuningService autoTuner,
        ILogger<ExperimentsController> logger)
    {
        _runner = runner;
        _autoTuner = autoTuner;
        _logger = logger;
    }

    [HttpGet("")]
    public IActionResult Index() => View("AutoTune");

    [HttpPost("auto/start")]
    public async Task<IActionResult> StartAutoTune(CancellationToken ct)
    {
        try
        {
            var baseUrl = $"{Request.Scheme}://{Request.Host}";
            var run = await _autoTuner.StartAsync(baseUrl, ct);
            return Ok(new { runId = run.RunId, status = run.Status.ToString(), startedAtUtc = run.StartedAtUtc });
        }
        catch (InvalidOperationException ex) { return Conflict(new { error = ex.Message }); }
        catch (Exception ex) { _logger.LogError(ex, "Could not start automatic hardware calibration."); return BadRequest(new { error = ex.Message }); }
    }

    [HttpGet("auto/status/{runId}")]
    public IActionResult AutoTuneStatus(string runId)
    {
        var run = _autoTuner.GetRun(runId);
        if (run is null) return NotFound();
        return Ok(new
        {
            runId = run.RunId,
            status = run.Status.ToString(),
            stage = run.Stage,
            currentTest = run.CurrentTest,
            progressPercent = run.ProgressPercent,
            startedAtUtc = run.StartedAtUtc,
            completedAtUtc = run.CompletedAtUtc,
            machineProfile = run.MachineProfile,
            derivedTargetTtftMs = run.DerivedTargetTtftMs,
            derivedTargetTpotMs = run.DerivedTargetTpotMs,
            targetDerivationDescription = run.TargetDerivationDescription,
            safeMaxConcurrency = run.SafeMaxConcurrency,
            optimalConcurrency = run.OptimalConcurrency,
            rlsModelReady = run.RlsModelReady,
            recommendedPolicy = run.RecommendedPolicy,
            recommendationNote = run.RecommendationNote,
            policyScores = run.PolicyScores,
            reportAvailable = run.FinalizationComplete,
            finalizationComplete = run.FinalizationComplete,
            error = run.Error,
            // Detailed per-request rows are exported separately. Keep polling payloads
            // compact so the dashboard does not resend hundreds of request records.
            measurements = run.Measurements.Select(m => m with
            {
                Requests = Array.Empty<Aiagent.Services.LoadTesting.LoadTestResult>()
            }).ToArray()
        });
    }

    [HttpPost("auto/cancel/{runId}")]
    public IActionResult CancelAutoTune(string runId)
        => _autoTuner.Cancel(runId) ? Ok(new { success = true }) : Conflict(new { error = "فرآیند فعالی برای لغو وجود ندارد." });

    [HttpGet("auto/export/{runId}/{format}")]
    public async Task<IActionResult> ExportAutoTune(string runId, string format)
    {
        if (format is not ("json" or "xlsx" or "measurements" or "requests" or "charts"))
            return BadRequest(new { error = "فرمت باید json، xlsx، measurements، requests یا charts باشد." });
        try
        {
            var bytes = await _autoTuner.GetExportAsync(runId, format);
            var contentType = format == "xlsx"
                ? "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
                : "application/json; charset=utf-8";
            return File(bytes, contentType, $"adaptive-auto-tune-{runId}.{format}");
        }
        catch (InvalidOperationException ex) { return Conflict(new { error = ex.Message }); }
    }

    [HttpPost("start")]
    public async Task<IActionResult> Start([FromBody] ExperimentRequest request, CancellationToken ct)
    {
        try
        {
            var baseUrl = $"{Request.Scheme}://{Request.Host}";
            var run = await _runner.StartAsync(request, baseUrl, ct);
            _logger.LogInformation("Experiment {Id} started by API.", run.RunId);
            return Ok(new { runId = run.RunId, status = run.Status.ToString() });
        }
        catch (InvalidOperationException ex) { return Conflict(new { error = ex.Message }); }
        catch (Exception ex) { return BadRequest(new { error = ex.Message }); }
    }

    [HttpGet("status/{runId}")]
    public IActionResult Status(string runId)
    {
        var run = _runner.GetRun(runId);
        if (run is null) return NotFound();

        // ⬅️ کلید اصلاح: Status به صراحت به رشته تبدیل می‌شود
        return Ok(new
        {
            runId = run.RunId,
            status = run.Status.ToString(),
            startedAt = run.StartedAt,
            completedAt = run.CompletedAt,
            error = run.Error,
            currentScenario = run.CurrentScenario,
            request = run.Request,
            results = run.Results
        });
    }

    [HttpGet("recent")]
    public IActionResult Recent() => Ok(_runner.GetRecentRuns().Select(r => new
    {
        runId = r.RunId,
        status = r.Status.ToString(),
        startedAt = r.StartedAt,
        completedAt = r.CompletedAt,
        error = r.Error
    }));

    [HttpPost("cancel/{runId}")]
    public IActionResult Cancel(string runId)
    {
        var ok = _runner.Cancel(runId);
        return ok ? Ok(new { success = true }) : Conflict(new { error = "Cannot cancel." });
    }
}