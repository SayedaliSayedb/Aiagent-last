using Aiagent.Services.Adaptive;
using Aiagent.Services.Adaptive.models;
using Microsoft.AspNetCore.Mvc;

namespace Aiagent.Controllers;

[Route("experiments")]
public sealed class ExperimentsController : Controller
{
    private readonly AdaptiveExperimentRunner _runner;
    private readonly ILogger<ExperimentsController> _logger;

    public ExperimentsController(
        AdaptiveExperimentRunner runner,
        ILogger<ExperimentsController> logger)
    {
        _runner = runner;
        _logger = logger;
    }

    [HttpGet("")]
    public IActionResult Index() => View();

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