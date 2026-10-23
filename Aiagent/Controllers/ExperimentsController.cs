using Aiagent.Services.Adaptive;
using Microsoft.AspNetCore.Mvc;

namespace Aiagent.Controllers;

[Route("experiments")]
public sealed class ExperimentsController : Controller
{
    private readonly AdaptiveExperimentRunner _runner;

    public ExperimentsController(AdaptiveExperimentRunner runner) => _runner = runner;

    [HttpGet("")]
    public IActionResult Index() => View();

    [HttpPost("start")]
    public async Task<IActionResult> Start([FromBody] ExperimentRequest request, CancellationToken ct)
    {
        try
        {
            var baseUrl = $"{Request.Scheme}://{Request.Host}";
            var run = await _runner.StartAsync(request, baseUrl, ct);
            return Ok(new { runId = run.RunId, status = run.Status.ToString() });
        }
        catch (InvalidOperationException ex) { return Conflict(new { error = ex.Message }); }
        catch (Exception ex) { return BadRequest(new { error = ex.Message }); }
    }

    [HttpGet("status/{runId}")]
    public IActionResult Status(string runId)
    {
        var run = _runner.GetRun(runId);
        if (run == null) return NotFound();
        return Ok(run);
    }

    [HttpGet("recent")]
    public IActionResult Recent() => Ok(_runner.GetRecentRuns());
}