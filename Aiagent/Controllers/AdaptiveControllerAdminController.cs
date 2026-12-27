using Aiagent.Services.Adaptive;
using Aiagent.Services.Adaptive.models;
using Microsoft.AspNetCore.Mvc;

namespace Aiagent.Controllers;

[ApiController]
[Route("api/admin/adaptive-controller")]
public sealed class AdaptiveControllerAdminController : ControllerBase
{
    private readonly AdaptiveControllerState _state;
    private readonly AdaptiveControllerRuntimeConfig _config;
    private readonly AdaptiveBaselineSweepService _sweep;
    private readonly ILogger<AdaptiveControllerAdminController> _logger;
    private readonly AdaptiveTelemetryStore _telemetry;

    public AdaptiveControllerAdminController(
        AdaptiveControllerState state,
        AdaptiveControllerRuntimeConfig config,
        AdaptiveTelemetryStore telemetry,
        AdaptiveBaselineSweepService sweep,
        ILogger<AdaptiveControllerAdminController> logger)
    {
        _state = state;
        _config = config;
        _telemetry = telemetry;
        _sweep = sweep;
        _logger = logger;
    }

    [HttpGet("actions")]
    public IActionResult GetActions([FromQuery] int count = 200)
        => Ok(_telemetry.GetRecentActions(count));

    [HttpGet]
    public ActionResult<AdaptiveControllerStatus> GetStatus() => Ok(_state.GetStatus());

    [HttpPost("mode")]
    public IActionResult SetMode([FromBody] SetAdaptiveModeRequest request)
    {
        if (_state.SweepLock)
            return Conflict(new { error = "Cannot change mode during baseline sweep." });

        if (request is null || string.IsNullOrWhiteSpace(request.Mode))
            return BadRequest(new { error = "A mode value is required." });

        if (!_state.Enabled &&
            !string.Equals(request.Mode, "Disabled", StringComparison.OrdinalIgnoreCase) &&
            !string.Equals(request.Mode, "ObserveOnly", StringComparison.OrdinalIgnoreCase))
            return Conflict(new { error = "AdaptiveController:Enabled is false." });

        if (!_state.TrySetMode(request.Mode, out var error))
            return BadRequest(new { error });

        return Ok(_state.GetStatus());
    }

    [HttpGet("config")]
    public IActionResult GetConfig() => Ok(new
    {
        current = _config.Current,
        defaults = _config.Defaults,
        status = _state.GetStatus(),
        sweepLock = _state.SweepLock
    });

    [HttpPost("config")]
    public IActionResult UpdateConfig([FromBody] AdaptiveControllerConfigUpdate update)
    {
        if (update is null) return BadRequest(new { error = "Request body required." });

        if (_state.SweepLock &&
            (update.MinConcurrency.HasValue || update.MaxConcurrency.HasValue ||
             update.InitialConcurrency.HasValue))
            return Conflict(new { error = "Cannot change concurrency bounds during sweep." });

        if (!_config.TryUpdate(update, out var error))
            return BadRequest(new { error });

        return Ok(new
        {
            success = true,
            appliedAt = DateTimeOffset.UtcNow,
            current = _config.Current,
            status = _state.GetStatus()
        });
    }

    [HttpPost("config/reset")]
    public IActionResult ResetConfig()
    {
        if (_state.SweepLock)
            return Conflict(new { error = "Cannot reset config during sweep." });
        _config.Reset();
        return Ok(new { success = true, current = _config.Current });
    }

    [HttpPost("baseline/start")]
    public async Task<IActionResult> StartBaseline(
        [FromBody] BaselineSweepRequest request, CancellationToken ct)
    {
        if (request is null) return BadRequest(new { error = "Request body required." });
        if (_state.SweepLock) return Conflict(new { error = "A sweep is already running." });

        var baseUrl = $"{Request.Scheme}://{Request.Host}";
        try
        {
            var run = await _sweep.StartAsync(request, baseUrl, ct);
            return Ok(new
            {
                sweepId = run.SweepId,
                status = run.Status.ToString(),
                startedAt = run.StartedAt
            });
        }
        catch (InvalidOperationException ex) { return Conflict(new { error = ex.Message }); }
        catch (ArgumentException ex) { return BadRequest(new { error = ex.Message }); }
    }

    [HttpGet("baseline/{sweepId}")]
    public IActionResult GetBaseline(string sweepId)
    {
        var run = _sweep.GetRun(sweepId);
        return run is null ? NotFound() : Ok(ToSummary(run));
    }

    [HttpGet("baseline")]
    public IActionResult ListBaselines([FromQuery] int count = 10)
        => Ok(_sweep.GetRecentRuns(count).Select(ToSummary));

    [HttpPost("baseline/{sweepId}/cancel")]
    public IActionResult CancelBaseline(string sweepId)
    {
        var run = _sweep.GetRun(sweepId);
        if (run is null) return NotFound();
        if (!_sweep.Cancel(sweepId))
            return Conflict(new { error = $"Sweep is {run.Status}, not Running." });
        return Ok(new { success = true, message = "Cancel requested." });
    }

    private static object ToSummary(BaselineSweepRun run)
    {
        BaselineLevelResult[] results;
        lock (run.Results) results = run.Results.ToArray();

        return new
        {
            sweepId = run.SweepId,
            status = run.Status.ToString(),
            startedAt = run.StartedAt,
            completedAt = run.CompletedAt,
            currentLevel = run.CurrentLevel,
            currentLevelCompletedRequests = run.CurrentLevelCompletedRequests,
            currentLevelTotalRequests = run.CurrentLevelTotalRequests,
            error = run.Error,
            request = run.Request,
            results,
            estimatedSaturationConcurrency = run.EstimatedSaturationConcurrency,
            estimatedMaxGoodputLevel = run.EstimatedMaxGoodputLevel,
            estimatedMaxGoodputRps = run.EstimatedMaxGoodputRps
        };
    }
}

public sealed record SetAdaptiveModeRequest(string Mode);