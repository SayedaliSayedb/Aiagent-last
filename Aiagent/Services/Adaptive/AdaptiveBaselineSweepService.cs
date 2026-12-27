using Aiagent.Services.Adaptive.models;
using Aiagent.Services.LoadTesting;
using System.Collections.Concurrent;

namespace Aiagent.Services.Adaptive;
public sealed class AdaptiveBaselineSweepService
{
    private static readonly string[] DefaultPrompts = new[]
    {
        "Hello, introduce yourself briefly.",
        "What is the capital of France?",
        "Explain photosynthesis in one paragraph.",
        "Write a short poem about the ocean.",
        "What are the three primary colors?",
        "How does a bicycle work?",
        "List three benefits of regular exercise.",
        "What is the difference between HTTP and HTTPS?",
        "Give me a fun fact about space.",
        "Describe the water cycle briefly."
    };

    private readonly ILogger<AdaptiveBaselineSweepService> _logger;
    private readonly AdaptiveControllerState _state;
    private readonly AdaptiveControllerRuntimeConfig _config;
    private readonly LoadTestService _loadTest;
    private readonly IGpuTelemetryProvider _gpu;
    private readonly ConcurrentDictionary<string, BaselineSweepRun> _runs = new();
    private readonly SemaphoreSlim _startLock = new(1, 1);

    public AdaptiveBaselineSweepService(
        ILogger<AdaptiveBaselineSweepService> logger,
        AdaptiveControllerState state,
        AdaptiveControllerRuntimeConfig config,
        LoadTestService loadTest,
        IGpuTelemetryProvider gpu)
    {
        _logger = logger;
        _state = state;
        _config = config;
        _loadTest = loadTest;
        _gpu = gpu;
    }

    public BaselineSweepRun? GetRun(string sweepId) =>
        _runs.TryGetValue(sweepId, out var r) ? r : null;

    public IReadOnlyList<BaselineSweepRun> GetRecentRuns(int count = 10) =>
        _runs.Values.OrderByDescending(r => r.StartedAt).Take(count).ToList();

    public void RestoreRuns(IReadOnlyList<BaselineSweepRun> runs)
    {
        if (runs is null) return;
        foreach (var r in runs)
        {
            if (r is null || string.IsNullOrEmpty(r.SweepId)) continue;
            if (r.Status == BaselineSweepStatus.Running)
            {
                r.Status = BaselineSweepStatus.Failed;
                r.Error = "The application restarted before this sweep completed.";
                r.CompletedAt ??= DateTimeOffset.UtcNow;
            }
            _runs[r.SweepId] = r;
        }
        _logger.LogInformation("Restored {N} baseline sweep(s) from persistence.", runs.Count);
    }

    public async Task<BaselineSweepRun> StartAsync(
        BaselineSweepRequest request, string baseUrl, CancellationToken ct)
    {
        await _startLock.WaitAsync(ct);
        try
        {
            if (_runs.Values.Any(r => r.Status == BaselineSweepStatus.Running))
                throw new InvalidOperationException("Another sweep is already running.");

            if (request.MinLevel < 1 || request.MaxLevel < 1)
                throw new ArgumentException("MinLevel and MaxLevel must be at least 1.");
            if (request.MinLevel > request.MaxLevel)
                throw new ArgumentException("MinLevel must be <= MaxLevel.");
            if (request.MaxLevel > LoadTestService.MaxSupportedConcurrency)
                throw new ArgumentException(
                    $"MaxLevel cannot exceed {LoadTestService.MaxSupportedConcurrency} virtual users. " +
                    "This is the load-test runner capacity, not the active GPU conversation limit.");
            if (request.RequestsPerLevel < 5 || request.RequestsPerLevel > 500)
                throw new ArgumentException("RequestsPerLevel must be in [5, 500].");

            try
            {
                var initialGpu = await _gpu.GetSnapshotAsync(ct);
                if (initialGpu.Available && initialGpu.MemoryUsedRatio.HasValue &&
                    initialGpu.MemoryUsedRatio.Value >= 0.85)
                {
                    _logger.LogWarning(
                        "Sweep starting with elevated GPU memory {Ratio:P1}. " +
                        "Higher levels may be skipped if GPU crosses soft limit.",
                        initialGpu.MemoryUsedRatio);
                }
            }
            catch (Exception ex)
            {
                _logger.LogDebug(ex, "Initial GPU check failed; continuing.");
            }

            var previousMode = _state.Mode;
            var sweepId = Guid.NewGuid().ToString("N")[..10];
            var run = new BaselineSweepRun
            {
                SweepId = sweepId,
                Request = request,
                Status = BaselineSweepStatus.Running
            };
            // پس از پذیرفته شدن Sweep، عمر Job مستقل از اتصال HTTP است.
            run.Cts = new CancellationTokenSource();
            var sweepToken = run.Cts.Token;
            _runs[sweepId] = run;

            _ = Task.Run(
                () => ExecuteSweepAsync(run, baseUrl, previousMode, sweepToken),
                CancellationToken.None);

            return run;
        }
        finally
        {
            _startLock.Release();
        }
    }

    public bool Cancel(string sweepId)
    {
        var run = GetRun(sweepId);
        if (run?.Status != BaselineSweepStatus.Running) return false;
        var cts = run.Cts;
        if (cts is null) return false;
        try { cts.Cancel(); return true; }
        catch (ObjectDisposedException) { return false; }
    }

    private async Task ExecuteSweepAsync(
        BaselineSweepRun run,
        string baseUrl,
        AdaptiveControllerMode previousMode,
        CancellationToken ct)
    {
        run.Status = BaselineSweepStatus.Running;
        _logger.LogInformation(
            "Baseline sweep {Id} starting: levels {Min}..{Max}, {N} req/level",
            run.SweepId, run.Request.MinLevel, run.Request.MaxLevel, run.Request.RequestsPerLevel);

        try
        {
            _state.SweepLock = true;

            if (!_state.TrySetMode("Fallback", out var modeErr))
                throw new InvalidOperationException($"Cannot enter Fallback mode: {modeErr}");

            for (var level = run.Request.MinLevel; level <= run.Request.MaxLevel; level++)
            {
                ct.ThrowIfCancellationRequested();
                run.CurrentLevel = level;
                run.CurrentLevelCompletedRequests = 0;
                run.CurrentLevelTotalRequests = 0;

                _state.SetTargetConcurrency(level, $"baseline sweep: level {level}", source: "sweep");
                _logger.LogInformation("Sweep {Id}: level {L} starting.", run.SweepId, level);

                var result = await RunLevelAsync(run, level, baseUrl, ct);
                lock (run.Results) run.Results.Add(result);

                if (result.Error?.Contains("cancellation is still pending", StringComparison.OrdinalIgnoreCase) == true)
                {
                    throw new InvalidOperationException(
                        $"سطح {level} متوقف نشد و اجرای فرزند هنوز فعال است؛ برای جلوگیری از هم‌پوشانی آزمایش‌ها، Sweep ادامه داده نشد.");
                }

                if (result.Error is null)
                {
                    _logger.LogInformation(
                        "Sweep {Id}: level {L} done: {OK}/{Total} ok, RPS={Rps:F2}, SLO={Slo:F1}%, GP={Gp:F2}, TTFTp95={T:F0}ms, TPOTp95={P:F1}ms",
                        run.SweepId, level, result.Successful, result.CompletedRequests,
                        result.Rps, result.SloPassRate, result.GoodputRps,
                        result.TtftP95, result.TpotP95);
                }
                else
                {
                    _logger.LogWarning(
                        "Sweep {Id}: level {L} skipped/failed: {Error}",
                        run.SweepId, level, result.Error);
                }
                var waitSec = Math.Max(2, _config.Current.ControlIntervalSeconds + 2);
                await Task.Delay(TimeSpan.FromSeconds(waitSec), ct);
            }

            EstimateSaturation(run);
            run.Status = BaselineSweepStatus.Completed;
            run.CompletedAt = DateTimeOffset.UtcNow;

            _logger.LogInformation(
                "Sweep {Id} complete. Max goodput level={Gp}, saturation={Sat}",
                run.SweepId, run.EstimatedMaxGoodputLevel, run.EstimatedSaturationConcurrency);
        }
        catch (OperationCanceledException)
        {
            run.Status = BaselineSweepStatus.Cancelled;
            run.Error = "Sweep cancelled.";
            run.CompletedAt = DateTimeOffset.UtcNow;
            _logger.LogWarning("Sweep {Id} cancelled.", run.SweepId);
        }
        catch (Exception ex)
        {
            run.Status = BaselineSweepStatus.Failed;
            run.Error = ex.Message;
            run.CompletedAt = DateTimeOffset.UtcNow;
            _logger.LogError(ex, "Sweep {Id} failed.", run.SweepId);
        }
        finally
        {
            _state.SweepLock = false;

            run.Cts?.Dispose();
            run.Cts = null;

            if (run.Request.RestorePreviousMode)
            {
                try
                {
                    if (_state.TrySetMode(previousMode.ToString(), out var restoreErr)
                        && !string.IsNullOrEmpty(restoreErr))
                        _logger.LogWarning("Could not restore mode {M}: {E}", previousMode, restoreErr);
                }
                catch (Exception ex)
                {
                    _logger.LogWarning(ex, "Failed to restore previous mode.");
                }
            }
        }
    }

    private async Task<BaselineLevelResult> RunLevelAsync(
        BaselineSweepRun run, int level, string baseUrl, CancellationToken ct)
    {
        var cfg = _config.Current;
        try
        {
            var gpuCheck = await _gpu.GetSnapshotAsync(ct);
            if (gpuCheck.Available && gpuCheck.MemoryUsedRatio.HasValue &&
                gpuCheck.MemoryUsedRatio.Value >= cfg.GpuMemorySoftLimitRatio)
            {
                _logger.LogWarning(
                    "Sweep {Id}: skipping level {L} — GPU memory {Ratio:P1} >= soft limit {Soft:P0}",
                    run.SweepId, level, gpuCheck.MemoryUsedRatio, cfg.GpuMemorySoftLimitRatio);
                return new BaselineLevelResult
                {
                    Concurrency = level,
                    Error = $"Skipped: GPU memory {gpuCheck.MemoryUsedRatio:P1} exceeds soft limit"
                };
            }
        }
        catch (OperationCanceledException) { throw; }
        catch (Exception ex)
        {
            _logger.LogDebug(ex, "GPU check failed before level {L}; continuing cautiously.", level);
        }
        var perUser = Math.Max(1, (run.Request.RequestsPerLevel + level - 1) / level);

        var prompts = (run.Request.Prompts?.ToList() ?? new List<string>())
            .Where(p => !string.IsNullOrWhiteSpace(p))
            .ToList();
        if (prompts.Count == 0) prompts = DefaultPrompts.ToList();

        var loadReq = new LoadTestRequest
        {
            Concurrency = level,
            RequestsPerUser = perUser,
            TimeoutSeconds = run.Request.PerRequestTimeoutSeconds,
            EnableScheduling = run.Request.EnableScheduling,
            EnableKvCachePolicy = run.Request.EnableKvCachePolicy,
            EnableChunkedPrefill = run.Request.EnableChunkedPrefill,
            VariantName = $"baseline-L{level}",
            Prompts = prompts,
            SystemPrompt = run.Request.SystemPrompt
        };

        LoadTestRun loadRun;
        try
        {
            loadRun = await _loadTest.StartAsync(loadReq, baseUrl, ct);
        }
        catch (InvalidOperationException ex)
        {
            return new BaselineLevelResult { Concurrency = level, Error = ex.Message };
        }
        catch (ArgumentException ex)
        {
            return new BaselineLevelResult { Concurrency = level, Error = ex.Message };
        }
        run.CurrentLevelCompletedRequests = Volatile.Read(ref loadRun.CompletedRequests);
        run.CurrentLevelTotalRequests = loadRun.TotalRequests;
        var hardDeadline = DateTimeOffset.UtcNow.AddSeconds(
            (run.Request.PerRequestTimeoutSeconds + 10) * perUser + 120);

        try
        {
            while (loadRun.Status == LoadTestStatus.Running && DateTimeOffset.UtcNow < hardDeadline)
            {
                ct.ThrowIfCancellationRequested();
                run.CurrentLevelCompletedRequests = Volatile.Read(ref loadRun.CompletedRequests);
                await Task.Delay(500, ct);
            }
        }
        catch (OperationCanceledException)
        {
            _loadTest.Cancel(loadRun.RunId);
            await WaitForLoadTestStopAsync(loadRun, TimeSpan.FromSeconds(12));
            throw;
        }

        run.CurrentLevelCompletedRequests = Volatile.Read(ref loadRun.CompletedRequests);
        if (loadRun.Status == LoadTestStatus.Running)
        {
            _logger.LogWarning(
                "Sweep {Id}: level {L} reached hard deadline; cancelling child LoadTest {LoadRunId}.",
                run.SweepId, level, loadRun.RunId);
            _loadTest.Cancel(loadRun.RunId);
            await WaitForLoadTestStopAsync(loadRun, TimeSpan.FromSeconds(12));

            return new BaselineLevelResult
            {
                Concurrency = level,
                PlannedRequests = level * perUser,
                CompletedRequests = loadRun.CompletedRequests,
                Error = loadRun.Status == LoadTestStatus.Running
                    ? "Level exceeded hard deadline; child LoadTest cancellation is still pending."
                    : "Level exceeded hard deadline; child LoadTest was cancelled."
            };
        }

        if (loadRun.Status == LoadTestStatus.Cancelled)
        {
            return new BaselineLevelResult
            {
                Concurrency = level,
                PlannedRequests = level * perUser,
                CompletedRequests = loadRun.CompletedRequests,
                Error = loadRun.Error ?? "Child LoadTest was cancelled."
            };
        }

        var summary = _loadTest.GetSummary(loadRun.RunId);
        if (summary is null)
        {
            return new BaselineLevelResult
            {
                Concurrency = level,
                PlannedRequests = level * perUser,
                CompletedRequests = loadRun.CompletedRequests,
                Error = "Summary not available."
            };
        }
        LoadTestResult[] raw;
        lock (loadRun.Results) raw = loadRun.Results.ToArray();

        var withinSlo = raw.Count(r =>
            r.Success &&
            r.TtftMs > 0 && r.TtftMs <= cfg.TargetP95TtftMs &&
            r.TpotMs > 0 && r.TpotMs <= cfg.TargetP95TpotMs);

        var sloPassRate = raw.Length > 0 ? withinSlo * 100.0 / raw.Length : 0;
        var goodput = summary.DurationSeconds > 0 ? withinSlo / summary.DurationSeconds : 0;
        var rps = summary.DurationSeconds > 0 ? summary.Successful / summary.DurationSeconds : 0;
        var errRate = raw.Length > 0 ? (100.0 * raw.Count(r => !r.Success) / raw.Length) : 0;

        return new BaselineLevelResult
        {
            Concurrency = level,
            PlannedRequests = level * perUser,
            CompletedRequests = summary.CompletedRequests,
            Successful = summary.Successful,
            Failed = summary.Failed,
            DurationSeconds = summary.DurationSeconds,
            Rps = Math.Round(rps, 3),
            TtftP50 = summary.Ttft.P50,
            TtftP95 = summary.Ttft.P95,
            TtftP99 = summary.Ttft.P99,
            ServerTtftP50 = summary.ServerTtft.P50,
            ServerTtftP95 = summary.ServerTtft.P95,
            TpotP50 = summary.Tpot.P50,
            TpotP95 = summary.Tpot.P95,
            TpotP99 = summary.Tpot.P99,
            E2eP50 = summary.E2E.P50,
            E2eP95 = summary.E2E.P95,
            SloPassRate = Math.Round(sloPassRate, 2),
            GoodputRps = Math.Round(goodput, 3),
            ErrorRate = Math.Round(errRate, 2)
        };
    }

    private static async Task WaitForLoadTestStopAsync(LoadTestRun loadRun, TimeSpan timeout)
    {
        var deadline = DateTimeOffset.UtcNow + timeout;
        while (loadRun.Status == LoadTestStatus.Running && DateTimeOffset.UtcNow < deadline)
            await Task.Delay(200);
    }

    private void EstimateSaturation(BaselineSweepRun run)
    {
        BaselineLevelResult[] snapshot;
        lock (run.Results) snapshot = run.Results.ToArray();
        var valid = snapshot.Where(r => r.Error == null && r.Successful > 0).ToList();
        if (valid.Count == 0) return;

        var best = valid.OrderByDescending(r => r.GoodputRps).First();
        run.EstimatedMaxGoodputLevel = best.Concurrency;
        run.EstimatedMaxGoodputRps = best.GoodputRps;

        var threshold = best.GoodputRps * 0.9;
        run.EstimatedSaturationConcurrency = valid
            .Where(r => r.GoodputRps >= threshold)
            .Max(r => r.Concurrency);
    }
}