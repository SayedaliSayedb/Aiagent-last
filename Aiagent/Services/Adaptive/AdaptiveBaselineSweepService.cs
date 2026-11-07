using Aiagent.Services.Adaptive.models;
using Aiagent.Services.LoadTesting;
using System.Collections.Concurrent;

namespace Aiagent.Services.Adaptive;

/// <summary>
/// یک دور sweep خودکار روی سطوح هم‌زمانی اجرا می‌کند تا RLS چند سطح را ببیند
/// و IsModelReady() بتواند true شود. از LoadTestService به‌عنوان موتور ارسال
/// درخواست استفاده می‌کند تا کد تست‌شده بازاستفاده شود.
///
/// برای جلوگیری از کرش native ناشی از OOM روی GPU:
/// - قبل از هر سطح، GPU memory چک می‌شود
/// - اگر بالای soft-limit بود، آن سطح skip می‌شود و با Error در نتیجه ثبت می‌شود
/// </summary>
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

            var maxAllowed = _state.MaxConcurrency;
            if (request.MinLevel < 1 || request.MaxLevel > maxAllowed)
                throw new ArgumentException($"Levels must be between 1 and {maxAllowed}.");
            if (request.MinLevel > request.MaxLevel)
                throw new ArgumentException("MinLevel must be <= MaxLevel.");
            if (request.RequestsPerLevel < 5 || request.RequestsPerLevel > 500)
                throw new ArgumentException("RequestsPerLevel must be in [5, 500].");

            // هشدار اگر GPU از قبل در وضعیت پر است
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
            var run = new BaselineSweepRun { SweepId = sweepId, Request = request };
            run.Cts = CancellationTokenSource.CreateLinkedTokenSource(ct);
            _runs[sweepId] = run;

            _ = Task.Run(
                () => ExecuteSweepAsync(run, baseUrl, previousMode, run.Cts.Token),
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
        try { run.Cts?.Cancel(); return true; }
        catch { return false; }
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

                _state.SetTargetConcurrency(level, $"baseline sweep: level {level}", source: "sweep");
                _logger.LogInformation("Sweep {Id}: level {L} starting.", run.SweepId, level);

                var result = await RunLevelAsync(run, level, baseUrl, ct);
                run.Results.Add(result);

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

                // زمان برای اینکه AdaptiveControllerService یک tick کامل اجرا شود
                // و RLS داده‌های این سطح را ببیند.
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
        // ============================================================
        // ۱. چک ایمنی GPU قبل از هر سطح
        // ============================================================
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

        // ============================================================
        // ۲. ساخت درخواست و اجرای load test
        // ============================================================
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

        // ============================================================
        // ۳. صبر تا پایان اجرا یا hard deadline
        // ============================================================
        var hardDeadline = DateTimeOffset.UtcNow.AddSeconds(
            (run.Request.PerRequestTimeoutSeconds + 10) * perUser + 120);

        while (loadRun.Status == LoadTestStatus.Running && DateTimeOffset.UtcNow < hardDeadline)
        {
            ct.ThrowIfCancellationRequested();
            await Task.Delay(500, ct);
        }

        if (loadRun.Status == LoadTestStatus.Running)
        {
            return new BaselineLevelResult
            {
                Concurrency = level,
                PlannedRequests = level * perUser,
                CompletedRequests = loadRun.CompletedRequests,
                Error = "Level exceeded hard deadline."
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

        // ============================================================
        // ۴. محاسبه‌ی معیارها
        // ============================================================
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

    private void EstimateSaturation(BaselineSweepRun run)
    {
        var valid = run.Results.Where(r => r.Error == null && r.Successful > 0).ToList();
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