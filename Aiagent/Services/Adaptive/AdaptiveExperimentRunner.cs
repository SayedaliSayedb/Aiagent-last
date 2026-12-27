using Aiagent.Services.Adaptive.models;
using Aiagent.Services.LoadTesting;
using System.Collections.Concurrent;

namespace Aiagent.Services.Adaptive;

public sealed class AdaptiveExperimentRunner
{
    private static readonly string[] DefaultPrompts = new[]
    {
        "Explain the theory of relativity in simple terms.",
        "Write a python function to sort a list.",
        "What are the main causes of World War II?",
        "Translate 'Good morning' to French and Spanish.",
        "How does a neural network learn?"
    };

    private readonly ILogger<AdaptiveExperimentRunner> _logger;
    private readonly AdaptiveControllerState _state;
    private readonly LoadTestService _loadTest;
    private readonly AdaptiveControllerRuntimeConfig _config;
    private readonly ConcurrentDictionary<string, ExperimentRun> _runs = new();
    private readonly SemaphoreSlim _startLock = new(1, 1);

    public AdaptiveExperimentRunner(
        ILogger<AdaptiveExperimentRunner> logger,
        AdaptiveControllerState state,
        LoadTestService loadTest,
        AdaptiveControllerRuntimeConfig config)
    {
        _logger = logger;
        _state = state;
        _loadTest = loadTest;
        _config = config;
    }

    public ExperimentRun? GetRun(string runId) => _runs.TryGetValue(runId, out var r) ? r : null;
    public IReadOnlyList<ExperimentRun> GetRecentRuns() => _runs.Values.OrderByDescending(r => r.StartedAt).Take(5).ToList();

    public async Task<ExperimentRun> StartAsync(ExperimentRequest request, string baseUrl, CancellationToken ct)
    {
        await _startLock.WaitAsync(ct);
        try
        {
            if (_runs.Values.Any(r => r.Status == ExperimentStatus.Running))
                throw new InvalidOperationException("Another experiment is currently running.");

            var run = new ExperimentRun
            {
                RunId = Guid.NewGuid().ToString("N")[..8],
                Request = request,
                Status = ExperimentStatus.Running
            };
            // Job پس از پذیرش مستقل از RequestAborted اجرا می‌شود؛ لغو فقط از API کنسل کنترل می‌شود.
            run.Cts = new CancellationTokenSource();
            var experimentToken = run.Cts.Token;
            _runs[run.RunId] = run;

            _ = Task.Run(() => ExecuteExperimentAsync(run, baseUrl, experimentToken), CancellationToken.None);
            return run;
        }
        finally
        {
            _startLock.Release();
        }
    }

    public bool Cancel(string runId)
    {
        var run = GetRun(runId);
        if (run?.Status != ExperimentStatus.Running) return false;
        var cts = run.Cts;
        if (cts is null) return false;
        try { cts.Cancel(); return true; }
        catch (ObjectDisposedException) { return false; }
    }

    private async Task ExecuteExperimentAsync(ExperimentRun run, string baseUrl, CancellationToken ct)
    {
        run.Status = ExperimentStatus.Running;
        _logger.LogInformation("Experiment {Id} started.", run.RunId);

        var originalMode = _state.Mode;
        var originalTarget = _state.TargetConcurrency;

        try
        {
            // سناریو ۱: خط پایه با تنظیم ثابت (کنترل‌گر قفل می‌شود)
            run.CurrentScenario = "Fixed";
            _state.SweepLock = true;
            _state.TrySetMode("Fallback", out _); // Fallback + SweepLock = Target ثابت می‌ماند
            _state.SetTargetConcurrency(run.Request.FixedTarget,
                "experiment: fixed baseline", "experiment", countAsControlChange: false);
            var fixedResult = await RunScenarioAsync(run, "Fixed", baseUrl, ct, enableChunkedPrefill: false);
            lock (run.Results) run.Results.Add(fixedResult);

            await Task.Delay(TimeSpan.FromSeconds(15), ct);

            // سناریو ۲: کنترل آستانه‌ای (کنترل‌گر آزاد است)
            run.CurrentScenario = "Threshold";
            _state.SweepLock = false;
            _state.TrySetMode("Fallback", out _);
            _state.SetTargetConcurrency(run.Request.FixedTarget,
                "experiment: Threshold starting target restored", "experiment", countAsControlChange: false);
            var thresholdResult = await RunScenarioAsync(run, "Threshold", baseUrl, ct, enableChunkedPrefill: false);
            lock (run.Results) run.Results.Add(thresholdResult);

            await Task.Delay(TimeSpan.FromSeconds(15), ct);

            // سناریو ۳: کنترل تطبیقی (کنترل‌گر آزاد است)
            run.CurrentScenario = "Adaptive";
            _state.SweepLock = false;
            _state.TrySetMode("Adaptive", out _);
            _state.SetTargetConcurrency(run.Request.FixedTarget,
                "experiment: Adaptive starting target restored", "experiment", countAsControlChange: false);
            var adaptiveResult = await RunScenarioAsync(run, "Adaptive", baseUrl, ct, enableChunkedPrefill: false);
            lock (run.Results) run.Results.Add(adaptiveResult);

            await Task.Delay(TimeSpan.FromSeconds(15), ct);

            run.CurrentScenario = "Adaptive+ChunkedPrefill";
            _state.TrySetMode("Adaptive", out _);
            _state.SetTargetConcurrency(run.Request.FixedTarget,
                "experiment: Adaptive+ChunkedPrefill starting target restored", "experiment", countAsControlChange: false);
            var adaptiveChunkedResult = await RunScenarioAsync(
                run, "Adaptive+ChunkedPrefill", baseUrl, ct, enableChunkedPrefill: true);
            lock (run.Results) run.Results.Add(adaptiveChunkedResult);

            run.Status = ExperimentStatus.Completed;
            run.CompletedAt = DateTimeOffset.UtcNow;
            _logger.LogInformation("Experiment {Id} completed successfully.", run.RunId);
        }
        catch (OperationCanceledException)
        {
            run.Status = ExperimentStatus.Cancelled;
            run.Error = "Experiment cancelled.";
            run.CompletedAt = DateTimeOffset.UtcNow;
        }
        catch (Exception ex)
        {
            run.Status = ExperimentStatus.Failed;
            run.Error = ex.Message;
            run.CompletedAt = DateTimeOffset.UtcNow;
            _logger.LogError(ex, "Experiment {Id} failed.", run.RunId);
        }
        finally
        {
            _state.SweepLock = false;
            _state.TrySetMode(originalMode.ToString(), out _);
            _state.SetTargetConcurrency(originalTarget, "experiment: restored", "experiment");
            run.CurrentScenario = null;
            run.Cts?.Dispose();
            run.Cts = null;
        }
    }

    private async Task<ScenarioResult> RunScenarioAsync(ExperimentRun run, string name, string baseUrl, CancellationToken ct, bool enableChunkedPrefill)
    {
        _logger.LogInformation("Experiment {Id}: running scenario {Name}...", run.RunId, name);

        // چون کنترل‌گر الان آزاد است، Target ممکن است تغییر کند. 
        // برای شمارش تغییرات، از متریک‌های خود State استفاده می‌کنیم.
        long initialChanges = _state.GetStatus().TotalControlChanges;

        var loadReq = new LoadTestRequest
        {
            Concurrency = run.Request.Concurrency,
            RequestsPerUser = run.Request.RequestsPerUser,
            TimeoutSeconds = run.Request.TimeoutSeconds,
            EnableScheduling = true,
            EnableKvCachePolicy = true,
            EnableChunkedPrefill = enableChunkedPrefill,
            VariantName = $"exp-{name}",
            Prompts = DefaultPrompts.ToList(),
            SystemPrompt = run.Request.SystemPrompt
        };

        var loadRun = await _loadTest.StartAsync(loadReq, baseUrl, ct);

        try
        {
            while (loadRun.Status == LoadTestStatus.Running)
            {
                ct.ThrowIfCancellationRequested();
                await Task.Delay(500, ct);
            }
        }
        catch (OperationCanceledException)
        {
            _loadTest.Cancel(loadRun.RunId);
            var cancelDeadline = DateTimeOffset.UtcNow.AddSeconds(12);
            while (loadRun.Status == LoadTestStatus.Running && DateTimeOffset.UtcNow < cancelDeadline)
                await Task.Delay(200);
            throw;
        }

        LoadTestResult[] resultSnapshot;
        lock (loadRun.Results) resultSnapshot = loadRun.Results.OrderBy(r => r.SentAt).ToArray();
        var rawResults = resultSnapshot.ToList();
        long finalChanges = _state.GetStatus().TotalControlChanges;

        // حذف Warmup (۱۵٪ اول)
        int warmupCount = (int)(rawResults.Count * run.Request.WarmupFraction);
        var measured = rawResults.Skip(warmupCount).ToList();
        if (measured.Count == 0) measured = rawResults;

        var cfg = _config.Current;
        var ttftValues = measured.Where(r => r.Success && r.TtftMs > 0).Select(r => r.TtftMs).OrderBy(v => v).ToArray();
        var tpotValues = measured.Where(r => r.Success && r.TpotMs > 0).Select(r => r.TpotMs).OrderBy(v => v).ToArray();

        var withinSlo = measured.Count(r => r.Success && r.TtftMs <= cfg.TargetP95TtftMs && r.TpotMs <= cfg.TargetP95TpotMs);

        var startTime = measured.FirstOrDefault()?.SentAt ?? loadRun.StartedAt;
        var endTime = measured.LastOrDefault()?.CompletedAt ?? DateTimeOffset.UtcNow;
        var duration = Math.Max(1, (endTime - startTime).TotalSeconds);

        return new ScenarioResult
        {
            ScenarioName = name,
            TotalRequests = rawResults.Count,
            MeasuredRequests = measured.Count,
            Successful = measured.Count(r => r.Success),
            Failed = measured.Count(r => !r.Success),
            TtftP50 = Percentile(ttftValues, 50),
            TtftP95 = Percentile(ttftValues, 95),
            TtftP99 = Percentile(ttftValues, 99),
            TpotP50 = Percentile(tpotValues, 50),
            TpotP95 = Percentile(tpotValues, 95),
            TpotP99 = Percentile(tpotValues, 99),
            GoodputRps = Math.Round(withinSlo / duration, 3),
            SloPassRate = measured.Count > 0 ? Math.Round(withinSlo * 100.0 / measured.Count, 1) : 0,
            ControlChanges = finalChanges - initialChanges
        };
    }

    private static double Percentile(double[] sortedValues, int p)
    {
        if (sortedValues.Length == 0) return 0;
        var rank = (p / 100.0) * (sortedValues.Length - 1);
        var lo = (int)Math.Floor(rank);
        var hi = (int)Math.Ceiling(rank);
        if (lo == hi) return Math.Round(sortedValues[lo], 1);
        return Math.Round(sortedValues[lo] + (sortedValues[hi] - sortedValues[lo]) * (rank - lo), 1);
    }
}