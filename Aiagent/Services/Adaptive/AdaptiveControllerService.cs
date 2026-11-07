using Aiagent.Services.Adaptive.models;
using Microsoft.Extensions.Options;

namespace Aiagent.Services.Adaptive;

public sealed class AdaptiveControllerService : BackgroundService
{
    private const int FeatureCount = 7;

    private readonly AdaptiveTelemetryStore _telemetry;
    private readonly AdaptiveControllerState _state;
    private readonly AdaptiveControllerRuntimeConfig _config;
    private readonly IGpuTelemetryProvider _gpuProvider;
    private readonly ILogger<AdaptiveControllerService> _logger;

    private readonly RlsEstimator _ttftEstimator;
    private readonly RlsEstimator _tpotEstimator;
    private readonly HashSet<int> _trainedConcurrencyLevels = new();
    private readonly Dictionary<int, long> _lastTrainingSequencesByConcurrency = new();
    private readonly Queue<(DateTimeOffset Time, int Target)> _targetHistory = new();

    private long _lastDecisionSequence;
    private DateTimeOffset _lastControlChangeUtc = DateTimeOffset.MinValue;
    private int _healthyWindows;
    private int _emergencyRecoveryWindows;
    private double _lastObservedTtft = 0;
    private double _lastObservedTpot = 0;
    private AdaptiveControllerMode _modeBeforeEmergency = AdaptiveControllerMode.Fallback;

    public AdaptiveControllerService(
        AdaptiveTelemetryStore telemetry,
        AdaptiveControllerState state,
        AdaptiveControllerRuntimeConfig config,
        IGpuTelemetryProvider gpuProvider,
        ILogger<AdaptiveControllerService> logger)
    {
        _telemetry = telemetry;
        _state = state;
        _config = config;
        _gpuProvider = gpuProvider;
        _logger = logger;

        var bootstrap = config.Defaults;
        _ttftEstimator = new RlsEstimator(FeatureCount,
            bootstrap.RlsForgettingFactor, bootstrap.RlsInitialCovariance);
        _tpotEstimator = new RlsEstimator(FeatureCount,
            bootstrap.RlsForgettingFactor, bootstrap.RlsInitialCovariance);
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        if (!_config.Defaults.IsValid(out var validationError))
        {
            _logger.LogError(
                "Adaptive controller configuration invalid: {Error}; automatic control disabled.",
                validationError);
            _state.TrySetMode("ObserveOnly", out _);
        }
        else
        {
            _logger.LogInformation(
                "Adaptive controller started. Enabled={Enabled}, Mode={Mode}, Target={Target}, Bounds=[{Min},{Max}], Delay={Delay}s",
                _config.Defaults.Enabled, _state.Mode, _state.TargetConcurrency,
                _state.MinConcurrency, _state.MaxConcurrency, _config.Defaults.FeedbackDelaySeconds);
        }

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                var interval = Math.Max(1, _config.Current.ControlIntervalSeconds);
                await Task.Delay(TimeSpan.FromSeconds(interval), stoppingToken);
                await ControlStepAsync(stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Adaptive controller step failed; leaving last concurrency target unchanged.");
            }
        }
    }

    private async Task ControlStepAsync(CancellationToken cancellationToken)
    {
        var cfg = _config.Current;
        var gpu = await _gpuProvider.GetSnapshotAsync(cancellationToken);
        var currentTarget = _state.TargetConcurrency;
        var snapshot = _telemetry.GetSnapshot(
            cfg.MetricsWindowSeconds,
            cfg.ArrivalRateWindowSeconds,
            currentTarget);

        lock (_targetHistory)
        {
            _targetHistory.Enqueue((DateTimeOffset.UtcNow, currentTarget));
            while (_targetHistory.Count > 100) _targetHistory.Dequeue();
        }

        var prevTtftNorm = _lastObservedTtft > 0 && cfg.TargetP95TtftMs > 0
            ? _lastObservedTtft / cfg.TargetP95TtftMs : 1.0;
        var prevTpotNorm = _lastObservedTpot > 0 && cfg.TargetP95TpotMs > 0
            ? _lastObservedTpot / cfg.TargetP95TpotMs : 1.0;

        UpdateEstimators(snapshot, cfg, prevTtftNorm, prevTpotNorm);

        var gpuEmergency = gpu.Available
            && gpu.MemoryUsedRatio.HasValue
            && gpu.MemoryUsedRatio.Value >= cfg.GpuMemoryEmergencyRatio;

        if (_state.SweepLock)
        {
            var sweepDecision = gpuEmergency
                ? $"EMERGENCY during sweep: GPU {gpu.MemoryUsedRatio:P1} >= {cfg.GpuMemoryEmergencyRatio:P0}; target frozen at {currentTarget}"
                : $"sweep lock; target frozen at {currentTarget}";

            if (gpuEmergency)
            {
                _logger.LogError(
                    "CRITICAL: GPU memory {Ratio:P1} during sweep (>= {Threshold:P0}). " +
                    "Target frozen at {Target}. The sweep service will skip subsequent levels.",
                    gpu.MemoryUsedRatio, cfg.GpuMemoryEmergencyRatio, currentTarget);
            }

            _state.SetDiagnostics(new AdaptiveControllerDiagnostics
            {
                LastDecision = sweepDecision,
                CompletedSamplesInWindow = snapshot.CompletedSamplesInWindow,
                P95TtftMs = snapshot.P95TtftMs,
                P95InferenceTtftMs = snapshot.P95InferenceTtftMs,
                P95QueueWaitMs = snapshot.P95QueueWaitMs,
                P95TpotMs = snapshot.P95TpotMs,
                P99TtftMs = snapshot.P99TtftMs,
                P99TpotMs = snapshot.P99TpotMs,
                ArrivalRatePerSecond = snapshot.ArrivalRatePerSecond,
                ActiveSequences = snapshot.ActiveSequences,
                QueueDepth = snapshot.QueueDepth,
                GpuMemoryUsedRatio = gpu.Available ? gpu.MemoryUsedRatio : null,
                GpuUtilizationPercent = gpu.Available ? gpu.UtilizationPercent : null,
                TtftModelUpdates = (int)Math.Min(int.MaxValue, _ttftEstimator.UpdateCount),
                TpotModelUpdates = (int)Math.Min(int.MaxValue, _tpotEstimator.UpdateCount),
                TtftModelResidualEwmaMs = _ttftEstimator.UpdateCount > 0 ? _ttftEstimator.ResidualEwma : null,
                TpotModelResidualEwmaMs = _tpotEstimator.UpdateCount > 0 ? _tpotEstimator.ResidualEwma : null,
                TtftModelMae = _ttftEstimator.UpdateCount > 0 ? _ttftEstimator.MeanAbsoluteError : null,
                TpotModelMae = _tpotEstimator.UpdateCount > 0 ? _tpotEstimator.MeanAbsoluteError : null,
                TtftModelRmse = _ttftEstimator.UpdateCount > 0 ? _ttftEstimator.RootMeanSquaredError : null,
                TpotModelRmse = _tpotEstimator.UpdateCount > 0 ? _tpotEstimator.RootMeanSquaredError : null,
                ModelReady = IsModelReady(cfg),
                GpuTelemetryAvailable = gpu.Available
            });

            _lastDecisionSequence = Math.Max(_lastDecisionSequence, snapshot.LatestSequence);

            _logger.LogInformation(
                "Adaptive[{Mode}] SWEEP-LOCK target={Target} active={Active} queue={Queue} n={N} p95TTFT={Ttft} p95TPOT={Tpot} GPUmem={Gpu}",
                _state.Mode, currentTarget, snapshot.ActiveSequences, snapshot.QueueDepth,
                snapshot.CompletedSamplesInWindow,
                snapshot.P95TtftMs?.ToString("F0") ?? "n/a",
                snapshot.P95TpotMs?.ToString("F1") ?? "n/a",
                gpu.Available && gpu.MemoryUsedRatio.HasValue
                    ? gpu.MemoryUsedRatio.Value.ToString("P1")
                    : "n/a");

            if (snapshot.P95TtftMs.HasValue) _lastObservedTtft = snapshot.P95TtftMs.Value;
            if (snapshot.P95TpotMs.HasValue) _lastObservedTpot = snapshot.P95TpotMs.Value;
            return;
        }

        var mode = _state.Mode;
        var decision = "observe-only: no control action";

        if (!cfg.Enabled || mode == AdaptiveControllerMode.Disabled)
        {
            decision = "controller disabled";
        }
        else if (mode == AdaptiveControllerMode.ObserveOnly)
        {
            decision = "observe-only: collected metrics, target unchanged";
        }
        else
        {
            if (gpuEmergency && mode != AdaptiveControllerMode.Emergency)
            {
                _modeBeforeEmergency = mode;
                _state.ForceEmergencyMode(
                    AdaptiveControllerMode.Emergency,
                    $"GPU mem {gpu.MemoryUsedRatio:P1} >= {cfg.GpuMemoryEmergencyRatio:P0}");
                _emergencyRecoveryWindows = 0;

                var emergencyTarget = _state.SetTargetConcurrency(
                    _state.MinConcurrency,
                    "EMERGENCY: target reduced to minimum",
                    source: "emergency");

                _lastControlChangeUtc = DateTimeOffset.UtcNow;
                decision = $"emergency memory guard -> {emergencyTarget}";
                _logger.LogWarning(
                    "Adaptive controller entered EMERGENCY. GPU memory={Ratio:P1}.",
                    gpu.MemoryUsedRatio);
            }
            else if (mode == AdaptiveControllerMode.Emergency)
            {
                var recovered = gpu.Available && gpu.MemoryUsedRatio.HasValue &&
                                gpu.MemoryUsedRatio.Value < cfg.GpuMemorySoftLimitRatio;
                _emergencyRecoveryWindows = recovered ? _emergencyRecoveryWindows + 1 : 0;

                if (_emergencyRecoveryWindows >= 3)
                {
                    _state.ForceEmergencyMode(
                        _modeBeforeEmergency,
                        $"GPU mem recovered; restoring {_modeBeforeEmergency}");
                    _emergencyRecoveryWindows = 0;
                    decision = "GPU memory recovered; restored pre-emergency mode";
                }
                else
                {
                    _state.SetTargetConcurrency(
                        _state.MinConcurrency,
                        "emergency hold: waiting for GPU memory recovery",
                        source: "emergency");
                    decision = "emergency hold";
                }
            }
            else if (snapshot.LatestSequence <= _lastDecisionSequence)
            {
                decision = "no new completed requests; target unchanged";
            }
            else if (snapshot.TrainingSampleCount < cfg.MinSamplesForDecision)
            {
                decision = $"insufficient observations at current concurrency " +
                           $"({snapshot.TrainingSampleCount}/{cfg.MinSamplesForDecision}); target unchanged";
            }
            else if (DateTimeOffset.UtcNow - _lastControlChangeUtc < TimeSpan.FromSeconds(cfg.CooldownSeconds))
            {
                decision = "cooldown: target unchanged";
            }
            else
            {
                var decisionSnapshot = snapshot with
                {
                    CompletedSamplesInWindow = snapshot.TrainingSampleCount,
                    P95TtftMs = snapshot.TrainingP95TtftMs,
                    P95TpotMs = snapshot.TrainingP95TpotMs
                };

                var candidate = mode == AdaptiveControllerMode.Adaptive && IsModelReady(cfg)
                    ? ChooseModelBasedTarget(snapshot, gpu, cfg)
                    : null;

                if (candidate.HasValue)
                {
                    decision = ApplyTarget(candidate.Value, "rls");
                }
                else
                {
                    var fallbackTarget = ChooseFallbackTarget(decisionSnapshot, gpu, currentTarget, cfg);
                    decision = ApplyTarget(fallbackTarget, mode == AdaptiveControllerMode.Adaptive
                        ? "fallback(rls-not-ready)"
                        : "fallback");
                }
            }
        }

        _lastDecisionSequence = Math.Max(_lastDecisionSequence, snapshot.LatestSequence);
        var modelReady = IsModelReady(cfg);

        _state.SetDiagnostics(new AdaptiveControllerDiagnostics
        {
            LastDecision = decision,
            CompletedSamplesInWindow = snapshot.CompletedSamplesInWindow,
            P95TtftMs = snapshot.P95TtftMs,
            P95InferenceTtftMs = snapshot.P95InferenceTtftMs,
            P95QueueWaitMs = snapshot.P95QueueWaitMs,
            P95TpotMs = snapshot.P95TpotMs,
            P99TtftMs = snapshot.P99TtftMs,
            P99TpotMs = snapshot.P99TpotMs,
            ArrivalRatePerSecond = snapshot.ArrivalRatePerSecond,
            ActiveSequences = snapshot.ActiveSequences,
            QueueDepth = snapshot.QueueDepth,
            GpuMemoryUsedRatio = gpu.Available ? gpu.MemoryUsedRatio : null,
            GpuUtilizationPercent = gpu.Available ? gpu.UtilizationPercent : null,
            TtftModelUpdates = (int)Math.Min(int.MaxValue, _ttftEstimator.UpdateCount),
            TpotModelUpdates = (int)Math.Min(int.MaxValue, _tpotEstimator.UpdateCount),
            TtftModelResidualEwmaMs = _ttftEstimator.UpdateCount > 0 ? _ttftEstimator.ResidualEwma : null,
            TpotModelResidualEwmaMs = _tpotEstimator.UpdateCount > 0 ? _tpotEstimator.ResidualEwma : null,
            TtftModelMae = _ttftEstimator.UpdateCount > 0 ? _ttftEstimator.MeanAbsoluteError : null,
            TpotModelMae = _tpotEstimator.UpdateCount > 0 ? _tpotEstimator.MeanAbsoluteError : null,
            TtftModelRmse = _ttftEstimator.UpdateCount > 0 ? _ttftEstimator.RootMeanSquaredError : null,
            TpotModelRmse = _tpotEstimator.UpdateCount > 0 ? _tpotEstimator.RootMeanSquaredError : null,
            ModelReady = modelReady,
            GpuTelemetryAvailable = gpu.Available
        });

        if (snapshot.P95TtftMs.HasValue) _lastObservedTtft = snapshot.P95TtftMs.Value;
        if (snapshot.P95TpotMs.HasValue) _lastObservedTpot = snapshot.P95TpotMs.Value;

        _logger.LogInformation(
            "Adaptive[{Mode}] target={Target}, active={Active}, queue={Queue}, n={N}, p95TTFT={Ttft}, p95TPOT={Tpot}, arrival/s={Arrival:F2}, GPUmem={Gpu}, decision={Decision}",
            _state.Mode, _state.TargetConcurrency, snapshot.ActiveSequences, snapshot.QueueDepth,
            snapshot.CompletedSamplesInWindow,
            snapshot.P95TtftMs?.ToString("F0") ?? "n/a",
            snapshot.P95TpotMs?.ToString("F1") ?? "n/a",
            snapshot.ArrivalRatePerSecond,
            gpu.Available && gpu.MemoryUsedRatio.HasValue
                ? gpu.MemoryUsedRatio.Value.ToString("P1")
                : "n/a",
            decision);
    }

    private void UpdateEstimators(
        AdaptiveWindowSnapshot s,
        AdaptiveControllerOptions cfg,
        double prevTtftNorm,
        double prevTpotNorm)
    {
        var lastSeq = _lastTrainingSequencesByConcurrency.TryGetValue(s.TrainingConcurrency, out var seen) ? seen : 0;
        if (s.TrainingSampleCount < cfg.MinSamplesForModelUpdate ||
            s.TrainingLatestSequence <= lastSeq ||
            !s.TrainingP95TtftMs.HasValue || !s.TrainingP95TpotMs.HasValue)
            return;

        var targetAtDelay = GetTargetAtDelay(cfg.FeedbackDelaySeconds);

        var featuresTtft = BuildFeatures(
            targetAtDelay,
            s.TrainingAverageArrivalRatePerSecond,
            s.TrainingAverageQueueDepth,
            s.TrainingAveragePromptTokens,
            s.TrainingAverageOutputTokens,
            prevTtftNorm);

        var featuresTpot = BuildFeatures(
            targetAtDelay,
            s.TrainingAverageArrivalRatePerSecond,
            s.TrainingAverageQueueDepth,
            s.TrainingAveragePromptTokens,
            s.TrainingAverageOutputTokens,
            prevTpotNorm);

        var ttftUpdated = _ttftEstimator.Update(featuresTtft, s.TrainingP95TtftMs.Value, s.TrainingConcurrency);
        var tpotUpdated = _tpotEstimator.Update(featuresTpot, s.TrainingP95TpotMs.Value, s.TrainingConcurrency);

        if (ttftUpdated && tpotUpdated)
        {
            _lastTrainingSequencesByConcurrency[s.TrainingConcurrency] = s.TrainingLatestSequence;
            _trainedConcurrencyLevels.Add(s.TrainingConcurrency);
        }
    }

    private int? ChooseModelBasedTarget(
        AdaptiveWindowSnapshot s,
        GpuTelemetrySnapshot gpu,
        AdaptiveControllerOptions cfg)
    {
        if (!IsModelReady(cfg)) return null;

        if (gpu.Available && gpu.MemoryUsedRatio.HasValue &&
            gpu.MemoryUsedRatio.Value >= cfg.GpuMemorySoftLimitRatio)
            return Math.Max(_state.MinConcurrency, _state.TargetConcurrency - 1);

        var minObserved = Math.Max(_state.MinConcurrency,
            Math.Max(_ttftEstimator.MinObservedConcurrency, _tpotEstimator.MinObservedConcurrency));
        var maxObserved = Math.Min(_state.MaxConcurrency,
            Math.Min(_ttftEstimator.MaxObservedConcurrency, _tpotEstimator.MaxObservedConcurrency));

        if (minObserved > maxObserved) return null;

        int? best = null;
        var bestScore = double.PositiveInfinity;

        var prevTtftNorm = _lastObservedTtft > 0 && cfg.TargetP95TtftMs > 0 ? _lastObservedTtft / cfg.TargetP95TtftMs : 1.0;
        var prevTpotNorm = _lastObservedTpot > 0 && cfg.TargetP95TpotMs > 0 ? _lastObservedTpot / cfg.TargetP95TpotMs : 1.0;

        for (var k = minObserved; k <= maxObserved; k++)
        {
            var xTtft = BuildFeatures(k, s.ArrivalRatePerSecond, s.QueueDepth,
                s.AveragePromptTokens, s.AverageOutputTokens, prevTtftNorm);
            var xTpot = BuildFeatures(k, s.ArrivalRatePerSecond, s.QueueDepth,
                s.AveragePromptTokens, s.AverageOutputTokens, prevTpotNorm);

            if (!_ttftEstimator.TryPredict(xTtft, out var predictedTtft) ||
                !_tpotEstimator.TryPredict(xTpot, out var predictedTpot))
                continue;

            var ttftLimit = cfg.TargetP95TtftMs * (1 + cfg.TtftDeadbandRatio);
            var tpotLimit = cfg.TargetP95TpotMs * (1 + cfg.TpotDeadbandRatio);

            if (predictedTtft > ttftLimit || predictedTpot > tpotLimit) continue;
            if (gpu.Available && gpu.MemoryUsedRatio >= cfg.GpuMemorySoftLimitRatio &&
                k > _state.TargetConcurrency)
                continue;

            var score = predictedTtft / cfg.TargetP95TtftMs + predictedTpot / cfg.TargetP95TpotMs;
            score += Math.Abs(k - _state.TargetConcurrency) * 0.03;

            if (score < bestScore)
            {
                bestScore = score;
                best = k;
            }
        }

        if (!best.HasValue)
            return ChooseFallbackTarget(s, gpu, _state.TargetConcurrency, cfg);

        var boundedStep = Math.Clamp(best.Value,
            _state.TargetConcurrency - 1, _state.TargetConcurrency + 1);
        return Math.Clamp(boundedStep, _state.MinConcurrency, _state.MaxConcurrency);
    }

    private int ChooseFallbackTarget(
        AdaptiveWindowSnapshot s,
        GpuTelemetrySnapshot gpu,
        int current,
        AdaptiveControllerOptions cfg)
    {
        var next = current;

        if (gpu.Available && gpu.MemoryUsedRatio.HasValue &&
            gpu.MemoryUsedRatio.Value >= cfg.GpuMemorySoftLimitRatio)
        {
            _healthyWindows = 0;
            return Math.Max(_state.MinConcurrency, current - 1);
        }

        var ttftHigh = s.P95TtftMs.HasValue &&
                       s.P95TtftMs.Value > cfg.TargetP95TtftMs * (1 + cfg.TtftDeadbandRatio);
        var tpotHigh = s.P95TpotMs.HasValue &&
                       s.P95TpotMs.Value > cfg.TargetP95TpotMs * (1 + cfg.TpotDeadbandRatio);
        var tpotComfortable = s.P95TpotMs.HasValue &&
                              s.P95TpotMs.Value < cfg.TargetP95TpotMs * (1 - cfg.TpotDeadbandRatio);

        if (tpotHigh)
        {
            _healthyWindows = 0;
            next = Math.Max(_state.MinConcurrency, current - 1);
        }
        else if ((ttftHigh || s.QueueDepth >= cfg.QueueHighWatermark) && tpotComfortable)
        {
            _healthyWindows++;
            if (_healthyWindows >= Math.Max(1, cfg.HealthyWindowsBeforeIncrease))
            {
                next = Math.Min(_state.MaxConcurrency, current + 1);
                _healthyWindows = 0;
            }
        }
        else if (s.QueueDepth <= cfg.QueueLowWatermark && !ttftHigh && !tpotHigh)
        {
            _healthyWindows = 0;
        }
        else
        {
            _healthyWindows = 0;
        }

        return Math.Clamp(next, _state.MinConcurrency, _state.MaxConcurrency);
    }

    private string ApplyTarget(int candidate, string source)
    {
        var current = _state.TargetConcurrency;
        var target = Math.Clamp(candidate,
            Math.Max(_state.MinConcurrency, current - 1),
            Math.Min(_state.MaxConcurrency, current + 1));

        if (target == current)
            return $"{source}: hold {current}";

        _state.SetTargetConcurrency(target, $"{source}: {current} -> {target}", source);
        _lastControlChangeUtc = DateTimeOffset.UtcNow;
        _logger.LogWarning("Adaptive target changed {Old} -> {New} ({Source}).", current, target, source);
        return $"{source}: {current} -> {target}";
    }

    private bool IsModelReady(AdaptiveControllerOptions cfg) =>
        _ttftEstimator.UpdateCount >= cfg.MinModelUpdates &&
        _tpotEstimator.UpdateCount >= cfg.MinModelUpdates &&
        _trainedConcurrencyLevels.Count >= 2 &&
        _ttftEstimator.MinObservedConcurrency < _ttftEstimator.MaxObservedConcurrency &&
        _tpotEstimator.MinObservedConcurrency < _tpotEstimator.MaxObservedConcurrency;

    private int GetTargetAtDelay(int delaySeconds)
    {
        if (delaySeconds <= 0) return _state.TargetConcurrency;

        var cutoff = DateTimeOffset.UtcNow.AddSeconds(-delaySeconds);
        lock (_targetHistory)
        {
            var candidate = _targetHistory
                .Where(h => h.Time <= cutoff)
                .OrderByDescending(h => h.Time)
                .FirstOrDefault();
            if (candidate.Target > 0) return candidate.Target;
        }
        return _state.TargetConcurrency;
    }

    private double[] BuildFeatures(
        int targetConcurrency,
        double arrivalRate,
        double queueDepth,
        double averagePromptTokens,
        double averageOutputTokens,
        double prevYNorm)
    {
        var maxC = Math.Max(1, _state.MaxConcurrency);
        return new[]
        {
            1.0,
            (double)targetConcurrency / maxC,
            Math.Max(0, arrivalRate) / 5.0,
            Math.Max(0, queueDepth) / 10.0,
            Math.Max(0, averagePromptTokens) / 512.0,
            Math.Max(0, averageOutputTokens) / 512.0,
            Math.Clamp(prevYNorm, 0, 10.0)
        };
    }
}