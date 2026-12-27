using Aiagent.Services.Adaptive.models;
using Aiagent.Services.Scheduling;

namespace Aiagent.Services.Adaptive;

public sealed class AdaptiveControllerService : BackgroundService
{
    private const int FeatureCount = 7;

    private readonly AdaptiveTelemetryStore _telemetry;
    private readonly AdaptiveControllerState _state;
    private readonly AdaptiveControllerRuntimeConfig _config;
    private readonly IGpuTelemetryProvider _gpuProvider;
    private readonly ChunkedPrefillState _chunkedPrefillState;
    private readonly ChunkedPrefillOptions _chunkedPrefillOptions;
    private readonly ILogger<AdaptiveControllerService> _logger;

    private readonly RlsEstimator _ttftEstimator;
    private readonly RlsEstimator _tpotEstimator;
    private readonly RlsEstimator _goodputEstimator;
    private readonly RlsEstimator _kvPressureEstimator;
    private readonly object _trainingGate = new();
    private readonly HashSet<int> _trainedConcurrencyLevels = new();
    private readonly Dictionary<int, long> _lastTrainingSequencesByConcurrency = new();
    private readonly Dictionary<int, double> _lastTtftNormByConcurrency = new();
    private readonly Dictionary<int, double> _lastTpotNormByConcurrency = new();
    private readonly Dictionary<int, double> _lastGoodputNormByConcurrency = new();
    private readonly Dictionary<int, double> _lastKvPressureNormByConcurrency = new();

    private long _lastDecisionSequence;
    private DateTimeOffset _lastControlChangeUtc = DateTimeOffset.MinValue;
    private int _healthyWindows;
    private int _emergencyRecoveryWindows;
    private double? _lastPredictedGoodputRps;
    private double? _lastPredictedTtftUpperBoundMs;
    private double? _lastPredictedTpotUpperBoundMs;
    private double? _lastPredictedGoodputLowerBoundRps;
    private double? _lastPredictedKvPressureUpperBound;
    private AdaptiveControllerMode _modeBeforeEmergency = AdaptiveControllerMode.Fallback;

    public AdaptiveControllerService(
        AdaptiveTelemetryStore telemetry,
        AdaptiveControllerState state,
        AdaptiveControllerRuntimeConfig config,
        IGpuTelemetryProvider gpuProvider,
        ChunkedPrefillState chunkedPrefillState,
        Microsoft.Extensions.Options.IOptions<ChunkedPrefillOptions> chunkedPrefillOptions,
        ILogger<AdaptiveControllerService> logger)
    {
        _telemetry = telemetry;
        _state = state;
        _config = config;
        _gpuProvider = gpuProvider;
        _chunkedPrefillState = chunkedPrefillState;
        _chunkedPrefillOptions = chunkedPrefillOptions.Value;
        _logger = logger;

        var bootstrap = config.Defaults;
        _ttftEstimator = new RlsEstimator(FeatureCount, bootstrap.RlsForgettingFactor, bootstrap.RlsInitialCovariance);
        _tpotEstimator = new RlsEstimator(FeatureCount, bootstrap.RlsForgettingFactor, bootstrap.RlsInitialCovariance);
        _goodputEstimator = new RlsEstimator(FeatureCount, bootstrap.RlsForgettingFactor, bootstrap.RlsInitialCovariance);
        _kvPressureEstimator = new RlsEstimator(FeatureCount, bootstrap.RlsForgettingFactor, bootstrap.RlsInitialCovariance);
    }

    /// <summary>
    /// Clear learned coefficients and replay the retained hardware-compatible raw measurements
    /// after AutoTune derives fresh local latency guardrails.
    /// Call only while AdaptiveControllerState.SweepLock is enabled.
    /// </summary>
    public void ResetLearningStateForCalibration()
    {
        if (!_state.SweepLock)
            throw new InvalidOperationException("Learning can only be reset while the controller sweep lock is enabled.");

        lock (_trainingGate)
        {
            _ttftEstimator.Reset();
            _tpotEstimator.Reset();
            _goodputEstimator.Reset();
            _kvPressureEstimator.Reset();
            _trainedConcurrencyLevels.Clear();
            _lastTrainingSequencesByConcurrency.Clear();
            _lastTtftNormByConcurrency.Clear();
            _lastTpotNormByConcurrency.Clear();
            _lastGoodputNormByConcurrency.Clear();
            _lastKvPressureNormByConcurrency.Clear();
            _healthyWindows = 0;
            _lastPredictedGoodputRps = null;
            _lastPredictedTtftUpperBoundMs = null;
            _lastPredictedTpotUpperBoundMs = null;
            _lastPredictedGoodputLowerBoundRps = null;
            _lastPredictedKvPressureUpperBound = null;
        }
        _logger.LogInformation("Adaptive RLS estimators were reset; retained raw observations will be replayed against the newly calibrated SLO targets.");
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        if (!_config.Defaults.IsValid(out var validationError))
        {
            _logger.LogError("Adaptive controller configuration invalid: {Error}; automatic control disabled.", validationError);
            _state.TrySetMode("ObserveOnly", out _);
        }
        else
        {
            _logger.LogInformation(
                "Adaptive controller started. Enabled={Enabled}, Mode={Mode}, Target={Target}, Bounds=[{Min},{Max}]",
                _config.Defaults.Enabled, _state.Mode, _state.TargetConcurrency,
                _state.MinConcurrency, _state.MaxConcurrency);
        }

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await Task.Delay(TimeSpan.FromSeconds(Math.Max(1, _config.Current.ControlIntervalSeconds)), stoppingToken);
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
        lock (_trainingGate)
        {
        var currentTarget = _state.TargetConcurrency;
        var snapshot = _telemetry.GetSnapshot(
            cfg.MetricsWindowSeconds,
            cfg.ArrivalRateWindowSeconds,
            currentTarget,
            cfg.TargetP95TtftMs,
            cfg.TargetP95TpotMs,
            cfg.MinSamplesForModelUpdate,
            _lastTrainingSequencesByConcurrency);

        // During a controlled sweep, freeze model training as well as actuation.
        // This ensures baseline-derived SLO targets are established before samples
        // are consumed by RLS; the full history is replayed after the sweep unlocks.
        if (!_state.SweepLock)
        {
            lock (_trainingGate)
            {
                // ResetLearningStateForCalibration uses the same gate; no reset can
                // interleave with dictionary updates or RLS replay.
                if (!_state.SweepLock)
                    UpdateEstimators(snapshot, cfg);
            }
        }

        var gpuMemoryRatio = gpu.Available ? gpu.MemoryUsedRatio : null;
        var gpuEmergency = gpuMemoryRatio.HasValue && gpuMemoryRatio.Value >= cfg.GpuMemoryEmergencyRatio;

        if (_state.SweepLock)
        {
            var sweepDecision = gpuEmergency
                ? $"GPU emergency during sweep ({gpuMemoryRatio:P1}); target remains frozen at {currentTarget}"
                : $"sweep lock; target frozen at {currentTarget}";
            if (gpuEmergency)
                _logger.LogError("GPU memory {Ratio:P1} crossed emergency limit during sweep. Stop or cancel the sweep.", gpuMemoryRatio);

            PublishDiagnostics(snapshot, gpu, sweepDecision, IsModelReady(cfg));
            _lastDecisionSequence = Math.Max(_lastDecisionSequence, snapshot.LatestSequence);
            return;
        }

        var mode = _state.Mode;
        var decision = "observe-only: no control action";

        if (!cfg.Enabled || mode == AdaptiveControllerMode.Disabled)
        {
            decision = "controller disabled";
        }
        else if (gpuEmergency && mode != AdaptiveControllerMode.Emergency)
        {
            _modeBeforeEmergency = mode;
            _state.ForceEmergencyMode(AdaptiveControllerMode.Emergency,
                $"GPU memory {gpuMemoryRatio:P1} >= {cfg.GpuMemoryEmergencyRatio:P0}");
            _emergencyRecoveryWindows = 0;
            var target = _state.SetTargetConcurrency(_state.MinConcurrency,
                "EMERGENCY: target reduced to minimum", "emergency");
            _lastControlChangeUtc = DateTimeOffset.UtcNow;
            UpdateAdaptiveChunkSize(snapshot, gpu, cfg);
            decision = $"emergency memory guard override -> {target}";
        }
        else if (mode == AdaptiveControllerMode.Emergency)
        {
            UpdateAdaptiveChunkSize(snapshot, gpu, cfg);
            var recovered = gpuMemoryRatio.HasValue && gpuMemoryRatio.Value < cfg.GpuMemorySoftLimitRatio;
            _emergencyRecoveryWindows = recovered ? _emergencyRecoveryWindows + 1 : 0;
            if (_emergencyRecoveryWindows >= 3)
            {
                _state.ForceEmergencyMode(_modeBeforeEmergency, "GPU memory recovered; previous mode restored");
                _emergencyRecoveryWindows = 0;
                decision = "GPU memory recovered; previous mode restored";
            }
            else
            {
                _state.SetTargetConcurrency(_state.MinConcurrency,
                    "emergency hold: waiting for GPU memory recovery", "emergency");
                decision = "emergency hold";
            }
        }
        else if (mode == AdaptiveControllerMode.ObserveOnly)
        {
            decision = "observe-only: models updated; target unchanged (GPU emergency override remains active)";
        }
        else if (mode == AdaptiveControllerMode.Adaptive)
        {
            UpdateAdaptiveChunkSize(snapshot, gpu, cfg);
            if (snapshot.LatestSequence <= _lastDecisionSequence)
            {
                decision = "no new completed requests; target unchanged";
            }
            else if (snapshot.TrainingSampleCount < cfg.MinSamplesForDecision)
            {
                decision = $"insufficient observations at current concurrency ({snapshot.TrainingSampleCount}/{cfg.MinSamplesForDecision})";
            }
            else if (DateTimeOffset.UtcNow - _lastControlChangeUtc < TimeSpan.FromSeconds(cfg.CooldownSeconds))
            {
                decision = "cooldown: target unchanged";
            }
            else
            {
                decision = RunAdaptiveDecision(snapshot, gpu, currentTarget, cfg);
            }
        }
        else if (snapshot.LatestSequence <= _lastDecisionSequence)
        {
            decision = "no new completed requests; target unchanged";
        }
        else if (snapshot.TrainingSampleCount < cfg.MinSamplesForDecision)
        {
            decision = $"insufficient observations at current concurrency ({snapshot.TrainingSampleCount}/{cfg.MinSamplesForDecision})";
        }
        else if (DateTimeOffset.UtcNow - _lastControlChangeUtc < TimeSpan.FromSeconds(cfg.CooldownSeconds))
        {
            decision = "cooldown: target unchanged";
        }
        else
        {
            var fallbackSnapshot = snapshot with
            {
                CompletedSamplesInWindow = snapshot.TrainingSampleCount,
                P95TtftMs = snapshot.TrainingP95TtftMs,
                P95TpotMs = snapshot.TrainingP95TpotMs
            };
            var fallbackTarget = ChooseFallbackTarget(fallbackSnapshot, gpu, currentTarget, cfg);
            decision = ApplyTarget(fallbackTarget, "fallback", cfg);
        }

        _lastDecisionSequence = Math.Max(_lastDecisionSequence, snapshot.LatestSequence);
        PublishDiagnostics(snapshot, gpu, decision, IsModelReady(cfg));

        _logger.LogInformation(
            "Adaptive[{Mode}] target={Target}, active={Active}, queue={Queue}, samples={Samples}, p95TTFT={Ttft}, p95TPOT={Tpot}, goodput={Goodput:F3}, kvPressure={KvPressure:F2}/100, gpu={Gpu}, chunk={Chunk}, decision={Decision}",
            _state.Mode, _state.TargetConcurrency, snapshot.ActiveSequences, snapshot.QueueDepth,
            snapshot.CompletedSamplesInWindow,
            snapshot.P95TtftMs?.ToString("F0") ?? "n/a",
            snapshot.P95TpotMs?.ToString("F1") ?? "n/a",
            snapshot.SloGoodputRps,
            snapshot.KvPressureEventsPer100Completions,
            gpuMemoryRatio?.ToString("P1") ?? "n/a",
            _chunkedPrefillState.CurrentChunkSizeCharacters,
            decision);
        }
    }

    private string RunAdaptiveDecision(
        AdaptiveWindowSnapshot snapshot, GpuTelemetrySnapshot gpu, int currentTarget, AdaptiveControllerOptions cfg)
    {
        var fallbackSnapshot = snapshot with
        {
            CompletedSamplesInWindow = snapshot.TrainingSampleCount,
            P95TtftMs = snapshot.TrainingP95TtftMs,
            P95TpotMs = snapshot.TrainingP95TpotMs
        };

        // A high request-failure ratio is a hard safety signal. Do not let an
        // optimistic latency model increase admission while requests are failing.
        if (snapshot.FailureRate >= 0.20)
        {
            _healthyWindows = 0;
            var saferTarget = Math.Max(_state.MinConcurrency, currentTarget - 1);
            return ApplyTarget(saferTarget, $"failure-guard({snapshot.FailureRate:P0})", cfg);
        }

        var modelCandidate = cfg.GoodputOptimizationEnabled && IsModelReady(cfg)
            ? ChooseGoodputTarget(snapshot, gpu, cfg)
            : null;

        if (modelCandidate.HasValue)
        {
            _lastPredictedGoodputRps = modelCandidate.Value.PredictedGoodputRps;
            _lastPredictedTtftUpperBoundMs = modelCandidate.Value.TtftUpperBoundMs;
            _lastPredictedTpotUpperBoundMs = modelCandidate.Value.TpotUpperBoundMs;
            _lastPredictedGoodputLowerBoundRps = modelCandidate.Value.GoodputLowerBoundRps;
            _lastPredictedKvPressureUpperBound = modelCandidate.Value.KvPressureUpperBound;
            var decision = ApplyTarget(modelCandidate.Value.Target, "rls-goodput", cfg);
            decision += $"; conservative-goodput={modelCandidate.Value.GoodputLowerBoundRps:F3}rps";
            decision += $"; kv-pressure-upper={modelCandidate.Value.KvPressureUpperBound:F2}/100";
            return decision;
        }

        _lastPredictedGoodputRps = null;
        _lastPredictedTtftUpperBoundMs = null;
        _lastPredictedTpotUpperBoundMs = null;
        _lastPredictedGoodputLowerBoundRps = null;
        _lastPredictedKvPressureUpperBound = null;
        var fallbackTarget = ChooseFallbackTarget(fallbackSnapshot, gpu, currentTarget, cfg);
        return ApplyTarget(fallbackTarget, "fallback(model-not-ready-or-no-feasible-candidate)", cfg);
    }

    private void UpdateEstimators(AdaptiveWindowSnapshot snapshot, AdaptiveControllerOptions cfg)
    {
        foreach (var batch in snapshot.TrainingByConcurrency)
        {
            var lastSequence = _lastTrainingSequencesByConcurrency.TryGetValue(batch.TargetConcurrency, out var seen)
                ? seen : 0;
            if (batch.SampleCount < cfg.MinSamplesForModelUpdate || batch.LatestSequence <= lastSequence)
                continue;

            var level = batch.TargetConcurrency;
            var previousTtftNorm = _lastTtftNormByConcurrency.GetValueOrDefault(level, 1.0);
            var previousTpotNorm = _lastTpotNormByConcurrency.GetValueOrDefault(level, 1.0);
            var previousGoodputNorm = _lastGoodputNormByConcurrency.GetValueOrDefault(level, 1.0);

            var ttftFeatures = BuildFeatures(level, batch.AverageArrivalRatePerSecond,
                batch.AverageQueueDepth, batch.AveragePromptTokens, batch.AverageOutputTokens, previousTtftNorm);
            var tpotFeatures = BuildFeatures(level, batch.AverageArrivalRatePerSecond,
                batch.AverageQueueDepth, batch.AveragePromptTokens, batch.AverageOutputTokens, previousTpotNorm);
            var goodputFeatures = BuildFeatures(level, batch.AverageArrivalRatePerSecond,
                batch.AverageQueueDepth, batch.AveragePromptTokens, batch.AverageOutputTokens, previousGoodputNorm);
            var previousKvPressureNorm = _lastKvPressureNormByConcurrency.GetValueOrDefault(level, 0.0);
            var kvPressureFeatures = BuildFeatures(level, batch.AverageArrivalRatePerSecond,
                batch.AverageQueueDepth, batch.AveragePromptTokens, batch.AverageOutputTokens, previousKvPressureNorm);

            if (batch.SuccessfulSampleCount < 3)
            {
                // Consume failure-heavy batches so the same bad samples are not
                // reconsidered on every control tick. They do not update latency RLS.
                _lastTrainingSequencesByConcurrency[level] = batch.LatestSequence;
                continue;
            }

            var ttftUpdated = _ttftEstimator.Update(ttftFeatures, batch.P95TtftMs, level);
            var tpotUpdated = _tpotEstimator.Update(tpotFeatures, batch.P95TpotMs, level);
            var goodputUpdated = _goodputEstimator.Update(goodputFeatures, batch.GoodputRps, level);
            var kvPressureUpdated = _kvPressureEstimator.Update(
                kvPressureFeatures, batch.KvPressureEventsPer100Completions, level);

            if (ttftUpdated && tpotUpdated && goodputUpdated && kvPressureUpdated)
            {
                _lastTrainingSequencesByConcurrency[level] = batch.LatestSequence;
                _trainedConcurrencyLevels.Add(level);
                _lastTtftNormByConcurrency[level] = batch.P95TtftMs / cfg.TargetP95TtftMs;
                _lastTpotNormByConcurrency[level] = batch.P95TpotMs / cfg.TargetP95TpotMs;
                _lastGoodputNormByConcurrency[level] = batch.GoodputRps /
                    Math.Max(0.1, batch.AverageArrivalRatePerSecond);
                _lastKvPressureNormByConcurrency[level] = batch.KvPressureEventsPer100Completions /
                    Math.Max(0.1, cfg.MaxKvPressureEventsPer100Requests);
            }
        }
    }

    private (int Target, double PredictedGoodputRps, double TtftUpperBoundMs,
        double TpotUpperBoundMs, double GoodputLowerBoundRps, double KvPressureUpperBound)? ChooseGoodputTarget(
        AdaptiveWindowSnapshot snapshot, GpuTelemetrySnapshot gpu, AdaptiveControllerOptions cfg)
    {
        if (!IsModelReady(cfg)) return null;

        var current = _state.TargetConcurrency;
        var maxStep = Math.Max(1, cfg.MaxConcurrencyChangePerStep);
        var minObserved = Math.Max(_state.MinConcurrency,
            Math.Max(current - maxStep,
            Math.Max(_ttftEstimator.MinObservedConcurrency,
            Math.Max(_tpotEstimator.MinObservedConcurrency,
                Math.Max(_goodputEstimator.MinObservedConcurrency, _kvPressureEstimator.MinObservedConcurrency)))));
        var maxObserved = Math.Min(_state.MaxConcurrency,
            Math.Min(current + maxStep,
            Math.Min(_ttftEstimator.MaxObservedConcurrency,
            Math.Min(_tpotEstimator.MaxObservedConcurrency,
                Math.Min(_goodputEstimator.MaxObservedConcurrency, _kvPressureEstimator.MaxObservedConcurrency)))));
        if (minObserved > maxObserved) return null;

        var memory = gpu.Available ? gpu.MemoryUsedRatio : null;
        var bestTarget = -1;
        var bestGoodput = double.NegativeInfinity;
        var bestPredictedGoodput = 0.0;
        var bestLatencyScore = double.PositiveInfinity;
        var bestTtftUpper = 0.0;
        var bestTpotUpper = 0.0;
        var bestGoodputLower = 0.0;
        var bestKvPressureUpper = 0.0;
        var currentArrival = Math.Max(0, snapshot.ArrivalRatePerSecond);

        for (var candidate = minObserved; candidate <= maxObserved; candidate++)
        {
            if (memory.HasValue && memory.Value >= cfg.GpuMemorySoftLimitRatio && candidate > current)
                continue;

            var ttftFeatures = BuildFeatures(candidate, snapshot.ArrivalRatePerSecond,
                snapshot.QueueDepth, snapshot.AveragePromptTokens, snapshot.AverageOutputTokens,
                _lastTtftNormByConcurrency.GetValueOrDefault(candidate, 1.0));
            var tpotFeatures = BuildFeatures(candidate, snapshot.ArrivalRatePerSecond,
                snapshot.QueueDepth, snapshot.AveragePromptTokens, snapshot.AverageOutputTokens,
                _lastTpotNormByConcurrency.GetValueOrDefault(candidate, 1.0));
            var goodputFeatures = BuildFeatures(candidate, snapshot.ArrivalRatePerSecond,
                snapshot.QueueDepth, snapshot.AveragePromptTokens, snapshot.AverageOutputTokens,
                _lastGoodputNormByConcurrency.GetValueOrDefault(candidate, 1.0));
            var kvPressureFeatures = BuildFeatures(candidate, snapshot.ArrivalRatePerSecond,
                snapshot.QueueDepth, snapshot.AveragePromptTokens, snapshot.AverageOutputTokens,
                _lastKvPressureNormByConcurrency.GetValueOrDefault(candidate, 0.0));

            if (!_ttftEstimator.TryPredictWithUncertainty(ttftFeatures,
                    out var predictedTtft, out var ttftStdDev) ||
                !_tpotEstimator.TryPredictWithUncertainty(tpotFeatures,
                    out var predictedTpot, out var tpotStdDev) ||
                !_goodputEstimator.TryPredictWithUncertainty(goodputFeatures,
                    out var rawGoodput, out var goodputStdDev, allowNegative: true) ||
                !_kvPressureEstimator.TryPredictWithUncertainty(kvPressureFeatures,
                    out var rawKvPressure, out var kvPressureStdDev, allowNegative: true))
                continue;

            var z = cfg.PredictionConfidenceZ;
            var ttftUpper = predictedTtft + z * ttftStdDev;
            var tpotUpper = predictedTpot + z * tpotStdDev;
            var goodputLower = Math.Max(0, rawGoodput - z * goodputStdDev);
            var kvPressureUpper = Math.Max(0, rawKvPressure + z * kvPressureStdDev);

            var ttftLimit = cfg.TargetP95TtftMs * (1 + cfg.TtftDeadbandRatio);
            var tpotLimit = cfg.TargetP95TpotMs * (1 + cfg.TpotDeadbandRatio);
            if (ttftUpper > ttftLimit || tpotUpper > tpotLimit ||
                kvPressureUpper > cfg.MaxKvPressureEventsPer100Requests)
                continue;

            var predictedGoodput = Math.Max(0, rawGoodput);
            if (currentArrival > 0)
            {
                predictedGoodput = Math.Min(predictedGoodput, currentArrival);
                goodputLower = Math.Min(goodputLower, predictedGoodput);
            }

            var latencyScore = ttftUpper / cfg.TargetP95TtftMs + tpotUpper / cfg.TargetP95TpotMs;
            var tolerance = bestTarget < 0
                ? 0.001
                : Math.Max(0.001, Math.Abs(bestGoodput) * cfg.GoodputTieToleranceRatio);
            var isBetterGoodput = goodputLower > bestGoodput + tolerance;
            var tiedGoodput = bestTarget >= 0 && Math.Abs(goodputLower - bestGoodput) <= tolerance;
            var betterTieBreak = tiedGoodput &&
                (latencyScore < bestLatencyScore - 1e-9 ||
                 (Math.Abs(latencyScore - bestLatencyScore) <= 1e-9 && Math.Abs(candidate - current) < Math.Abs(bestTarget - current)));

            if (isBetterGoodput || bestTarget < 0 || betterTieBreak)
            {
                bestTarget = candidate;
                bestGoodput = goodputLower;
                bestPredictedGoodput = predictedGoodput;
                bestLatencyScore = latencyScore;
                bestTtftUpper = ttftUpper;
                bestTpotUpper = tpotUpper;
                bestGoodputLower = goodputLower;
                bestKvPressureUpper = kvPressureUpper;
            }
        }

        if (bestTarget < 0) return null;
        return (Math.Clamp(bestTarget, _state.MinConcurrency, _state.MaxConcurrency),
            bestPredictedGoodput, bestTtftUpper, bestTpotUpper, bestGoodputLower,
            bestKvPressureUpper);
    }

    private int ChooseFallbackTarget(
        AdaptiveWindowSnapshot snapshot, GpuTelemetrySnapshot gpu, int current, AdaptiveControllerOptions cfg)
    {
        var next = current;
        if (gpu.Available && gpu.MemoryUsedRatio.HasValue &&
            gpu.MemoryUsedRatio.Value >= cfg.GpuMemorySoftLimitRatio)
        {
            _healthyWindows = 0;
            return Math.Max(_state.MinConcurrency, current - 1);
        }

        var ttftHigh = snapshot.P95TtftMs.HasValue &&
            snapshot.P95TtftMs.Value > cfg.TargetP95TtftMs * (1 + cfg.TtftDeadbandRatio);
        var tpotHigh = snapshot.P95TpotMs.HasValue &&
            snapshot.P95TpotMs.Value > cfg.TargetP95TpotMs * (1 + cfg.TpotDeadbandRatio);
        var tpotComfortable = snapshot.P95TpotMs.HasValue &&
            snapshot.P95TpotMs.Value < cfg.TargetP95TpotMs * (1 - cfg.TpotDeadbandRatio);

        if (snapshot.FailureRate >= 0.20)
        {
            _healthyWindows = 0;
            next = Math.Max(_state.MinConcurrency, current - 1);
        }
        else if (tpotHigh)
        {
            _healthyWindows = 0;
            next = Math.Max(_state.MinConcurrency, current - 1);
        }
        else if ((ttftHigh || snapshot.QueueDepth >= cfg.QueueHighWatermark) && tpotComfortable)
        {
            _healthyWindows++;
            if (_healthyWindows >= Math.Max(1, cfg.HealthyWindowsBeforeIncrease))
            {
                next = Math.Min(_state.MaxConcurrency, current + 1);
                _healthyWindows = 0;
            }
        }
        else
        {
            _healthyWindows = 0;
        }

        return Math.Clamp(next, _state.MinConcurrency, _state.MaxConcurrency);
    }

    private string ApplyTarget(int candidate, string source, AdaptiveControllerOptions cfg)
    {
        var current = _state.TargetConcurrency;
        var maxStep = Math.Max(1, cfg.MaxConcurrencyChangePerStep);
        var target = Math.Clamp(candidate,
            Math.Max(_state.MinConcurrency, current - maxStep),
            Math.Min(_state.MaxConcurrency, current + maxStep));

        if (target == current) return $"{source}: hold {current}";
        _state.SetTargetConcurrency(target, $"{source}: {current} -> {target}", source);
        _lastControlChangeUtc = DateTimeOffset.UtcNow;
        _logger.LogWarning("Adaptive target changed {Old} -> {New} ({Source}).", current, target, source);
        return $"{source}: {current} -> {target}";
    }

    private void UpdateAdaptiveChunkSize(
        AdaptiveWindowSnapshot snapshot, GpuTelemetrySnapshot gpu, AdaptiveControllerOptions cfg)
    {
        if (!_chunkedPrefillState.Enabled || !_chunkedPrefillOptions.AdaptiveSizingEnabled)
            return;

        var options = _chunkedPrefillOptions;
        var current = _chunkedPrefillState.CurrentChunkSizeCharacters;
        var step = Math.Max(1, options.ChunkSizeStepCharacters);
        var memory = gpu.Available ? gpu.MemoryUsedRatio : null;
        var memoryPressure = memory.HasValue && memory.Value >= cfg.GpuMemorySoftLimitRatio;
        var tpotPressure = snapshot.P95TpotMs.HasValue &&
            snapshot.P95TpotMs.Value >= cfg.TargetP95TpotMs * 0.95;
        var queuePressure = snapshot.QueueDepth >= cfg.QueueHighWatermark &&
            (!snapshot.P95TpotMs.HasValue || snapshot.P95TpotMs.Value >= cfg.TargetP95TpotMs * options.TpotComfortableRatio);

        var minimum = Math.Max(64, options.MinChunkSizeCharacters);
        var maximum = Math.Max(minimum, options.MaxChunkSizeCharacters);
        var next = current;

        if (memoryPressure || tpotPressure || queuePressure)
        {
            next = Math.Max(minimum, current - step);
        }
        else
        {
            var memoryHasHeadroom = !memory.HasValue ||
                memory.Value < Math.Max(0, cfg.GpuMemorySoftLimitRatio - options.GpuRecoveryMarginRatio);
            var decodeHasHeadroom = snapshot.P95TpotMs.HasValue &&
                snapshot.P95TpotMs.Value < cfg.TargetP95TpotMs * options.TpotComfortableRatio;
            var queueIsLow = snapshot.QueueDepth <= cfg.QueueLowWatermark;
            if (memoryHasHeadroom && decodeHasHeadroom && queueIsLow)
                next = Math.Min(maximum, current + step);
        }

        if (_chunkedPrefillState.SetAdaptiveChunkSize(next, minimum, maximum))
            _logger.LogInformation("Adaptive Chunked Prefill size changed {Old} -> {New} chars (queue={Queue}, TPOT={Tpot}, GPU={Gpu}).",
                current, next, snapshot.QueueDepth,
                snapshot.P95TpotMs?.ToString("F1") ?? "n/a", memory?.ToString("P1") ?? "n/a");
    }

    private bool IsModelReady(AdaptiveControllerOptions cfg) =>
        _ttftEstimator.UpdateCount >= cfg.MinModelUpdates &&
        _tpotEstimator.UpdateCount >= cfg.MinModelUpdates &&
        _goodputEstimator.UpdateCount >= cfg.MinModelUpdates &&
        _kvPressureEstimator.UpdateCount >= cfg.MinModelUpdates &&
        _trainedConcurrencyLevels.Count >= 2 &&
        _ttftEstimator.MinObservedConcurrency < _ttftEstimator.MaxObservedConcurrency &&
        _tpotEstimator.MinObservedConcurrency < _tpotEstimator.MaxObservedConcurrency &&
        _goodputEstimator.MinObservedConcurrency < _goodputEstimator.MaxObservedConcurrency &&
        _kvPressureEstimator.MinObservedConcurrency < _kvPressureEstimator.MaxObservedConcurrency;

    private double[] BuildFeatures(
        int targetConcurrency,
        double arrivalRate,
        double queueDepth,
        double averagePromptTokens,
        double averageOutputTokens,
        double previousOutputNorm)
    {
        var maxConcurrency = Math.Max(1, _state.MaxConcurrency);
        return new[]
        {
            1.0,
            (double)targetConcurrency / maxConcurrency,
            Math.Max(0, arrivalRate) / 5.0,
            Math.Max(0, queueDepth) / 10.0,
            Math.Max(0, averagePromptTokens) / 512.0,
            Math.Max(0, averageOutputTokens) / 512.0,
            Math.Clamp(previousOutputNorm, 0, 10.0)
        };
    }

    private void PublishDiagnostics(AdaptiveWindowSnapshot snapshot, GpuTelemetrySnapshot gpu,
        string decision, bool modelReady)
    {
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
            IsTtftP99Valid = snapshot.IsTtftP99Valid,
            IsTpotP99Valid = snapshot.IsTpotP99Valid,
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
            GoodputModelUpdates = (int)Math.Min(int.MaxValue, _goodputEstimator.UpdateCount),
            GoodputModelMae = _goodputEstimator.UpdateCount > 0 ? _goodputEstimator.MeanAbsoluteError : null,
            SloGoodputRps = snapshot.SloGoodputRps,
            SloPassRate = snapshot.SloPassRate,
            FailureRate = snapshot.FailureRate,
            PredictedGoodputRps = _lastPredictedGoodputRps,
            PredictedTtftUpperBoundMs = _lastPredictedTtftUpperBoundMs,
            PredictedTpotUpperBoundMs = _lastPredictedTpotUpperBoundMs,
            PredictedGoodputLowerBoundRps = _lastPredictedGoodputLowerBoundRps,
            PredictedKvPressureUpperBound = _lastPredictedKvPressureUpperBound,
            KvPressureModelUpdates = (int)Math.Min(int.MaxValue, _kvPressureEstimator.UpdateCount),
            KvPressureEventsPer100Completions = snapshot.KvPressureEventsPer100Completions,
            AdaptiveChunkSizeCharacters = _chunkedPrefillState.CurrentChunkSizeCharacters,
            ModelReady = modelReady,
            GpuTelemetryAvailable = gpu.Available
        });
    }

}
