using Aiagent.Services.Adaptive.models;
using Microsoft.Extensions.Options;

namespace Aiagent.Services.Adaptive;

public sealed class AdaptiveControllerState
{
    private readonly object _gate = new();
    private readonly AdaptiveControllerOptions _bootstrap;
    private readonly AdaptiveControllerRuntimeConfig _config;

    private int _schedulerCeiling;
    private int _targetConcurrency;
    private AdaptiveControllerMode _mode;
    private AdaptiveControllerStatus _diagnosticStatus;
    private long _actionSequence;
    private long _totalControlChanges;
    private volatile bool _sweepLock;

    public event Action<ControlAction>? OnAction;

    public AdaptiveControllerState(IOptions<AdaptiveControllerOptions> options, AdaptiveControllerRuntimeConfig config)
    {
        _bootstrap = options.Value;
        _config = config;
        _schedulerCeiling = Math.Max(1, _bootstrap.MaxConcurrency);
        _targetConcurrency = _bootstrap.InitialConcurrency;
        _mode = Enum.TryParse<AdaptiveControllerMode>(_bootstrap.InitialMode, true, out var parsed)
            ? parsed : AdaptiveControllerMode.ObserveOnly;
        _diagnosticStatus = new AdaptiveControllerStatus
        {
            Mode = _mode.ToString(),
            LastDecision = "startup",
            LastUpdatedUtc = DateTimeOffset.UtcNow
        };
    }

    public bool Enabled => _config.Enabled;

    public bool SweepLock
    {
        get => _sweepLock;
        set
        {
            _sweepLock = value;
            lock (_gate)
            {
                _diagnosticStatus = _diagnosticStatus with
                {
                    LastDecision = value
                        ? "sweep lock enabled; controller frozen"
                        : "sweep lock released; controller resumed",
                    LastUpdatedUtc = DateTimeOffset.UtcNow
                };
            }
        }
    }

    public int MinConcurrency { get { lock (_gate) return MinLocked(); } }
    public int MaxConcurrency { get { lock (_gate) return EffectiveMaxLocked(); } }
    public int TargetConcurrency { get { lock (_gate) return Math.Clamp(_targetConcurrency, MinLocked(), EffectiveMaxLocked()); } }
    public AdaptiveControllerMode Mode { get { lock (_gate) return _mode; } }

    public bool IsActuating
    {
        get
        {
            var cfg = _config.Current;
            lock (_gate)
                return cfg.Enabled && (_mode is AdaptiveControllerMode.Fallback
                    or AdaptiveControllerMode.Adaptive or AdaptiveControllerMode.Emergency);
        }
    }

    public void ConfigureRuntimeMaximum(int maximum)
    {
        lock (_gate)
        {
            _schedulerCeiling = Math.Max(1, maximum);
            _diagnosticStatus = _diagnosticStatus with
            {
                LastDecision = $"runtime capacity ceiling = {_schedulerCeiling}",
                LastUpdatedUtc = DateTimeOffset.UtcNow
            };
        }
    }

    public bool TrySetMode(string? mode, out string error)
    {
        if (!Enum.TryParse<AdaptiveControllerMode>(mode, true, out var parsed))
        {
            error = "Mode must be Disabled, ObserveOnly, Fallback, or Adaptive.";
            return false;
        }
        if (parsed == AdaptiveControllerMode.Emergency)
        {
            error = "Emergency mode is controlled automatically by the safety policy.";
            return false;
        }

        ControlAction? action = null;
        lock (_gate)
        {
            var previous = _mode;
            _mode = parsed;
            if (previous != _mode)
            {
                action = new ControlAction
                {
                    Sequence = ++_actionSequence,
                    TimestampUtc = DateTimeOffset.UtcNow,
                    ActionType = "set_mode",
                    PreviousMode = previous.ToString(),
                    NewMode = _mode.ToString(),
                    PreviousTarget = _targetConcurrency,
                    NewTarget = _targetConcurrency,
                    Source = "api",
                    Decision = $"mode {previous} -> {_mode}"
                };
            }
            _diagnosticStatus = _diagnosticStatus with
            {
                Mode = _mode.ToString(),
                LastDecision = $"mode changed to {_mode}",
                LastUpdatedUtc = DateTimeOffset.UtcNow
            };
        }
        FireAction(action);
        error = string.Empty;
        return true;
    }

    public void ForceEmergencyMode(AdaptiveControllerMode target, string reason)
    {
        ControlAction? action = null;
        lock (_gate)
        {
            var previous = _mode;
            _mode = target;
            if (previous != _mode)
            {
                action = new ControlAction
                {
                    Sequence = ++_actionSequence,
                    TimestampUtc = DateTimeOffset.UtcNow,
                    ActionType = target == AdaptiveControllerMode.Emergency ? "emergency_enter" : "emergency_exit",
                    PreviousMode = previous.ToString(),
                    NewMode = _mode.ToString(),
                    PreviousTarget = _targetConcurrency,
                    NewTarget = _targetConcurrency,
                    Source = "emergency",
                    Decision = reason
                };
            }
            _diagnosticStatus = _diagnosticStatus with
            {
                Mode = _mode.ToString(),
                LastDecision = reason,
                LastUpdatedUtc = DateTimeOffset.UtcNow
            };
        }
        FireAction(action);
    }

    public int SetTargetConcurrency(int target, string decision, string? source = null, bool countAsControlChange = true)
    {
        ControlAction? action = null;
        int result;
        lock (_gate)
        {
            var previous = _targetConcurrency;
            var clamped = Math.Clamp(target, MinLocked(), EffectiveMaxLocked());
            if (_mode == AdaptiveControllerMode.Emergency)
                clamped = MinLocked();
            _targetConcurrency = clamped;
            result = clamped;
            if (previous != clamped)
            {
                if (countAsControlChange) _totalControlChanges++;
                action = new ControlAction
                {
                    Sequence = ++_actionSequence,
                    TimestampUtc = DateTimeOffset.UtcNow,
                    ActionType = "set_target",
                    PreviousTarget = previous,
                    NewTarget = clamped,
                    PreviousMode = _mode.ToString(),
                    NewMode = _mode.ToString(),
                    Source = source ?? "unknown",
                    Decision = decision
                };
            }
            _diagnosticStatus = _diagnosticStatus with
            {
                Mode = _mode.ToString(),
                LastDecision = decision,
                LastUpdatedUtc = DateTimeOffset.UtcNow
            };
        }
        FireAction(action);
        return result;
    }

    public void SetDiagnostics(AdaptiveControllerDiagnostics diagnostics)
    {
        lock (_gate)
        {
            _diagnosticStatus = new AdaptiveControllerStatus
            {
                Mode = _mode.ToString(),
                LastDecision = diagnostics.LastDecision ?? _diagnosticStatus.LastDecision,
                LastUpdatedUtc = DateTimeOffset.UtcNow,
                CompletedSamplesInWindow = diagnostics.CompletedSamplesInWindow,
                P95TtftMs = diagnostics.P95TtftMs,
                P95InferenceTtftMs = diagnostics.P95InferenceTtftMs,
                P95QueueWaitMs = diagnostics.P95QueueWaitMs,
                P95TpotMs = diagnostics.P95TpotMs,
                P99TtftMs = diagnostics.P99TtftMs,
                P99TpotMs = diagnostics.P99TpotMs,
                IsTtftP99Valid = diagnostics.IsTtftP99Valid,
                IsTpotP99Valid = diagnostics.IsTpotP99Valid,
                ArrivalRatePerSecond = diagnostics.ArrivalRatePerSecond,
                ActiveSequences = diagnostics.ActiveSequences,
                QueueDepth = diagnostics.QueueDepth,
                GpuMemoryUsedRatio = diagnostics.GpuMemoryUsedRatio,
                GpuUtilizationPercent = diagnostics.GpuUtilizationPercent,
                TtftModelUpdates = diagnostics.TtftModelUpdates,
                TpotModelUpdates = diagnostics.TpotModelUpdates,
                TtftModelResidualEwmaMs = diagnostics.TtftModelResidualEwmaMs,
                TpotModelResidualEwmaMs = diagnostics.TpotModelResidualEwmaMs,
                TtftModelMae = diagnostics.TtftModelMae,
                TpotModelMae = diagnostics.TpotModelMae,
                TtftModelRmse = diagnostics.TtftModelRmse,
                TpotModelRmse = diagnostics.TpotModelRmse,
                GoodputModelUpdates = diagnostics.GoodputModelUpdates,
                GoodputModelMae = diagnostics.GoodputModelMae,
                SloGoodputRps = diagnostics.SloGoodputRps,
                SloPassRate = diagnostics.SloPassRate,
                FailureRate = diagnostics.FailureRate,
                PredictedGoodputRps = diagnostics.PredictedGoodputRps,
                PredictedTtftUpperBoundMs = diagnostics.PredictedTtftUpperBoundMs,
                PredictedTpotUpperBoundMs = diagnostics.PredictedTpotUpperBoundMs,
                PredictedGoodputLowerBoundRps = diagnostics.PredictedGoodputLowerBoundRps,
                PredictedKvPressureUpperBound = diagnostics.PredictedKvPressureUpperBound,
                KvPressureModelUpdates = diagnostics.KvPressureModelUpdates,
                KvPressureEventsPer100Completions = diagnostics.KvPressureEventsPer100Completions,
                AdaptiveChunkSizeCharacters = diagnostics.AdaptiveChunkSizeCharacters,
                ModelReady = diagnostics.ModelReady,
                GpuTelemetryAvailable = diagnostics.GpuTelemetryAvailable,
                TotalControlChanges = _totalControlChanges
            };
        }
    }

    public AdaptiveControllerStatus GetStatus()
    {
        lock (_gate)
        {
            var min = MinLocked();
            var max = EffectiveMaxLocked();
            var target = Math.Clamp(_targetConcurrency, min, max);
            return _diagnosticStatus with
            {
                Mode = _mode.ToString(),
                MinConcurrency = min,
                MaxConcurrency = max,
                TargetConcurrency = target,
                TotalControlChanges = _totalControlChanges
            };
        }
    }

    public AdaptiveControllerOptions GetEffectiveConfig() => _config.Current;
    public AdaptiveControllerOptions GetDefaultConfig() => _config.Defaults;

    private void FireAction(ControlAction? action)
    {
        if (action is null) return;
        try { OnAction?.Invoke(action); } catch { }
    }

    private int MinLocked() => Math.Min(_config.Current.MinConcurrency, EffectiveMaxLocked());
    private int EffectiveMaxLocked() => Math.Min(_config.Current.MaxConcurrency, _schedulerCeiling);
}

public sealed record AdaptiveControllerDiagnostics
{
    public string? LastDecision { get; init; }
    public int CompletedSamplesInWindow { get; init; }
    public double? P95TtftMs { get; init; }
    public double? P95InferenceTtftMs { get; init; }
    public double? P95QueueWaitMs { get; init; }
    public double? P95TpotMs { get; init; }
    public double? P99TtftMs { get; init; }
    public double? P99TpotMs { get; init; }
    public bool IsTtftP99Valid { get; init; }
    public bool IsTpotP99Valid { get; init; }
    public double ArrivalRatePerSecond { get; init; }
    public int ActiveSequences { get; init; }
    public int QueueDepth { get; init; }
    public double? GpuMemoryUsedRatio { get; init; }
    public double? GpuUtilizationPercent { get; init; }
    public int TtftModelUpdates { get; init; }
    public int TpotModelUpdates { get; init; }
    public double? TtftModelResidualEwmaMs { get; init; }
    public double? TpotModelResidualEwmaMs { get; init; }
    public double? TtftModelMae { get; init; }
    public double? TpotModelMae { get; init; }
    public double? TtftModelRmse { get; init; }
    public double? TpotModelRmse { get; init; }
    public int GoodputModelUpdates { get; init; }
    public double? GoodputModelMae { get; init; }
    public double SloGoodputRps { get; init; }
    public double SloPassRate { get; init; }
    public double FailureRate { get; init; }
    public double? PredictedGoodputRps { get; init; }
    public double? PredictedTtftUpperBoundMs { get; init; }
    public double? PredictedTpotUpperBoundMs { get; init; }
    public double? PredictedGoodputLowerBoundRps { get; init; }
    public double? PredictedKvPressureUpperBound { get; init; }
    public int KvPressureModelUpdates { get; init; }
    public double KvPressureEventsPer100Completions { get; init; }
    public int AdaptiveChunkSizeCharacters { get; init; }
    public bool ModelReady { get; init; }
    public bool GpuTelemetryAvailable { get; init; }
}

public sealed record AdaptiveControllerStatus
{
    public string Mode { get; init; } = "ObserveOnly";
    public int TargetConcurrency { get; init; }
    public int MinConcurrency { get; init; }
    public int MaxConcurrency { get; init; }
    public string LastDecision { get; init; } = "not started";
    public DateTimeOffset LastUpdatedUtc { get; init; }
    public int CompletedSamplesInWindow { get; init; }
    public double? P95TtftMs { get; init; }
    public double? P95InferenceTtftMs { get; init; }
    public double? P95QueueWaitMs { get; init; }
    public double? P95TpotMs { get; init; }
    public double? P99TtftMs { get; init; }
    public double? P99TpotMs { get; init; }
    public bool IsTtftP99Valid { get; init; }
    public bool IsTpotP99Valid { get; init; }
    public double ArrivalRatePerSecond { get; init; }
    public int ActiveSequences { get; init; }
    public int QueueDepth { get; init; }
    public double? GpuMemoryUsedRatio { get; init; }
    public double? GpuUtilizationPercent { get; init; }
    public int TtftModelUpdates { get; init; }
    public int TpotModelUpdates { get; init; }
    public double? TtftModelResidualEwmaMs { get; init; }
    public double? TpotModelResidualEwmaMs { get; init; }
    public double? TtftModelMae { get; init; }
    public double? TpotModelMae { get; init; }
    public double? TtftModelRmse { get; init; }
    public double? TpotModelRmse { get; init; }
    public int GoodputModelUpdates { get; init; }
    public double? GoodputModelMae { get; init; }
    public double SloGoodputRps { get; init; }
    public double SloPassRate { get; init; }
    public double FailureRate { get; init; }
    public double? PredictedGoodputRps { get; init; }
    public double? PredictedTtftUpperBoundMs { get; init; }
    public double? PredictedTpotUpperBoundMs { get; init; }
    public double? PredictedGoodputLowerBoundRps { get; init; }
    public double? PredictedKvPressureUpperBound { get; init; }
    public int KvPressureModelUpdates { get; init; }
    public double KvPressureEventsPer100Completions { get; init; }
    public int AdaptiveChunkSizeCharacters { get; init; }
    public bool ModelReady { get; init; }
    public bool GpuTelemetryAvailable { get; init; }
    public long TotalControlChanges { get; init; }
}