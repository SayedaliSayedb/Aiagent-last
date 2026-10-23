using System.Text.Json;
using Microsoft.Extensions.Options;

namespace Aiagent.Services.Adaptive;

/// <summary>
/// mutable، thread-safe view روی پارامترهای عددی AdaptiveControllerOptions.
/// فقط پارامترهای عددی/نسبی قابل تغییر در Runtime هستند؛
/// پارامترهای ساختاری (Enabled, InitialMode, GpuIndex, NvidiaSmiPath, RlsInitialCovariance) ثابت می‌مانند
/// و فقط با Restart اعمال می‌شوند.
/// </summary>
public sealed class AdaptiveControllerRuntimeConfig
{
    private volatile AdaptiveControllerOptions _current;
    private readonly AdaptiveControllerOptions _defaults;
    private readonly ILogger<AdaptiveControllerRuntimeConfig> _logger;

    public AdaptiveControllerRuntimeConfig(
        IOptions<AdaptiveControllerOptions> options,
        ILogger<AdaptiveControllerRuntimeConfig> logger)
    {
        _logger = logger;
        _defaults = Clone(options.Value);
        _current = Clone(options.Value);
    }

    public AdaptiveControllerOptions Current => _current;
    public AdaptiveControllerOptions Defaults => _defaults;
    public bool Enabled => _current.Enabled;

    public bool TryUpdate(AdaptiveControllerConfigUpdate update, out string error)
    {
        if (update is null)
        {
            error = "Request body is required.";
            return false;
        }

        var next = Clone(_current);
        if (update.FeedbackDelaySeconds is int fd) next.FeedbackDelaySeconds = fd;
        if (update.MinConcurrency is int min) next.MinConcurrency = min;
        if (update.MaxConcurrency is int max) next.MaxConcurrency = max;
        if (update.InitialConcurrency is int init) next.InitialConcurrency = init;
        if (update.ControlIntervalSeconds is int ci) next.ControlIntervalSeconds = ci;
        if (update.MetricsWindowSeconds is int mw) next.MetricsWindowSeconds = mw;
        if (update.ArrivalRateWindowSeconds is int aw) next.ArrivalRateWindowSeconds = aw;
        if (update.MinSamplesForDecision is int md) next.MinSamplesForDecision = md;
        if (update.MinSamplesForModelUpdate is int mu) next.MinSamplesForModelUpdate = mu;
        if (update.MinModelUpdates is int mm) next.MinModelUpdates = mm;
        if (update.TargetP95TtftMs is double tt) next.TargetP95TtftMs = tt;
        if (update.TargetP95TpotMs is double tp) next.TargetP95TpotMs = tp;
        if (update.TtftDeadbandRatio is double td) next.TtftDeadbandRatio = td;
        if (update.TpotDeadbandRatio is double pd) next.TpotDeadbandRatio = pd;
        if (update.QueueHighWatermark is int qh) next.QueueHighWatermark = qh;
        if (update.QueueLowWatermark is int ql) next.QueueLowWatermark = ql;
        if (update.CooldownSeconds is int cd) next.CooldownSeconds = cd;
        if (update.HealthyWindowsBeforeIncrease is int hw) next.HealthyWindowsBeforeIncrease = hw;
        if (update.GpuMemorySoftLimitRatio is double gs) next.GpuMemorySoftLimitRatio = gs;
        if (update.GpuMemoryEmergencyRatio is double ge) next.GpuMemoryEmergencyRatio = ge;

        if (!next.IsValid(out error))
        {
            _logger.LogWarning("Rejected adaptive config update: {Error}", error);
            return false;
        }

        var previous = _current;
        _current = next;

        _logger.LogInformation(
            "Adaptive config updated. Min={Min} Max={Max} TargetTTFT={TTFT}ms TargetTPOT={TPOT}ms Cooldown={CD}s",
            next.MinConcurrency, next.MaxConcurrency, next.TargetP95TtftMs, next.TargetP95TpotMs, next.CooldownSeconds);

        _ = previous;
        error = string.Empty;
        return true;
    }

    public void Reset()
    {
        _current = Clone(_defaults);
        _logger.LogInformation("Adaptive config reset to appsettings defaults.");
    }

    private static AdaptiveControllerOptions Clone(AdaptiveControllerOptions src) =>
        JsonSerializer.Deserialize<AdaptiveControllerOptions>(
            JsonSerializer.Serialize(src))!;
}

/// <summary>Patch payload. همه null یعنی «بدون تغییر».</summary>
public sealed record AdaptiveControllerConfigUpdate
{
    public int? MinConcurrency { get; init; }
    public int? MaxConcurrency { get; init; }
    public int? InitialConcurrency { get; init; }
    public int? ControlIntervalSeconds { get; init; }
    public int? FeedbackDelaySeconds { get; init; }
    public int? MetricsWindowSeconds { get; init; }
    public int? ArrivalRateWindowSeconds { get; init; }
    public int? MinSamplesForDecision { get; init; }
    public int? MinSamplesForModelUpdate { get; init; }
    public int? MinModelUpdates { get; init; }
    public double? TargetP95TtftMs { get; init; }
    public double? TargetP95TpotMs { get; init; }
    public double? TtftDeadbandRatio { get; init; }
    public double? TpotDeadbandRatio { get; init; }
    public int? QueueHighWatermark { get; init; }
    public int? QueueLowWatermark { get; init; }
    public int? CooldownSeconds { get; init; }
    public int? HealthyWindowsBeforeIncrease { get; init; }
    public double? GpuMemorySoftLimitRatio { get; init; }
    public double? GpuMemoryEmergencyRatio { get; init; }
}