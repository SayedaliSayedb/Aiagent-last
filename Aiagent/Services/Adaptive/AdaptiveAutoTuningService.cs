using System.Diagnostics;
using System.Runtime.InteropServices;
using System.Text.Json;
using System.Collections.Concurrent;
using Aiagent.Services;
using Aiagent.Services.Adaptive.models;
using Aiagent.Services.LoadTesting;
using Aiagent.Services.Scheduling;
using Aiagent.Services.Storage;
using Microsoft.Extensions.Options;

namespace Aiagent.Services.Adaptive;

/// <summary>
/// Discovers the safe concurrency envelope, derives local SLO guardrails from a warm baseline,
/// trains the online RLS models from measured samples, and compares policies under Poisson arrivals.
/// </summary>
public sealed class AdaptiveAutoTuningService
{
    private const int CalibrationRequestsPerLevel = 30;
    private const int PolicyRequestsPerRate = 40;

    private static readonly string[] ShortPrompts =
    {
        "In two short sentences, explain what a neural network is.",
        "In two short sentences, explain why the sky appears blue.",
        "Give a concise definition of an operating system.",
        "In two short sentences, explain how photosynthesis works.",
        "Summarize the difference between RAM and storage in two sentences."
    };

    // Every policy receives the same deterministic mixed prompt workload. Medium and
    // long prompts exceed ChunkedPrefill.MinLengthToChunk, so the chunked policy is
    // actually exercised rather than merely toggled on with short inputs.
    private static readonly string[] PolicyPrompts = BuildPolicyPrompts();

    private static string[] BuildPolicyPrompts()
    {
        const string paragraph = "A local inference service receives requests from several clients. The scheduler estimates the work already waiting, the number of active sequences, and the expected cost of each prompt. A reliable benchmark should preserve the same input distribution across every tested policy. It should record queue delay separately from model prefill and token generation, and it should count failed requests rather than silently removing them from the result. ";
        var mediumContext = string.Join(" ", Enumerable.Repeat(paragraph, 3));
        var longContext = string.Join(" ", Enumerable.Repeat(paragraph, 11));
        return new[]
        {
            "Explain the purpose of a request scheduler in an inference service. Write approximately 80 to 100 words. Cover admission, queueing, active work, and latency without using a list.",
            "Read the following technical context and explain its main ideas in approximately 80 to 100 words. Include how workload mix, queue delay, prefill, token generation, and failed requests affect a fair benchmark:\n" + mediumContext,
            "Read the following technical context and explain the operational lessons in approximately 80 to 100 words. Discuss consistent workloads, prompt length, independent arrivals, latency, throughput, and failure accounting. Do not reproduce the source verbatim:\n" + longContext
        };
    }

    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web)
    {
        WriteIndented = true
    };

    private readonly IConfiguration _configuration;
    private readonly IOptions<SchedulingOptions> _schedulingOptions;
    private readonly AdaptiveControllerState _state;
    private readonly AdaptiveControllerRuntimeConfig _runtimeConfig;
    private readonly AdaptiveControllerService _controllerService;
    private readonly AdaptiveTelemetryStore _telemetry;
    private readonly ChatCoordinator _chatCoordinator;
    private readonly IGpuTelemetryProvider _gpuProvider;
    private readonly LoadTestService _loadTest;
    private readonly IStorageService _storage;
    private readonly ILogger<AdaptiveAutoTuningService> _logger;
    private readonly ConcurrentDictionary<string, AutoTuneRun> _runs = new();
    private readonly SemaphoreSlim _startGate = new(1, 1);
    private string? _activeLoadTestRunId;

    public AdaptiveAutoTuningService(
        IConfiguration configuration,
        IOptions<SchedulingOptions> schedulingOptions,
        AdaptiveControllerState state,
        AdaptiveControllerRuntimeConfig runtimeConfig,
        AdaptiveControllerService controllerService,
        AdaptiveTelemetryStore telemetry,
        ChatCoordinator chatCoordinator,
        IGpuTelemetryProvider gpuProvider,
        LoadTestService loadTest,
        IStorageService storage,
        ILogger<AdaptiveAutoTuningService> logger)
    {
        _configuration = configuration;
        _schedulingOptions = schedulingOptions;
        _state = state;
        _runtimeConfig = runtimeConfig;
        _controllerService = controllerService;
        _telemetry = telemetry;
        _chatCoordinator = chatCoordinator;
        _gpuProvider = gpuProvider;
        _loadTest = loadTest;
        _storage = storage;
        _logger = logger;
    }

    public AutoTuneRun? GetRun(string runId) => _runs.TryGetValue(runId, out var run) ? run : null;

    public async Task<AutoTuneRun> StartAsync(string baseUrl, CancellationToken requestCancellation)
    {
        await _startGate.WaitAsync(requestCancellation);
        try
        {
            if (_runs.Values.Any(x => x.Status == AutoTuneStatus.Running))
                throw new InvalidOperationException("یک فرآیند کالیبراسیون خودکار در حال اجراست.");
            if (_state.SweepLock)
                throw new InvalidOperationException("یک آزمایش یا Baseline Sweep دیگر در حال اجراست؛ ابتدا پایان آن را صبر کنید.");
            if (_loadTest.GetAllRuns().Any(x => x.Status == LoadTestStatus.Running))
                throw new InvalidOperationException("یک Load Test مستقل در حال اجراست؛ ابتدا آن را تمام کنید.");
            if (_chatCoordinator.GetActiveConversationCount() > 0 || _chatCoordinator.GetQueuedCount() > 0)
                throw new InvalidOperationException("برای کالیبراسیون معتبر، ابتدا مکالمه‌های جاری و صف را خالی کنید. هنگام اجرای کالیبراسیون نیز از ارسال چت جدید خودداری کنید.");

            var profile = await BuildMachineProfileAsync(requestCancellation);
            if (profile.HardConcurrencyLimit < 1)
                throw new InvalidOperationException("سقف هم‌زمانی امن از تنظیمات موتور و Scheduler قابل استخراج نیست.");

            var run = new AutoTuneRun
            {
                RunId = Guid.NewGuid().ToString("N")[..12],
                Status = AutoTuneStatus.Running,
                MachineProfile = profile,
                Stage = "کالیبراسیون سخت‌افزار و آماده‌سازی مدل"
            };
            var runCts = new CancellationTokenSource();
            run.Cts = runCts;
            _runs[run.RunId] = run;
            _ = Task.Run(() => ExecuteAsync(run, baseUrl, runCts.Token), CancellationToken.None);
            return run;
        }
        finally
        {
            _startGate.Release();
        }
    }

    public bool Cancel(string runId)
    {
        var run = GetRun(runId);
        if (run is null || run.Status != AutoTuneStatus.Running) return false;
        try
        {
            run.Cts?.Cancel();
            var activeLoadTestId = Volatile.Read(ref _activeLoadTestRunId);
            if (!string.IsNullOrWhiteSpace(activeLoadTestId))
                _loadTest.Cancel(activeLoadTestId);
            return true;
        }
        catch (ObjectDisposedException) { return false; }
    }

    public async Task<byte[]> GetExportAsync(string runId, string format)
    {
        var run = GetRun(runId);
        if (run is null || run.Status is not (AutoTuneStatus.Completed or AutoTuneStatus.Failed or AutoTuneStatus.Cancelled))
            throw new InvalidOperationException("گزارش پس از پایان، شکست یا لغو آزمایش در دسترس است.");

        var normalized = format.ToLowerInvariant();
        var path = normalized switch
        {
            "xlsx" => $"autotuning/{runId}/report.xlsx",
            "measurements" => $"autotuning/{runId}/measurements.json",
            "requests" => $"autotuning/{runId}/requests.json",
            "charts" => $"autotuning/{runId}/charts.json",
            _ => $"autotuning/{runId}/report.json"
        };
        if (await _storage.ExistsAsync(path)) return await _storage.ReadBytesAsync(path);

        return normalized switch
        {
            "xlsx" => AutoTuneExcelExporter.Create(run),
            "measurements" => JsonSerializer.SerializeToUtf8Bytes(run.Measurements, JsonOptions),
            "requests" => JsonSerializer.SerializeToUtf8Bytes(run.Measurements.SelectMany(m => m.Requests.Select(r => new
            {
                m.Phase, m.Policy, m.Concurrency, m.ArrivalRatePerSecond, Request = r
            })).ToArray(), JsonOptions),
            "charts" => JsonSerializer.SerializeToUtf8Bytes(BuildChartData(run), JsonOptions),
            _ => JsonSerializer.SerializeToUtf8Bytes(run, JsonOptions)
        };
    }

    private async Task ExecuteAsync(AutoTuneRun run, string baseUrl, CancellationToken cancellationToken)
    {
        var profile = run.MachineProfile!;
        var originalMode = _state.Mode.ToString();
        var originalTarget = _state.TargetConcurrency;
        var originalSweepLock = _state.SweepLock;
        var cfg = _runtimeConfig.Current;
        var hardMax = profile.HardConcurrencyLimit;
        var safeLevels = new List<AutoTuneMeasurement>();

        try
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (profile.ModelSizeBytes <= 0)
                throw new FileNotFoundException($"فایل مدل در مسیر پیکربندی‌شده پیدا نشد یا قابل خواندن نیست: {profile.ModelPath}");

            run.Stage = "آماده‌سازی مدل و گرم‌کردن موتور";
            run.ProgressPercent = 2;

            var update = new AdaptiveControllerConfigUpdate
            {
                MinConcurrency = 1,
                MaxConcurrency = hardMax,
                InitialConcurrency = 1,
                MinSamplesForDecision = 4,
                MinSamplesForModelUpdate = 4,
                MinModelUpdates = 3,
                ControlIntervalSeconds = 3,
                MetricsWindowSeconds = 900,
                ArrivalRateWindowSeconds = 60,
                CooldownSeconds = 3,
                HealthyWindowsBeforeIncrease = 1,
                GoodputOptimizationEnabled = true,
                MaxConcurrencyChangePerStep = 1
            };
            if (!_runtimeConfig.TryUpdate(update, out var configError))
                throw new InvalidOperationException($"تنظیم خودکار کنترل‌گر رد شد: {configError}");

            _state.SweepLock = true;
            _state.TrySetMode("Fallback", out _);
            _state.SetTargetConcurrency(1, "auto-tune warmup", "auto-tune", countAsControlChange: false);

            // Warm-up is retained in the report for traceability. It is not used to
            // select the capacity level or derive the local latency guardrails.
            var warmup = await RunLoadTestAsync(baseUrl, concurrency: 1, totalRequests: 3,
                arrivalRate: 0, timeoutSeconds: 90, seed: 881, variant: "warmup", cancellationToken,
                policy: "Warmup", ownerRun: run);
            run.AddMeasurement(warmup);
            await PersistProgressAsync(run);
            if (warmup.SuccessfulRequests == 0)
                throw new InvalidOperationException($"گرم‌کردن موتور هیچ پاسخ موفقی نداشت. خطاها: {FormatErrors(warmup.ErrorsByKind)}");

            run.Stage = "اندازه‌گیری ظرفیت در سطوح هم‌زمانی";
            run.ProgressPercent = 8;

            for (var level = 1; level <= hardMax; level++)
            {
                cancellationToken.ThrowIfCancellationRequested();
                run.CurrentTest = $"Calibration · concurrency {level}/{hardMax}";
                run.Stage = $"اندازه‌گیری سطح هم‌زمانی {level} از {hardMax}";
                _state.SweepLock = true;
                _state.TrySetMode("Fallback", out _);
                _state.SetTargetConcurrency(level, $"auto calibration level {level}", "auto-tune", countAsControlChange: false);

                var measurement = await RunLoadTestAsync(baseUrl, level, totalRequests: CalibrationRequestsPerLevel,
                    arrivalRate: 0, timeoutSeconds: 120, seed: 1000 + level,
                    variant: $"calibration-c{level}", cancellationToken,
                    prompts: PolicyPrompts, workloadProfile: "mixed-short-medium-long", ownerRun: run);

                if (level == 1)
                {
                    var validBaselinePairs = measurement.Requests.Count(r => r.Success && r.ServerTtftMs > 0 && r.TpotMs > 0);
                    var minimumBaselinePairs = (int)Math.Ceiling(CalibrationRequestsPerLevel * 0.85);
                    if (!measurement.ServerTtftP95Ms.HasValue || !measurement.TpotP95Ms.HasValue ||
                        measurement.SuccessfulRequests < minimumBaselinePairs || validBaselinePairs < minimumBaselinePairs)
                    {
                        run.AddMeasurement(measurement with
                        {
                            StabilityReason = $"خط پایه به حداقل {minimumBaselinePairs} جفت Server TTFT/TPOT معتبر از {CalibrationRequestsPerLevel} درخواست نیاز دارد."
                        });
                        await PersistProgressAsync(run);
                        throw new InvalidOperationException(
                            $"کالیبراسیون پایه معتبر نیست: {measurement.SuccessfulRequests}/{CalibrationRequestsPerLevel} موفق و {validBaselinePairs} جفت تأخیر معتبر ثبت شد؛ حداقل لازم {minimumBaselinePairs} است. " +
                            $"خطاها: {FormatErrors(measurement.ErrorsByKind)}. برای جلوگیری از آموزش مدل با داده ناکافی، فرآیند متوقف شد.");
                    }

                    // Device-local statistical guardrails. Use a robust upper bound
                    // (max of empirical P95 and median + 3 scaled MAD), not a manually
                    // entered SLO or a fixed latency target copied from another machine.
                    run.DerivedTargetTtftMs = DeriveRobustTarget(
                        measurement.Requests.Where(r => r.Success && r.ServerTtftMs > 0).Select(r => r.ServerTtftMs),
                        min: 50, max: 15000);
                    run.DerivedTargetTpotMs = DeriveRobustTarget(
                        measurement.Requests.Where(r => r.Success && r.TpotMs > 0).Select(r => r.TpotMs),
                        min: 5, max: 1500);
                    run.TargetDerivationDescription = "هدف TTFT از ServerTtftMs (زمان prompt تا اولین توکن مدل) و هدف TPOT از فاصله بین توکن‌ها؛ هر دو با max(empirical P95, median + 3 × 1.4826 × MAD) از خط پایه همین دستگاه استخراج شده‌اند. این اهداف محلی‌اند و SLA کسب‌وکار نیستند.";
                    var targetsUpdated = _runtimeConfig.TryUpdate(new AdaptiveControllerConfigUpdate
                    {
                        TargetP95TtftMs = run.DerivedTargetTtftMs,
                        TargetP95TpotMs = run.DerivedTargetTpotMs
                    }, out configError);
                    if (!targetsUpdated) throw new InvalidOperationException($"اهداف SLO خودکار معتبر نیستند: {configError}");
                }

                measurement = EvaluateMeasurement(measurement, run.DerivedTargetTtftMs!.Value,
                    run.DerivedTargetTpotMs!.Value, isCalibration: true);
                run.AddMeasurement(measurement);
                await PersistProgressAsync(run);
                if (measurement.Stable)
                {
                    safeLevels.Add(measurement);
                }
                else
                {
                    if (level == 1)
                        throw new InvalidOperationException($"حتی بار پایه پایدار نیست: {measurement.StabilityReason}. کالیبراسیون متوقف شد.");
                    _logger.LogWarning("AutoTune stopped increasing concurrency at {Level}: {Reason}", level, measurement.StabilityReason);
                    break;
                }

                run.ProgressPercent = 8 + (int)(38.0 * level / hardMax);
                await Task.Delay(TimeSpan.FromSeconds(4), cancellationToken);
            }

            if (safeLevels.Count == 0)
                throw new InvalidOperationException("هیچ سطح هم‌زمانی پایداری به دست نیامد؛ مدل آموزش داده نشد.");

            var optimal = safeLevels
                .OrderByDescending(x => x.GoodputRps)
                .ThenBy(x => x.ServerTtftP95Ms ?? double.MaxValue)
                .ThenBy(x => x.TpotP95Ms ?? double.MaxValue)
                .ThenBy(x => x.Concurrency)
                .First();
            var safeMax = safeLevels.Max(x => x.Concurrency);
            run.SafeMaxConcurrency = safeMax;
            run.OptimalConcurrency = optimal.Concurrency;
            if (!_runtimeConfig.TryUpdate(new AdaptiveControllerConfigUpdate
            {
                MinConcurrency = 1,
                MaxConcurrency = safeMax,
                InitialConcurrency = optimal.Concurrency
            }, out configError))
                throw new InvalidOperationException($"محدوده امن کنترل‌گر اعمال نشد: {configError}");

            // Coefficients trained with old manually entered targets are not comparable.
            // Reset them while the controller is locked, then replay raw retained samples
            // using the newly derived targets before policy comparisons begin.
            _controllerService.ResetLearningStateForCalibration();
            run.Stage = "آموزش مجدد RLS با اهداف استخراج‌شده از دستگاه";
            run.CurrentTest = "RLS · calibration observations";
            _state.SweepLock = false;
            _state.TrySetMode("Adaptive", out _);
            _state.SetTargetConcurrency(optimal.Concurrency, "auto-tuned initial target", "auto-tune", countAsControlChange: false);
            await WaitForModelReadyAsync(cancellationToken);
            run.RlsModelReady = _state.GetStatus().ModelReady;
            if (!run.RlsModelReady)
                _logger.LogWarning("RLS was not ready after calibration; adaptive mode will remain conservative until more valid observations arrive.");

            run.Stage = "آزمایش نرخ‌های ورود پواسونی و مقایسه سیاست‌ها";
            var peakCapacity = safeLevels.Max(x => x.GoodputRps);
            if (!double.IsFinite(peakCapacity) || peakCapacity <= 0)
                throw new InvalidOperationException("Goodput پایه معتبر نیست؛ امکان ساخت نرخ‌های ورود وجود ندارد.");

            var offeredRates = new[]
            {
                Math.Max(0.05, peakCapacity * 0.50),
                Math.Max(0.05, peakCapacity * 0.75),
                Math.Max(0.05, peakCapacity * 1.00),
                Math.Max(0.05, peakCapacity * 1.25)
            }.Distinct().OrderBy(x => x).ToArray();
            var policies = new[] { "Fixed", "Threshold", "Adaptive", "Adaptive+ChunkedPrefill" };
            var totalPolicyRuns = offeredRates.Length * policies.Length;
            var completedPolicyRuns = 0;

            for (var rateIndex = 0; rateIndex < offeredRates.Length; rateIndex++)
            {
                var rate = offeredRates[rateIndex];
                // Rotate policy order deterministically at each arrival rate. This reduces
                // systematic order bias from GPU warm-up, thermal drift and background load.
                var policyOrder = policies
                    .Select((policy, index) => new { policy, sort = (index + rateIndex) % policies.Length })
                    .OrderBy(x => x.sort)
                    .Select(x => x.policy)
                    .ToArray();

                foreach (var policy in policyOrder)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    run.CurrentTest = $"{policy} · {rate:F3} requests/s";
                    PreparePolicy(policy, optimal.Concurrency);
                    var chunked = policy.Equals("Adaptive+ChunkedPrefill", StringComparison.OrdinalIgnoreCase);
                    var measurement = await RunLoadTestAsync(baseUrl, safeMax, totalRequests: PolicyRequestsPerRate,
                        arrivalRate: rate, timeoutSeconds: 120,
                        seed: 4300 + (int)Math.Round(rate * 1000),
                        variant: $"{policy}@{rate:F3}", cancellationToken,
                        chunkedPrefill: chunked, policy: policy,
                        prompts: PolicyPrompts, workloadProfile: "mixed-short-medium-long", ownerRun: run);
                    measurement = EvaluateMeasurement(measurement,
                        run.DerivedTargetTtftMs!.Value, run.DerivedTargetTpotMs!.Value,
                        isCalibration: false);
                    run.AddMeasurement(measurement);
                    await PersistProgressAsync(run);
                    if (measurement.GpuMemoryUsedRatio.HasValue &&
                        measurement.GpuMemoryUsedRatio.Value >= 0.97)
                        throw new InvalidOperationException($"آزمایش {policy} به حد اضطراری حافظه GPU رسید ({measurement.GpuMemoryUsedRatio:P1})؛ برای محافظت از موتور ادامه آزمایش‌ها متوقف شد.");
                    completedPolicyRuns++;
                    run.ProgressPercent = 46 + (int)(52.0 * completedPolicyRuns / totalPolicyRuns);
                }
            }

            // Keep training history, but clear benchmark-only live metrics before returning
            // to normal serving so the controller does not react to the final offered-load burst.
            _telemetry.ResetMeasurementWindow();
            // Capture the final readiness state after all calibration and policy observations
            // have had time to reach the online controller.
            run.RlsModelReady = _state.GetStatus().ModelReady;

            // Leave the server in its newly configured adaptive operating mode.
            _state.SweepLock = false;
            _state.TrySetMode("Adaptive", out _);
            _state.SetTargetConcurrency(optimal.Concurrency, "auto-tune selected stable optimum", "auto-tune", countAsControlChange: false);
            SelectRecommendedPolicy(run);
            if (!_runtimeConfig.TryUpdate(new AdaptiveControllerConfigUpdate
            {
                MinConcurrency = 1,
                MaxConcurrency = safeMax,
                InitialConcurrency = optimal.Concurrency,
                ControlIntervalSeconds = cfg.ControlIntervalSeconds,
                MetricsWindowSeconds = cfg.MetricsWindowSeconds,
                ArrivalRateWindowSeconds = cfg.ArrivalRateWindowSeconds,
                MinSamplesForDecision = cfg.MinSamplesForDecision,
                MinSamplesForModelUpdate = cfg.MinSamplesForModelUpdate,
                MinModelUpdates = cfg.MinModelUpdates,
                FeedbackDelaySeconds = cfg.FeedbackDelaySeconds,
                CooldownSeconds = cfg.CooldownSeconds,
                HealthyWindowsBeforeIncrease = cfg.HealthyWindowsBeforeIncrease,
                MaxConcurrencyChangePerStep = cfg.MaxConcurrencyChangePerStep,
                TargetP95TtftMs = run.DerivedTargetTtftMs,
                TargetP95TpotMs = run.DerivedTargetTpotMs,
                GoodputOptimizationEnabled = true
            }, out configError))
                throw new InvalidOperationException($"تنظیم نهایی کنترل‌گر اعمال نشد: {configError}");

            run.Stage = "اندازه‌گیری و آموزش تکمیل شد؛ گزارش‌ها در حال ذخیره‌اند";
            run.CurrentTest = null;
            run.ProgressPercent = 100;
            run.Status = AutoTuneStatus.Completed;
            run.CompletedAtUtc = DateTimeOffset.UtcNow;
            _logger.LogInformation("AutoTune {RunId} completed. SafeMax={SafeMax}, optimal={Optimal}, RLSReady={Ready}",
                run.RunId, safeMax, optimal.Concurrency, run.RlsModelReady);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            run.Status = AutoTuneStatus.Cancelled;
            run.Error = "فرآیند کالیبراسیون توسط کاربر لغو شد.";
            run.CompletedAtUtc = DateTimeOffset.UtcNow;
        }
        catch (Exception ex)
        {
            run.Status = AutoTuneStatus.Failed;
            run.Error = ex.Message;
            run.CompletedAtUtc = DateTimeOffset.UtcNow;
            _logger.LogError(ex, "AutoTune {RunId} failed.", run.RunId);
        }
        finally
        {
            _state.SweepLock = originalSweepLock;
            if (run.Status is AutoTuneStatus.Failed or AutoTuneStatus.Cancelled)
            {
                _state.TrySetMode(originalMode, out _);
                _state.SetTargetConcurrency(originalTarget, "auto-tune failed/cancelled; restored previous target", "auto-tune", countAsControlChange: false);
                _runtimeConfig.TryUpdate(new AdaptiveControllerConfigUpdate
                {
                    MinConcurrency = cfg.MinConcurrency,
                    MaxConcurrency = cfg.MaxConcurrency,
                    InitialConcurrency = cfg.InitialConcurrency,
                    ControlIntervalSeconds = cfg.ControlIntervalSeconds,
                    MetricsWindowSeconds = cfg.MetricsWindowSeconds,
                    ArrivalRateWindowSeconds = cfg.ArrivalRateWindowSeconds,
                    MinSamplesForDecision = cfg.MinSamplesForDecision,
                    MinSamplesForModelUpdate = cfg.MinSamplesForModelUpdate,
                    MinModelUpdates = cfg.MinModelUpdates,
                    FeedbackDelaySeconds = cfg.FeedbackDelaySeconds,
                    CooldownSeconds = cfg.CooldownSeconds,
                    HealthyWindowsBeforeIncrease = cfg.HealthyWindowsBeforeIncrease,
                    MaxConcurrencyChangePerStep = cfg.MaxConcurrencyChangePerStep,
                    TargetP95TtftMs = cfg.TargetP95TtftMs,
                    TargetP95TpotMs = cfg.TargetP95TpotMs,
                    GoodputOptimizationEnabled = cfg.GoodputOptimizationEnabled
                }, out _);
            }

            run.CurrentTest = null;
            if (run.Status is AutoTuneStatus.Failed or AutoTuneStatus.Cancelled)
                run.CompletedAtUtc ??= DateTimeOffset.UtcNow;

            // Save partial diagnostic data as well as successful runs, so failures are exportable.
            try { await SaveReportsAsync(run, CancellationToken.None); }
            catch (Exception saveEx)
            {
                _logger.LogError(saveEx, "Could not save AutoTune reports for {RunId}.", run.RunId);
                run.Error = string.IsNullOrWhiteSpace(run.Error)
                    ? $"ذخیره گزارش‌ها ناموفق بود: {saveEx.Message}"
                    : run.Error + $" | ذخیره گزارش‌ها ناموفق بود: {saveEx.Message}";
            }
            finally
            {
                // Exports can still be generated from the in-memory run if persistent storage failed.
                run.FinalizationComplete = true;
            }

            run.Cts?.Dispose();
            run.Cts = null;
        }
    }

    private void PreparePolicy(string policy, int target)
    {
        switch (policy)
        {
            case "Fixed":
                _state.SweepLock = true;
                _state.TrySetMode("Fallback", out _);
                _state.SetTargetConcurrency(target, "comparison fixed policy", "auto-tune", countAsControlChange: false);
                break;
            case "Threshold":
                _state.SweepLock = false;
                _state.TrySetMode("Fallback", out _);
                _state.SetTargetConcurrency(target, "comparison threshold initial target", "auto-tune", countAsControlChange: false);
                break;
            default:
                _state.SweepLock = false;
                _state.TrySetMode("Adaptive", out _);
                _state.SetTargetConcurrency(target, "comparison adaptive initial target", "auto-tune", countAsControlChange: false);
                break;
        }
    }

    private async Task<AutoTuneMeasurement> RunLoadTestAsync(
        string baseUrl, int concurrency, int totalRequests, double arrivalRate,
        int timeoutSeconds, int seed, string variant, CancellationToken cancellationToken,
        bool chunkedPrefill = false, string policy = "Calibration",
        IReadOnlyList<string>? prompts = null, string workloadProfile = "short-baseline",
        AutoTuneRun? ownerRun = null)
    {
        // A new measurement point must never inherit a still-running conversation
        // from the previous point; otherwise policy comparisons are contaminated.
        if (_chatCoordinator.GetActiveConversationCount() > 0 || _chatCoordinator.GetQueuedCount() > 0)
            throw new InvalidOperationException($"آزمون قبلی هنوز تخلیه نشده است (active={_chatCoordinator.GetActiveConversationCount()}, queued={_chatCoordinator.GetQueuedCount()}). اجرای نقطه بعدی برای جلوگیری از آلودگی داده متوقف شد.");

        // Each calibration/policy point starts with a clean live window so metrics
        // from the previous policy cannot leak into this run's controller decisions.
        _telemetry.ResetMeasurementWindow();

        var selectedPrompts = (prompts ?? ShortPrompts).Where(x => !string.IsNullOrWhiteSpace(x)).ToList();
        if (selectedPrompts.Count == 0)
            throw new InvalidOperationException("مجموعهٔ prompt آزمایش خالی است.");

        var request = new LoadTestRequest
        {
            Concurrency = Math.Clamp(concurrency, 1, LoadTestService.MaxSupportedConcurrency),
            RequestsPerUser = Math.Clamp((int)Math.Ceiling(totalRequests / (double)Math.Max(1, concurrency)), 1, 50),
            TotalRequestCount = totalRequests,
            ArrivalRatePerSecond = arrivalRate,
            RandomSeed = seed,
            TimeoutSeconds = timeoutSeconds,
            EnableScheduling = true,
            EnableKvCachePolicy = true,
            EnableChunkedPrefill = chunkedPrefill,
            VariantName = variant,
            Prompts = selectedPrompts
        };

        var peakGpu = await _gpuProvider.GetSnapshotAsync(cancellationToken);
        var loadRun = await _loadTest.StartAsync(request, baseUrl, cancellationToken);
        Volatile.Write(ref _activeLoadTestRunId, loadRun.RunId);
        try
        {
        var expectedArrivalSeconds = arrivalRate > 0 ? totalRequests / arrivalRate : 0;
        // Sum of N exponential inter-arrivals has standard deviation sqrt(N)/rate.
        // Reserve a conservative four-sigma tail so a statistically plausible slow
        // arrival sequence is not mistaken for a hung load test.
        var arrivalTailSeconds = arrivalRate > 0
            ? 4.0 * Math.Sqrt(totalRequests) / arrivalRate
            : 0;
        var expectedServiceSeconds = arrivalRate > 0
            ? timeoutSeconds + expectedArrivalSeconds + arrivalTailSeconds + 90
            : timeoutSeconds * request.RequestsPerUser + 90;
        var deadline = DateTimeOffset.UtcNow.AddSeconds(Math.Clamp(expectedServiceSeconds, 90, 7200));
        var nextGpuSample = DateTimeOffset.UtcNow;

        while (loadRun.Status == LoadTestStatus.Running && DateTimeOffset.UtcNow < deadline)
        {
            if (ownerRun is not null)
                ownerRun.CurrentTest = $"{policy} · {loadRun.CompletedRequests}/{loadRun.TotalRequests} درخواست";
            await Task.Delay(250, cancellationToken);
            if (DateTimeOffset.UtcNow >= nextGpuSample)
            {
                var sample = await _gpuProvider.GetSnapshotAsync(cancellationToken);
                peakGpu = MergeGpuPeak(peakGpu, sample);
                nextGpuSample = DateTimeOffset.UtcNow.AddSeconds(1);
            }
        }

        if (loadRun.Status == LoadTestStatus.Running)
        {
            _loadTest.Cancel(loadRun.RunId);
            var drainDeadline = DateTimeOffset.UtcNow.AddSeconds(20);
            while (loadRun.Status == LoadTestStatus.Running && DateTimeOffset.UtcNow < drainDeadline)
                await Task.Delay(250, cancellationToken);
        }
        if (loadRun.Status == LoadTestStatus.Running)
            throw new TimeoutException($"آزمون بار {loadRun.RunId} پس از لغو نیز خاتمه نیافت؛ برای جلوگیری از هم‌پوشانی، کالیبراسیون متوقف شد.");

        // SignalR StreamComplete may reach the load generator just before ChatHub's
        // finally/RemoveConversation path finishes. Wait for the server to drain so
        // a completed test cannot leave one active conversation contaminating the next.
        var drainStarted = Stopwatch.GetTimestamp();
        var drainDeadlineUtc = DateTimeOffset.UtcNow.AddSeconds(12);
        while ((_chatCoordinator.GetActiveConversationCount() > 0 || _chatCoordinator.GetQueuedCount() > 0) &&
               DateTimeOffset.UtcNow < drainDeadlineUtc)
        {
            await Task.Delay(100, cancellationToken);
        }
        var residualActive = _chatCoordinator.GetActiveConversationCount();
        var residualQueued = _chatCoordinator.GetQueuedCount();
        var drainWaitMs = Stopwatch.GetElapsedTime(drainStarted).TotalMilliseconds;

        peakGpu = MergeGpuPeak(peakGpu, await _gpuProvider.GetSnapshotAsync(cancellationToken));
        LoadTestResult[] dispatchedResults;
        lock (loadRun.Results) dispatchedResults = loadRun.Results.OrderBy(x => x.SentAt).ToArray();
        var missingCount = Math.Max(0, loadRun.TotalRequests - dispatchedResults.Length);
        var notDispatchedAt = loadRun.CompletedAt ?? DateTimeOffset.UtcNow;
        var notDispatched = Enumerable.Range(0, missingCount).Select(index => new LoadTestResult
        {
            UserIndex = -1,
            RequestIndex = -(index + 1),
            Prompt = string.Empty,
            SentAt = notDispatchedAt,
            CompletedAt = notDispatchedAt,
            WasDispatched = false,
            Success = false,
            ErrorKind = "not_dispatched",
            ErrorMessage = "این درخواست در برنامه ثبت شده بود، اما پیش از ارسال به سرور اجرا نشد."
        }).ToArray();
        // Include placeholders for planned arrivals that never left the generator.
        // This keeps request-level exports and failure denominators auditable after cancellation.
        var results = dispatchedResults.Concat(notDispatched).ToArray();
        var successful = dispatchedResults.Where(x => x.Success).ToArray();
        var failed = results.Where(x => !x.Success).ToArray();
        var startAt = dispatchedResults.Where(x => x.WasDispatched).Select(x => x.SentAt)
            .DefaultIfEmpty(loadRun.StartedAt).Min();
        var lastObservedCompletion = dispatchedResults.Where(x => x.CompletedAt.HasValue)
            .Select(x => x.CompletedAt!.Value).DefaultIfEmpty(loadRun.CompletedAt ?? DateTimeOffset.UtcNow).Max();
        var endAt = loadRun.Status == LoadTestStatus.Completed
            ? lastObservedCompletion
            : (loadRun.CompletedAt ?? lastObservedCompletion);
        var duration = Math.Max(0.001, (endAt - startAt).TotalSeconds);
        var gpu = peakGpu;

        var errors = failed.GroupBy(x => x.ErrorKind ?? "unknown")
            .ToDictionary(g => g.Key, g => g.Count());

        return new AutoTuneMeasurement
        {
            Phase = policy.Equals("Warmup", StringComparison.OrdinalIgnoreCase)
                ? "Warmup"
                : arrivalRate > 0 ? "PoissonRateSweep" : "ConcurrencyCalibration",
            Policy = policy,
            WorkloadProfile = workloadProfile,
            AveragePromptCharacters = dispatchedResults.Length > 0 ? dispatchedResults.Average(x => x.Prompt.Length) : 0,
            P95PromptCharacters = Percentile(dispatchedResults.Select(x => (double)x.Prompt.Length), .95) ?? 0,
            MaxPromptCharacters = dispatchedResults.Length > 0 ? dispatchedResults.Max(x => x.Prompt.Length) : 0,
            StartedAtUtc = startAt,
            CompletedAtUtc = endAt,
            Concurrency = concurrency,
            ArrivalRatePerSecond = arrivalRate,
            TotalRequests = loadRun.TotalRequests,
            CompletedRequests = dispatchedResults.Length,
            SuccessfulRequests = successful.Length,
            FailedRequests = results.Length - successful.Length,
            ErrorRate = loadRun.TotalRequests > 0 ? (results.Length - successful.Length) / (double)loadRun.TotalRequests : 1,
            GoodputRps = 0,
            ThroughputRps = successful.Length / duration,
            ThroughputTokensPerSecond = dispatchedResults.Sum(x => (long)Math.Max(0, x.OutputTokens)) / duration,
            TtftP50Ms = Percentile(successful.Where(x => x.TtftMs > 0).Select(x => x.TtftMs), .50),
            TtftP95Ms = Percentile(successful.Where(x => x.TtftMs > 0).Select(x => x.TtftMs), .95),
            TtftP99Ms = Percentile(successful.Where(x => x.TtftMs > 0).Select(x => x.TtftMs), .99),
            ServerTtftP95Ms = Percentile(successful.Where(x => x.ServerTtftMs > 0).Select(x => x.ServerTtftMs), .95),
            TpotP50Ms = Percentile(successful.Where(x => x.TpotMs > 0).Select(x => x.TpotMs), .50),
            TpotP95Ms = Percentile(successful.Where(x => x.TpotMs > 0).Select(x => x.TpotMs), .95),
            TpotP99Ms = Percentile(successful.Where(x => x.TpotMs > 0).Select(x => x.TpotMs), .99),
            E2EP95Ms = Percentile(dispatchedResults.Where(x => x.E2EMs > 0).Select(x => x.E2EMs), .95),
            AverageServerQueueWaitMs = successful.Length > 0 ? successful.Average(x => x.ServerQueueWaitMs) : 0,
            AverageInferenceTtftMs = successful.Length > 0 ? successful.Average(x => x.InferenceTtftMs) : 0,
            AverageGeneratorDelayMs = dispatchedResults.Length > 0 ? dispatchedResults.Average(x => x.GeneratorDelayMs) : 0,
            DrainWaitMs = drainWaitMs,
            ResidualActiveConversations = residualActive,
            ResidualQueuedRequests = residualQueued,
            GpuMemoryUsedRatio = gpu.Available ? gpu.MemoryUsedRatio : null,
            GpuUtilizationPercent = gpu.Available ? gpu.UtilizationPercent : null,
            GpuTemperatureCelsius = gpu.Available ? gpu.TemperatureCelsius : null,
            GpuPowerDrawWatts = gpu.Available ? gpu.PowerDrawWatts : null,
            ErrorsByKind = errors,
            Requests = results
        };
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            _loadTest.Cancel(loadRun.RunId);
            var cancellationDrainDeadline = DateTimeOffset.UtcNow.AddSeconds(20);
            while (loadRun.Status == LoadTestStatus.Running && DateTimeOffset.UtcNow < cancellationDrainDeadline)
                await Task.Delay(100);
            throw;
        }
        finally
        {
            Interlocked.CompareExchange(ref _activeLoadTestRunId, null, loadRun.RunId);
        }
    }

    private static AutoTuneMeasurement EvaluateMeasurement(
        AutoTuneMeasurement measurement, double targetTtft, double targetTpot,
        bool isCalibration)
    {
        // The adaptive controller is trained from server-side prompt-to-first-token
        // telemetry, so SLO pass/fail must use the identical TTFT definition.
        var passed = measurement.Requests.Count(r => r.Success && r.ServerTtftMs > 0 && r.TpotMs > 0 &&
            r.ServerTtftMs <= targetTtft && r.TpotMs <= targetTpot);
        var denominator = Math.Max(1, measurement.TotalRequests);
        var passRate = passed / (double)denominator;
        var goodput = passed / Math.Max(0.001,
            (measurement.CompletedAtUtc - measurement.StartedAtUtc).TotalSeconds);
        var gpuSafe = !measurement.GpuMemoryUsedRatio.HasValue || measurement.GpuMemoryUsedRatio.Value < 0.97;
        var successRate = measurement.SuccessfulRequests / (double)denominator;
        var noResidualWork = measurement.ResidualActiveConversations == 0 && measurement.ResidualQueuedRequests == 0;
        var stable = measurement.CompletedRequests == measurement.TotalRequests &&
                     successRate >= 0.85 && passRate >= 0.80 && gpuSafe && noResidualWork;
        var reasons = new List<string>();
        if (measurement.CompletedRequests < measurement.TotalRequests) reasons.Add("incomplete requests");
        if (successRate < 0.85) reasons.Add($"success rate {successRate:P0} < 85%");
        if (passRate < 0.80) reasons.Add($"SLO pass rate {passRate:P0} < 80%");
        if (!gpuSafe) reasons.Add("GPU memory >= 97%");
        if (!noResidualWork) reasons.Add($"residual work after test: active={measurement.ResidualActiveConversations}, queued={measurement.ResidualQueuedRequests}");
        if (!isCalibration && measurement.ArrivalRatePerSecond <= 0) reasons.Add("invalid open-loop rate");

        return measurement with
        {
            SloPassedRequests = passed,
            SloPassRate = passRate,
            GoodputRps = goodput,
            Stable = stable,
            StabilityReason = stable ? "stable under local guardrails" : string.Join("; ", reasons),
            ErrorRate = 1.0 - successRate
        };
    }

    private static GpuTelemetrySnapshot MergeGpuPeak(GpuTelemetrySnapshot current, GpuTelemetrySnapshot next)
    {
        if (!next.Available) return current;
        if (!current.Available) return next;
        var useNextMemory = (next.MemoryUsedRatio ?? 0) >= (current.MemoryUsedRatio ?? 0);
        return current with
        {
            Name = next.Name ?? current.Name,
            DriverVersion = next.DriverVersion ?? current.DriverVersion,
            MemoryUsedMiB = useNextMemory ? next.MemoryUsedMiB : current.MemoryUsedMiB,
            MemoryTotalMiB = next.MemoryTotalMiB ?? current.MemoryTotalMiB,
            MemoryUsedRatio = Math.Max(current.MemoryUsedRatio ?? 0, next.MemoryUsedRatio ?? 0),
            UtilizationPercent = Math.Max(current.UtilizationPercent ?? 0, next.UtilizationPercent ?? 0),
            TemperatureCelsius = MaxNullable(current.TemperatureCelsius, next.TemperatureCelsius),
            PowerDrawWatts = MaxNullable(current.PowerDrawWatts, next.PowerDrawWatts),
            PowerLimitWatts = next.PowerLimitWatts ?? current.PowerLimitWatts,
            TimestampUtc = next.TimestampUtc
        };
    }

    private static void SelectRecommendedPolicy(AutoTuneRun run)
    {
        var policies = run.Measurements
            .Where(m => m.Phase == "PoissonRateSweep")
            .GroupBy(m => m.Policy, StringComparer.OrdinalIgnoreCase);

        var scores = new Dictionary<string, AutoTunePolicyScore>(StringComparer.OrdinalIgnoreCase);
        foreach (var group in policies)
        {
            var rows = group.ToArray();
            var averageGoodput = rows.Average(x => x.GoodputRps);
            var averageSlo = rows.Average(x => x.SloPassRate);
            var averageError = rows.Average(x => x.ErrorRate);
            var ttft = rows.Where(x => x.ServerTtftP95Ms.HasValue).Select(x => x.ServerTtftP95Ms!.Value).DefaultIfEmpty(double.PositiveInfinity).Average();
            var tpot = rows.Where(x => x.TpotP95Ms.HasValue).Select(x => x.TpotP95Ms!.Value).DefaultIfEmpty(double.PositiveInfinity).Average();
            var stableRuns = rows.Count(x => x.Stable);
            var latencyPenalty = Math.Max(1.0, (ttft / Math.Max(1, run.DerivedTargetTtftMs ?? 1) +
                                                  tpot / Math.Max(1, run.DerivedTargetTpotMs ?? 1)) / 2.0);
            var score = double.IsFinite(averageGoodput) && double.IsFinite(latencyPenalty)
                ? averageGoodput * averageSlo * Math.Max(0, 1 - averageError) / latencyPenalty
                : 0;
            var eligible = rows.Length >= 3 && stableRuns >= 2 && averageSlo >= 0.70 && averageError <= 0.20;
            scores[group.Key] = new AutoTunePolicyScore
            {
                Policy = group.Key,
                CompositeScore = score,
                AverageGoodputRps = averageGoodput,
                AverageSloPassRate = averageSlo,
                AverageErrorRate = averageError,
                AverageTtftP95Ms = rows.Where(x => x.TtftP95Ms.HasValue).Select(x => x.TtftP95Ms!.Value).DefaultIfEmpty(0).Average(),
                AverageServerTtftP95Ms = double.IsFinite(ttft) ? ttft : 0,
                AverageTpotP95Ms = double.IsFinite(tpot) ? tpot : 0,
                StableRuns = stableRuns,
                TotalRuns = rows.Length,
                Eligible = eligible,
                Reason = eligible ? "از آستانه‌های پایداری عبور کرده است." : "تعداد اجرای پایدار، SLO یا نرخ خطا برای انتخاب کافی نیست."
            };
        }

        run.PolicyScores = scores;
        var winner = scores.Values.Where(x => x.Eligible)
            .OrderByDescending(x => x.CompositeScore)
            .ThenByDescending(x => x.AverageSloPassRate)
            .ThenBy(x => x.AverageErrorRate)
            .FirstOrDefault();
        run.RecommendedPolicy = winner?.Policy;
        run.RecommendationNote = winner is null
            ? "هیچ سیاستی از حداقل معیارهای پایداری عبور نکرد؛ انتخاب خودکار انجام نشد تا سیاست نامطمئن برنده اعلام نشود."
            : $"سیاست {winner.Policy} بر اساس Goodput، رعایت SLO، نرخ خطا و تأخیرهای اندازه‌گیری‌شده انتخاب شد.";
    }

    private async Task<AutoTuneMachineProfile> BuildMachineProfileAsync(CancellationToken cancellationToken)
    {
        var gpu = await _gpuProvider.GetSnapshotAsync(cancellationToken);
        var configuredModel = _configuration.GetValue<string>("Llm:ModelPath") ?? string.Empty;
        var modelPath = Path.IsPathRooted(configuredModel)
            ? configuredModel
            : Path.Combine(AppContext.BaseDirectory, configuredModel);
        long modelSize = 0;
        try { if (File.Exists(modelPath)) modelSize = new FileInfo(modelPath).Length; } catch { }

        var seqMax = Math.Max(1, _configuration.GetValue("Llm:SeqMax", 1));
        var configuredSchedulerMax = _schedulingOptions.Value.MaxActiveConversations;
        var schedulerLimit = configuredSchedulerMax > 0 ? configuredSchedulerMax : seqMax;
        var hardMax = Math.Min(seqMax, schedulerLimit);
        if (gpu.Available)
        {
            if (gpu.MemoryUsedRatio.HasValue && gpu.MemoryUsedRatio.Value >= 0.97) hardMax = 1;
        }
        else if (_configuration.GetValue("Llm:Cuda", false))
        {
            // Without reliable VRAM telemetry, do not extrapolate beyond a conservative probe.
            hardMax = Math.Min(hardMax, 2);
        }
        else
        {
            var threads = Math.Max(1, _configuration.GetValue("Llm:Threads", 1));
            hardMax = Math.Min(hardMax, Math.Max(1, Environment.ProcessorCount / threads));
        }
        hardMax = Math.Clamp(hardMax, 1, LoadTestService.MaxSupportedConcurrency);

        return new AutoTuneMachineProfile
        {
            MachineName = Environment.MachineName,
            OperatingSystem = RuntimeInformation.OSDescription,
            Runtime = RuntimeInformation.FrameworkDescription,
            Architecture = RuntimeInformation.ProcessArchitecture.ToString(),
            LogicalProcessors = Environment.ProcessorCount,
            ProcessorIdentifier = Environment.GetEnvironmentVariable("PROCESSOR_IDENTIFIER") ?? "Unknown",
            AvailableMemoryBytes = GetAvailablePhysicalMemoryBytes(),
            TotalPhysicalMemoryBytes = GetTotalPhysicalMemoryBytes(),
            ProcessWorkingSetBytes = Process.GetCurrentProcess().WorkingSet64,
            ModelPath = configuredModel,
            ModelSizeBytes = modelSize,
            ContextSize = _configuration.GetValue("Llm:ContextSize", 0),
            EngineSequenceLimit = seqMax,
            SchedulerConcurrencyLimit = schedulerLimit,
            HardConcurrencyLimit = hardMax,
            BatchSize = _configuration.GetValue("Llm:BatchSize", 0),
            UBatchSize = _configuration.GetValue("Llm:UBatchSize", 0),
            GpuLayers = _configuration.GetValue("Llm:GpuLayerCount", 0),
            CudaRequested = _configuration.GetValue("Llm:Cuda", false),
            Gpu = gpu
        };
    }

    private async Task WaitForModelReadyAsync(CancellationToken cancellationToken)
    {
        var deadline = DateTimeOffset.UtcNow.AddSeconds(35);
        while (DateTimeOffset.UtcNow < deadline)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (_state.GetStatus().ModelReady) return;
            await Task.Delay(1000, cancellationToken);
        }
    }


    private async Task PersistProgressAsync(AutoTuneRun run)
    {
        // Persist each completed measurement point so a process restart does not erase
        // the earlier calibration/policy runs. The final workbook is generated at the end.
        try
        {
            var root = $"autotuning/{run.RunId}";
            var measurements = run.Measurements;
            var requests = measurements.SelectMany(m => m.Requests.Select(r => new
            {
                m.Phase, m.Policy, m.Concurrency, m.ArrivalRatePerSecond, Request = r
            })).ToArray();
            await _storage.WriteTextAsync($"{root}/progress.json", JsonSerializer.Serialize(new
            {
                run.RunId,
                run.Status,
                run.Stage,
                run.CurrentTest,
                run.ProgressPercent,
                run.MachineProfile,
                run.DerivedTargetTtftMs,
                run.DerivedTargetTpotMs,
                measurementCount = measurements.Count
            }, JsonOptions));
            await _storage.WriteTextAsync($"{root}/measurements.json", JsonSerializer.Serialize(measurements, JsonOptions));
            await _storage.WriteTextAsync($"{root}/requests.json", JsonSerializer.Serialize(requests, JsonOptions));
            await _storage.WriteTextAsync($"{root}/charts.json", JsonSerializer.Serialize(BuildChartData(run), JsonOptions));
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Could not persist intermediate AutoTune measurements for {RunId}; final save will retry.", run.RunId);
        }
    }

    private async Task SaveReportsAsync(AutoTuneRun run, CancellationToken cancellationToken)
    {
        var root = $"autotuning/{run.RunId}";
        var json = JsonSerializer.Serialize(run, JsonOptions);
        await _storage.WriteTextAsync($"{root}/report.json", json);
        await _storage.WriteTextAsync($"{root}/measurements.json", JsonSerializer.Serialize(run.Measurements, JsonOptions));
        var requests = run.Measurements.SelectMany(m => m.Requests.Select(r => new
        {
            m.Phase, m.Policy, m.Concurrency, m.ArrivalRatePerSecond, Request = r
        })).ToArray();
        await _storage.WriteTextAsync($"{root}/requests.json", JsonSerializer.Serialize(requests, JsonOptions));
        await _storage.WriteTextAsync($"{root}/charts.json", JsonSerializer.Serialize(BuildChartData(run), JsonOptions));
        var xlsx = AutoTuneExcelExporter.Create(run);
        await _storage.WriteBytesAsync($"{root}/report.xlsx", xlsx);
    }


    private static object BuildChartData(AutoTuneRun run)
    {
        var measurements = run.Measurements;
        return new
        {
            runId = run.RunId,
            generatedAtUtc = DateTimeOffset.UtcNow,
            machine = run.MachineProfile,
            derivedTargets = new { ttftP95Ms = run.DerivedTargetTtftMs, tpotP95Ms = run.DerivedTargetTpotMs },
            concurrencyCalibration = measurements
                .Where(m => m.Phase == "ConcurrencyCalibration")
                .OrderBy(m => m.Concurrency)
                .Select(m => new
                {
                    m.Concurrency, m.GoodputRps, m.ThroughputRps, m.TtftP95Ms, m.ServerTtftP95Ms, m.TpotP95Ms,
                    m.SloPassRate, m.ErrorRate, m.GpuMemoryUsedRatio, m.GpuUtilizationPercent,
                    m.GpuTemperatureCelsius, m.GpuPowerDrawWatts, m.Stable
                }),
            arrivalRateSweep = measurements
                .Where(m => m.Phase == "PoissonRateSweep")
                .OrderBy(m => m.ArrivalRatePerSecond)
                .ThenBy(m => m.Policy)
                .Select(m => new
                {
                    m.Policy, m.ArrivalRatePerSecond, m.Concurrency, m.GoodputRps,
                    m.ThroughputRps, m.ThroughputTokensPerSecond, m.TtftP95Ms, m.ServerTtftP95Ms, m.TpotP95Ms, m.SloPassRate,
                    m.ErrorRate, m.GpuMemoryUsedRatio, m.GpuUtilizationPercent,
                    m.GpuTemperatureCelsius, m.GpuPowerDrawWatts, m.Stable
                }),
            policyScores = run.PolicyScores.Values.OrderByDescending(x => x.CompositeScore)
        };
    }

    private static double DeriveRobustTarget(IEnumerable<double> source, double min, double max)
    {
        var values = source.Where(x => double.IsFinite(x) && x > 0).OrderBy(x => x).ToArray();
        if (values.Length < 3)
            throw new InvalidOperationException("برای استخراج هدف محلی، نمونه معتبر کافی وجود ندارد.");

        static double Median(double[] sorted)
        {
            var middle = sorted.Length / 2;
            return sorted.Length % 2 == 0
                ? (sorted[middle - 1] + sorted[middle]) / 2.0
                : sorted[middle];
        }

        var median = Median(values);
        var deviations = values.Select(x => Math.Abs(x - median)).OrderBy(x => x).ToArray();
        var mad = Median(deviations);
        var empiricalP95 = Percentile(values, 0.95) ?? values[^1];
        var robustUpperBound = median + (3.0 * 1.4826 * mad);
        return Math.Clamp(Math.Max(empiricalP95, robustUpperBound), min, max);
    }

    private static double? MaxNullable(double? left, double? right)
    {
        if (!left.HasValue) return right;
        if (!right.HasValue) return left;
        return Math.Max(left.Value, right.Value);
    }

    private static long GetAvailablePhysicalMemoryBytes()
    {
        if (OperatingSystem.IsWindows())
        {
            var status = new MemoryStatusEx { Length = (uint)Marshal.SizeOf<MemoryStatusEx>() };
            if (GlobalMemoryStatusEx(ref status)) return checked((long)status.AvailablePhysical);
        }
        return GC.GetGCMemoryInfo().TotalAvailableMemoryBytes;
    }

    private static long GetTotalPhysicalMemoryBytes()
    {
        if (OperatingSystem.IsWindows())
        {
            var status = new MemoryStatusEx { Length = (uint)Marshal.SizeOf<MemoryStatusEx>() };
            if (GlobalMemoryStatusEx(ref status)) return checked((long)status.TotalPhysical);
        }
        return 0;
    }

    [StructLayout(LayoutKind.Sequential, CharSet = CharSet.Auto)]
    private struct MemoryStatusEx
    {
        public uint Length;
        public uint MemoryLoad;
        public ulong TotalPhysical;
        public ulong AvailablePhysical;
        public ulong TotalPageFile;
        public ulong AvailablePageFile;
        public ulong TotalVirtual;
        public ulong AvailableVirtual;
        public ulong AvailableExtendedVirtual;
    }

    [DllImport("kernel32.dll", SetLastError = true)]
    [return: MarshalAs(UnmanagedType.Bool)]
    private static extern bool GlobalMemoryStatusEx(ref MemoryStatusEx buffer);

    private static double? Percentile(IEnumerable<double> source, double q)
    {
        var values = source.Where(x => double.IsFinite(x) && x >= 0).OrderBy(x => x).ToArray();
        if (values.Length == 0) return null;
        var index = Math.Clamp((int)Math.Ceiling(q * values.Length) - 1, 0, values.Length - 1);
        return Math.Round(values[index], 2);
    }

    private static string FormatErrors(Dictionary<string, int> errors)
        => errors.Count == 0 ? "none" : string.Join(", ", errors.OrderByDescending(x => x.Value).Select(x => $"{x.Key}:{x.Value}"));
}
