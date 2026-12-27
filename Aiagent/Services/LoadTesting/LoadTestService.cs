using Aiagent.Models;
using Aiagent.Services.Scheduling;
using Microsoft.AspNetCore.SignalR.Client;
using System.Collections.Concurrent;
using System.Diagnostics;

namespace Aiagent.Services.LoadTesting;

public sealed class LoadTestService
{
    public const int MaxSupportedConcurrency = 64;
    private readonly ILogger<LoadTestService> _logger;
    private readonly SchedulingState _schedState;
    private readonly KvCachePolicyState _kvState;
    private readonly ChunkedPrefillState _chunkedState;

    private readonly ConcurrentDictionary<string, LoadTestRun> _runs = new();
    private readonly SemaphoreSlim _runLock = new(1, 1);

    public LoadTestService(
        ILogger<LoadTestService> logger,
        SchedulingState schedState,
        KvCachePolicyState kvState,
        ChunkedPrefillState chunkedState)
    {
        _logger = logger;
        _schedState = schedState;
        _kvState = kvState;
        _chunkedState = chunkedState;
    }

    public LoadTestRun? GetRun(string runId)
        => _runs.TryGetValue(runId, out var r) ? r : null;

    public bool Cancel(string runId)
    {
        if (!_runs.TryGetValue(runId, out var run) || run.Status != LoadTestStatus.Running)
            return false;
        try { run.Cts?.Cancel(); return true; }
        catch (ObjectDisposedException) { return false; }
    }

    public IReadOnlyList<LoadTestRun> GetAllRuns()
        => _runs.Values.OrderByDescending(r => r.StartedAt).ToList();

    public async Task<LoadTestRun> StartAsync(
        LoadTestRequest request, string baseUrl, CancellationToken ct)
    {
        await _runLock.WaitAsync(ct);
        try
        {
            if (_runs.Values.Any(r => r.Status == LoadTestStatus.Running))
                throw new InvalidOperationException("یک آزمون بار دیگر در حال اجراست؛ ابتدا پایان آن را مشاهده کنید.");

            if (request.Concurrency < 1 || request.Concurrency > MaxSupportedConcurrency)
                throw new ArgumentOutOfRangeException(
                    nameof(request.Concurrency),
                    $"Concurrency باید بین 1 و {MaxSupportedConcurrency} کاربر مجازی باشد.");
            if (request.RequestsPerUser is < 1 or > 50)
                throw new ArgumentOutOfRangeException(nameof(request.RequestsPerUser), "تعداد درخواست هر کاربر باید بین 1 و 50 باشد.");
            if (request.TimeoutSeconds is < 5 or > 900)
                throw new ArgumentOutOfRangeException(nameof(request.TimeoutSeconds), "Timeout باید بین 5 تا 900 ثانیه باشد.");
            if (!double.IsFinite(request.ArrivalRatePerSecond) || request.ArrivalRatePerSecond < 0 || request.ArrivalRatePerSecond > 100)
                throw new ArgumentOutOfRangeException(nameof(request.ArrivalRatePerSecond), "نرخ ورود باید بین صفر و 100 درخواست در ثانیه باشد.");
            var requestedTotal = request.TotalRequestCount > 0
                ? request.TotalRequestCount : request.Concurrency * request.RequestsPerUser;
            if (requestedTotal < 1 || requestedTotal > 3200)
                throw new ArgumentOutOfRangeException(nameof(request.TotalRequestCount), "تعداد کل درخواست‌ها باید بین 1 و 3200 باشد.");

            // 1) Snapshot وضعیت تاگل‌ها
            var prevSched = _schedState.Enabled;
            var prevKv = _kvState.Enabled;
            var prevChunk = _chunkedState.Enabled;
            var prevChunkSize = _chunkedState.CurrentChunkSizeCharacters;

            // هر آزمون از اندازه‌ی پایه‌ی یکسان شروع می‌شود تا نتایج قابل‌مقایسه باشند.
            _chunkedState.ResetAdaptiveChunkSize();

            // 2) اعمال تاگل‌های درخواستی
            _schedState.Enabled = request.EnableScheduling;
            _kvState.Enabled = request.EnableKvCachePolicy;
            _chunkedState.Enabled = request.EnableChunkedPrefill;

            // 3) پرامپت‌ها
            var prompts = request.Prompts?.Where(p => !string.IsNullOrWhiteSpace(p)).ToList()
                ?? new List<string>();
            prompts = prompts.Where(p => p.Length <= 16000).ToList();
            if (prompts.Count == 0)
                prompts.Add("Hello, introduce yourself briefly.");

            var total = requestedTotal;

            var run = new LoadTestRun
            {
                RunId = Guid.NewGuid().ToString("N")[..10],
                Request = request,
                TotalRequests = total
            };

            _runs[run.RunId] = run;

            _logger.LogInformation(
                "🧪 LoadTest {RunId} شروع شد | variant={V} | concurrency={C} | req/user={R} | total={T} | sched={S} kv={K} chunk={Ch}",
                run.RunId, request.VariantName, request.Concurrency,
                request.RequestsPerUser, total,
                request.EnableScheduling, request.EnableKvCachePolicy,
                request.EnableChunkedPrefill);

            // 4) اجرای async (background). تمام نتایج هر درخواست پیش از پایان run جمع می‌شوند.
            _ = Task.Run(async () =>
            {
                var expectedArrivalSeconds = request.ArrivalRatePerSecond > 0
                    ? (long)Math.Ceiling(total / request.ArrivalRatePerSecond) : 0L;
                // Poisson arrivals have a long-tail completion time. Four standard
                // deviations avoid cancelling a valid low-rate open-loop run merely
                // because its exponential gaps were longer than their mean.
                var arrivalTailSeconds = request.ArrivalRatePerSecond > 0
                    ? (long)Math.Ceiling(4.0 * Math.Sqrt(total) / request.ArrivalRatePerSecond)
                    : 0L;
                var overallTimeoutSeconds = Math.Clamp(
                    Math.Max((long)request.TimeoutSeconds * Math.Max(1, request.RequestsPerUser) + 30L,
                        expectedArrivalSeconds + arrivalTailSeconds + request.TimeoutSeconds + 60L), 60L, 7200L);
                using var overallCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
                run.Cts = overallCts;
                overallCts.CancelAfter(TimeSpan.FromSeconds(overallTimeoutSeconds));

                try
                {
                    if (request.ArrivalRatePerSecond > 0)
                    {
                        await RunOpenLoopAsync(run, baseUrl, prompts, overallCts.Token);
                    }
                    else
                    {
                        var tasks = Enumerable.Range(0, request.Concurrency)
                            .Select(userIndex =>
                            {
                                var count = total / request.Concurrency + (userIndex < total % request.Concurrency ? 1 : 0);
                                return RunVirtualUserAsync(run, userIndex, baseUrl, prompts, count, overallCts.Token);
                            })
                            .ToArray();
                        await Task.WhenAll(tasks).WaitAsync(overallCts.Token);
                    }

                    run.Status = run.CompletedRequests == run.TotalRequests
                        ? LoadTestStatus.Completed
                        : (overallCts.IsCancellationRequested ? LoadTestStatus.Cancelled : LoadTestStatus.Failed);
                    if (run.Status != LoadTestStatus.Completed)
                        run.Error = $"فقط {run.CompletedRequests} از {run.TotalRequests} درخواست ثبت شد.";
                }
                catch (OperationCanceledException) when (overallCts.IsCancellationRequested)
                {
                    run.Status = ct.IsCancellationRequested ? LoadTestStatus.Cancelled : LoadTestStatus.Failed;
                    run.Error = ct.IsCancellationRequested
                        ? $"آزمون لغو شد؛ {run.CompletedRequests} از {run.TotalRequests} درخواست ثبت شده است."
                        : $"مهلت کلی آزمون تمام شد؛ {run.CompletedRequests} از {run.TotalRequests} درخواست ثبت شده است.";
                }
                catch (Exception ex)
                {
                    run.Error = ex.Message;
                    _logger.LogError(ex, "LoadTest {RunId} با خطا مواجه شد", run.RunId);
                    overallCts.Cancel();
                    run.Status = LoadTestStatus.Failed;
                }
                finally
                {
                    run.CompletedAt = DateTimeOffset.UtcNow;
                    run.Cts?.Dispose();
                    run.Cts = null;
                    _schedState.Enabled = prevSched;
                    _kvState.Enabled = prevKv;
                    _chunkedState.Enabled = prevChunk;
                    _chunkedState.RestoreAdaptiveChunkSize(prevChunkSize);

                    _logger.LogInformation(
                        "🧪 LoadTest {RunId} پایان یافت | status={S} | completed={C}/{T}",
                        run.RunId, run.Status, run.CompletedRequests, run.TotalRequests);
                }
            }, CancellationToken.None);

            return run;
        }
        finally
        {
            _runLock.Release();
        }
    }

    // Open-loop load: Poisson arrivals are dispatched independently from previous
    // request completion. Each request owns a SignalR connection so a busy virtual
    // user cannot silently move the scheduled arrival into a client-side queue.
    private async Task RunOpenLoopAsync(
        LoadTestRun run, string baseUrl, List<string> prompts, CancellationToken ct)
    {
        const int maxPreconnectedRequests = 128;
        if (run.TotalRequests > maxPreconnectedRequests)
            throw new InvalidOperationException(
                $"برای Open-loop واقعی، حداکثر {maxPreconnectedRequests} درخواست در هر اجرا پشتیبانی می‌شود. تعداد درخواست را کاهش دهید یا از Closed-loop استفاده کنید.");

        var connections = new HubConnection?[run.TotalRequests];
        var tasks = new List<Task>(run.TotalRequests);
        try
        {
            // Prepare all request-specific connections before starting the Poisson clock.
            // This excludes connection-handshake delay from the offered-load schedule.
            await Parallel.ForEachAsync(
                Enumerable.Range(0, run.TotalRequests),
                new ParallelOptions { CancellationToken = ct, MaxDegreeOfParallelism = 8 },
                async (index, token) =>
                {
                    var connection = new HubConnectionBuilder()
                        .WithUrl($"{baseUrl}/chatHub")
                        .Build();
                    try
                    {
                        await connection.StartAsync(token);
                        connections[index] = connection;
                    }
                    catch
                    {
                        await connection.DisposeAsync();
                        throw;
                    }
                });

            var random = run.Request.RandomSeed == 0
                ? new Random(HashCode.Combine(run.RunId, Environment.TickCount))
                : new Random(run.Request.RandomSeed);

            var scheduledTimestamp = Stopwatch.GetTimestamp();
            var scheduledAt = DateTimeOffset.UtcNow;
            for (var index = 0; index < run.TotalRequests; index++)
            {
                ct.ThrowIfCancellationRequested();
                // A homogeneous Poisson process uses independent exponential gaps.
                // Keep the intended due time separately from the actual dispatch time;
                // otherwise timer overshoot would be hidden from GeneratorDelayMs.
                var uniform = Math.Max(double.Epsilon, 1.0 - random.NextDouble());
                var intervalSeconds = -Math.Log(uniform) / run.Request.ArrivalRatePerSecond;
                scheduledTimestamp += (long)Math.Ceiling(intervalSeconds * Stopwatch.Frequency);
                scheduledAt = scheduledAt.AddSeconds(intervalSeconds);

                var remainingTicks = scheduledTimestamp - Stopwatch.GetTimestamp();
                if (remainingTicks > 0)
                    await Task.Delay(TimeSpan.FromSeconds(remainingTicks / (double)Stopwatch.Frequency), ct);

                var requestIndex = index;
                var connection = connections[index]
                    ?? throw new InvalidOperationException($"SignalR connection for open-loop request {index} was not initialized.");
                var prompt = prompts[index % prompts.Count];

                // Dispatch immediately at the scheduled arrival; do not await earlier requests.
                tasks.Add(DispatchAsync(requestIndex, prompt, connection, scheduledAt, scheduledTimestamp));
            }

            await Task.WhenAll(tasks);
        }
        finally
        {
            try { await Task.WhenAll(tasks); }
            catch (Exception ex) { _logger.LogDebug(ex, "Open-loop request tasks ended during cancellation."); }
            foreach (var connection in connections)
            {
                if (connection is null) continue;
                try { await connection.StopAsync(); } catch { }
                try { await connection.DisposeAsync(); } catch { }
            }
        }

        async Task DispatchAsync(
            int requestIndex, string prompt, HubConnection connection,
            DateTimeOffset scheduledAt, long scheduledTimestamp)
        {
            var result = await RunSingleRequestAsync(
                requestIndex, requestIndex, prompt, connection, run.Request, ct,
                scheduledAt, scheduledTimestamp);
            lock (run.Results) run.Results.Add(result);
            Interlocked.Increment(ref run.CompletedRequests);
        }
    }


    // ========================================================
    // یک virtual user: چند درخواست متوالی
    // ========================================================
    private async Task RunVirtualUserAsync(
        LoadTestRun run, int userIndex, string baseUrl,
        List<string> prompts, int requestsToRun, CancellationToken ct)
    {
        HubConnection? connection = null;
        try
        {
            for (int i = 0; i < requestsToRun; i++)
            {
                if (ct.IsCancellationRequested)
                    break;

                var prompt = prompts[(userIndex + i) % prompts.Count];
                connection ??= new HubConnectionBuilder()
                    .WithUrl($"{baseUrl}/chatHub")
                    .Build();

                var result = await RunSingleRequestAsync(
                    userIndex, i, prompt, connection, run.Request, ct);

                lock (run.Results) run.Results.Add(result);
                Interlocked.Increment(ref run.CompletedRequests);

                // Keep a persistent SignalR connection across successful requests so
                // connection handshakes do not distort closed-loop request throughput.
                // After a failure/timeout, recreate it to ensure any server-side request
                // interrupted by cancellation cannot contaminate the next sample.
                if (!result.Success && connection != null)
                {
                    try { await connection.StopAsync(); } catch { }
                    try { await connection.DisposeAsync(); } catch { }
                    connection = null;
                }
            }
        }
        finally
        {
            if (connection != null)
            {
                try { await connection.StopAsync(); } catch { }
                try { await connection.DisposeAsync(); } catch { }
            }
        }
    }

    private async Task<LoadTestResult> RunSingleRequestAsync(
        int userIndex, int requestIndex, string prompt,
        HubConnection conn, LoadTestRequest request, CancellationToken ct,
        DateTimeOffset? scheduledAt = null, long? scheduledTimestamp = null)
    {
        var result = new LoadTestResult
        {
            UserIndex = userIndex,
            RequestIndex = requestIndex,
            Prompt = prompt,
            ScheduledAt = scheduledAt,
            SentAt = DateTimeOffset.UtcNow
        };

        var subscriptions = new List<IDisposable>();
        var firstChunkAt = new TaskCompletionSource<long>(TaskCreationOptions.RunContinuationsAsynchronously);
        var completeAt = new TaskCompletionSource<DateTimeOffset>(TaskCreationOptions.RunContinuationsAsynchronously);
        var requestStartTimestamp = 0L;
        var chunkCount = 0;
        var observedOutputTokens = 0;
        StreamCompletionInfo? completionInfo = null;
        string? errorMsg = null;

        using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        timeoutCts.CancelAfter(TimeSpan.FromSeconds(request.TimeoutSeconds));

        try
        {
            subscriptions.Add(conn.On<string>("ReceiveUserMessage", _ => { }));
            subscriptions.Add(conn.On<string>("ReceiveBotChunk", _ =>
            {
                if (Interlocked.Increment(ref chunkCount) == 1)
                    firstChunkAt.TrySetResult(Stopwatch.GetTimestamp());
            }));
            subscriptions.Add(conn.On<int>("ReceiveOutputTokenCount", count =>
            {
                // SignalR ترتیب رویدادها را حفظ می‌کند؛ Exchange نیز خواندن شمارنده را اتمی می‌کند.
                Interlocked.Exchange(ref observedOutputTokens, Math.Max(0, count));
            }));
            subscriptions.Add(conn.On<StreamCompletionInfo>("StreamComplete", info =>
            {
                completionInfo = info;
                if (!string.IsNullOrWhiteSpace(info.ErrorMessage))
                    errorMsg = info.ErrorMessage;
                completeAt.TrySetResult(DateTimeOffset.UtcNow);
            }));
            subscriptions.Add(conn.On<string>("ReceiveError", err =>
            {
                errorMsg = err;
                completeAt.TrySetResult(DateTimeOffset.UtcNow);
            }));

            if (conn.State != HubConnectionState.Connected)
                await conn.StartAsync(timeoutCts.Token);
            requestStartTimestamp = Stopwatch.GetTimestamp();
            result.GeneratorDelayMs = scheduledTimestamp.HasValue
                ? Math.Max(0, Stopwatch.GetElapsedTime(scheduledTimestamp.Value, requestStartTimestamp).TotalMilliseconds)
                : 0;
            result.SentAt = DateTimeOffset.UtcNow;
            result.WasDispatched = true;

            // درخواست اختصاصی تست، system prompt انتخاب‌شده را نیز به مدل می‌دهد.
            await conn.InvokeAsync("SendMessageWithSystemPrompt",
                prompt, request.SystemPrompt, timeoutCts.Token);

            try
            {
                await completeAt.Task.WaitAsync(timeoutCts.Token);
            }
            catch (OperationCanceledException) when (!ct.IsCancellationRequested)
            {
                throw new TimeoutException(
                    $"Timeout after {request.TimeoutSeconds}s (chunks={Volatile.Read(ref chunkCount)})");
            }

            var finishedAt = DateTimeOffset.UtcNow;
            var finishedTimestamp = Stopwatch.GetTimestamp();
            result.CompletedAt = finishedAt;
            result.E2EMs = requestStartTimestamp != 0
                ? Math.Max(0, Stopwatch.GetElapsedTime(requestStartTimestamp, finishedTimestamp).TotalMilliseconds)
                : 0;
            result.ChunkCount = Volatile.Read(ref chunkCount);

            if (requestStartTimestamp != 0 && firstChunkAt.Task.IsCompletedSuccessfully)
                result.TtftMs = Math.Max(0, Stopwatch.GetElapsedTime(
                    requestStartTimestamp, firstChunkAt.Task.Result).TotalMilliseconds);

            if (completionInfo != null)
            {
                result.OutputTokens = Math.Max(0, completionInfo.OutputTokens);
                result.OutputTokenCountComplete = true;
                result.ServerTtftMs = Math.Max(0, completionInfo.ServerTtftMs);
                result.ServerQueueWaitMs = Math.Max(0, completionInfo.QueueWaitMs);
                result.InferenceTtftMs = Math.Max(0, completionInfo.InferenceTtftMs);
                result.GenerationDurationMs = Math.Max(0, completionInfo.GenerationDurationMs);
                result.TpotMs = Math.Max(0, completionInfo.TpotMs);
                result.RequestTps = result.OutputTokens > 1 && result.GenerationDurationMs > 0
                    ? Math.Round((result.OutputTokens - 1) * 1000.0 / result.GenerationDurationMs, 3)
                    : 0;
            }
            else
            {
                result.OutputTokens = Math.Max(0, Volatile.Read(ref observedOutputTokens));
                result.OutputTokenCountComplete = false;
            }

            if (!string.IsNullOrWhiteSpace(errorMsg))
            {
                result.Success = false;
                result.ErrorKind = ClassifyError(errorMsg);
                result.ErrorMessage = errorMsg;
            }
            else if (completionInfo == null)
            {
                result.OutputTokens = Math.Max(0, Volatile.Read(ref observedOutputTokens));
                result.OutputTokenCountComplete = false;
                result.Success = false;
                result.ErrorKind = "missing_metrics";
                result.ErrorMessage = "سرور پیام پایان همراه متریک تولید مدل را ارسال نکرد؛ تعداد توکن در صورت وجود فقط حداقل مشاهده‌شده است.";
            }
            else if (result.OutputTokens <= 0 || result.ChunkCount <= 0)
            {
                result.Success = false;
                result.ErrorKind = "empty_output";
                result.ErrorMessage = $"خروجی قابل استفاده دریافت نشد (توکن={result.OutputTokens}, قطعه={result.ChunkCount}).";
            }
            else
            {
                result.Success = true;
            }
        }
        catch (Exception ex)
        {
            result.Success = false;
            var overallTimedOut = ct.IsCancellationRequested;
            var requestTimedOut = timeoutCts.IsCancellationRequested && !overallTimedOut;
            result.ErrorKind = overallTimedOut ? "overall_timeout"
                : requestTimedOut ? "timeout" : ClassifyError(ex.Message);
            result.ErrorMessage = overallTimedOut
                ? "مهلت کلی آزمون بار به پایان رسید."
                : requestTimedOut
                    ? $"Timeout after {request.TimeoutSeconds}s (chunks={Volatile.Read(ref chunkCount)})"
                    : ex.Message;
            result.CompletedAt = DateTimeOffset.UtcNow;
            result.E2EMs = requestStartTimestamp != 0
                ? Math.Max(0, Stopwatch.GetElapsedTime(requestStartTimestamp, Stopwatch.GetTimestamp()).TotalMilliseconds)
                : 0;
            if (requestStartTimestamp != 0 && firstChunkAt.Task.IsCompletedSuccessfully)
                result.TtftMs = Math.Max(0, Stopwatch.GetElapsedTime(
                    requestStartTimestamp, firstChunkAt.Task.Result).TotalMilliseconds);
            result.ChunkCount = Volatile.Read(ref chunkCount);
            if (completionInfo != null)
            {
                result.OutputTokens = Math.Max(0, completionInfo.OutputTokens);
                result.OutputTokenCountComplete = true;
                result.ServerTtftMs = Math.Max(0, completionInfo.ServerTtftMs);
                result.ServerQueueWaitMs = Math.Max(0, completionInfo.QueueWaitMs);
                result.InferenceTtftMs = Math.Max(0, completionInfo.InferenceTtftMs);
                result.GenerationDurationMs = Math.Max(0, completionInfo.GenerationDurationMs);
                result.TpotMs = Math.Max(0, completionInfo.TpotMs);
                result.RequestTps = result.OutputTokens > 1 && result.GenerationDurationMs > 0
                    ? Math.Round((result.OutputTokens - 1) * 1000.0 / result.GenerationDurationMs, 3)
                    : 0;
            }
            else
            {
                result.OutputTokens = Math.Max(0, Volatile.Read(ref observedOutputTokens));
                result.OutputTokenCountComplete = false;
            }
        }
        finally
        {
            foreach (var subscription in subscriptions)
            {
                try { subscription.Dispose(); } catch { }
            }
        }

        result.CompletedAt ??= DateTimeOffset.UtcNow;
        return result;
    }

    private static string ClassifyError(string? msg)
    {
        if (string.IsNullOrEmpty(msg)) return "unknown";
        var m = msg.ToLowerInvariant();
        if (m.Contains("timeout")) return "timeout";
        if (m.Contains("nokv") || m.Contains("kv cache")) return "nokvslot";
        if (m.Contains("queue") || m.Contains("صف")) return "queue_full";
        if (m.Contains("cancel")) return "cancelled";
        // ⬅️ [FIX] پیام فارسی
        if (m.Contains("حافظه") || m.Contains("فشار")) return "kv_cache_pressure";
        return "other";
    }

    // ========================================================
    // خلاصه
    // ========================================================
    public LoadTestSummary? GetSummary(string runId)
    {
        if (!_runs.TryGetValue(runId, out var run)) return null;
        return BuildSummary(run);
    }

    private static LoadTestSummary BuildSummary(LoadTestRun run)
    {
        LoadTestResult[] results;
        lock (run.Results) results = run.Results.ToArray();

        var successful = results.Where(r => r.Success).ToArray();
        var failed = results.Where(r => !r.Success).ToArray();
        var timedResults = results.Where(r => r.WasDispatched && r.CompletedAt.HasValue).ToArray();
        var measuredStart = timedResults.Length > 0
            ? timedResults.Min(r => r.SentAt)
            : run.StartedAt;
        var measuredEnd = timedResults.Length > 0
            ? timedResults.Max(r => r.CompletedAt!.Value)
            : run.CompletedAt ?? DateTimeOffset.UtcNow;
        // Aggregate TPS/RPS are measured over the actual request workload window,
        // not the preceding SignalR connection-establishment time.
        var duration = Math.Max(0.001, (measuredEnd - measuredStart).TotalSeconds);
        var totalOutputTokens = results.Sum(r => (long)Math.Max(0, r.OutputTokens));
        var maxTokenResult = results
            .OrderByDescending(r => r.OutputTokens)
            .ThenBy(r => r.UserIndex)
            .ThenBy(r => r.RequestIndex)
            .FirstOrDefault();
        var requestSpeeds = successful.Where(r => r.RequestTps > 0).Select(r => r.RequestTps).ToArray();

        return new LoadTestSummary
        {
            RunId = run.RunId,
            VariantName = run.Request.VariantName,
            Concurrency = run.Request.Concurrency,
            TotalRequests = run.TotalRequests,
            CompletedRequests = results.Length,
            Successful = successful.Length,
            Failed = failed.Length,
            Pending = Math.Max(0, run.TotalRequests - results.Length),
            DurationSeconds = Math.Round(duration, 3),
            ThroughputRps = Math.Round(successful.Length / duration, 3),
            // توان عملیاتی aggregate: توکن‌های واقعی گزارش‌شده توسط مدل / مدت wall-clock آزمون.
            ThroughputTps = Math.Round(totalOutputTokens / duration, 3),
            TotalOutputTokens = totalOutputTokens,
            TotalOutputTokenCountComplete = results.Length == run.TotalRequests
                && results.All(r => r.OutputTokenCountComplete),
            AverageOutputTokensPerRequest = results.Length > 0
                ? Math.Round(totalOutputTokens / (double)results.Length, 2) : 0,
            MaxOutputTokens = maxTokenResult?.OutputTokens ?? 0,
            MaxOutputTokensUserIndex = maxTokenResult?.UserIndex ?? -1,
            MaxOutputTokensRequestIndex = maxTokenResult?.RequestIndex ?? -1,
            MaxOutputTokenCountComplete = maxTokenResult?.OutputTokenCountComplete ?? false,
            IncompleteTokenCountRequests = results.Count(r => !r.OutputTokenCountComplete),
            MaxRequestTps = requestSpeeds.Length > 0 ? Math.Round(requestSpeeds.Max(), 3) : 0,
            AverageRequestTps = requestSpeeds.Length > 0 ? Math.Round(requestSpeeds.Average(), 3) : 0,
            Ttft = PercentilesFrom(successful.Where(r => r.TtftMs > 0).Select(r => r.TtftMs).ToArray()),
            ServerTtft = PercentilesFrom(successful.Where(r => r.ServerTtftMs > 0).Select(r => r.ServerTtftMs).ToArray()),
            Tpot = PercentilesFrom(successful.Where(r => r.TpotMs > 0).Select(r => r.TpotMs).ToArray()),
            E2E = PercentilesFrom(results.Where(r => r.E2EMs > 0).Select(r => r.E2EMs).ToArray()),
            ErrorsByKind = failed
                .GroupBy(r => r.ErrorKind ?? "unknown")
                .ToDictionary(g => g.Key, g => g.Count())
        };
    }

    private static Percentiles PercentilesFrom(double[] values)
    {
        if (values.Length == 0) return new Percentiles(0, 0, 0, 0, 0);
        Array.Sort(values);
        return new Percentiles(
            Math.Round(P(values, 50), 1),
            Math.Round(P(values, 95), 1),
            Math.Round(P(values, 99), 1),
            Math.Round(values.Average(), 1),
            Math.Round(values[^1], 1));

        static double P(double[] sorted, int p)
        {
            var rank = (p / 100.0) * (sorted.Length - 1);
            var lo = (int)Math.Floor(rank);
            var hi = (int)Math.Ceiling(rank);
            if (lo == hi) return sorted[lo];
            return sorted[lo] + (sorted[hi] - sorted[lo]) * (rank - lo);
        }
    }
}