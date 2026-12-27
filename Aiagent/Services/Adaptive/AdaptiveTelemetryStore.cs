using System.Collections.Generic;
using Aiagent.Services.Adaptive.models;
using Microsoft.Extensions.Options;

namespace Aiagent.Services.Adaptive;

public sealed class AdaptiveTelemetryStore
{
    private readonly object _gate = new();
    private readonly Queue<CompletionObservation> _observations = new();
    private readonly Queue<CompletionObservation> _trainingObservations = new();
    private readonly Queue<DateTimeOffset> _arrivals = new();
    private readonly Dictionary<string, PendingRequest> _pending = new(StringComparer.Ordinal);
    private readonly Queue<ControlAction> _actions = new();
    private readonly Dictionary<int, Queue<DateTimeOffset>> _kvPressureEventsByConcurrency = new();
    private readonly int _maxObservations;
    private readonly int _arrivalRateWindowSeconds;
    private readonly int _kvPressureWindowSeconds;

    private const int MaxActions = 1000;

    private long _sequence;
    private long _failureCount;
    private Func<int>? _activeCountProvider;
    private Func<int>? _queueCountProvider;
    private Func<int>? _maxSequencesProvider;

    public AdaptiveTelemetryStore(IOptions<AdaptiveControllerOptions> options)
    {
        _maxObservations = Math.Max(100, options.Value.MaxObservations);
        _arrivalRateWindowSeconds = Math.Max(1, options.Value.ArrivalRateWindowSeconds);
        _kvPressureWindowSeconds = Math.Max(1, options.Value.MetricsWindowSeconds);
    }

    public void SetRuntimeProviders(Func<int> activeCount, Func<int> queueCount, Func<int> maxSequences)
    {
        _activeCountProvider = activeCount;
        _queueCountProvider = queueCount;
        _maxSequencesProvider = maxSequences;
    }

    public void RecordAction(ControlAction action)
    {
        if (action is null) return;
        lock (_gate)
        {
            _actions.Enqueue(action);
            while (_actions.Count > MaxActions) _actions.Dequeue();
        }
    }

    public IReadOnlyList<ControlAction> GetRecentActions(int count = 200)
    {
        count = Math.Clamp(count, 1, MaxActions);
        lock (_gate)
        {
            return _actions
                .TakeLast(count)
                .Reverse()
                .ToArray();
        }
    }

    public void RecordArrival(string requestId, int approximatePromptTokens, int targetConcurrency = 1)
    {
        if (string.IsNullOrWhiteSpace(requestId)) return;
        var now = DateTimeOffset.UtcNow;
        lock (_gate)
        {
            _pending[requestId] = new PendingRequest(now, Math.Max(0, approximatePromptTokens), Math.Max(1, targetConcurrency));
            _arrivals.Enqueue(now);
            PruneArrivals(now - TimeSpan.FromMinutes(10));
        }
    }

    public void RecordAdmitted(string requestId, DateTimeOffset? admittedAt, int targetConcurrency)
    {
        if (string.IsNullOrWhiteSpace(requestId)) return;
        lock (_gate)
        {
            if (_pending.TryGetValue(requestId, out var pending))
            {
                pending.AdmittedAt = admittedAt ?? DateTimeOffset.UtcNow;
                pending.TargetConcurrency = Math.Max(1, targetConcurrency);
            }
        }
    }

    public void ForgetPending(string requestId)
    {
        if (string.IsNullOrWhiteSpace(requestId)) return;
        lock (_gate) _pending.Remove(requestId);
    }

    public void RecordFailure(string requestId)
    {
        var now = DateTimeOffset.UtcNow;
        lock (_gate)
        {
            _failureCount++;
            PruneArrivals(now - TimeSpan.FromSeconds(_arrivalRateWindowSeconds));
            if (!_pending.Remove(requestId, out var pending))
                return;

            var observedLevel = pending.TargetConcurrency > 0 ? pending.TargetConcurrency : 1;
            var arrivalRate = _arrivals.Count / (double)Math.Max(1, _arrivalRateWindowSeconds);
            var observation = new CompletionObservation(
                Sequence: ++_sequence,
                TimestampUtc: now,
                StartedAtUtc: pending.StartedAt,
                AdmittedAtUtc: pending.AdmittedAt,
                TtftMs: null,
                InferenceTtftMs: null,
                QueueWaitMs: pending.AdmittedAt.HasValue
                    ? Math.Max(0, (pending.AdmittedAt.Value - pending.StartedAt).TotalMilliseconds) : null,
                TpotMs: null,
                PromptTokens: pending.PromptTokens,
                OutputTokens: 0,
                ActiveSequences: SafeInvoke(_activeCountProvider),
                QueueDepth: SafeInvoke(_queueCountProvider),
                TargetConcurrency: observedLevel,
                ArrivalRatePerSecond: arrivalRate,
                KvPressureEventsSinceLastCompletion: 0,
                Failed: true);

            EnqueueObservation(_observations, observation);
            EnqueueObservation(_trainingObservations, observation);
        }
    }

    public IReadOnlyList<CompletionObservation> GetTrainingHistory()
    {
        lock (_gate) return _trainingObservations.ToArray();
    }

    /// <summary>
    /// Clear the live control window before an isolated benchmark run. Long-term raw
    /// observations used for RLS training are deliberately retained.
    /// </summary>
    public void ResetMeasurementWindow()
    {
        lock (_gate)
        {
            _observations.Clear();
            _arrivals.Clear();
            _pending.Clear();
            _kvPressureEventsByConcurrency.Clear();
            _failureCount = 0;
        }
    }

    public void RestoreTrainingHistory(IEnumerable<CompletionObservation> observations)
    {
        if (observations is null) return;
        lock (_gate)
        {
            _trainingObservations.Clear();
            _observations.Clear();
            foreach (var observation in observations.OrderBy(x => x.Sequence).TakeLast(_maxObservations))
            {
                _trainingObservations.Enqueue(observation);
                _observations.Enqueue(observation);
                _sequence = Math.Max(_sequence, observation.Sequence);
            }
        }
    }

    private void EnqueueObservation(Queue<CompletionObservation> queue, CompletionObservation observation)
    {
        queue.Enqueue(observation);
        while (queue.Count > _maxObservations) queue.Dequeue();
    }

    public void RecordKvPressureEvent(int targetConcurrency)
    {
        var level = Math.Max(1, targetConcurrency);
        lock (_gate)
        {
            if (!_kvPressureEventsByConcurrency.TryGetValue(level, out var events))
            {
                events = new Queue<DateTimeOffset>();
                _kvPressureEventsByConcurrency[level] = events;
            }

            events.Enqueue(DateTimeOffset.UtcNow);
            while (events.Count > 10000) events.Dequeue();
        }
    }

    public void RecordCompletion(
        string requestId,
        DateTime? firstTokenAt,
        DateTime? lastTokenAt,
        int generatedTokens,
        int activeSequences,
        int queueDepth,
        int targetConcurrency)
    {
        var now = DateTimeOffset.UtcNow;
        lock (_gate)
        {
            if (!_pending.TryGetValue(requestId, out var pending))
            {
                return;
            }
            _pending.Remove(requestId);

            double? ttftMs = null;
            if (firstTokenAt.HasValue)
            {
                var first = new DateTimeOffset(DateTime.SpecifyKind(firstTokenAt.Value, DateTimeKind.Utc));
                var value = (first - pending.StartedAt).TotalMilliseconds;
                if (double.IsFinite(value) && value >= 0) ttftMs = value;
            }

            double? queueWaitMs = null;
            double? inferenceTtftMs = null;
            if (pending.AdmittedAt.HasValue)
            {
                var queueWait = (pending.AdmittedAt.Value - pending.StartedAt).TotalMilliseconds;
                if (double.IsFinite(queueWait) && queueWait >= 0) queueWaitMs = queueWait;
                if (firstTokenAt.HasValue)
                {
                    var first = new DateTimeOffset(DateTime.SpecifyKind(firstTokenAt.Value, DateTimeKind.Utc));
                    var inferenceTtft = (first - pending.AdmittedAt.Value).TotalMilliseconds;
                    if (double.IsFinite(inferenceTtft) && inferenceTtft >= 0) inferenceTtftMs = inferenceTtft;
                }
            }

            double? tpotMs = null;
            if (generatedTokens > 1 && firstTokenAt.HasValue && lastTokenAt.HasValue)
            {
                var intervalCount = generatedTokens - 1;
                var value = (lastTokenAt.Value - firstTokenAt.Value).TotalMilliseconds / intervalCount;
                if (double.IsFinite(value) && value >= 0) tpotMs = value;
            }

            var rateWindowStart = now - TimeSpan.FromSeconds(_arrivalRateWindowSeconds);
            PruneArrivals(rateWindowStart);
            var rate = _arrivals.Count / (double)_arrivalRateWindowSeconds;
            var observedLevel = pending.TargetConcurrency > 0 ? pending.TargetConcurrency : Math.Max(1, targetConcurrency);
            var kvPressureDelta = 0;
            if (_kvPressureEventsByConcurrency.TryGetValue(observedLevel, out var kvEvents))
            {
                var eventCutoff = now - TimeSpan.FromSeconds(_kvPressureWindowSeconds);
                while (kvEvents.Count > 0 && kvEvents.Peek() < eventCutoff)
                    kvEvents.Dequeue();
                kvPressureDelta = kvEvents.Count;
                kvEvents.Clear();
            }

            var observation = new CompletionObservation(
                Sequence: ++_sequence,
                TimestampUtc: now,
                StartedAtUtc: pending.StartedAt,
                AdmittedAtUtc: pending.AdmittedAt,
                TtftMs: ttftMs,
                InferenceTtftMs: inferenceTtftMs,
                QueueWaitMs: queueWaitMs,
                TpotMs: tpotMs,
                PromptTokens: pending.PromptTokens,
                OutputTokens: Math.Max(0, generatedTokens),
                ActiveSequences: Math.Max(0, activeSequences),
                QueueDepth: Math.Max(0, queueDepth),
                TargetConcurrency: observedLevel,
                ArrivalRatePerSecond: rate,
                KvPressureEventsSinceLastCompletion: kvPressureDelta);

            EnqueueObservation(_observations, observation);
            EnqueueObservation(_trainingObservations, observation);
        }
    }
    public AdaptiveWindowSnapshot GetSnapshot(
        int metricsWindowSeconds,
        int arrivalRateWindowSeconds,
        int currentTargetConcurrency,
        double targetP95TtftMs,
        double targetP95TpotMs,
        int minimumSamplesPerTrainingBatch,
        IReadOnlyDictionary<int, long>? processedSequencesByConcurrency = null)
    {
        var now = DateTimeOffset.UtcNow;
        var metricsWindow = Math.Max(1, metricsWindowSeconds);
        var metricsCutoff = now - TimeSpan.FromSeconds(metricsWindow);
        var arrivalCutoff = now - TimeSpan.FromSeconds(Math.Max(1, arrivalRateWindowSeconds));

        CompletionObservation[] all;
        CompletionObservation[] currentTraining;
        CompletionObservation[] trainingHistory;
        CompletionObservation[][] newTrainingBatches;
        double arrivalRate;
        long failures;
        long latestSequence;

        lock (_gate)
        {
            while (_observations.Count > 0 && _observations.Peek().TimestampUtc < metricsCutoff)
                _observations.Dequeue();
            PruneArrivals(arrivalCutoff);
            all = _observations.Where(o => o.TimestampUtc >= metricsCutoff).ToArray();
            currentTraining = all.Where(o => o.TargetConcurrency == currentTargetConcurrency).ToArray();
            trainingHistory = _trainingObservations.ToArray();
            var batchSize = Math.Max(2, minimumSamplesPerTrainingBatch);
            newTrainingBatches = trainingHistory
                .GroupBy(o => o.TargetConcurrency)
                .SelectMany(group =>
                {
                    var lastProcessed = processedSequencesByConcurrency is not null &&
                                        processedSequencesByConcurrency.TryGetValue(group.Key, out var value)
                        ? value : 0;
                    // Keep failures in the batch denominator. Successful observations supply
                    // latency targets; failed observations still reduce goodput and SLO rate.
                    var fresh = group
                        .Where(o => o.Sequence > lastProcessed)
                        .OrderBy(o => o.Sequence)
                        .ToArray();
                    return fresh.Chunk(batchSize)
                        .Where(batch => batch.Length == batchSize)
                        .ToArray();
                })
                .ToArray();
            arrivalRate = _arrivals.Count / (double)Math.Max(1, arrivalRateWindowSeconds);
            failures = _failureCount;
            latestSequence = _sequence;
        }

        var active = SafeInvoke(_activeCountProvider);
        var queued = SafeInvoke(_queueCountProvider);
        var maxSequences = SafeInvoke(_maxSequencesProvider);
        var validPairs = all.Where(o => o.TtftMs.HasValue && o.TpotMs.HasValue).ToArray();
        var sloPassed = validPairs.Count(o =>
            o.TtftMs!.Value <= targetP95TtftMs && o.TpotMs!.Value <= targetP95TpotMs);
        var trainingGroups = new List<ConcurrencyTrainingSnapshot>();

        foreach (var batch in newTrainingBatches)
        {
            var paired = batch.Where(o => !o.Failed && o.TtftMs.HasValue && o.TpotMs.HasValue).ToArray();
            if (paired.Length < 2)
            {
                // Emit a consumption marker so a failure-only chunk cannot permanently
                // block later valid chunks for this concurrency level.
                trainingGroups.Add(new ConcurrencyTrainingSnapshot
                {
                    TargetConcurrency = batch[0].TargetConcurrency,
                    SampleCount = batch.Length,
                    SuccessfulSampleCount = paired.Length,
                    FailedSampleCount = batch.Length - paired.Length,
                    LatestSequence = batch.Max(o => o.Sequence),
                    P95TtftMs = 0,
                    P95TpotMs = 0,
                    AverageArrivalRatePerSecond = Average(batch.Select(o => o.ArrivalRatePerSecond)),
                    AverageQueueDepth = Average(batch.Select(o => (double)o.QueueDepth)),
                    AveragePromptTokens = Average(batch.Select(o => (double)o.PromptTokens)),
                    AverageOutputTokens = 0,
                    AverageActiveSequences = Average(batch.Select(o => (double)o.ActiveSequences)),
                    SloPassedRequests = 0,
                    SloPassRate = 0,
                    GoodputRps = 0,
                    KvPressureEventsPer100Completions = 0
                });
                continue;
            }

            var passCount = paired.Count(o =>
                o.TtftMs!.Value <= targetP95TtftMs && o.TpotMs!.Value <= targetP95TpotMs);
            var p95TtftMs = Percentile(paired.Select(o => o.TtftMs!.Value), 0.95);
            var p95TpotMs = Percentile(paired.Select(o => o.TpotMs!.Value), 0.95);

            // Percentile returns nullable because it also supports empty input.
            // Do not train with an invented zero value if no finite sample exists.
            if (!p95TtftMs.HasValue || !p95TpotMs.HasValue)
                continue;

            var observedSpan = (batch.Max(o => o.TimestampUtc) - batch.Min(o => o.StartedAtUtc)).TotalSeconds;
            var durationSeconds = Math.Max(0.25, observedSpan);
            trainingGroups.Add(new ConcurrencyTrainingSnapshot
            {
                TargetConcurrency = batch[0].TargetConcurrency,
                SampleCount = batch.Length,
                SuccessfulSampleCount = paired.Length,
                FailedSampleCount = batch.Length - paired.Length,
                LatestSequence = batch.Max(o => o.Sequence),
                P95TtftMs = p95TtftMs.Value,
                P95TpotMs = p95TpotMs.Value,
                AverageArrivalRatePerSecond = Average(batch.Select(o => o.ArrivalRatePerSecond)),
                AverageQueueDepth = Average(batch.Select(o => (double)o.QueueDepth)),
                AveragePromptTokens = Average(batch.Select(o => (double)o.PromptTokens)),
                AverageOutputTokens = Average(batch.Where(o => !o.Failed).Select(o => (double)o.OutputTokens)),
                AverageActiveSequences = Average(batch.Select(o => (double)o.ActiveSequences)),
                SloPassedRequests = passCount,
                SloPassRate = batch.Length > 0 ? passCount / (double)batch.Length : 0,
                GoodputRps = passCount / durationSeconds,
                KvPressureEventsPer100Completions = paired.Length > 0
                    ? paired.Sum(o => (long)o.KvPressureEventsSinceLastCompletion) * 100.0 / paired.Length : 0
            });
        }

        var ttftCount = all.Count(o => o.TtftMs.HasValue);
        var tpotCount = all.Count(o => o.TpotMs.HasValue);
        var trainingValid = currentTraining.Where(o => o.TtftMs.HasValue && o.TpotMs.HasValue).ToArray();
        var failureRate = all.Length == 0 ? 0 : all.Count(o => o.Failed) / (double)all.Length;

        return new AdaptiveWindowSnapshot
        {
            CreatedAtUtc = now,
            LatestSequence = latestSequence,
            CompletedSamplesInWindow = all.Length,
            ValidTtftSamples = ttftCount,
            ValidTpotSamples = tpotCount,
            P95TtftMs = Percentile(all.Where(o => o.TtftMs.HasValue).Select(o => o.TtftMs!.Value), 0.95),
            P95InferenceTtftMs = Percentile(all.Where(o => o.InferenceTtftMs.HasValue).Select(o => o.InferenceTtftMs!.Value), 0.95),
            P95QueueWaitMs = Percentile(all.Where(o => o.QueueWaitMs.HasValue).Select(o => o.QueueWaitMs!.Value), 0.95),
            P95TpotMs = Percentile(all.Where(o => o.TpotMs.HasValue).Select(o => o.TpotMs!.Value), 0.95),
            P99TtftMs = Percentile(all.Where(o => o.TtftMs.HasValue).Select(o => o.TtftMs!.Value), 0.99),
            P99TpotMs = Percentile(all.Where(o => o.TpotMs.HasValue).Select(o => o.TpotMs!.Value), 0.99),
            ArrivalRatePerSecond = arrivalRate,
            AveragePromptTokens = Average(all.Select(o => (double)o.PromptTokens)),
            AverageOutputTokens = Average(all.Select(o => (double)o.OutputTokens)),
            ActiveSequences = active,
            QueueDepth = queued,
            EngineMaxSequences = maxSequences,
            // Failed attempts are real observations for admission control, even though
            // they cannot be used to fit latency estimators.
            TrainingSampleCount = currentTraining.Length,
            TrainingLatestSequence = currentTraining.Length == 0 ? 0 : currentTraining.Max(o => o.Sequence),
            TrainingP95TtftMs = Percentile(trainingValid.Select(o => o.TtftMs!.Value), 0.95),
            TrainingP95TpotMs = Percentile(trainingValid.Select(o => o.TpotMs!.Value), 0.95),
            TrainingAverageArrivalRatePerSecond = Average(trainingValid.Select(o => o.ArrivalRatePerSecond)),
            TrainingAverageQueueDepth = Average(trainingValid.Select(o => (double)o.QueueDepth)),
            TrainingAveragePromptTokens = Average(trainingValid.Select(o => (double)o.PromptTokens)),
            TrainingAverageOutputTokens = Average(trainingValid.Select(o => (double)o.OutputTokens)),
            TrainingAverageActiveSequences = Average(trainingValid.Select(o => (double)o.ActiveSequences)),
            TrainingConcurrency = currentTargetConcurrency,
            TrainingByConcurrency = trainingGroups,
            SloGoodputRps = sloPassed / (double)metricsWindow,
            SloPassRate = all.Length > 0 ? sloPassed / (double)all.Length : 0,
            FailureRate = failureRate,
            KvPressureEventsPer100Completions = validPairs.Length > 0
                ? validPairs.Sum(o => (long)o.KvPressureEventsSinceLastCompletion) * 100.0 / validPairs.Length : 0,
            SloPassedRequests = sloPassed,
            FailureCountSinceProcessStart = failures,
            IsTtftP99Valid = ttftCount >= 100,
            IsTpotP99Valid = tpotCount >= 100
        };
    }

    private void PruneArrivals(DateTimeOffset cutoff)
    {
        while (_arrivals.Count > 0 && _arrivals.Peek() < cutoff)
            _arrivals.Dequeue();
    }

    private static int SafeInvoke(Func<int>? provider)
    {
        try { return provider?.Invoke() ?? 0; }
        catch { return 0; }
    }

    private static double? Percentile(IEnumerable<double> values, double quantile)
    {
        var data = values.Where(double.IsFinite).OrderBy(v => v).ToArray();
        if (data.Length == 0) return null;
        var index = (int)Math.Ceiling(quantile * data.Length) - 1;
        index = Math.Clamp(index, 0, data.Length - 1);
        return data[index];
    }

    private static double Average(IEnumerable<double> values)
    {
        var data = values.Where(double.IsFinite).ToArray();
        return data.Length == 0 ? 0 : data.Average();
    }

    private sealed class PendingRequest
    {
        public PendingRequest(DateTimeOffset startedAt, int promptTokens, int targetConcurrency)
        {
            StartedAt = startedAt;
            PromptTokens = promptTokens;
            TargetConcurrency = targetConcurrency;
        }
        public DateTimeOffset StartedAt { get; }
        public int PromptTokens { get; }
        public DateTimeOffset? AdmittedAt { get; set; }
        public int TargetConcurrency { get; set; }
    }
}

public sealed record ConcurrencyTrainingSnapshot
{
    public int TargetConcurrency { get; init; }
    public int SampleCount { get; init; }
    public int SuccessfulSampleCount { get; init; }
    public int FailedSampleCount { get; init; }
    public long LatestSequence { get; init; }
    public double P95TtftMs { get; init; }
    public double P95TpotMs { get; init; }
    public double AverageArrivalRatePerSecond { get; init; }
    public double AverageQueueDepth { get; init; }
    public double AveragePromptTokens { get; init; }
    public double AverageOutputTokens { get; init; }
    public double AverageActiveSequences { get; init; }
    public int SloPassedRequests { get; init; }
    public double SloPassRate { get; init; }
    public double GoodputRps { get; init; }
    public double KvPressureEventsPer100Completions { get; init; }
}

public sealed record CompletionObservation(
    long Sequence,
    DateTimeOffset TimestampUtc,
    DateTimeOffset StartedAtUtc,
    DateTimeOffset? AdmittedAtUtc,
    double? TtftMs,
    double? InferenceTtftMs,
    double? QueueWaitMs,
    double? TpotMs,
    int PromptTokens,
    int OutputTokens,
    int ActiveSequences,
    int QueueDepth,
    int TargetConcurrency,
    double ArrivalRatePerSecond,
    int KvPressureEventsSinceLastCompletion,
    bool Failed = false);

public sealed record AdaptiveWindowSnapshot
{
    public DateTimeOffset CreatedAtUtc { get; init; }
    public long LatestSequence { get; init; }
    public int CompletedSamplesInWindow { get; init; }
    public int ValidTtftSamples { get; init; }
    public int ValidTpotSamples { get; init; }
    public double? P95TtftMs { get; init; }
    public double? P95InferenceTtftMs { get; init; }
    public double? P95QueueWaitMs { get; init; }
    public double? P95TpotMs { get; init; }
    public double? P99TtftMs { get; init; }
    public double? P99TpotMs { get; init; }
    public double ArrivalRatePerSecond { get; init; }
    public double AveragePromptTokens { get; init; }
    public double AverageOutputTokens { get; init; }
    public int ActiveSequences { get; init; }
    public int QueueDepth { get; init; }
    public int EngineMaxSequences { get; init; }
    public int TrainingSampleCount { get; init; }
    public long TrainingLatestSequence { get; init; }
    public double? TrainingP95TtftMs { get; init; }
    public double? TrainingP95TpotMs { get; init; }
    public double TrainingAverageArrivalRatePerSecond { get; init; }
    public double TrainingAverageQueueDepth { get; init; }
    public double TrainingAveragePromptTokens { get; init; }
    public double TrainingAverageOutputTokens { get; init; }
    public double TrainingAverageActiveSequences { get; init; }
    public int TrainingConcurrency { get; init; }
    public IReadOnlyList<ConcurrencyTrainingSnapshot> TrainingByConcurrency { get; init; } = Array.Empty<ConcurrencyTrainingSnapshot>();
    public double SloGoodputRps { get; init; }
    public double SloPassRate { get; init; }
    public double FailureRate { get; init; }
    public double KvPressureEventsPer100Completions { get; init; }
    public int SloPassedRequests { get; init; }
    public long FailureCountSinceProcessStart { get; init; }
    public bool IsTtftP99Valid { get; init; }
    public bool IsTpotP99Valid { get; init; }
}