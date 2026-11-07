using System.Text.Json;
using Aiagent.Services.Adaptive.models;
using Aiagent.Services.Storage;

namespace Aiagent.Services.Adaptive;

public sealed class BaselineSweepPersistence
{
    private const string Path = "adaptive/baseline-sweeps.json";
    private readonly IStorageService _storage;
    private readonly ILogger<BaselineSweepPersistence> _logger;
    private readonly SemaphoreSlim _lock = new(1, 1);

    public BaselineSweepPersistence(
        IStorageService storage,
        ILogger<BaselineSweepPersistence> logger)
    {
        _storage = storage;
        _logger = logger;
    }

    public async Task SaveAsync(IReadOnlyList<BaselineSweepRun> runs, CancellationToken ct = default)
    {
        await _lock.WaitAsync(ct);
        try
        {
            var payload = runs.Select(r => new
            {
                r.SweepId,
                r.Status,
                r.StartedAt,
                r.CompletedAt,
                r.CurrentLevel,
                r.Error,
                r.Request,
                r.Results,
                r.EstimatedSaturationConcurrency,
                r.EstimatedMaxGoodputLevel,
                r.EstimatedMaxGoodputRps
            }).ToList();

            var json = JsonSerializer.Serialize(payload,
                new JsonSerializerOptions { WriteIndented = true });
            await _storage.WriteTextAsync(Path, json);
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Could not persist baseline sweeps.");
        }
        finally
        {
            _lock.Release();
        }
    }

    public async Task<IReadOnlyList<BaselineSweepRun>> LoadAsync(CancellationToken ct = default)
    {
        try
        {
            if (!await _storage.ExistsAsync(Path)) return Array.Empty<BaselineSweepRun>();
            var json = await _storage.ReadTextAsync(Path);
            var raw = JsonSerializer.Deserialize<List<JsonElement>>(json);
            if (raw is null) return Array.Empty<BaselineSweepRun>();

            var list = new List<BaselineSweepRun>();
            foreach (var el in raw)
            {
                try
                {
                    var run = new BaselineSweepRun
                    {
                        SweepId = el.GetProperty("SweepId").GetString()!,
                        Request = el.GetProperty("Request").Deserialize<BaselineSweepRequest>()!,
                        Status = Enum.Parse<BaselineSweepStatus>(
                            el.GetProperty("Status").GetString() ?? "Completed"),
                        StartedAt = el.GetProperty("StartedAt").GetDateTimeOffset(),
                        CompletedAt = el.TryGetProperty("CompletedAt", out var c) && c.ValueKind != JsonValueKind.Null
                            ? c.GetDateTimeOffset() : null,
                        CurrentLevel = el.TryGetProperty("CurrentLevel", out var cl) ? cl.GetInt32() : 0,
                        Error = el.TryGetProperty("Error", out var err) && err.ValueKind != JsonValueKind.Null
                            ? err.GetString() : null
                    };
                    foreach (var res in el.GetProperty("Results").EnumerateArray())
                    {
                        var lr = res.Deserialize<BaselineLevelResult>();
                        if (lr != null) run.Results.Add(lr);
                    }
                    if (el.TryGetProperty("EstimatedSaturationConcurrency", out var esc) &&
                        esc.ValueKind != JsonValueKind.Null)
                        run.EstimatedSaturationConcurrency = esc.GetInt32();
                    if (el.TryGetProperty("EstimatedMaxGoodputLevel", out var mgl) &&
                        mgl.ValueKind != JsonValueKind.Null)
                        run.EstimatedMaxGoodputLevel = mgl.GetInt32();
                    if (el.TryGetProperty("EstimatedMaxGoodputRps", out var mgr) &&
                        mgr.ValueKind != JsonValueKind.Null)
                        run.EstimatedMaxGoodputRps = mgr.GetDouble();
                    list.Add(run);
                }
                catch (Exception ex)
                {
                    _logger.LogDebug(ex, "Skipping malformed baseline sweep record.");
                }
            }
            return list;
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Could not load baseline sweeps.");
            return Array.Empty<BaselineSweepRun>();
        }
    }
}