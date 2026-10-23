using Aiagent.Services.Adaptive;

public sealed class BaselineSweepLoader : IHostedService
{
    private readonly AdaptiveBaselineSweepService _sweep;
    private readonly BaselineSweepPersistence _persistence;

    public BaselineSweepLoader(
        AdaptiveBaselineSweepService sweep,
        BaselineSweepPersistence persistence)
    {
        _sweep = sweep;
        _persistence = persistence;
    }

    public async Task StartAsync(CancellationToken ct)
    {
        var loaded = await _persistence.LoadAsync(ct);
        _sweep.RestoreRuns(loaded);
    }

    public Task StopAsync(CancellationToken ct) => Task.CompletedTask;
}