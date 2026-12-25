using Microsoft.Extensions.Options;

namespace Aiagent.Services.Scheduling;

public sealed class ChunkedPrefillState
{
    private int _enabled;
    private int _currentChunkSizeCharacters;
    private readonly int _configuredChunkSizeCharacters;
    private readonly int _minimumChunkSizeCharacters;
    private readonly int _maximumChunkSizeCharacters;

    public ChunkedPrefillState(IOptions<ChunkedPrefillOptions> options)
    {
        var configured = options.Value;
        _enabled = configured.Enabled ? 1 : 0;
        _minimumChunkSizeCharacters = configured.MinChunkSizeCharacters;
        _maximumChunkSizeCharacters = configured.MaxChunkSizeCharacters;
        _configuredChunkSizeCharacters = Math.Clamp(
            configured.ChunkSizeCharacters, _minimumChunkSizeCharacters, _maximumChunkSizeCharacters);
        _currentChunkSizeCharacters = _configuredChunkSizeCharacters;
    }

    public bool Enabled
    {
        get => Volatile.Read(ref _enabled) == 1;
        set => Volatile.Write(ref _enabled, value ? 1 : 0);
    }

    public int CurrentChunkSizeCharacters => Volatile.Read(ref _currentChunkSizeCharacters);
    public void ResetAdaptiveChunkSize() =>
        Interlocked.Exchange(ref _currentChunkSizeCharacters, _configuredChunkSizeCharacters);

    public void RestoreAdaptiveChunkSize(int size) =>
        Interlocked.Exchange(ref _currentChunkSizeCharacters,
            Math.Clamp(size, _minimumChunkSizeCharacters, _maximumChunkSizeCharacters));

    public bool SetAdaptiveChunkSize(int size, int minimum, int maximum)
    {
        var next = Math.Clamp(size, minimum, maximum);
        var previous = Interlocked.Exchange(ref _currentChunkSizeCharacters, next);
        return previous != next;
    }
}
