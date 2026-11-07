namespace Aiagent.Services.Adaptive.models;
public sealed record ControlAction
{
    public long Sequence { get; init; }
    public DateTimeOffset TimestampUtc { get; init; }
    public required string ActionType { get; init; } // set_target | set_mode | emergency_enter | emergency_exit
    public int? PreviousTarget { get; init; }
    public int? NewTarget { get; init; }
    public string? PreviousMode { get; init; }
    public string? NewMode { get; init; }
    public required string Source { get; init; } // rls | fallback | emergency | sweep | api
    public required string Decision { get; init; }
}