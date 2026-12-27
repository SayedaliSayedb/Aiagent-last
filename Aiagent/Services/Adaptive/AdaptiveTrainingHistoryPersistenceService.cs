using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Aiagent.Services.Adaptive.models;
using Aiagent.Services.Storage;

namespace Aiagent.Services.Adaptive;

/// <summary>
/// Persists bounded online-training observations. History is restored only when the
/// machine/model/runtime fingerprint matches, preventing RLS from mixing measurements
/// collected on materially different hardware or engine configurations.
/// </summary>
public sealed class AdaptiveTrainingHistoryPersistenceService : IHostedService, IDisposable
{
    private const string StoragePath = "adaptive/training-history.json";
    private const int SchemaVersion = 1;
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web)
    {
        WriteIndented = false
    };

    private readonly AdaptiveTelemetryStore _telemetry;
    private readonly IStorageService _storage;
    private readonly IConfiguration _configuration;
    private readonly IGpuTelemetryProvider _gpuProvider;
    private readonly ILogger<AdaptiveTrainingHistoryPersistenceService> _logger;
    private readonly CancellationTokenSource _stop = new();
    private Task? _loop;
    private string _fingerprint = string.Empty;

    public AdaptiveTrainingHistoryPersistenceService(
        AdaptiveTelemetryStore telemetry,
        IStorageService storage,
        IConfiguration configuration,
        IGpuTelemetryProvider gpuProvider,
        ILogger<AdaptiveTrainingHistoryPersistenceService> logger)
    {
        _telemetry = telemetry;
        _storage = storage;
        _configuration = configuration;
        _gpuProvider = gpuProvider;
        _logger = logger;
    }

    public async Task StartAsync(CancellationToken cancellationToken)
    {
        _fingerprint = await BuildFingerprintAsync(cancellationToken);
        try
        {
            if (await _storage.ExistsAsync(StoragePath))
            {
                var json = await _storage.ReadTextAsync(StoragePath);
                using var document = JsonDocument.Parse(json);
                if (document.RootElement.ValueKind == JsonValueKind.Object)
                {
                    var envelope = JsonSerializer.Deserialize<AdaptiveTrainingHistoryEnvelope>(json, JsonOptions);
                    if (envelope is not null && envelope.SchemaVersion == SchemaVersion &&
                        string.Equals(envelope.MachineFingerprint, _fingerprint, StringComparison.Ordinal) &&
                        envelope.Observations.Count > 0)
                    {
                        _telemetry.RestoreTrainingHistory(envelope.Observations);
                        _logger.LogInformation("Restored {Count} adaptive observations for matching machine fingerprint.", envelope.Observations.Count);
                    }
                    else
                    {
                        _logger.LogWarning("Saved adaptive history belongs to another machine/model configuration or schema; it will not be used for RLS training.");
                    }
                }
                else
                {
                    _logger.LogWarning("Legacy adaptive history without a hardware fingerprint was ignored to avoid mixing incompatible training data.");
                }
            }
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Could not restore adaptive training history; the controller will learn from fresh measurements.");
        }

        _loop = Task.Run(() => PersistLoopAsync(_stop.Token), CancellationToken.None);
    }

    public async Task StopAsync(CancellationToken cancellationToken)
    {
        _stop.Cancel();
        if (_loop is not null)
        {
            try { await _loop.WaitAsync(cancellationToken); }
            catch (OperationCanceledException) { }
        }
        await SaveAsync(cancellationToken);
    }

    private async Task<string> BuildFingerprintAsync(CancellationToken cancellationToken)
    {
        var gpu = await _gpuProvider.GetSnapshotAsync(cancellationToken);
        var modelPath = _configuration.GetValue<string>("Llm:ModelPath") ?? string.Empty;
        var resolvedModelPath = Path.IsPathRooted(modelPath)
            ? modelPath
            : Path.Combine(AppContext.BaseDirectory, modelPath);
        long modelSize = 0;
        string modelLastWriteUtc = "unknown";
        try
        {
            if (File.Exists(resolvedModelPath))
            {
                var modelInfo = new FileInfo(resolvedModelPath);
                modelSize = modelInfo.Length;
                modelLastWriteUtc = modelInfo.LastWriteTimeUtc.Ticks.ToString(System.Globalization.CultureInfo.InvariantCulture);
            }
        }
        catch { }

        var parts = new[]
        {
            Environment.MachineName,
            Environment.GetEnvironmentVariable("PROCESSOR_IDENTIFIER") ?? "UnknownCPU",
            System.Runtime.InteropServices.RuntimeInformation.OSDescription,
            System.Runtime.InteropServices.RuntimeInformation.ProcessArchitecture.ToString(),
            modelPath,
            modelSize.ToString(System.Globalization.CultureInfo.InvariantCulture),
            modelLastWriteUtc,
            _configuration.GetValue("Llm:ContextSize", 0).ToString(System.Globalization.CultureInfo.InvariantCulture),
            _configuration.GetValue("Llm:SeqMax", 0).ToString(System.Globalization.CultureInfo.InvariantCulture),
            _configuration.GetValue("Llm:BatchSize", 0).ToString(System.Globalization.CultureInfo.InvariantCulture),
            _configuration.GetValue("Llm:UBatchSize", 0).ToString(System.Globalization.CultureInfo.InvariantCulture),
            _configuration.GetValue("Llm:GpuLayerCount", 0).ToString(System.Globalization.CultureInfo.InvariantCulture),
            _configuration.GetValue("Llm:Cuda", false).ToString(),
            _configuration.GetValue("Llm:MaxTokensPerResponse", 0).ToString(System.Globalization.CultureInfo.InvariantCulture),
            _configuration.GetValue("Scheduling:MaxActiveConversations", 0).ToString(System.Globalization.CultureInfo.InvariantCulture),
            typeof(LLama.Native.NativeApi).Assembly.GetName().Version?.ToString() ?? "UnknownLLamaSharp",
            gpu.Name ?? "UnknownGPU",
            gpu.DriverVersion ?? "UnknownDriver"
        };
        return Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(string.Join("|", parts))));
    }

    private async Task PersistLoopAsync(CancellationToken cancellationToken)
    {
        using var timer = new PeriodicTimer(TimeSpan.FromSeconds(15));
        try
        {
            while (await timer.WaitForNextTickAsync(cancellationToken))
                await SaveAsync(cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested) { }
        catch (Exception ex) { _logger.LogError(ex, "Adaptive training history persistence loop failed."); }
    }

    private async Task SaveAsync(CancellationToken cancellationToken)
    {
        try
        {
            var envelope = new AdaptiveTrainingHistoryEnvelope
            {
                SchemaVersion = SchemaVersion,
                MachineFingerprint = _fingerprint,
                SavedAtUtc = DateTimeOffset.UtcNow,
                Observations = _telemetry.GetTrainingHistory().ToList()
            };
            var json = JsonSerializer.Serialize(envelope, JsonOptions);
            cancellationToken.ThrowIfCancellationRequested();
            await _storage.WriteTextAsync(StoragePath, json);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested) { }
        catch (Exception ex) { _logger.LogWarning(ex, "Could not persist adaptive training history."); }
    }

    public void Dispose() => _stop.Dispose();

    private sealed record AdaptiveTrainingHistoryEnvelope
    {
        public int SchemaVersion { get; init; }
        public string MachineFingerprint { get; init; } = string.Empty;
        public DateTimeOffset SavedAtUtc { get; init; }
        public List<CompletionObservation> Observations { get; init; } = new();
    }
}
