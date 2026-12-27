using Aiagent.Hubs;
using Aiagent.Middleware;
using Aiagent.Services;
using Aiagent.Services.Adaptive;
using Aiagent.Services.Adaptive.models;
using Aiagent.Services.Agent;
using Aiagent.Services.Auth;
using Aiagent.Services.LoadTesting;
using Aiagent.Services.Metrics;
using Aiagent.Services.Scheduling;
using Aiagent.Services.Storage;
using LLama.Native;
using Microsoft.AspNetCore.Http.Features;
using Microsoft.AspNetCore.SignalR;
using Microsoft.Extensions.Options;
using System.Runtime.InteropServices;

var builder = WebApplication.CreateBuilder(args);

// =====================================================
// مدیریت خطاهای سراسری
// =====================================================
AppDomain.CurrentDomain.UnhandledException += (s, e) =>
{
    Console.ForegroundColor = ConsoleColor.Red;
    Console.WriteLine($"[FATAL] Unhandled exception: {(e.ExceptionObject as Exception)?.Message}");
    Console.WriteLine((e.ExceptionObject as Exception)?.StackTrace);
    Console.ResetColor();
};

TaskScheduler.UnobservedTaskException += (s, e) =>
{
    Console.ForegroundColor = ConsoleColor.Yellow;
    Console.WriteLine($"[UNOBSERVED] {e.Exception?.Message}");
    e.SetObserved();
    Console.ResetColor();
};

// =====================================================
// پیکربندی Native Library (LLamaSharp 1.1.2)
// =====================================================
// راهبرد نهایی:
// 1) فایل ggml-cpu.dll به‌صورت خودکار توسط MSBuild Target در csproj
//    در پوشه cuda12 کپی می‌شود (بدون دخالت دستی).
// 2) در اینجا فقط مسیر llama.dll و mtmd.dll را به LLamaSharp معرفی می‌کنیم.
// 3) از WithSearchDirectory استفاده نمی‌کنیم تا مسیرهای پیش‌فرض به هم نریزد.
// 4) WithAutoFallback(true) پایداری را افزایش می‌دهد.

var useCuda = builder.Configuration.GetValue("Llm:Cuda", true);
var nativeLogging = builder.Configuration.GetValue("Llm:NativeLogging", true);

Console.WriteLine($"🖥️ OS: {RuntimeInformation.OSDescription}");
Console.WriteLine($"🏗️ Architecture: {RuntimeInformation.ProcessArchitecture}");
Console.WriteLine($"🎮 CUDA backend requested: {useCuda}");

var baseDir = AppContext.BaseDirectory;
var cudaDir = Path.Combine(baseDir, "runtimes", "win-x64", "native", "cuda12");
var cpuAvx2Dir = Path.Combine(baseDir, "runtimes", "win-x64", "native", "avx2");

Console.WriteLine($"📁 Base directory: {baseDir}");
Console.WriteLine($"📁 CUDA native dir: {cudaDir} (exists={Directory.Exists(cudaDir)})");
Console.WriteLine($"📁 CPU (avx2) native dir: {cpuAvx2Dir} (exists={Directory.Exists(cpuAvx2Dir)})");

if (nativeLogging)
{
    NativeLibraryConfig.All.WithLogCallback((level, message) =>
    {
        Console.WriteLine($"[llama.cpp] {message}");
    });
}

if (useCuda)
{
    var cudaLlamaPath = Path.Combine(cudaDir, "llama.dll");
    var cudaMtmdPath  = Path.Combine(cudaDir, "mtmd.dll");

    Console.WriteLine($"📂 CUDA llama.dll: {cudaLlamaPath} (exists={File.Exists(cudaLlamaPath)})");
    Console.WriteLine($"📂 CUDA mtmd.dll:  {cudaMtmdPath} (exists={File.Exists(cudaMtmdPath)})");

    // فقط مسیر llama.dll و mtmd.dll را مشخص می‌کنیم.
    // ggml-cpu.dll به لطف Target در csproj، در همین پوشه موجود است.
    NativeLibraryConfig.All
        .WithLibrary(cudaLlamaPath, cudaMtmdPath)
        .WithCuda(true)
        .WithVulkan(false)
        .WithAutoFallback(true);
}
else
{
    // حالت CPU: بدون مسیر صریح؛ LLamaSharp خودش مسیر پیش‌فرض را انتخاب می‌کند.
    NativeLibraryConfig.All
        .WithCuda(false)
        .WithVulkan(false)
        .WithAutoFallback(true);
}

// فراخوانی تشخیصی: اگر پیکربندی درست باشد، این خط بدون استثنا اجرا می‌شود.
try
{
    NativeApi.llama_empty_call();
    Console.WriteLine("✅ NativeLibraryConfig پیکربندی شد و llama_empty_call موفق بود.");
}
catch (Exception ex)
{
    Console.ForegroundColor = ConsoleColor.Red;
    Console.WriteLine("❌ خطا در مقداردهی اولیه Native Library:");
    Console.WriteLine(ex.ToString());
    if (ex.InnerException != null)
    {
        Console.WriteLine("--- InnerException ---");
        Console.WriteLine(ex.InnerException.ToString());
    }
    Console.ResetColor();
    throw;
}

// =====================================================
// پیکربندی سرویس‌ها (بدون تغییر نسبت به نسخه‌ی قبلی)
// =====================================================
builder.Logging.ClearProviders();
builder.Logging.AddConsole();
builder.Logging.AddDebug();

builder.Services.AddSingleton<IStorageService, LocalStorageService>();
builder.Services.AddSingleton<IAuthService, JsonAuthService>();
builder.Services.AddSingleton<IThresholdService, JsonThresholdService>();
builder.Services.AddSingleton<IGpuMonitor, NvidiaSmiGpuMonitor>();
builder.Services.AddSingleton<MetricsCollector>();
builder.Services.AddSingleton<IMetricsCollector>(sp =>
    sp.GetRequiredService<MetricsCollector>());
builder.Services.AddHostedService<MetricsPersistenceService>();
builder.Services.AddSingleton<BaselineSweepPersistence>();
builder.Services.AddHostedService<BaselineSweepLoader>();
builder.Services.AddSingleton<IAgentFileSystemService, AgentFileSystemService>();
builder.Services.AddSingleton<ITextAnalysisQueue, MemoryTextAnalysisQueue>();
builder.Services.AddSingleton<ITextAnalysisRepository, MemoryTextAnalysisRepository>();

builder.Services.Configure<SchedulingOptions>(
    builder.Configuration.GetSection(SchedulingOptions.SectionName));
builder.Services.AddSingleton<SchedulingState>();
builder.Services.AddSingleton<IRequestScheduler, LatencyAwareScheduler>();

builder.Services.AddOptions<AdaptiveControllerOptions>()
    .Bind(builder.Configuration.GetSection(AdaptiveControllerOptions.SectionName))
    .Validate(options => options.IsValid(out _), "AdaptiveController configuration is invalid.")
    .ValidateOnStart();
builder.Services.AddSingleton<AdaptiveControllerRuntimeConfig>();
builder.Services.AddSingleton<AdaptiveBaselineSweepService>();
builder.Services.AddSingleton<AdaptiveExperimentRunner>();
builder.Services.AddSingleton<AdaptiveControllerState>();
builder.Services.AddSingleton<AdaptiveTelemetryStore>();
builder.Services.AddSingleton<IGpuTelemetryProvider, NvidiaSmiGpuTelemetryProvider>();
builder.Services.AddSingleton<AdaptiveTrainingHistoryPersistenceService>();
builder.Services.AddHostedService(sp => sp.GetRequiredService<AdaptiveTrainingHistoryPersistenceService>());

builder.Services.Configure<KvCachePolicyOptions>(
    builder.Configuration.GetSection(KvCachePolicyOptions.SectionName));
builder.Services.AddSingleton<KvCachePolicyState>();
builder.Services.AddSingleton<IKvCacheEvictionPolicy, PriorityKvCachePolicy>();

builder.Services.AddOptions<ChunkedPrefillOptions>()
    .Bind(builder.Configuration.GetSection(ChunkedPrefillOptions.SectionName))
    .Validate(options => options.IsValid(out _), "ChunkedPrefill configuration is invalid.")
    .ValidateOnStart();
builder.Services.AddSingleton<ChunkedPrefillState>();

builder.Services.AddSingleton<LoadTestService>();
builder.Services.AddSingleton<AdaptiveAutoTuningService>();

builder.Services.Configure<PrefixSharingOptions>(
    builder.Configuration.GetSection(PrefixSharingOptions.SectionName));
builder.Services.AddSingleton<PrefixSharingState>();
builder.Services.AddSingleton<PrefixCache>();

// ChatCoordinator به‌صورت دستی ساخته می‌شود تا وابستگی‌های اختیاری (Adaptive) کنترل شوند.
builder.Services.AddSingleton(sp =>
    new ChatCoordinator(
        sp.GetRequiredService<ILogger<ChatCoordinator>>(),
        sp.GetRequiredService<IConfiguration>(),
        sp.GetRequiredService<IMetricsCollector>(),
        sp.GetRequiredService<SchedulingState>(),
        sp.GetRequiredService<IRequestScheduler>(),
        sp.GetRequiredService<IOptions<SchedulingOptions>>(),
        sp.GetRequiredService<KvCachePolicyState>(),
        sp.GetRequiredService<IKvCacheEvictionPolicy>(),
        sp.GetRequiredService<IOptions<KvCachePolicyOptions>>(),
        sp.GetRequiredService<ChunkedPrefillState>(),
        sp.GetRequiredService<IOptions<ChunkedPrefillOptions>>(),
        sp.GetRequiredService<PrefixSharingState>(),
        sp.GetRequiredService<IOptions<PrefixSharingOptions>>(),
        sp.GetRequiredService<PrefixCache>(),
        sp.GetRequiredService<AdaptiveTelemetryStore>(),
        sp.GetRequiredService<AdaptiveControllerState>()));
builder.Services.AddHostedService(sp => sp.GetRequiredService<ChatCoordinator>());

builder.Services.AddSingleton<AdaptiveControllerService>();
builder.Services.AddHostedService(sp => sp.GetRequiredService<AdaptiveControllerService>());
builder.Services.AddHostedService<TextAnalysisWorker>();

builder.Services.AddControllersWithViews();
builder.Services.AddSignalR(options =>
{
    options.KeepAliveInterval = TimeSpan.FromSeconds(15);
    options.ClientTimeoutInterval = TimeSpan.FromSeconds(60);
});

builder.Services.Configure<FormOptions>(options =>
{
    options.ValueLengthLimit = int.MaxValue;
    options.MultipartBodyLengthLimit = int.MaxValue;
});

// =====================================================
// ساخت و پیکربندی برنامه
// =====================================================
var app = builder.Build();

if (!app.Environment.IsDevelopment())
{
    app.UseExceptionHandler("/Home/Error");
    app.UseHsts();
}

app.UseHttpsRedirection();
app.UseStaticFiles();
app.UseRouting();
app.UseAuthorization();
app.UseMiddleware<SessionAuthMiddleware>();

app.MapHub<MetricsHub>("/metricsHub");
app.MapHub<ChatHub>("/chatHub");
app.MapControllers();

app.MapControllerRoute(
    name: "default",
    pattern: "{controller=Dashboard}/{action=Index}/{id?}");

// اتصال متریک‌ها و کنترل‌گر تطبیقی
var collector = app.Services.GetRequiredService<MetricsCollector>();
var runtimeConfig = app.Services.GetRequiredService<AdaptiveControllerRuntimeConfig>();
collector.TargetTtftMsProvider = () => runtimeConfig.Current.TargetP95TtftMs;
collector.TargetTpotMsProvider = () => runtimeConfig.Current.TargetP95TpotMs;

var hubContext = app.Services.GetRequiredService<IHubContext<MetricsHub>>();
collector.OnSample += sample =>
{
    _ = hubContext.Clients.All.SendAsync("MetricUpdate", sample);
};

var coordinator = app.Services.GetRequiredService<ChatCoordinator>();
var adaptiveTelemetry = app.Services.GetRequiredService<AdaptiveTelemetryStore>();
adaptiveTelemetry.SetRuntimeProviders(
    () => coordinator.GetActiveSequenceCount(),
    () => coordinator.GetQueuedCount(),
    () => coordinator.GetMaxSequences());
collector.ActiveConversationsProvider = () => coordinator.GetActiveConversationCount();
collector.ActiveSequencesProvider = () => coordinator.GetActiveSequenceCount();
collector.MaxSequencesProvider = () => coordinator.GetMaxSequences();
collector.QueuedRequestsProvider = () => coordinator.GetQueuedCount();
collector.KvCacheUsageProvider = () => coordinator.GetKvCacheUsagePercent();

var thresholdService = app.Services.GetRequiredService<IThresholdService>();
collector.OnSample += sample =>
{
    var breaches = thresholdService.Evaluate(sample);
    foreach (var b in breaches)
    {
        _ = hubContext.Clients.All.SendAsync("ThresholdBreach", b);
    }
};

app.Run();