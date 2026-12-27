using Aiagent.Models;
using Aiagent.Services;
using Aiagent.Services.Agent;
using Microsoft.AspNetCore.SignalR;
using System.Diagnostics;
using System.Text;
using System.Collections.Concurrent;

namespace Aiagent.Hubs;

public class ChatHub : Hub
{
    private readonly ChatCoordinator _coordinator;
    private readonly ILogger<ChatHub> _logger;
    private readonly IAgentFileSystemService _fileSystem;
    private static readonly ConcurrentDictionary<string, SemaphoreSlim> ConnectionLocks = new();

    public ChatHub(
        ChatCoordinator coordinator,
        ILogger<ChatHub> logger,
        IAgentFileSystemService fileSystem)
    {
        _coordinator = coordinator;
        _logger = logger;
        _fileSystem = fileSystem;
    }

    public Task SendMessage(string userMessage) => SendMessageCore(userMessage, null, false);
    public Task SendMessageWithSystemPrompt(string userMessage, string? systemPrompt)=> SendMessageCore(userMessage, systemPrompt, true);

    private async Task SendMessageCore(string userMessage, string? systemPrompt, bool sendTokenProgress)
    {
        if (string.IsNullOrWhiteSpace(userMessage))
        {
            await Clients.Caller.SendAsync("ReceiveError", "پیام نمی‌تواند خالی باشد.");
            return;
        }

        userMessage = userMessage.Trim();
        var connectionId = Context.ConnectionId;

        var gate = ConnectionLocks.GetOrAdd(connectionId, _ => new SemaphoreSlim(1, 1));
        await gate.WaitAsync(Context.ConnectionAborted);

        try
        {
            _logger.LogInformation("پیام از {ConnectionId}: {Message}", connectionId, userMessage);
            await Clients.Caller.SendAsync("ReceiveUserMessage", userMessage, Context.ConnectionAborted);

            ConversationState? state;

            if (_coordinator.HasConversation(connectionId))
            {
                await _coordinator.SubmitFollowUpAsync(
                    connectionId, userMessage, Context.ConnectionAborted);
                state = _coordinator.GetConversation(connectionId);
            }
            else
            {
                state = await _coordinator.SubmitPromptAsync(
                    connectionId, userMessage, systemPrompt, Context.ConnectionAborted);
            }

            if (state == null)
            {
                await Clients.Caller.SendAsync("ReceiveError", "مکالمه یافت نشد.");
                return;
            }

            try
            {
                await foreach (var token in state.TokenChannel.Reader.ReadAllAsync(Context.ConnectionAborted))
                {
                    if (Context.ConnectionAborted.IsCancellationRequested) break;
                    await Clients.Caller.SendAsync("ReceiveBotChunk", token, Context.ConnectionAborted);
                    if (sendTokenProgress)
                    {
                        await Clients.Caller.SendAsync(
                            "ReceiveOutputTokenCount", state.OutputTokenCount, Context.ConnectionAborted);
                    }
                }
            }
            catch (OperationCanceledException) { }

            if (!Context.ConnectionAborted.IsCancellationRequested)
            {
                var completion = CreateCompletionInfo(state);
                await Clients.Caller.SendAsync("StreamComplete", completion, Context.ConnectionAborted);
            }

            if (!string.IsNullOrEmpty(state.ErrorMessage))
            {
                if (!Context.ConnectionAborted.IsCancellationRequested)
                {
                    try
                    {
                        await Clients.Caller.SendAsync(
                            "ReceiveError", state.ErrorMessage, Context.ConnectionAborted);
                    }
                    catch { }
                }

                _coordinator.RemoveConversation(connectionId);
                return;
            }

            if (sendTokenProgress)
                _coordinator.RemoveConversation(connectionId);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "خطا در {ConnectionId}", connectionId);
            if (!Context.ConnectionAborted.IsCancellationRequested)
            {
                try
                {
                    await Clients.Caller.SendAsync(
                        "ReceiveError", $"خطا: {ex.Message}", Context.ConnectionAborted);
                }
                catch { }
            }
        }
        finally
        {
            gate.Release();
        }
    }
    public async Task SendAgentMessage(string basePath, string userMessage)
    {
        var connectionId = Context.ConnectionId;
        if (!_fileSystem.ValidateBasePath(basePath, out var pathError))
        {
            await Clients.Caller.SendAsync("ReceiveBotChunk",
                $"❌ **مسیر پروژه معتبر نیست:** {pathError}\n\nلطفاً مسیر را اصلاح کنید.",
                Context.ConnectionAborted);
            await Clients.Caller.SendAsync("StreamComplete", new { }, Context.ConnectionAborted);
            return;
        }
        var summary = _fileSystem.GetProjectSummary(basePath);
        var summaryJson = System.Text.Json.JsonSerializer.Serialize(summary,
            new System.Text.Json.JsonSerializerOptions
            {
                WriteIndented = true,
                Encoder = System.Text.Encodings.Web.JavaScriptEncoder.UnsafeRelaxedJsonEscaping
            });
        var sb = new StringBuilder();
        sb.AppendLine("شما یک دستیار برنامه‌نویسی هستید که همیشه و فقط به زبان فارسی پاسخ می‌دهید.");
        sb.AppendLine();
        sb.AppendLine($"مسیر پایه پروژه: {basePath}");
        sb.AppendLine();
        sb.AppendLine("خلاصه‌ی خودکار پروژه:");
        sb.AppendLine(summaryJson);
        sb.AppendLine();
        sb.AppendLine("=== قوانین غیرقابل نقض ===");
        sb.AppendLine("1) همیشه فقط فارسی پاسخ دهید.");
        sb.AppendLine("2) فقط مسیرهای نسبی مجاز است (نه C:\\...).");
        sb.AppendLine("3) هرگز write_file را بدون درخواست صریح کاربر اجرا نکنید.");
        sb.AppendLine("4) write_file فقط با پسوند فایل (مثل .txt، .cs، .json).");
        sb.AppendLine("5) دستورات XML را در بلاک کد مارک‌داون قرار ندهید.");
        sb.AppendLine();
        sb.AppendLine("=== قوانین جلوگیری از حلقه (بسیار مهم) ===");
        sb.AppendLine("• بعد از اجرای موفق write_file، فایل را دوباره نخوانید. پیام «✅ فایل ذخیره شد» کافی است. بلافاصله به کاربر گزارش بدهید و تمام کنید.");
        sb.AppendLine("• اگر read_file محتوای مورد انتظار را برگرداند، دیگر بارها نخوانید. همان یک بار کافی است.");
        sb.AppendLine("• اگر ابزار شما خطا نداد، کار شما تمام است. استدلال نکنید که «شاید مشکل داشته باشد».");
        sb.AppendLine("• هرگز یک ابزار را با همان پارامترها دو بار پشت سر هم اجرا نکنید.");
        sb.AppendLine();
        sb.AppendLine("=== قوانین محتوای کامل (بسیار مهم) ===");
        sb.AppendLine("• هرگز متن را با «...» یا «(ادامه داستان)» یا «(بقیه محتوا)» کوتاه نکنید.");
        sb.AppendLine("• اگر از شما خواسته شد داستان/مقاله/توضیح بنویسید، حداقل ۳ پاراگراف کامل بنویسید.");
        sb.AppendLine("• محتوای کامل و قابل استفاده تولید کنید، نه خلاصه یا پیش‌نویس.");
        sb.AppendLine();
        sb.AppendLine("=== ابزارها ===");
        sb.AppendLine("- خواندن فایل: <read_file path=\"relative/path.txt\" />");
        sb.AppendLine("- نوشتن فایل: <write_file path=\"relative/path.txt\">متن کامل</write_file>");
        sb.AppendLine("- لیست پوشه: <list_dir path=\".\" />");
        sb.AppendLine("- حذف: <delete_path path=\"relative/path\" />");
        sb.AppendLine("- CMD: <run_cmd command=\"dir\" />");
        sb.AppendLine();
        sb.AppendLine("پس از هر ابزار، نتیجه در <system_result> به شما داده می‌شود. بر اساس آن ادامه دهید.");
        sb.AppendLine();
        sb.AppendLine("=== نحوه‌ی پایان کار ===");
        sb.AppendLine("وقتی کار تمام شد (مثلاً بعد از write_file موفق یا بعد از ارائه پاسخ نهایی)، هیچ ابزار دیگری صدا نزنید و یک جمع‌بندی کوتاه برای کاربر بنویسید. سیستم خودش تشخیص می‌دهد که پاسخ شما دیگر ابزار لازم ندارد و مکالمه را می‌بندد.");

        var systemPrompt = sb.ToString();

        if (_coordinator.HasConversation(connectionId)) _coordinator.RemoveConversation(connectionId);

        var state = await _coordinator.SubmitPromptAsync(
            connectionId, userMessage, systemPrompt, Context.ConnectionAborted);

        var toolCallHistory = new List<string>();
        const int maxIterations = 4;

        try
        {
            for (int i = 0; i < maxIterations; i++)
            {
                if (state == null) break;
                var responseBuilder = new StringBuilder();
                await foreach (var token in state.TokenChannel.Reader.ReadAllAsync(Context.ConnectionAborted))
                    responseBuilder.Append(token);

                var fullResponse = responseBuilder.ToString();
                var (textBefore, toolCall) = AgentToolParser.Parse(fullResponse);
                if (toolCall == null)
                {
                    if (!string.IsNullOrWhiteSpace(textBefore))
                        await Clients.Caller.SendAsync("ReceiveBotChunk", textBefore, Context.ConnectionAborted);
                    break;
                }
                var signature = $"{toolCall.Type}|{toolCall.Path}|{toolCall.Command}";
                var repeats = toolCallHistory.Count(x => x == signature);
                if (repeats >= 1)
                {
                    await Clients.Caller.SendAsync("ReceiveBotChunk",
                        $"\n\n⚠️ تشخیص حلقه: ابزار «{toolCall.Type}» با همان پارامترها قبلاً اجرا شد. برای جلوگیری از تکرار، متوقف می‌کنم.\n",
                        Context.ConnectionAborted);
                    break;
                }
                toolCallHistory.Add(signature);
                if (!string.IsNullOrWhiteSpace(textBefore))
                    await Clients.Caller.SendAsync("ReceiveBotChunk", textBefore + "\n\n", Context.ConnectionAborted);
                var safePath = System.Net.WebUtility.HtmlEncode(
                    string.IsNullOrEmpty(toolCall.Path) ? "." : toolCall.Path);
                var safeCommand = System.Net.WebUtility.HtmlEncode(toolCall.Command ?? "");

                string uiMessage = toolCall.Type switch
                {
                    "read_file" => $"📖 در حال خواندن: <code>{safePath}</code>\n\n",
                    "write_file" => $"💾 در حال ذخیره در: <code>{safePath}</code>\n\n",
                    "list_dir" => $"📂 بررسی پوشه: <code>{safePath}</code>\n\n",
                    "delete_path" => $"🗑️ حذف: <code>{safePath}</code>\n\n",
                    "run_cmd" => $"💻 اجرای: <code>{safeCommand}</code>\n\n",
                    _ => "⚙️ اجرا...\n\n"
                };
                await Clients.Caller.SendAsync("ReceiveBotChunk", uiMessage, Context.ConnectionAborted);
                string toolResult;
                try
                {
                    toolResult = toolCall.Type switch
                    {
                        "read_file" => _fileSystem.ReadFile(basePath, toolCall.Path),
                        "list_dir" => _fileSystem.ListDir(basePath, toolCall.Path),
                        "write_file" => SaveAndReport(basePath, toolCall.Path, toolCall.Content),
                        "delete_path" => DeleteAndReport(basePath, toolCall.Path),
                        "run_cmd" => _fileSystem.RunCommand(basePath, toolCall.Command),
                        _ => "Unknown tool."
                    };
                }
                catch (Exception ex)
                {
                    toolResult = $"[ERROR] {ex.Message}";
                }
                var preview = toolResult.Length > 300 ? toolResult.Substring(0, 300) + "..." : toolResult;
                var safePreview = System.Net.WebUtility.HtmlEncode(preview);
                await Clients.Caller.SendAsync("ReceiveBotChunk",
                    $"<details style='margin:4px 0;font-size:11px;color:#64748b;'>" +
                    $"<summary>نتیجه ابزار</summary>" +
                    $"<pre style='background:#f1f5f9;padding:8px;border-radius:4px;direction:ltr;text-align:left;max-height:150px;overflow:auto;'>{safePreview}</pre>" +
                    $"</details>\n\n",
                    Context.ConnectionAborted);
                var followUpMessage = toolResult.StartsWith("✅") && toolCall.Type == "write_file"
                    ? $"\n<system_result>\n{toolResult}\n</system_result>\nنتیجه: موفق. فایل را نخوانید. یک جمع‌بندی کوتاه برای کاربر بنویسید و کار را تمام کنید."
                    : $"\n<system_result>\n{toolResult}\n</system_result>\nبر اساس نتیجه بالا ادامه بده. اگر خطا رخ داد و راه‌حلی نداشتی، به کاربر اطلاع بده. اگر کار تمام است، جمع‌بندی کوتاه بنویس و تمام کن.";

                await _coordinator.SubmitFollowUpAsync(connectionId, followUpMessage, Context.ConnectionAborted);
                state = _coordinator.GetConversation(connectionId);
            }

            await Clients.Caller.SendAsync("StreamComplete", new { }, Context.ConnectionAborted);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "خطا در SendAgentMessage برای {ConnectionId}", connectionId);
            try
            {
                await Clients.Caller.SendAsync("ReceiveBotChunk",
                    $"\n\n❌ **خطای سرور:** {ex.Message}",
                    Context.ConnectionAborted);
                await Clients.Caller.SendAsync("StreamComplete", new { }, Context.ConnectionAborted);
            }
            catch { }
        }
        finally
        {
            _coordinator.RemoveConversation(connectionId);
        }
    }

    private string SaveAndReport(string basePath, string path, string content)
    {
        _fileSystem.WriteFile(basePath, path, content);
        return $"✅ فایل «{path}» با موفقیت ذخیره شد.";
    }

    private string DeleteAndReport(string basePath, string path)
    {
        _fileSystem.DeletePath(basePath, path);
        return $"✅ «{path}» حذف شد.";
    }
    private static StreamCompletionInfo CreateCompletionInfo(ConversationState state)
    {
        var outputTokens = Math.Max(0, state.OutputTokenCount);
        var first = state.FirstTokenAt;
        var last = state.LastTokenAt;
        var generationMs = outputTokens > 1 && first.HasValue && last.HasValue
            ? Math.Max(0, (last.Value - first.Value).TotalMilliseconds)
            : 0;
        var tpotMs = outputTokens > 1 && generationMs > 0
            ? generationMs / (outputTokens - 1)
            : 0;
        var ttftMs = first.HasValue && state.PromptSubmittedAt.HasValue
            ? Math.Max(0, (first.Value - state.PromptSubmittedAt.Value).TotalMilliseconds)
            : 0;

        var firstTimestamp = state.FirstTokenTimestamp;
        var lastTimestamp = state.LastTokenTimestamp;
        var promptTimestamp = state.PromptSubmittedTimestamp;

        var monotonicGenerationMs = outputTokens > 1 && firstTimestamp.HasValue && lastTimestamp.HasValue
            ? Math.Max(0, Stopwatch.GetElapsedTime(firstTimestamp.Value, lastTimestamp.Value).TotalMilliseconds)
            : 0;
        var monotonicTtftMs = firstTimestamp.HasValue && promptTimestamp.HasValue
            ? Math.Max(0, Stopwatch.GetElapsedTime(promptTimestamp.Value, firstTimestamp.Value).TotalMilliseconds)
            : 0;
        var monotonicQueueWaitMs = state.AdmittedTimestamp.HasValue && promptTimestamp.HasValue
            ? Math.Max(0, Stopwatch.GetElapsedTime(promptTimestamp.Value, state.AdmittedTimestamp.Value).TotalMilliseconds)
            : 0;
        var monotonicInferenceTtftMs = firstTimestamp.HasValue && state.AdmittedTimestamp.HasValue
            ? Math.Max(0, Stopwatch.GetElapsedTime(state.AdmittedTimestamp.Value, firstTimestamp.Value).TotalMilliseconds)
            : 0;
        var monotonicTpotMs = outputTokens > 1 && monotonicGenerationMs > 0
            ? monotonicGenerationMs / (outputTokens - 1)
            : 0;

        return new StreamCompletionInfo
        {
            OutputTokens = outputTokens,
            ErrorMessage = state.ErrorMessage,
            ServerTtftMs = monotonicTtftMs > 0 ? monotonicTtftMs : ttftMs,
            QueueWaitMs = monotonicQueueWaitMs,
            InferenceTtftMs = monotonicInferenceTtftMs,
            GenerationDurationMs = monotonicGenerationMs > 0 ? monotonicGenerationMs : generationMs,
            TpotMs = monotonicTpotMs > 0 ? monotonicTpotMs : tpotMs,
            CompletedAt = DateTimeOffset.UtcNow
        };
    }

    public override async Task OnDisconnectedAsync(Exception? exception)
    {
        await Task.Run(() => _coordinator.RemoveConversation(Context.ConnectionId));
        ConnectionLocks.TryRemove(Context.ConnectionId, out _);
        await base.OnDisconnectedAsync(exception);
    }
}