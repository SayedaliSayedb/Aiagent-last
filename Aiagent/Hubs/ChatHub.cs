using Aiagent.Models;
using Aiagent.Services;
using Microsoft.AspNetCore.SignalR;
using System.Diagnostics;
using System.Collections.Concurrent;

namespace Aiagent.Hubs;

public class ChatHub : Hub
{
    private readonly ChatCoordinator _coordinator;
    private readonly ILogger<ChatHub> _logger;
    private static readonly ConcurrentDictionary<string, SemaphoreSlim> ConnectionLocks = new();

    public ChatHub(ChatCoordinator coordinator, ILogger<ChatHub> logger)
    {
        _coordinator = coordinator;
        _logger = logger;
    }

    public Task SendMessage(string userMessage) => SendMessageCore(userMessage, null, false);

    // نقطه ورود اختصاصی بنچمارک برای اینکه system prompt تنظیم‌شده در تست واقعاً اعمال شود.
    public Task SendMessageWithSystemPrompt(string userMessage, string? systemPrompt)
        => SendMessageCore(userMessage, systemPrompt, true);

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

            // ✅ تشخیص پیام اول از پیام بعدی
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

            // ✅ خواندن توکن‌ها از کانال
            // ✅ خواندن توکن‌ها از کانال
            try
            {
                await foreach (var token in state.TokenChannel.Reader.ReadAllAsync(Context.ConnectionAborted))
                {
                    if (Context.ConnectionAborted.IsCancellationRequested) break;
                    await Clients.Caller.SendAsync("ReceiveBotChunk", token, Context.ConnectionAborted);
                    if (sendTokenProgress)
                    {
                        // شمارش افزایشی برای ثبت حداقلِ توکن‌های تولیدشده در درخواست‌های timeout/قطع‌شده.
                        await Clients.Caller.SendAsync(
                            "ReceiveOutputTokenCount", state.OutputTokenCount, Context.ConnectionAborted);
                    }
                }
            }
            catch (OperationCanceledException) { }

            // ⬅️ [SCHEDULING] اگر درخواست رد شده بود، پیام خطا ارسال کن
            if (!Context.ConnectionAborted.IsCancellationRequested)
            {
                // متریک تولید را از خود state سمت سرور می‌فرستیم؛ تعداد chunk معیار تعداد توکن نیست.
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

                // پاک‌سازی state رد‌شده تا نوبت بعدی مشکل ایجاد نکند
                _coordinator.RemoveConversation(connectionId);
                return;
            }

            // Each benchmark request is independent but the virtual user keeps its
            // SignalR connection open. Remove only the just-finished conversation.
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

        // Include the server-side error in the same completion event to avoid a
        // race between SignalR ReceiveError and StreamComplete handlers.
        var firstTimestamp = state.FirstTokenTimestamp;
        var lastTimestamp = state.LastTokenTimestamp;
        var promptTimestamp = state.PromptSubmittedTimestamp;
        var monotonicGenerationMs = outputTokens > 1 && firstTimestamp.HasValue && lastTimestamp.HasValue
            ? Math.Max(0, Stopwatch.GetElapsedTime(firstTimestamp.Value, lastTimestamp.Value).TotalMilliseconds)
            : 0;
        var monotonicTtftMs = firstTimestamp.HasValue && promptTimestamp.HasValue
            ? Math.Max(0, Stopwatch.GetElapsedTime(promptTimestamp.Value, firstTimestamp.Value).TotalMilliseconds)
            : 0;
        var monotonicTpotMs = outputTokens > 1 && monotonicGenerationMs > 0
            ? monotonicGenerationMs / (outputTokens - 1)
            : 0;

        return new StreamCompletionInfo
        {
            OutputTokens = outputTokens,
            ErrorMessage = state.ErrorMessage,
            ServerTtftMs = monotonicTtftMs > 0 ? monotonicTtftMs : ttftMs,
            GenerationDurationMs = monotonicGenerationMs > 0 ? monotonicGenerationMs : generationMs,
            TpotMs = monotonicTpotMs > 0 ? monotonicTpotMs : tpotMs,
            CompletedAt = DateTimeOffset.UtcNow
        };
    }

    public override async Task OnDisconnectedAsync(Exception? exception)
    {
        _coordinator.RemoveConversation(Context.ConnectionId);
        // Do not dispose a gate that may still be held by an in-flight SendMessageCore;
        // removing it from the dictionary lets it be collected after the handler exits.
        ConnectionLocks.TryRemove(Context.ConnectionId, out _);
        await base.OnDisconnectedAsync(exception);
    }
}