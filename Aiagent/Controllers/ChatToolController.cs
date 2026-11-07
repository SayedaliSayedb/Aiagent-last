using Microsoft.AspNetCore.Mvc;
using System.Text;

namespace Aiagent.Controllers;

[ApiController]
[Route("api/chat/tools")]
public class ChatToolController : ControllerBase
{
    private readonly ILogger<ChatToolController> _logger;
    private readonly string _workspacePath;

    public ChatToolController(ILogger<ChatToolController> logger)
    {
        _logger = logger;
        _workspacePath = Path.Combine(AppContext.BaseDirectory, "Workspace");
        if (!Directory.Exists(_workspacePath))
            Directory.CreateDirectory(_workspacePath);
    }

    [HttpPost("upload")]
    public async Task<IActionResult> Upload([FromForm] List<IFormFile> files)
    {
        if (files == null || files.Count == 0)
            return BadRequest(new { error = "هیچ فایلی ارسال نشد." });

        var extractedText = new StringBuilder();
        var fileNames = new List<string>();

        foreach (var file in files)
        {
            var safeFileName = Path.GetFileName(file.FileName);
            var filePath = Path.Combine(_workspacePath, safeFileName);

            using (var stream = new FileStream(filePath, FileMode.Create))
            {
                await file.CopyToAsync(stream);
            }
            fileNames.Add(safeFileName);

            var extension = Path.GetExtension(safeFileName).ToLowerInvariant();

            // ⬅️ اصلاح: بررسی دقیق‌تر برای فایل‌های متنی (بهبود web.config)
            if (IsTextFile(extension) || safeFileName.Equals("web.config", StringComparison.OrdinalIgnoreCase))
            {
                try
                {
                    // خواندن با کدگذاری UTF8 و مدیریت کاراکترهای خاص
                    var content = await System.IO.File.ReadAllTextAsync(filePath, Encoding.UTF8);
                    if (content.Length > 20000) content = content[..20000] + "\n... (متن طولانی بود و بریده شد)";

                    extractedText.AppendLine($"--- نام فایل: {safeFileName} ---");
                    extractedText.AppendLine(content);
                    extractedText.AppendLine();
                }
                catch (Exception ex)
                {
                    extractedText.AppendLine($"--- فایل: {safeFileName} (خطا در خواندن: {ex.Message}) ---");
                }
            }
            else
            {
                extractedText.AppendLine($"--- فایل: {safeFileName} (فرمت باینری/غیرمتنی - فقط نام ثبت شد) ---");
            }
        }

        return Ok(new { success = true, files = fileNames, extractedText = extractedText.ToString() });
    }

    [HttpGet("list")]
    public IActionResult ListDirectory([FromQuery] string? path = "")
    {
        try
        {
            var safePath = path?.Replace("..", "").TrimStart('/', '\\') ?? "";
            var fullPath = Path.Combine(_workspacePath, safePath);

            if (!Directory.Exists(fullPath))
                return NotFound(new { error = "پوشه یافت نشد." });

            var dirs = Directory.GetDirectories(fullPath).Select(Path.GetFileName).Where(d => d != null).ToList();
            var files = Directory.GetFiles(fullPath).Select(Path.GetFileName).Where(f => f != null).ToList();

            return Ok(new { currentPath = safePath.Replace('\\', '/'), directories = dirs, files = files });
        }
        catch (Exception ex)
        {
            return BadRequest(new { error = ex.Message });
        }
    }

    [HttpGet("read")]
    public async Task<IActionResult> ReadFile([FromQuery] string filePath)
    {
        try
        {
            var safePath = filePath.Replace("..", "").TrimStart('/', '\\');
            var fullPath = Path.Combine(_workspacePath, safePath);

            if (!System.IO.File.Exists(fullPath))
                return NotFound(new { error = "فایل یافت نشد." });

            var ext = Path.GetExtension(fullPath).ToLowerInvariant();
            if (!IsTextFile(ext) && !Path.GetFileName(fullPath).Equals("web.config", StringComparison.OrdinalIgnoreCase))
                return BadRequest(new { error = "فقط فایل‌های متنی قابل خواندن هستند." });

            var content = await System.IO.File.ReadAllTextAsync(fullPath, Encoding.UTF8);
            if (content.Length > 20000) content = content[..20000] + "\n... (متن طولانی بود)";

            return Ok(new { success = true, fileName = Path.GetFileName(fullPath), content });
        }
        catch (Exception ex)
        {
            return BadRequest(new { error = ex.Message });
        }
    }

    private static bool IsTextFile(string ext)
    {
        // ⬅️ اصلاح: اضافه شدن پسوندهای مهم پروژه‌های دات‌نت و متون عمومی
        return ext is ".txt" or ".cs" or ".json" or ".js" or ".html" or ".css" or ".py" or ".md"
            or ".csv" or ".xml" or ".yaml" or ".yml" or ".log" or ".config" or ".csproj"
            or ".sln" or ".sh" or ".bat" or ".sql" or ".php" or ".ts" or ".tsx" or ".jsx";
    }
}