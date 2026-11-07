using System.Diagnostics;
using System.Text;
using System.Text.Json;

namespace Aiagent.Services.Agent;

public interface IAgentFileSystemService
{
    bool ValidateBasePath(string basePath, out string error);
    string ReadFile(string basePath, string relativePath);
    void WriteFile(string basePath, string relativePath, string content);
    void DeletePath(string basePath, string relativePath);
    string ListDir(string basePath, string relativePath);
    string RunCommand(string basePath, string command);
    object GetDirectoryTree(string basePath);
    object GetProjectSummary(string basePath);
}

public class AgentFileSystemService : IAgentFileSystemService
{
    public bool ValidateBasePath(string basePath, out string error)
    {
        if (string.IsNullOrWhiteSpace(basePath))
        {
            error = "مسیر پایه خالی است.";
            return false;
        }

        try
        {
            var normalized = basePath.Trim().TrimEnd('\\', '/');
            if (!Directory.Exists(normalized))
            {
                error = $"پوشه «{normalized}» روی این سیستم وجود ندارد. لطفاً از دکمه انتخاب پوشه استفاده کنید.";
                return false;
            }

            try
            {
                _ = Directory.GetFileSystemEntries(normalized);
            }
            catch (UnauthorizedAccessException)
            {
                error = $"برنامه اجازه خواندن پوشه «{normalized}» را ندارد. برنامه را با دسترسی Administrator اجرا کنید.";
                return false;
            }

            error = string.Empty;
            return true;
        }
        catch (Exception ex)
        {
            error = $"خطا در بررسی مسیر: {ex.Message}";
            return false;
        }
    }

    private string GetSafePath(string basePath, string relativePath)
    {
        if (!ValidateBasePath(basePath, out var err))
            throw new DirectoryNotFoundException(err);

        relativePath = (relativePath ?? "").Trim();
        // نرمال‌سازی جداکننده‌ها (در بعضی مدل‌ها `\\` یا `/` می‌آید)
        relativePath = relativePath.Replace("\\\\", "\\").Replace('/', '\\');

        // اگر مدل مسیر مطلق داده، آن را نسبت به پوشه پایه در نظر بگیر (به جای اینکه کلاً مسیر عوض شود)
        if (Path.IsPathRooted(relativePath))
        {
            throw new UnauthorizedAccessException(
                "مسیر مطلق مجاز نیست. لطفاً فقط مسیرهای نسبی (نسبت به پوشه پایه) را استفاده کنید.");
        }

        if (string.IsNullOrWhiteSpace(relativePath) || relativePath == ".") relativePath = "";

        var root = Path.GetFullPath(basePath.TrimEnd('\\', '/'));
        var fullPath = Path.GetFullPath(Path.Combine(root, relativePath));

        if (!fullPath.Equals(root, StringComparison.OrdinalIgnoreCase) &&
            !fullPath.StartsWith(root + Path.DirectorySeparatorChar, StringComparison.OrdinalIgnoreCase))
        {
            throw new UnauthorizedAccessException(
                $"دسترسی به «{relativePath}» مجاز نیست چون خارج از پوشه پایه است.");
        }

        return fullPath;
    }

    public string ReadFile(string basePath, string relativePath)
    {
        try
        {
            var path = GetSafePath(basePath, relativePath);
            if (!File.Exists(path))
                return $"[ERROR] فایل «{relativePath}» وجود ندارد.";
            if (new FileInfo(path).Length > 512 * 1024)
                return $"[ERROR] فایل بزرگ‌تر از 512KB است و قابل خواندن نیست.";
            return File.ReadAllText(path);
        }
        catch (Exception ex)
        {
            return $"[ERROR] {ex.Message}";
        }
    }

    public void WriteFile(string basePath, string relativePath, string content)
    {
        // محافظت: اگر مسیر پسوند ندارد، اجازه نوشتن نده (جلوگیری از فایل‌های ناخواسته)
        var fileName = Path.GetFileName(relativePath);
        if (string.IsNullOrWhiteSpace(fileName) || !fileName.Contains('.'))
            throw new InvalidOperationException(
                $"امکان نوشتن فایل بدون پسوند («{relativePath}») وجود ندارد. لطفاً مسیر کامل با پسوند را وارد کنید.");

        var path = GetSafePath(basePath, relativePath);
        var dir = Path.GetDirectoryName(path);
        if (!string.IsNullOrEmpty(dir) && !Directory.Exists(dir))
            Directory.CreateDirectory(dir);

        File.WriteAllText(path, content ?? string.Empty);
    }

    public void DeletePath(string basePath, string relativePath)
    {
        var path = GetSafePath(basePath, relativePath);
        if (File.Exists(path)) File.Delete(path);
        else if (Directory.Exists(path)) Directory.Delete(path, true);
    }

    public string ListDir(string basePath, string relativePath)
    {
        try
        {
            var path = GetSafePath(basePath, relativePath);
            if (!Directory.Exists(path))
                return $"[ERROR] پوشه «{relativePath}» وجود ندارد.";

            var sb = new StringBuilder();
            BuildTree(new DirectoryInfo(path), sb, "", 3); // حداکثر 3 سطح عمق
            return sb.ToString();
        }
        catch (Exception ex)
        {
            return $"[ERROR] {ex.Message}";
        }
    }

    private void BuildTree(DirectoryInfo dir, StringBuilder sb, string indent, int maxDepth)
    {
        if (maxDepth < 0) return;

        try
        {
            foreach (var subDir in dir.GetDirectories())
            {
                sb.AppendLine($"{indent}[DIR] {subDir.Name}/");
                BuildTree(subDir, sb, indent + "  ", maxDepth - 1);
            }
            foreach (var file in dir.GetFiles())
            {
                sb.AppendLine($"{indent}[FILE] {file.Name} ({file.Length} bytes)");
            }
        }
        catch (UnauthorizedAccessException)
        {
            sb.AppendLine($"{indent}[ACCESS DENIED]");
        }
    }

    public string RunCommand(string basePath, string command)
    {
        try
        {
            if (!ValidateBasePath(basePath, out var err)) return $"[ERROR] {err}";

            var psi = new ProcessStartInfo
            {
                FileName = "cmd.exe",
                Arguments = $"/c {command}",
                WorkingDirectory = basePath,
                RedirectStandardOutput = true,
                RedirectStandardError = true,
                UseShellExecute = false,
                CreateNoWindow = true,
                StandardOutputEncoding = Encoding.UTF8,
                StandardErrorEncoding = Encoding.UTF8
            };
            using var process = Process.Start(psi);
            if (process == null) return "[ERROR] اجرای دستور ناموفق بود.";
            var output = process.StandardOutput.ReadToEnd();
            var error = process.StandardError.ReadToEnd();
            process.WaitForExit(10000);
            var combined = string.IsNullOrEmpty(error) ? output : $"STDOUT:\n{output}\nSTDERR:\n{error}";
            if (combined.Length > 8000) combined = combined.Substring(0, 8000) + "\n...[truncated]";
            return combined;
        }
        catch (Exception ex)
        {
            return $"[ERROR] {ex.Message}";
        }
    }

    public object GetDirectoryTree(string basePath)
    {
        if (!ValidateBasePath(basePath, out var err))
            return new { error = err };

        var root = new DirectoryInfo(basePath.TrimEnd('\\', '/'));
        return BuildJsonTree(root, "");
    }

    public object GetProjectSummary(string basePath)
    {
        if (!ValidateBasePath(basePath, out var err))
            return new { error = err };

        var root = new DirectoryInfo(basePath.TrimEnd('\\', '/'));
        var extCounts = new Dictionary<string, int>(StringComparer.OrdinalIgnoreCase);
        long totalSize = 0;
        int totalFiles = 0;

        void Walk(DirectoryInfo d)
        {
            try
            {
                foreach (var f in d.GetFiles())
                {
                    totalFiles++;
                    totalSize += f.Length;
                    var ext = f.Extension.ToLowerInvariant();
                    if (string.IsNullOrEmpty(ext)) ext = "(no ext)";
                    extCounts[ext] = extCounts.GetValueOrDefault(ext) + 1;
                }
                foreach (var sd in d.GetDirectories())
                    Walk(sd);
            }
            catch (UnauthorizedAccessException) { }
        }
        Walk(root);

        return new
        {
            rootName = root.Name,
            rootPath = root.FullName,
            totalFiles,
            totalSizeBytes = totalSize,
            totalSizeReadable = $"{totalSize / 1024.0 / 1024.0:F1} MB",
            fileTypes = extCounts.OrderByDescending(kv => kv.Value).Take(10).ToDictionary(kv => kv.Key, kv => kv.Value)
        };
    }

    private object BuildJsonTree(DirectoryInfo dir, string relativePath)
    {
        var children = new List<object>();
        try
        {
            foreach (var d in dir.GetDirectories().OrderBy(d => d.Name))
                children.Add(BuildJsonTree(d, relativePath + "/" + d.Name));

            foreach (var f in dir.GetFiles().OrderBy(f => f.Name))
                children.Add(new
                {
                    name = f.Name,
                    path = relativePath + "/" + f.Name,
                    isDirectory = false,
                    size = f.Length,
                    children = new List<object>()
                });
        }
        catch (UnauthorizedAccessException) { }

        return new
        {
            name = dir.Name,
            path = relativePath,
            isDirectory = true,
            size = (long?)null,
            children
        };
    }
}