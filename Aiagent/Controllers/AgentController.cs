using Aiagent.Services.Agent;
using Microsoft.AspNetCore.Mvc;
using System.Diagnostics;

namespace Aiagent.Controllers;

[Route("agent")]
public sealed class AgentController : Controller
{
    private readonly IAgentFileSystemService _fs;
    public AgentController(IAgentFileSystemService fs) => _fs = fs;

    [HttpGet("")]
    public IActionResult Index() => View();

    [HttpGet("validate")]
    public IActionResult Validate([FromQuery] string path)
    {
        if (_fs.ValidateBasePath(path, out var error))
            return Ok(new { ok = true, path });
        return BadRequest(new { ok = false, error });
    }

    [HttpGet("tree")]
    public IActionResult GetTree([FromQuery] string path)
    {
        var tree = _fs.GetDirectoryTree(path);
        return Ok(tree);
    }

    [HttpGet("summary")]
    public IActionResult GetSummary([FromQuery] string path)
    {
        var summary = _fs.GetProjectSummary(path);
        return Ok(summary);
    }

    [HttpGet("pick-folder")]
    public IActionResult PickFolder()
    {
        try
        {
            var psi = new ProcessStartInfo
            {
                FileName = "powershell",
                Arguments = "-STA -Command \"Add-Type -AssemblyName System.windows.forms; $f = New-Object System.Windows.Forms.FolderBrowserDialog; $f.Description = 'پوشه پروژه را انتخاب کنید'; if ($f.ShowDialog() -eq 'OK') { Write-Output $f.SelectedPath }\"",
                RedirectStandardOutput = true,
                UseShellExecute = false,
                CreateNoWindow = true
            };
            using var process = Process.Start(psi);
            var output = process?.StandardOutput.ReadToEnd().Trim();
            process?.WaitForExit();

            if (!string.IsNullOrEmpty(output) && System.IO.Directory.Exists(output))
                return Ok(new { path = output });

            return BadRequest("لغو شد.");
        }
        catch (Exception ex)
        {
            return StatusCode(500, new { error = ex.Message });
        }
    }
}