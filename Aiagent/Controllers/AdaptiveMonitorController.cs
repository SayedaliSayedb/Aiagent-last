using Microsoft.AspNetCore.Mvc;

namespace Aiagent.Controllers;

[Route("adaptive")]
public sealed class AdaptiveMonitorController : Controller
{
    [HttpGet("")]
    public IActionResult Index() => View();
}