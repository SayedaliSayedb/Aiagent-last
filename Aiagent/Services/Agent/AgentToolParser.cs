using System.Text.RegularExpressions;

namespace Aiagent.Services.Agent;

public class AgentToolCall
{
    public string Type { get; set; } = "";
    public string Path { get; set; } = "";
    public string Content { get; set; } = "";
    public string Command { get; set; } = "";
}

public static class AgentToolParser
{
    // [^"]* یعنی حتی رشته خالی هم قابل قبول است
    private static readonly Regex ReadRegex = new(@"<read_file\s+path=""([^""]*)""\s*/>", RegexOptions.IgnoreCase);
    private static readonly Regex ListRegex = new(@"<list_dir\s+path=""([^""]*)""\s*/>", RegexOptions.IgnoreCase);
    private static readonly Regex DeleteRegex = new(@"<delete_path\s+path=""([^""]*)""\s*/>", RegexOptions.IgnoreCase);
    private static readonly Regex CmdRegex = new(@"<run_cmd\s+command=""([^""]*)""\s*/>", RegexOptions.IgnoreCase);
    private static readonly Regex WriteRegex = new(@"<write_file\s+path=""([^""]+)""\s*>(.*?)</write_file>",
        RegexOptions.Singleline | RegexOptions.IgnoreCase);

    public static (string TextBefore, AgentToolCall? Tool) Parse(string fullText)
    {
        var cleanText = Regex.Replace(fullText, @"```(?:xml)?", "", RegexOptions.IgnoreCase).Trim();

        var readMatch = ReadRegex.Match(cleanText);
        if (readMatch.Success)
            return (cleanText[..readMatch.Index].Trim(),
                new AgentToolCall { Type = "read_file", Path = readMatch.Groups[1].Value });

        var listMatch = ListRegex.Match(cleanText);
        if (listMatch.Success)
            return (cleanText[..listMatch.Index].Trim(),
                new AgentToolCall { Type = "list_dir", Path = listMatch.Groups[1].Value });

        var delMatch = DeleteRegex.Match(cleanText);
        if (delMatch.Success)
            return (cleanText[..delMatch.Index].Trim(),
                new AgentToolCall { Type = "delete_path", Path = delMatch.Groups[1].Value });

        var cmdMatch = CmdRegex.Match(cleanText);
        if (cmdMatch.Success)
            return (cleanText[..cmdMatch.Index].Trim(),
                new AgentToolCall { Type = "run_cmd", Command = cmdMatch.Groups[1].Value });

        var writeMatch = WriteRegex.Match(cleanText);
        if (writeMatch.Success)
            return (cleanText[..writeMatch.Index].Trim(),
                new AgentToolCall
                {
                    Type = "write_file",
                    Path = writeMatch.Groups[1].Value,
                    Content = writeMatch.Groups[2].Value
                });

        return (cleanText, null);
    }
}