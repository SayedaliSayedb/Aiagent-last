using System.Globalization;
using System.IO.Compression;
using System.Xml.Linq;
using Aiagent.Services.Adaptive.models;

namespace Aiagent.Services.Adaptive;

/// <summary>Creates a minimal standards-compliant XLSX workbook without an additional runtime package.</summary>
public static class AutoTuneExcelExporter
{
    private static readonly XNamespace MainNs = "http://schemas.openxmlformats.org/spreadsheetml/2006/main";
    private static readonly XNamespace RelNs = "http://schemas.openxmlformats.org/officeDocument/2006/relationships";
    private static readonly XNamespace PackageRelNs = "http://schemas.openxmlformats.org/package/2006/relationships";
    private static readonly XNamespace ContentNs = "http://schemas.openxmlformats.org/package/2006/content-types";

    public static byte[] Create(AutoTuneRun run)
    {
        using var output = new MemoryStream();
        using (var archive = new ZipArchive(output, ZipArchiveMode.Create, leaveOpen: true))
        {
            AddXml(archive, "[Content_Types].xml", new XDocument(
                new XElement(ContentNs + "Types",
                    new XElement(ContentNs + "Default", new XAttribute("Extension", "rels"), new XAttribute("ContentType", "application/vnd.openxmlformats-package.relationships+xml")),
                    new XElement(ContentNs + "Default", new XAttribute("Extension", "xml"), new XAttribute("ContentType", "application/xml")),
                    new XElement(ContentNs + "Override", new XAttribute("PartName", "/xl/workbook.xml"), new XAttribute("ContentType", "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml")),
                    new XElement(ContentNs + "Override", new XAttribute("PartName", "/xl/worksheets/sheet1.xml"), new XAttribute("ContentType", "application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml")),
                    new XElement(ContentNs + "Override", new XAttribute("PartName", "/xl/worksheets/sheet2.xml"), new XAttribute("ContentType", "application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml")),
                    new XElement(ContentNs + "Override", new XAttribute("PartName", "/xl/worksheets/sheet3.xml"), new XAttribute("ContentType", "application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml")),
                    new XElement(ContentNs + "Override", new XAttribute("PartName", "/xl/worksheets/sheet4.xml"), new XAttribute("ContentType", "application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"))
                )));

            AddXml(archive, "_rels/.rels", new XDocument(
                new XElement(PackageRelNs + "Relationships",
                    new XElement(PackageRelNs + "Relationship",
                        new XAttribute("Id", "rId1"),
                        new XAttribute("Type", "http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument"),
                        new XAttribute("Target", "xl/workbook.xml")))));

            AddXml(archive, "xl/workbook.xml", new XDocument(
                new XElement(MainNs + "workbook",
                    new XAttribute(XNamespace.Xmlns + "r", RelNs),
                    new XElement(MainNs + "sheets",
                        new XElement(MainNs + "sheet", new XAttribute("name", "Summary"), new XAttribute("sheetId", 1), new XAttribute(RelNs + "id", "rId1")),
                        new XElement(MainNs + "sheet", new XAttribute("name", "Measurements"), new XAttribute("sheetId", 2), new XAttribute(RelNs + "id", "rId2")),
                        new XElement(MainNs + "sheet", new XAttribute("name", "Requests"), new XAttribute("sheetId", 3), new XAttribute(RelNs + "id", "rId3")),
                        new XElement(MainNs + "sheet", new XAttribute("name", "PolicyScores"), new XAttribute("sheetId", 4), new XAttribute(RelNs + "id", "rId4"))))));

            AddXml(archive, "xl/_rels/workbook.xml.rels", new XDocument(
                new XElement(PackageRelNs + "Relationships",
                    new XElement(PackageRelNs + "Relationship", new XAttribute("Id", "rId1"), new XAttribute("Type", "http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet"), new XAttribute("Target", "worksheets/sheet1.xml")),
                    new XElement(PackageRelNs + "Relationship", new XAttribute("Id", "rId2"), new XAttribute("Type", "http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet"), new XAttribute("Target", "worksheets/sheet2.xml")),
                    new XElement(PackageRelNs + "Relationship", new XAttribute("Id", "rId3"), new XAttribute("Type", "http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet"), new XAttribute("Target", "worksheets/sheet3.xml")),
                    new XElement(PackageRelNs + "Relationship", new XAttribute("Id", "rId4"), new XAttribute("Type", "http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet"), new XAttribute("Target", "worksheets/sheet4.xml")))));

            var profile = run.MachineProfile;
            AddSheet(archive, "xl/worksheets/sheet1.xml", new[]
            {
                new object?[] { "Auto Tune Report", run.RunId },
                new object?[] { "Status", run.Status.ToString() },
                new object?[] { "Started UTC", run.StartedAtUtc },
                new object?[] { "Completed UTC", run.CompletedAtUtc },
                new object?[] { "Optimal concurrency", run.OptimalConcurrency },
                new object?[] { "Safe maximum concurrency", run.SafeMaxConcurrency },
                new object?[] { "Recommended policy", run.RecommendedPolicy },
                new object?[] { "Recommendation note", run.RecommendationNote },
                new object?[] { "Derived server TTFT P95 target (ms)", run.DerivedTargetTtftMs },
                new object?[] { "Derived TPOT P95 target (ms)", run.DerivedTargetTpotMs },
                new object?[] { "Target derivation", run.TargetDerivationDescription },
                new object?[] { "RLS model ready", run.RlsModelReady },
                new object?[] { "Machine", profile?.MachineName },
                new object?[] { "OS", profile?.OperatingSystem },
                new object?[] { "Runtime", profile?.Runtime },
                new object?[] { "Architecture", profile?.Architecture },
                new object?[] { "Logical processors", profile?.LogicalProcessors },
                new object?[] { "Processor identifier", profile?.ProcessorIdentifier },
                new object?[] { "Available physical RAM bytes", profile?.AvailableMemoryBytes },
                new object?[] { "Total physical RAM bytes", profile?.TotalPhysicalMemoryBytes },
                new object?[] { "Process working set bytes", profile?.ProcessWorkingSetBytes },
                new object?[] { "Model path", profile?.ModelPath },
                new object?[] { "Model size bytes", profile?.ModelSizeBytes },
                new object?[] { "Context size", profile?.ContextSize },
                new object?[] { "SeqMax", profile?.EngineSequenceLimit },
                new object?[] { "Scheduler limit", profile?.SchedulerConcurrencyLimit },
                new object?[] { "Hard concurrency limit", profile?.HardConcurrencyLimit },
                new object?[] { "CUDA requested", profile?.CudaRequested },
                new object?[] { "GPU name", profile?.Gpu.Name },
                new object?[] { "GPU driver", profile?.Gpu.DriverVersion },
                new object?[] { "GPU memory used MiB", profile?.Gpu.MemoryUsedMiB },
                new object?[] { "GPU memory total MiB", profile?.Gpu.MemoryTotalMiB },
                new object?[] { "GPU utilization percent", profile?.Gpu.UtilizationPercent },
                new object?[] { "GPU temperature C", profile?.Gpu.TemperatureCelsius },
                new object?[] { "GPU power draw W", profile?.Gpu.PowerDrawWatts },
                new object?[] { "GPU power limit W", profile?.Gpu.PowerLimitWatts },
                new object?[] { "Error", run.Error }
            });

            var measurements = run.Measurements;
            var measurementRows = new List<object?[]>
            {
                new object?[] { "Phase", "Policy", "Workload profile", "Concurrency", "Arrival rate req/s", "Avg prompt chars", "P95 prompt chars", "Max prompt chars", "Total", "Completed", "Success", "Failed", "Error rate", "SLO passed", "SLO pass rate", "Goodput req/s", "Throughput req/s", "Output tokens/s", "Client TTFT P50 ms", "Client TTFT P95 ms", "Client TTFT P99 ms", "Server TTFT P95 ms", "TPOT P50 ms", "TPOT P95 ms", "TPOT P99 ms", "E2E P95 ms", "Avg server queue wait ms", "Avg inference TTFT ms", "Avg generator delay ms", "Drain wait ms", "Residual active conversations", "Residual queued requests", "GPU memory ratio", "GPU util %", "GPU temp C", "GPU power W", "Stable", "Stability reason", "Started UTC", "Completed UTC" }
            };
            measurementRows.AddRange(measurements.Select(m => new object?[]
            {
                m.Phase, m.Policy, m.WorkloadProfile, m.Concurrency, m.ArrivalRatePerSecond,
                m.AveragePromptCharacters, m.P95PromptCharacters, m.MaxPromptCharacters,
                m.TotalRequests, m.CompletedRequests, m.SuccessfulRequests, m.FailedRequests,
                m.ErrorRate, m.SloPassedRequests, m.SloPassRate,
                m.GoodputRps, m.ThroughputRps, m.ThroughputTokensPerSecond, m.TtftP50Ms, m.TtftP95Ms,
                m.TtftP99Ms, m.ServerTtftP95Ms, m.TpotP50Ms, m.TpotP95Ms, m.TpotP99Ms, m.E2EP95Ms,
                m.AverageServerQueueWaitMs, m.AverageInferenceTtftMs, m.AverageGeneratorDelayMs,
                m.DrainWaitMs, m.ResidualActiveConversations, m.ResidualQueuedRequests,
                m.GpuMemoryUsedRatio, m.GpuUtilizationPercent, m.GpuTemperatureCelsius, m.GpuPowerDrawWatts,
                m.Stable, m.StabilityReason, m.StartedAtUtc, m.CompletedAtUtc
            }));
            AddSheet(archive, "xl/worksheets/sheet2.xml", measurementRows);

            var requestRows = new List<object?[]>
            {
                new object?[] { "Phase", "Policy", "Concurrency", "Arrival rate", "User index", "Request index", "Scheduled UTC", "Actual dispatch UTC", "Completed UTC", "Success", "Client TTFT ms", "Server TTFT ms", "Server queue wait ms", "Inference TTFT ms", "TPOT ms", "E2E ms", "Generator delay ms", "Output tokens", "Output tokens complete", "Request TPS", "Chunk count", "Error kind", "Error message", "Prompt" }
            };
            foreach (var m in measurements)
            foreach (var r in m.Requests)
                requestRows.Add(new object?[]
                {
                    m.Phase, m.Policy, m.Concurrency, m.ArrivalRatePerSecond, r.UserIndex, r.RequestIndex,
                    r.ScheduledAt, r.SentAt, r.CompletedAt, r.Success, r.TtftMs, r.ServerTtftMs,
                    r.ServerQueueWaitMs, r.InferenceTtftMs, r.TpotMs, r.E2EMs, r.GeneratorDelayMs,
                    r.OutputTokens, r.OutputTokenCountComplete, r.RequestTps, r.ChunkCount,
                    r.ErrorKind, r.ErrorMessage, r.Prompt
                });
            AddSheet(archive, "xl/worksheets/sheet3.xml", requestRows);

            var policyRows = new List<object?[]>
            {
                new object?[] { "Policy", "Composite score", "Average Goodput req/s", "Average SLO pass rate", "Average error rate", "Average client TTFT P95 ms", "Average server TTFT P95 ms", "Average TPOT P95 ms", "Stable runs", "Total runs", "Eligible", "Reason" }
            };
            policyRows.AddRange(run.PolicyScores.Values
                .OrderByDescending(x => x.CompositeScore)
                .Select(x => new object?[]
                {
                    x.Policy, x.CompositeScore, x.AverageGoodputRps, x.AverageSloPassRate,
                    x.AverageErrorRate, x.AverageTtftP95Ms, x.AverageServerTtftP95Ms, x.AverageTpotP95Ms,
                    x.StableRuns, x.TotalRuns, x.Eligible, x.Reason
                }));
            AddSheet(archive, "xl/worksheets/sheet4.xml", policyRows);
        }
        return output.ToArray();
    }

    private static void AddSheet(ZipArchive archive, string path, IReadOnlyList<object?[]> rows)
    {
        var sheetData = new XElement(MainNs + "sheetData");
        for (var rowIndex = 0; rowIndex < rows.Count; rowIndex++)
        {
            var cells = new List<XElement>();
            for (var columnIndex = 0; columnIndex < rows[rowIndex].Length; columnIndex++)
            {
                var value = rows[rowIndex][columnIndex];
                if (value is null) continue;
                var reference = ColumnName(columnIndex + 1) + (rowIndex + 1).ToString(CultureInfo.InvariantCulture);
                XElement cell;
                if (value is string text)
                {
                    cell = new XElement(MainNs + "c", new XAttribute("r", reference), new XAttribute("t", "inlineStr"),
                        new XElement(MainNs + "is", new XElement(MainNs + "t", new XAttribute(XNamespace.Xml + "space", "preserve"), text)));
                }
                else if (value is bool boolean)
                {
                    cell = new XElement(MainNs + "c", new XAttribute("r", reference), new XAttribute("t", "b"),
                        new XElement(MainNs + "v", boolean ? "1" : "0"));
                }
                else if (value is DateTimeOffset dateTimeOffset)
                {
                    cell = InlineCell(reference, dateTimeOffset.ToUniversalTime().ToString("O", CultureInfo.InvariantCulture));
                }
                else if (value is DateTime dateTime)
                {
                    cell = InlineCell(reference, dateTime.ToUniversalTime().ToString("O", CultureInfo.InvariantCulture));
                }
                else if (value is IFormattable formattable)
                {
                    cell = new XElement(MainNs + "c", new XAttribute("r", reference),
                        new XElement(MainNs + "v", formattable.ToString(null, CultureInfo.InvariantCulture)));
                }
                else
                {
                    cell = InlineCell(reference, value.ToString() ?? string.Empty);
                }
                cells.Add(cell);
            }
            sheetData.Add(new XElement(MainNs + "row", new XAttribute("r", rowIndex + 1), cells));
        }
        AddXml(archive, path, new XDocument(new XElement(MainNs + "worksheet", sheetData)));
    }

    private static XElement InlineCell(string reference, string value)
        => new(MainNs + "c", new XAttribute("r", reference), new XAttribute("t", "inlineStr"),
            new XElement(MainNs + "is", new XElement(MainNs + "t", new XAttribute(XNamespace.Xml + "space", "preserve"), value)));

    private static string ColumnName(int column)
    {
        var name = string.Empty;
        while (column > 0)
        {
            column--;
            name = (char)('A' + column % 26) + name;
            column /= 26;
        }
        return name;
    }

    private static void AddXml(ZipArchive archive, string path, XDocument document)
    {
        var entry = archive.CreateEntry(path, CompressionLevel.Optimal);
        using var stream = entry.Open();
        document.Save(stream);
    }
}
