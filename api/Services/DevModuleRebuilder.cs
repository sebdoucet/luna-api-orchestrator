using System.Diagnostics;
using System.Text.RegularExpressions;
using Luna.NetCore.Observability;
using Luna.NetCore.Results;
using LunaApiOrchestrator.Bus;
using LunaApiOrchestrator.Models;
using Microsoft.Extensions.Options;

namespace LunaApiOrchestrator.Services;

/// <summary>
/// Dev-mode module rebuilder that invokes <c>scripts/stage-runtime.mjs --only &lt;moduleId&gt;</c>
/// and streams compiler/staging output directly into <see cref="ModuleLogStore"/> so Settings UI
/// displays live rebuild logs.
/// </summary>
public sealed partial class DevModuleRebuilder(
    IOptions<OrchestratorHostOptions> options,
    IHostEnvironment env,
    ModuleLogStore logStore,
    ILogger<DevModuleRebuilder> logger) : IModuleRebuilder
{
    [GeneratedRegex("^[a-z0-9][a-z0-9-]{0,63}$", RegexOptions.IgnoreCase)]
    private static partial Regex SafeModuleIdRegex();

    public bool IsAvailable => ResolveStageScriptPath() is not null;

    public async Task<LunaResult> RebuildAsync(string moduleId, string runtimeRoot, CancellationToken ct = default)
    {
        if (!SafeModuleIdRegex().IsMatch(moduleId))
        {
            return LunaError.Validation($"Invalid module id '{moduleId}'.");
        }

        var scriptPath = ResolveStageScriptPath(runtimeRoot);
        if (scriptPath is null)
        {
            return LunaError.Validation("Dev module rebuild is only available in local development mode (scripts/stage-runtime.mjs not found).");
        }

        var buildConfig = string.IsNullOrWhiteSpace(options.Value.DevBuildConfiguration)
            ? "Release"
            : options.Value.DevBuildConfiguration.Trim();

        var repoRoot = Path.GetFullPath(Path.Combine(Path.GetDirectoryName(scriptPath)!, ".."));

        AppendLog(moduleId, "INFO", 9, $"Starting dev rebuild for module '{moduleId}' ({buildConfig})...");

        var psi = new ProcessStartInfo("node")
        {
            WorkingDirectory = repoRoot,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
            CreateNoWindow = true
        };
        psi.ArgumentList.Add(scriptPath);
        psi.ArgumentList.Add("--only");
        psi.ArgumentList.Add(moduleId);
        psi.ArgumentList.Add("--out");
        psi.ArgumentList.Add(runtimeRoot);
        psi.ArgumentList.Add("--config");
        psi.ArgumentList.Add(buildConfig);

        string? lastErrorLine = null;
        using var process = new Process { StartInfo = psi };

        process.OutputDataReceived += (_, e) =>
        {
            if (string.IsNullOrWhiteSpace(e.Data)) return;
            AppendLog(moduleId, "INFO", 9, e.Data);
        };

        process.ErrorDataReceived += (_, e) =>
        {
            if (string.IsNullOrWhiteSpace(e.Data)) return;
            lastErrorLine = e.Data;
            AppendLog(moduleId, "ERROR", 17, e.Data);
        };

        try
        {
            if (!process.Start())
            {
                return LunaError.Internal($"Failed to start node process to rebuild module '{moduleId}'.");
            }
        }
        catch (Exception ex)
        {
            var msg = $"Failed to launch dev rebuild for '{moduleId}': {ex.Message}";
            AppendLog(moduleId, "ERROR", 17, msg);
            return LunaError.Internal(msg);
        }

        process.BeginOutputReadLine();
        process.BeginErrorReadLine();

        try
        {
            await process.WaitForExitAsync(ct);
        }
        catch (OperationCanceledException)
        {
            try
            {
                if (!process.HasExited)
                {
                    process.Kill(entireProcessTree: true);
                }
            }
            catch
            {
                // Ignore best-effort cancel kill
            }
            throw;
        }

        if (process.ExitCode != 0)
        {
            var detail = string.IsNullOrWhiteSpace(lastErrorLine)
                ? $"Dev rebuild for '{moduleId}' failed with exit code {process.ExitCode}."
                : $"Dev rebuild for '{moduleId}' failed (exit {process.ExitCode}): {lastErrorLine}";
            logger.LogWarning("{Detail}", detail);
            AppendLog(moduleId, "ERROR", 17, detail);
            return LunaError.Internal(detail);
        }

        AppendLog(moduleId, "INFO", 9, $"Dev rebuild completed for module '{moduleId}'.");
        logger.LogInformation("Dev rebuild completed for module {ModuleId}", moduleId);
        return LunaResult.Success();
    }

    private string? ResolveStageScriptPath(string? runtimeRootOverride = null)
    {
        var opts = options.Value;
        if (!opts.RuntimeMode.Equals("local", StringComparison.OrdinalIgnoreCase))
        {
            return null;
        }

        if (opts.DevMode == false)
        {
            return null;
        }

        var runtimeRoot = !string.IsNullOrWhiteSpace(runtimeRootOverride)
            ? runtimeRootOverride
            : ResolveRuntimeRoot();

        if (!string.IsNullOrWhiteSpace(opts.StageScriptPath))
        {
            var explicitPath = opts.ResolvePath(opts.StageScriptPath, runtimeRoot);
            return File.Exists(explicitPath) ? explicitPath : null;
        }

        var candidate = Path.GetFullPath(Path.Combine(runtimeRoot, "..", "scripts", "stage-runtime.mjs"));
        return File.Exists(candidate) ? candidate : null;
    }

    private string ResolveRuntimeRoot()
    {
        var modulesDir = options.Value.ResolvePath(options.Value.ModulesDir, env.ContentRootPath);
        return Path.GetFullPath(Path.Combine(modulesDir, ".."));
    }

    private void AppendLog(string moduleId, string severityText, int severityNumber, string body)
    {
        logStore.Append(moduleId, new LunaLogRecord
        {
            TimestampUtc = DateTimeOffset.UtcNow,
            SeverityText = severityText,
            SeverityNumber = severityNumber,
            ServiceName = moduleId,
            InstanceId = "orchestrator",
            Category = "dev-rebuild",
            Body = body,
            Source = "orchestrator"
        });
    }
}
