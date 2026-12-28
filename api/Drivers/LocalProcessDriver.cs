using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Text;
using Luna.NetCore.Observability;
using Luna.NetCore.Results;
using LunaApiOrchestrator.Bus;
using LunaApiOrchestrator.Models;
using LunaApiOrchestrator.Services;
using Microsoft.Extensions.Options;

namespace LunaApiOrchestrator.Drivers;

/// <summary>
/// Prod-like local process runtime driver. Always executes the compiled binary declared in
/// <c>manifest.json</c> with 1:1 PID tracking, self-only env injection, optional Linux
/// <c>sg docker</c> wrapping, and stderr crash-log capture.
/// </summary>
public sealed class LocalProcessDriver(
    IOptions<OrchestratorHostOptions> options,
    ModuleLogStore logStore,
    ILogger<LocalProcessDriver> logger) : IModuleRuntimeDriver
{
    private sealed class ManagedEntry
    {
        public required Process Process { get; init; }
        public required string Endpoint { get; init; }
        public required DateTimeOffset StartedAtUtc { get; init; }
        public volatile bool StoppingIntentionally;
    }

    private readonly ConcurrentDictionary<string, ManagedEntry> _managed = new(StringComparer.OrdinalIgnoreCase);
    private static readonly Lazy<bool> HasDockerGroupInActiveShell = new(DetectActiveDockerGroup);
    private static readonly Lazy<bool> UserBelongsToDockerGroup = new(DetectUserDockerGroup);

    public string Mode => "local";
    public bool SupportsScaling => false;

    public event Action<string, int?, string?>? OnProcessExited;

    public Task<LunaResult<ModuleStartResult>> StartAsync(ModuleStartContext context, CancellationToken ct = default)
    {
        var manifest = context.Discovered.Manifest;
        var moduleId = manifest.Id;

        if (_managed.TryGetValue(moduleId, out var existing) && !existing.Process.HasExited)
        {
            return Task.FromResult(LunaResult<ModuleStartResult>.Success(
                new ModuleStartResult(ModuleOwnership.Managed, existing.Endpoint, existing.Process.Id, existing.StartedAtUtc)));
        }

        var port = context.EffectivePort > 0 ? context.EffectivePort : AllocateEphemeralPort();
        var endpoint = $"http://127.0.0.1:{port}";

        var workingDir = Path.GetFullPath(Path.Combine(
            context.Discovered.ModuleDirectory,
            string.IsNullOrWhiteSpace(manifest.Local.WorkingDir) ? "." : manifest.Local.WorkingDir));

        var commandPath = ResolveExecutablePath(manifest.Local.Command, workingDir);
        if (commandPath is null)
        {
            return Task.FromResult<LunaResult<ModuleStartResult>>(LunaError.NotFound($"Module '{moduleId}' binary not found at '{manifest.Local.Command}' (workingDir: '{workingDir}'). Run 'node scripts/stage-runtime.mjs --only {moduleId}'."));
        }

        Directory.CreateDirectory(context.DataDirectory);

        var psi = BuildProcessStartInfo(manifest, commandPath, workingDir, port, context);
        var process = new Process { StartInfo = psi, EnableRaisingEvents = true };

        var startedAt = DateTimeOffset.UtcNow;
        var entry = new ManagedEntry
        {
            Process = process,
            Endpoint = endpoint,
            StartedAtUtc = startedAt
        };

        process.OutputDataReceived += (_, e) =>
        {
            // Drain stdout so child process pipes never block. Structured logs flow via Bus;
            // stdout stays available for standard container/terminal capture.
            if (string.IsNullOrWhiteSpace(e.Data)) return;
        };

        process.ErrorDataReceived += (_, e) =>
        {
            if (string.IsNullOrWhiteSpace(e.Data)) return;
            logStore.Append(moduleId, new LunaLogRecord
            {
                TimestampUtc = DateTimeOffset.UtcNow,
                SeverityText = "ERROR",
                SeverityNumber = 17,
                ServiceName = moduleId,
                InstanceId = $"{moduleId}-{SafePid(process)}",
                Category = "stderr",
                Body = e.Data,
                Source = "stderr"
            });
        };

        process.Exited += (_, _) =>
        {
            int? exitCode = null;
            try { exitCode = process.ExitCode; } catch { /* ignore */ }
            _managed.TryRemove(new KeyValuePair<string, ManagedEntry>(moduleId, entry));
            if (!entry.StoppingIntentionally)
            {
                logger.LogWarning("Managed module {ModuleId} exited unexpectedly with code {ExitCode}", moduleId, exitCode);
                OnProcessExited?.Invoke(moduleId, exitCode, $"Process exited with code {exitCode}");
            }
            process.Dispose();
        };

        try
        {
            if (!process.Start())
            {
                process.Dispose();
                return Task.FromResult<LunaResult<ModuleStartResult>>(LunaError.Internal($"Failed to start process for module '{moduleId}'."));
            }
        }
        catch (Exception ex)
        {
            process.Dispose();
            return Task.FromResult<LunaResult<ModuleStartResult>>(LunaError.Internal($"Failed to spawn module '{moduleId}': {ex.Message}"));
        }

        _managed[moduleId] = entry;
        process.BeginOutputReadLine();
        process.BeginErrorReadLine();

        logger.LogInformation("Started managed module {ModuleId} (PID {Pid}) at {Endpoint}", moduleId, process.Id, endpoint);
        return Task.FromResult(LunaResult<ModuleStartResult>.Success(
            new ModuleStartResult(ModuleOwnership.Managed, endpoint, process.Id, startedAt)));
    }

    public async Task<LunaResult> StopAsync(string moduleId, CancellationToken ct = default)
    {
        if (!_managed.TryRemove(moduleId, out var entry))
        {
            return LunaResult.Success();
        }

        entry.StoppingIntentionally = true;
        await ProcessTreeKiller.TerminateGracefullyAsync(entry.Process, TimeSpan.FromSeconds(5), ct);
        entry.Process.Dispose();
        logger.LogInformation("Stopped managed module {ModuleId}", moduleId);
        return LunaResult.Success();
    }

    public Task<LunaResult> ScaleAsync(string moduleId, int replicas, CancellationToken ct = default) =>
        Task.FromResult<LunaResult>(LunaError.Validation("Replica scaling is only supported in Kubernetes runtime mode."));

    public ModuleDriverProcessStatus? GetStatus(string moduleId)
    {
        if (_managed.TryGetValue(moduleId, out var entry))
        {
            var running = false;
            int? pid = null;
            try
            {
                running = !entry.Process.HasExited;
                pid = entry.Process.Id;
            }
            catch { /* ignore */ }

            return new ModuleDriverProcessStatus(running, ModuleOwnership.Managed, entry.Endpoint, pid, entry.StartedAtUtc);
        }

        return null;
    }

    private ProcessStartInfo BuildProcessStartInfo(
        ModuleManifest manifest,
        string commandPath,
        string workingDir,
        int port,
        ModuleStartContext context)
    {
        var shouldWrapDocker = OperatingSystem.IsLinux()
            && manifest.Local.UseDockerGroup
            && !HasDockerGroupInActiveShell.Value
            && UserBelongsToDockerGroup.Value;

        ProcessStartInfo psi;
        if (shouldWrapDocker)
        {
            var quotedCmd = new StringBuilder(ShellQuote(commandPath));
            foreach (var arg in manifest.Local.Args)
            {
                quotedCmd.Append(' ').Append(ShellQuote(arg));
            }
            psi = new ProcessStartInfo("sg")
            {
                WorkingDirectory = workingDir,
                RedirectStandardOutput = true,
                RedirectStandardError = true,
                UseShellExecute = false,
                CreateNoWindow = true
            };
            psi.ArgumentList.Add("docker");
            psi.ArgumentList.Add("-c");
            psi.ArgumentList.Add(quotedCmd.ToString());
        }
        else
        {
            psi = new ProcessStartInfo(commandPath)
            {
                WorkingDirectory = workingDir,
                RedirectStandardOutput = true,
                RedirectStandardError = true,
                UseShellExecute = false,
                CreateNoWindow = true
            };
            foreach (var arg in manifest.Local.Args)
            {
                psi.ArgumentList.Add(arg);
            }
        }

        // Self-only metadata injection (STRICT INVARIANT #1: zero sibling module URLs)
        psi.Environment["LUNA_RUNTIME_MODE"] = options.Value.RuntimeMode;
        psi.Environment["LUNA_MODULE_ID"] = manifest.Id;
        psi.Environment["LUNA_DATA_DIR"] = context.DataDirectory;
        psi.Environment["LUNA_BUS_WS_URL"] = context.BusWsUrl;
        if (!string.IsNullOrWhiteSpace(context.BusModuleSecret))
        {
            psi.Environment["LUNA_BUS_SECRET"] = context.BusModuleSecret;
        }
        psi.Environment["DOTNET_HOSTBUILDER__RELOADCONFIGONCHANGE"] = "false";

        var portEnvVar = string.IsNullOrWhiteSpace(manifest.Local.PortBinding.EnvVar)
            ? "ASPNETCORE_URLS"
            : manifest.Local.PortBinding.EnvVar;
        var portTemplate = string.IsNullOrWhiteSpace(manifest.Local.PortBinding.Template)
            ? "http://127.0.0.1:{port}"
            : manifest.Local.PortBinding.Template;
        psi.Environment[portEnvVar] = portTemplate.Replace("{port}", port.ToString(), StringComparison.Ordinal);

        foreach (var kv in context.EffectiveEnv)
        {
            psi.Environment[kv.Key] = kv.Value;
        }

        return psi;
    }

    private static string? ResolveExecutablePath(string command, string workingDir)
    {
        if (string.IsNullOrWhiteSpace(command)) return null;

        // If command looks like a relative/rooted path, resolve against workingDir
        if (command.Contains('/') || command.Contains('\\') || Path.IsPathRooted(command))
        {
            var full = Path.IsPathRooted(command)
                ? command
                : Path.GetFullPath(Path.Combine(workingDir, command));

            if (File.Exists(full)) return full;
            if (OperatingSystem.IsWindows() && !full.EndsWith(".exe", StringComparison.OrdinalIgnoreCase) && File.Exists(full + ".exe"))
            {
                return full + ".exe";
            }
            return null;
        }

        // Bare command name on PATH (e.g., for test fixtures)
        return command;
    }

    private static int AllocateEphemeralPort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var port = ((IPEndPoint)listener.LocalEndpoint).Port;
        listener.Stop();
        return port;
    }

    private static string ShellQuote(string value) =>
        "'" + value.Replace("'", "'\"'\"'", StringComparison.Ordinal) + "'";

    private static string SafePid(Process process)
    {
        try { return process.Id.ToString(); } catch { return "0"; }
    }

    private static bool DetectActiveDockerGroup()
    {
        if (!OperatingSystem.IsLinux()) return true;
        return RunIdCheck("-Gn");
    }

    private static bool DetectUserDockerGroup()
    {
        if (!OperatingSystem.IsLinux()) return false;
        var user = Environment.UserName;
        if (string.IsNullOrWhiteSpace(user)) return false;
        return RunIdCheck($"-Gn {user}");
    }

    private static bool RunIdCheck(string args)
    {
        try
        {
            using var proc = Process.Start(new ProcessStartInfo("id")
            {
                Arguments = args,
                RedirectStandardOutput = true,
                RedirectStandardError = true,
                UseShellExecute = false,
                CreateNoWindow = true
            });
            if (proc is null) return false;
            var output = proc.StandardOutput.ReadToEnd();
            proc.WaitForExit(1000);
            return output.Split([' ', '\t', '\r', '\n'], StringSplitOptions.RemoveEmptyEntries)
                .Contains("docker", StringComparer.Ordinal);
        }
        catch
        {
            return false;
        }
    }

    public async ValueTask DisposeAsync()
    {
        var entries = _managed.Values.ToArray();
        _managed.Clear();
        foreach (var entry in entries)
        {
            entry.StoppingIntentionally = true;
            await ProcessTreeKiller.TerminateGracefullyAsync(entry.Process, TimeSpan.FromSeconds(5));
            entry.Process.Dispose();
        }
    }
}
