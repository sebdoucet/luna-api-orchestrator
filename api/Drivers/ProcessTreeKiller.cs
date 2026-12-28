using System.Diagnostics;
using System.Runtime.InteropServices;

namespace LunaApiOrchestrator.Drivers;

public static class ProcessTreeKiller
{
    public static async Task TerminateGracefullyAsync(Process process, TimeSpan gracePeriod, CancellationToken ct = default)
    {
        try
        {
            if (process.HasExited) return;

            var pid = process.Id;
            if (!OperatingSystem.IsWindows())
            {
                TrySendUnixSignal(pid, "TERM");
            }
            else
            {
                try { process.CloseMainWindow(); } catch { /* ignore */ }
            }

            using var waitCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
            waitCts.CancelAfter(gracePeriod);
            try
            {
                await process.WaitForExitAsync(waitCts.Token);
                return;
            }
            catch (OperationCanceledException)
            {
                // Escalate to hard kill
            }

            if (!process.HasExited)
            {
                if (!OperatingSystem.IsWindows())
                {
                    TrySendUnixSignal(pid, "KILL");
                }
                try
                {
                    process.Kill(entireProcessTree: true);
                }
                catch
                {
                    // Process already exited
                }
            }
        }
        catch
        {
            // Process already exited or disposed
        }
    }

    private static void TrySendUnixSignal(int pid, string signal)
    {
        try
        {
            using var killProc = Process.Start(new ProcessStartInfo("kill")
            {
                ArgumentList = { $"-{signal}", pid.ToString() },
                RedirectStandardOutput = true,
                RedirectStandardError = true,
                UseShellExecute = false,
                CreateNoWindow = true
            });
            killProc?.WaitForExit(1000);
        }
        catch
        {
            // Ignore if kill utility unavailable
        }
    }
}
