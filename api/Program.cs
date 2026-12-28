using LunaApiOrchestrator.Extensions;
using LunaApiOrchestrator.Models;
using LunaApiOrchestrator.Proxy;
using Microsoft.Extensions.FileProviders;

Environment.SetEnvironmentVariable("DOTNET_HOSTBUILDER__RELOADCONFIGONCHANGE", "false");

var serveWeb = args.Any(a => a.Equals("--serve-web", StringComparison.OrdinalIgnoreCase));
string? configFileArg = null;
for (var i = 0; i < args.Length - 1; i++)
{
    if (args[i].Equals("--config", StringComparison.OrdinalIgnoreCase))
    {
        configFileArg = args[i + 1];
        break;
    }
}

var builder = WebApplication.CreateBuilder(args);

// Auto-load ../orchestrator.json (when launched from runtime/orchestrator/) or ./orchestrator.json
var candidateConfigs = new[]
{
    configFileArg,
    Path.GetFullPath(Path.Combine(builder.Environment.ContentRootPath, "orchestrator.json")),
    Path.GetFullPath(Path.Combine(AppContext.BaseDirectory, "..", "orchestrator.json")),
    Path.GetFullPath(Path.Combine(AppContext.BaseDirectory, "orchestrator.json"))
};

string? loadedConfigDir = null;
foreach (var candidate in candidateConfigs)
{
    if (!string.IsNullOrWhiteSpace(candidate) && File.Exists(candidate))
    {
        builder.Configuration.AddJsonFile(candidate, optional: false, reloadOnChange: false);
        loadedConfigDir = Path.GetDirectoryName(Path.GetFullPath(candidate));
        break;
    }
}

builder.Services.AddOrchestratorServices(builder.Configuration, builder.Environment, opts =>
{
    if (!string.IsNullOrWhiteSpace(loadedConfigDir))
    {
        if (!Path.IsPathRooted(opts.ModulesDir))
            opts.ModulesDir = Path.GetFullPath(Path.Combine(loadedConfigDir, opts.ModulesDir));
        if (!Path.IsPathRooted(opts.DataDir))
            opts.DataDir = Path.GetFullPath(Path.Combine(loadedConfigDir, opts.DataDir));
        if (!opts.DatabasePath.Equals(":memory:", StringComparison.OrdinalIgnoreCase) && !Path.IsPathRooted(opts.DatabasePath))
            opts.DatabasePath = Path.GetFullPath(Path.Combine(loadedConfigDir, opts.DatabasePath));
        if (!string.IsNullOrWhiteSpace(opts.WebRootDir) && !Path.IsPathRooted(opts.WebRootDir))
            opts.WebRootDir = Path.GetFullPath(Path.Combine(loadedConfigDir, opts.WebRootDir));
        if (!string.IsNullOrWhiteSpace(opts.StageScriptPath) && !Path.IsPathRooted(opts.StageScriptPath))
            opts.StageScriptPath = Path.GetFullPath(Path.Combine(loadedConfigDir, opts.StageScriptPath));
    }
});

var app = builder.Build();

app.UseCors();
app.UseWebSockets(new WebSocketOptions
{
    KeepAliveInterval = TimeSpan.FromSeconds(20)
});

app.UseMiddleware<ModuleOfflineMiddleware>();

app.MapOrchestratorEndpoints();
app.MapReverseProxy();

if (serveWeb)
{
    var orchOpts = app.Services.GetRequiredService<Microsoft.Extensions.Options.IOptions<OrchestratorHostOptions>>().Value;
    var webRoot = !string.IsNullOrWhiteSpace(orchOpts.WebRootDir)
        ? orchOpts.WebRootDir
        : Path.GetFullPath(Path.Combine(loadedConfigDir ?? app.Environment.ContentRootPath, "web"));

    if (Directory.Exists(webRoot))
    {
        var provider = new PhysicalFileProvider(webRoot);
        app.UseDefaultFiles(new DefaultFilesOptions { FileProvider = provider });
        app.UseStaticFiles(new StaticFileOptions { FileProvider = provider });
        app.MapFallback(async ctx =>
        {
            if (ctx.Request.Path.StartsWithSegments("/api"))
            {
                ctx.Response.StatusCode = StatusCodes.Status404NotFound;
                return;
            }
            var indexFile = Path.Combine(webRoot, "index.html");
            if (File.Exists(indexFile))
            {
                ctx.Response.ContentType = "text/html; charset=utf-8";
                await ctx.Response.SendFileAsync(indexFile);
            }
            else
            {
                ctx.Response.StatusCode = StatusCodes.Status404NotFound;
            }
        });
    }
}

app.Run();
