namespace LunaApiOrchestrator.Models;

public sealed class ModuleManifest
{
    public string Id { get; set; } = string.Empty;
    public string Name { get; set; } = string.Empty;
    public string Version { get; set; } = "0.1.0";
    public string Description { get; set; } = string.Empty;
    public bool AutoStart { get; set; } = true;
    public List<string> Capabilities { get; set; } = [];
    public ModuleRoutingConfig Routing { get; set; } = new();
    public ModuleHealthConfig Health { get; set; } = new();
    public ModuleLocalConfig Local { get; set; } = new();
    public ModuleKubernetesConfig? Kubernetes { get; set; }
    public ModuleBusConfig Bus { get; set; } = new();
    public List<ModuleSettingField> SettingsSchema { get; set; } = [];
}

public sealed class ModuleRoutingConfig
{
    public List<string> Prefixes { get; set; } = [];
    public int Priority { get; set; } = 100;
    public bool Streaming { get; set; }
    public int TimeoutSeconds { get; set; } = 60;
}

public sealed class ModuleHealthConfig
{
    public string Path { get; set; } = "/health";
    public int IntervalSeconds { get; set; } = 10;
    public int TimeoutSeconds { get; set; } = 3;
    public int StartupTimeoutSeconds { get; set; } = 30;
}

public sealed class ModuleLocalConfig
{
    public string Command { get; set; } = string.Empty;
    public List<string> Args { get; set; } = [];
    public string WorkingDir { get; set; } = ".";
    public int PreferredPort { get; set; }
    public ModulePortBinding PortBinding { get; set; } = new();
    public bool UseDockerGroup { get; set; }
    public Dictionary<string, string> Env { get; set; } = new(StringComparer.Ordinal);
}

public sealed class ModulePortBinding
{
    public string EnvVar { get; set; } = "ASPNETCORE_URLS";
    public string Template { get; set; } = "http://127.0.0.1:{port}";
}

public sealed class ModuleKubernetesConfig
{
    public string Image { get; set; } = string.Empty;
    public int ContainerPort { get; set; } = 8080;
    public int DefaultReplicas { get; set; } = 1;
    public int MinReplicas { get; set; }
    public int MaxReplicas { get; set; } = 3;
    public Dictionary<string, Dictionary<string, string>>? Resources { get; set; }
    public List<ModuleVolumeConfig> Volumes { get; set; } = [];
    public Dictionary<string, string> Env { get; set; } = new(StringComparer.Ordinal);
}

public sealed class ModuleVolumeConfig
{
    public string Name { get; set; } = string.Empty;
    public string MountPath { get; set; } = string.Empty;
    public string PvcSize { get; set; } = "1Gi";
}

public sealed class ModuleBusConfig
{
    public List<string> Exchanges { get; set; } = [];
    public List<string> Publishes { get; set; } = [];
    public List<string> Subscribes { get; set; } = [];
}

public sealed class ModuleSettingField
{
    public string Key { get; set; } = string.Empty;
    public string Label { get; set; } = string.Empty;
    public string Type { get; set; } = "string";
    public string Scope { get; set; } = "local";
    public string? Default { get; set; }
    public string? Description { get; set; }
    public bool Required { get; set; }
}

public sealed record DiscoveredModule(
    ModuleManifest Manifest,
    string ModuleDirectory,
    string ManifestPath);
