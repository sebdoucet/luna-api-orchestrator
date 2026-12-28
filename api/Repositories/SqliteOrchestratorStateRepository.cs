using System.Globalization;
using System.Text.Json;
using Luna.NetCore.Sqlite;
using LunaApiOrchestrator.Models;
using Microsoft.Data.Sqlite;

namespace LunaApiOrchestrator.Repositories;

public sealed class SqliteOrchestratorStateRepository(SqliteDatabase db) : IOrchestratorStateRepository
{
    private static readonly JsonSerializerOptions JsonOpts = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase
    };

    public async Task<IReadOnlyDictionary<string, ModuleOverrideRecord>> ListAllAsync(CancellationToken ct = default)
    {
        var rows = await db.QueryAsync(
            """
            SELECT module_id, enabled, auto_start, preferred_port_override, env_overrides_json, updated_at_utc
            FROM module_overrides
            ORDER BY module_id ASC;
            """,
            MapRow,
            ct: ct);

        return rows.ToDictionary(r => r.ModuleId, StringComparer.OrdinalIgnoreCase);
    }

    public Task<ModuleOverrideRecord?> GetAsync(string moduleId, CancellationToken ct = default)
    {
        var normalized = moduleId.Trim().ToLowerInvariant();
        return db.QuerySingleOrDefaultAsync(
            """
            SELECT module_id, enabled, auto_start, preferred_port_override, env_overrides_json, updated_at_utc
            FROM module_overrides
            WHERE module_id = $id;
            """,
            MapRow,
            cmd => cmd.Parameters.AddWithValue("$id", normalized),
            ct);
    }

    public async Task<ModuleOverrideRecord> UpsertAsync(ModuleOverrideRecord record, CancellationToken ct = default)
    {
        var normalized = record with
        {
            ModuleId = record.ModuleId.Trim().ToLowerInvariant(),
            UpdatedAtUtc = record.UpdatedAtUtc == default ? DateTimeOffset.UtcNow : record.UpdatedAtUtc
        };

        var envJson = JsonSerializer.Serialize(normalized.EnvOverrides, JsonOpts);

        await db.ExecuteAsync(
            """
            INSERT INTO module_overrides (module_id, enabled, auto_start, preferred_port_override, env_overrides_json, updated_at_utc)
            VALUES ($id, $enabled, $autoStart, $port, $envJson, $updatedAt)
            ON CONFLICT(module_id) DO UPDATE SET
                enabled = excluded.enabled,
                auto_start = excluded.auto_start,
                preferred_port_override = excluded.preferred_port_override,
                env_overrides_json = excluded.env_overrides_json,
                updated_at_utc = excluded.updated_at_utc;
            """,
            cmd =>
            {
                cmd.Parameters.AddWithValue("$id", normalized.ModuleId);
                cmd.Parameters.AddWithValue("$enabled", normalized.Enabled.HasValue ? (normalized.Enabled.Value ? 1 : 0) : DBNull.Value);
                cmd.Parameters.AddWithValue("$autoStart", normalized.AutoStart.HasValue ? (normalized.AutoStart.Value ? 1 : 0) : DBNull.Value);
                cmd.Parameters.AddWithValue("$port", normalized.PreferredPortOverride.HasValue ? normalized.PreferredPortOverride.Value : DBNull.Value);
                cmd.Parameters.AddWithValue("$envJson", envJson);
                cmd.Parameters.AddWithValue("$updatedAt", normalized.UpdatedAtUtc.ToString("O", CultureInfo.InvariantCulture));
            },
            ct);

        return normalized;
    }

    public async Task DeleteAsync(string moduleId, CancellationToken ct = default)
    {
        var normalized = moduleId.Trim().ToLowerInvariant();
        await db.ExecuteAsync(
            "DELETE FROM module_overrides WHERE module_id = $id;",
            cmd => cmd.Parameters.AddWithValue("$id", normalized),
            ct);
    }

    private static ModuleOverrideRecord MapRow(SqliteDataReader reader)
    {
        var id = reader.GetString(0);
        bool? enabled = reader.IsDBNull(1) ? null : reader.GetInt32(1) != 0;
        bool? autoStart = reader.IsDBNull(2) ? null : reader.GetInt32(2) != 0;
        int? port = reader.IsDBNull(3) ? null : reader.GetInt32(3);
        var envJson = reader.GetString(4);
        var env = JsonSerializer.Deserialize<Dictionary<string, string>>(envJson, JsonOpts)
            ?? new Dictionary<string, string>(StringComparer.Ordinal);
        var updatedAt = DateTimeOffset.Parse(reader.GetString(5), CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind);

        return new ModuleOverrideRecord(id, enabled, autoStart, port, env, updatedAt);
    }
}
