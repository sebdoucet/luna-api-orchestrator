using Luna.NetCore.Sqlite;
using Microsoft.Data.Sqlite;

namespace LunaApiOrchestrator.Repositories;

public sealed class OrchestratorSchemaMigration : ISqliteMigration
{
    public int Version => 1;
    public string Name => "001_initial_orchestrator_state";

    public async Task ApplyAsync(SqliteConnection connection, SqliteTransaction transaction, CancellationToken ct = default)
    {
        await using var cmd = connection.CreateCommand();
        cmd.Transaction = transaction;
        cmd.CommandText = """
            CREATE TABLE IF NOT EXISTS module_overrides (
                module_id TEXT PRIMARY KEY,
                enabled INTEGER NULL,
                auto_start INTEGER NULL,
                preferred_port_override INTEGER NULL,
                env_overrides_json TEXT NOT NULL,
                updated_at_utc TEXT NOT NULL
            );
            """;
        await cmd.ExecuteNonQueryAsync(ct);
    }
}
