# Luna API Orchestrator

Single prod-like Control Plane, YARP Dynamic Reverse Proxy Gateway (`:5000`), WebSocket Bus Hub, and Structured Observability Collector for Luna.

## Features

- **Dynamic Reverse Proxy (YARP):** Routes `/api/*` traffic (HTTP, SSE, WebSockets) to discovered standalone modules, preserving `Authorization` and `X-Luna-*` headers, with structured `503` responses when a module is offline.
- **Prod-Like Local Process Supervision (`LocalProcessDriver`):** Runs compiled module binaries declared in `modules/<id>/manifest.json` with 1:1 PID tracking, health probes, exponential crash backoff, and clean process-tree shutdown.
- **WebSocket Bus Hub (`/api/orchestrator/bus/ws`):** Bridges `@aster-js/bus` browser clients and authenticated backend `LunaBusClient` pods (`X-Luna-Bus-Secret` / `LUNA_BUS_SECRET`, downgrading unauthenticated clients to `browser`) using `IBusMessage` JSON with loop prevention, TTL decrement, deduplication, global terminal/AI origin taint banning on non-`sandbox.signals` exchanges, and browser-only fan-out for `sandbox.signals` (`ORCHESTRATOR-003`).
- **Structured Observability (`ModuleLogStore`):** Collects OpenTelemetry-aligned `LunaLogRecord` entries pushed over `observability.logs` (plus `stderr` crash fallback) with live SSE streaming and zero-restart runtime log-level switching.
- **SQLite State Persistence (`data/orchestrator.db`):** Stores module overrides (`enabled`, `autoStart`, `preferredPortOverride`, `envOverrides`) behind `IOrchestratorStateRepository`.

## Control Plane Endpoints

| Method | Path | Description |
| :--- | :--- | :--- |
| `GET` | `/api/orchestrator/health` | Liveness check |
| `GET` | `/api/orchestrator/info` | Runtime mode and active YARP route summary |
| `GET` | `/api/orchestrator/modules` / `/{id}` | List or inspect discovered modules, status, and overrides |
| `POST` | `/api/orchestrator/modules/{id}/start\|stop\|restart\|scale` | Module lifecycle and replica control |
| `POST` | `/api/orchestrator/modules/reload` | Re-scan manifests and reconcile gateway routes |
| `GET` | `/api/orchestrator/modules/{id}/logs` / `/logs/stream` | Query buffered logs or stream live structured logs (SSE) |
| `PUT` | `/api/orchestrator/modules/{id}/logs/level` | Change a module's bus log level dynamically without restart |
| `GET` | `/api/orchestrator/events/stream` | Live SSE stream of orchestrator lifecycle events |
| `GET` | `/api/orchestrator/bus/peers` | Inspect connected browser and backend bus peers |
| `WS` | `/api/orchestrator/bus/ws` | WebSocket bus hub endpoint |

## Running

Stage all binaries into `./runtime/` from the workspace root and launch:

```bash
npm run stage
./start-luna.sh
```

Or serve both API and static frontend in a single process on `http://localhost:5000`:

```bash
npm run stage -- --with-web
./start-luna.sh --serve-web
```

## Tests

```bash
dotnet test luna/luna-api-orchestrator/tests/LunaApiOrchestrator.Tests.csproj
```
