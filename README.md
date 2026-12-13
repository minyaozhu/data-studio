# Data Studio — Antigravity Plugin

Pin local **Parquet, CSV/TSV, JSON/JSONL, Excel (`.xlsx`), and DuckDB (`.duckdb`)** files and explore them in milliseconds with DuckDB — in Antigravity chat or in the interactive 3-panel side pane (`Sources` | `Flow` | `Data`). Every number is backed by an immutable, citable Parquet handle (`[r1#row1.col]`).

## Quick Install (macOS)

Prerequisite: [`uv`](https://docs.astral.sh/uv/) (no preinstalled Python required).

```bash
# 1. Sync environment
uv sync

# 2. Link into Antigravity's plugins directory (auto-discovered, no restart required)
make install-local
```

## Development Commands

```bash
make test         # Run unit, golden, security, driver, and integration tests
make lint         # Run ruff linter
make run-sidecar  # Run the local sidecar HTTP/SSE server directly
make dist         # Build dist/data-studio-0.1.0.tar.gz
```

## Architecture

- **Single DuckDB owner:** `data_studio.sidecar_server` owns DuckDB (`duckdb>=1.5,<1.6`), SQLite WAL metadata (`meta.sqlite`), L0 result cache, SSE live updates, and serves `data_studio/static/index.html`.
- **Stdio MCP client:** `data_studio.mcp_server` speaks JSON-RPC 2.0 (`2024-11-05`), never imports `duckdb`, autostart-checks the sidecar via `$STATE/sidecar.json` + `/api/health`, and forwards all 15 tools over `127.0.0.1` with `X-DS-Token`.
- **UI:** 3 independently collapsible panels (`Sources`, `Flow`, `Data` with `Viz`, `Table`, `Code`, `Drivers`); the last remaining open panel is non-collapsible. See [DESIGN.md](DESIGN.md) for the full specification.
