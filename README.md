# Data Studio — Antigravity Plugin

Pin local **Parquet, CSV/TSV, JSON/JSONL, Excel (`.xlsx`), and DuckDB (`.duckdb`)** files and explore them in milliseconds with DuckDB — in Antigravity chat or in the interactive 3-panel side pane (**Sources** | **Flow** | **Data**). Every reported number is backed by an immutable, citable Parquet handle (`[r1#row1.col]`).

## Demo Video

[![Watch Data Studio Walkthrough (with voiceover)](docs/media/video-thumbnail.png)](https://github.com/minyaozhu/data-studio/raw/main/docs/media/demo.mp4)

> Click the thumbnail above to play the narrated walkthrough video ([demo.mp4](https://github.com/minyaozhu/data-studio/raw/main/docs/media/demo.mp4)).

## Screenshots

### 1. 3-Panel Workspace: Linked Sources, Multi-Layer Flow Lineage DAG & Viz
![Data Studio 3-panel lineage and Viz view](docs/media/screenshot-lineage-viz.png)

### 2. SQL-Only Driver Analysis (Oaxaca Mix/Rate Compare Mode)
![Data Studio Oaxaca Drivers view](docs/media/screenshot-drivers-oaxaca.png)

## Key Features

- **Multi-format pinning:** Parquet, CSV/TSV, JSON/JSONL, Excel (`.xlsx` with `openpyxl` fallback), and read-only `.duckdb` `ATTACH` with `auto | view | table` modes.
- **3 resizable & collapsible panels (`Sources`, `Flow`, `Data`):** Drag vertical splitters left/right; collapse any 2 panels (the last open panel stays non-collapsible); linked highlighting between **Sources** and **Flow**.
- **Multi-layer Flow lineage DAG:** Topological layout (`SOURCES → LAYER 1 … LAYER N`) showing row counts, runtime (`ms`), and terminal export nodes.
- **Data panel (`Viz`, `Table`, `Code`, `Drivers`):** Inline SVG charts, source **Preview** without polluting lineage, editable `view_state` v1 JSON + read-only DuckDB SQL, and interactive **Oaxaca mix/rate `find_drivers`** with click-to-filter bars.
- **Session management:** Top-bar session switcher plus **New**, **Save** (`.zip`), and **Load** controls, with live SSE sync between agent chat and side pane.
- **Safety & integrity:** `sqlguard` AST + keyword allowlist, symlink-safe path allowlist, L0 result cache, staleness detection, and 8-table materialization cap.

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
- **Full specification:** See [DESIGN.md](DESIGN.md).
