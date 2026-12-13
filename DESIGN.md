# Data Studio — Antigravity Plugin Design (v1)

> Synthesized from the design sketches and verified against the local Antigravity runtime on macOS.

---

## 1. Overview & Goals

**Data Studio** is an Antigravity plugin for fast, local, handle-backed data analysis over Parquet, CSV/TSV, JSON/JSONL, Excel (`.xlsx`), and DuckDB (`.duckdb`) files. Users can explore data either conversationally through the agent or interactively in an Antigravity auxiliary side pane (`AUX_PANE`), with every reported number backed by an immutable, citable result handle (`r1`, `r2`, …).

### Architecture & Lineage
- **Engine:** Embedded DuckDB (`>=1.5,<1.6`), owned by a single long-lived local sidecar process.
- **Kept from Insight Lab:** `view_state` v1 contract, result handles, sessions, side pane, lineage DAG, `find_drivers` (rewritten in pure DuckDB SQL), L0 result cache, `export`, and `render_insight`.
- **Dropped:** Jackknife compare, hook digest, L2/L3 tiers, UDM, Roboslicer, Session Hub, Voxel, and C++ engines.
- **Zero-framework portability:** Python stdlib + `duckdb` + `openpyxl` only (relative imports everywhere) and a single-file vanilla JS/SVG side pane, so the codebase can be moved into `google3` unchanged.

```mermaid
flowchart LR
  User["User in Antigravity"] <--> Agent["Antigravity Agent"]
  Agent <-- "stdio JSON-RPC 2.0" --> MCP["data_studio.mcp_server\n(no duckdb import)"]
  MCP -- "HTTP /api/* + X-DS-Token" --> Sidecar["data_studio.sidecar_server\n(ThreadingHTTPServer + SSE)"]
  Pane["Side Pane UI (AUX_PANE)\nstatic/index.html"] <-- "HTTP + SSE" --> Sidecar
  Sidecar --> Engine["DuckDB Engine\n(1 conn/session + ATTACH)"]
  Sidecar --> Store["SQLite Metadata\n(meta.sqlite, WAL)"]
  Sidecar --> Parquet["Handle Artifacts\n(results/<sid>/rN.parquet)"]
```

---

## 2. Mac Environment Verification (Open Items Resolved)

All four open items from the design sketch were verified directly on this Mac:

| # | Question | Verified Finding on This Mac | Design Decision |
|---|---|---|---|
| 1 | Does Antigravity load `plugin.json`, `mcp_config.json`, and `sidecars/*/sidecar.json` with `AUX_PANE`? | **Yes.** Installed plugins (e.g. `scientific-literature`) use this exact layout with `has_web_ui: true` and `ui_config.views[].entrypoint = "SIDECAR_UI_ENTRYPOINT_AUX_PANE"`. Antigravity passes `ANTIGRAVITY_SIDECAR_WEB_PORT`, `ANTIGRAVITY_SIDECAR_UI_TOKEN`, and `PLUGIN_DATA` to sidecars. | Keep the sidecar architecture (no need for MCP App fallback). Bind `ANTIGRAVITY_SIDECAR_WEB_PORT` when present (fallback to port `0` for standalone/tests) and honor `ANTIGRAVITY_SIDECAR_UI_TOKEN`. |
| 2 | Can `command` call `uv`, and where is `uv` installed? | `uv 0.9.24` is installed at `/Users/minyaozhu/.local/bin/uv` (not Homebrew `/opt/homebrew/bin/uv`). | Use `"command": "/Users/minyaozhu/.local/bin/uv"` (or a thin shell wrapper that checks `PATH`, `~/.local/bin`, and `/opt/homebrew/bin`) in `mcp_config.json` and `sidecar.json`. |
| 3 | Which DuckDB 1.5 file-access settings exist? | Verified on `duckdb==1.5.6`: **`enable_external_access`**, **`allowed_directories`**, and **`allowed_paths`** all exist. | Use `allowed_paths` / `allowed_directories` + `enable_external_access=false` on the free-form SQL cursor (while keeping `sqlguard.py` as defense-in-depth). |
| 4 | How should the plugin be installed locally on Mac? | Antigravity automatically discovers plugins in `~/.gemini/config/plugins/<dir>/` with no manual registration or restart. | Develop in `/Users/minyaozhu/AntiGravityFileSystem/DataStudio` and symlink `~/.gemini/config/plugins/data-studio -> /Users/minyaozhu/AntiGravityFileSystem/DataStudio` (or `make install-local`). |

---

## 3. Repository Layout

```text
data_studio/
├── pyproject.toml                   # deps: duckdb>=1.5,<1.6, openpyxl (dev: pytest, ruff)
├── uv.lock
├── Makefile                         # test | lint | run-sidecar | install-local | dist
├── plugin.json                      # Antigravity plugin manifest (§9)
├── mcp_config.json                  # launches MCP server via uv (§9)
├── sidecars/
│   └── data_studio/
│       └── sidecar.json             # AUX_PANE sidecar manifest (§9)
├── skills/
│   └── data_studio/
│       └── SKILL.md                 # agent guidance (§14)
├── rules/
│   └── AGENTS.md                    # citation & integrity rules (§14)
├── assets/
│   └── logo.svg                     # 128x128+ square logo, transparent bg, ~10% margin
├── docs/
│   └── mock/
│       └── index.html               # visual spec mockups (#viz|#code|#flow|#drivers|#pin)
├── data_studio/
│   ├── __init__.py
│   ├── paths.py                     # state dir, allowlist, symlink-safe path validation
│   ├── view_state.py                # normalize / validate / to_sql (DuckDB only, stdlib only)
│   ├── sources.py                   # format detection, pin (view|table), schema introspection
│   ├── engine.py                    # DuckDB connection pool, settings, per-session ATTACH
│   ├── store.py                     # meta.sqlite: sessions, sources, handles, lineage, L0 cache
│   ├── handles.py                   # rN allocation, parquet write, selectors (row3.col, sum(col)...)
│   ├── sqlguard.py                  # free-form SQL AST allowlist check
│   ├── drivers.py                   # find_drivers (GROUPING SETS + Oaxaca decomposition)
│   ├── render.py                    # render_insight templates, export
│   ├── service.py                   # business logic shared by HTTP API and MCP server
│   ├── sidecar_server.py            # stdlib ThreadingHTTPServer: /api/* + SSE + static
│   ├── mcp_server.py                # stdio JSON-RPC 2.0 MCP server -> HTTP to sidecar
│   └── static/
│       └── index.html               # side-pane UI (single file, vanilla JS + inline SVG)
└── tests/                           # pytest; conftest.py generates Parquet/CSV/JSON/XLSX/.duckdb fixtures
```

**Implementation rules:**
- All internal imports are relative (`from . import view_state`).
- Runtime dependencies are strictly Python stdlib + `duckdb>=1.5,<1.6` + `openpyxl` (no web frameworks, no PyArrow).

---

## 4. Process Model & Startup

1. **Sidecar lifecycle:** Antigravity starts the sidecar from `sidecars/data_studio/sidecar.json` (`restart_policy: always`).
   - It binds `127.0.0.1:<port>`, using `ANTIGRAVITY_SIDECAR_WEB_PORT` if provided by Antigravity, otherwise `0` (OS-assigned ephemeral port).
   - It writes `{"port": ..., "pid": ..., "token": ...}` to `$STATE/sidecar.json` with permissions `0600` (using `ANTIGRAVITY_SIDECAR_UI_TOKEN` if provided, else a cryptographically random token).
2. **MCP server lifecycle:** Antigravity starts `data_studio.mcp_server` over stdio.
   - On each tool call, it reads `$STATE/sidecar.json` and calls `GET /api/health`.
   - If the health check fails, it acquires `$STATE/sidecar.lock`, spawns the sidecar detached (`start_new_session=True`), and polls `/api/health` for up to 5 seconds.
3. **Authentication:** Every `/api/*` request must include `X-DS-Token: <token>`. When serving `static/index.html`, the sidecar injects the token into the HTML document.
4. **Single DuckDB owner:** Only the sidecar process imports and opens `duckdb`. The MCP server never imports `duckdb`.

---

## 5. Storage Layout & Schema

Default `$STATE` is `${PLUGIN_DATA}` when set by Antigravity, falling back to `~/Library/Application Support/data_studio`.

```text
$STATE/
├── config.json                  # allow_roots, deny_globs, limits (§7, §8)
├── meta.sqlite                  # SQLite in WAL mode
├── sessions/<sid>.duckdb        # materialized table-mode sources for this session
├── results/<sid>/<rN>.parquet   # immutable handle rows
├── exports/                     # default export output directory
├── tmp/                         # DuckDB temp_directory (spill to disk)
├── sidecar.json                 # mode 0600: {port, pid, token}
├── sidecar.lock
└── sidecar.log
```

### `meta.sqlite` DDL (v1)

```sql
CREATE TABLE sessions (
  sid TEXT PRIMARY KEY,
  title TEXT,
  conversation_id TEXT,
  created_at TEXT,
  updated_at TEXT,
  archived INT DEFAULT 0
);

CREATE TABLE sources (
  sid TEXT,
  alias TEXT,
  path TEXT,
  format TEXT,              -- parquet|csv|tsv|json|jsonl|duckdb|xlsx
  mode TEXT,                -- view|table
  sheet TEXT,
  attach_table TEXT,
  options_json TEXT,
  schema_json TEXT,
  row_count INT,
  bytes INT,
  file_mtime REAL,
  file_size INT,
  pinned_at TEXT,
  last_used_at TEXT,
  PRIMARY KEY (sid, alias)
);

CREATE TABLE handles (
  sid TEXT,
  hid TEXT,
  kind TEXT,                -- query|sql|drivers|preview
  source_aliases TEXT,
  view_state_json TEXT,
  sql TEXT,
  plan_key TEXT,
  row_count INT,
  columns_json TEXT,
  sha256 TEXT,
  wall_ms INT,
  created_at TEXT,
  parent_hids TEXT,
  evicted INT DEFAULT 0,
  PRIMARY KEY (sid, hid)
);

CREATE TABLE l0_cache (
  plan_key TEXT PRIMARY KEY,
  sid TEXT,
  hid TEXT,
  created_at TEXT,
  hits INT DEFAULT 0
);

CREATE TABLE meta (
  k TEXT PRIMARY KEY,
  v TEXT                    -- e.g. ('schema_version', '1')
);
```

### Handle IDs, L0 Cache & Staleness
- **Handle IDs:** `r1`, `r2`, … per session, allocated sequentially via `MAX + 1` inside a single SQLite transaction.
- **L0 cache key:** `plan_key = sha256(sql_normalized + "|" + json(sorted((alias, file_mtime, file_size))))`. Any file modification automatically invalidates dependent cache entries.
- **Staleness detection:** On every query, each referenced source's current `(mtime, size)` is checked against `sources`. Mismatches are reported in `stale_sources: [...]`. `table`-mode sources are **not** auto-repinned; the agent or user must explicitly re-pin via `pin_source`.

---

## 6. DuckDB Engine & Source Pinning

### Connection & Settings (`engine.py`)
- One `duckdb.connect(':memory:')` per session, opened lazily, followed by `ATTACH '$STATE/sessions/<sid>.duckdb' AS s`.
- Views live in the in-memory catalog and are recreated on session reopen from `sources` metadata; materialized tables live in `s`.
- Global settings per connection:
  ```sql
  SET memory_limit = '<50% RAM>';
  SET temp_directory = '$STATE/tmp';
  SET threads = <cores>;
  SET preserve_insertion_order = false;
  ```
- **Access isolation (verified on DuckDB 1.5.6):**
  - Pinning runs on an admin cursor with access limited to validated paths.
  - Free-form SQL queries run on a restricted cursor with `SET allowed_paths = [...]` / `SET allowed_directories = [...]` and `SET enable_external_access = false`.
- **Concurrency & cancellation:** One `threading.Lock` per session connection; fresh `conn.cursor()` per request; `conn.interrupt()` on timeout (default `60s`, configurable via `timeout_s`).

### Format Readers (`sources.py`)

| Format | Reader Expression |
|---|---|
| `parquet` (file, glob, or dir) | `read_parquet(?, union_by_name=true, hive_partitioning=auto)` |
| `csv` / `tsv` | `read_csv(?, auto_detect=true, sample_size=-1 if <=50 MB else 20480, delim=?)` |
| `json` / `jsonl` | `read_json_auto(?, format='auto')` |
| `xlsx` | `read_xlsx(?, sheet=?, header=true)` → fallback: `openpyxl` rows inserted via PyArrow-free `executemany` into `s."<alias>"` |
| `duckdb` | `ATTACH ? AS <ext> (READ_ONLY)` and alias the chosen table as a view |

### View vs. Table Mode & Schema Mapping
- **`view` mode:** `CREATE OR REPLACE VIEW "<alias>" AS SELECT * FROM <reader>`.
- **`table` mode:** `CREATE OR REPLACE TABLE s."<alias>" AS SELECT * FROM <reader>`, plus a view `"<alias>"` pointing at `s."<alias>"` so all queries reference the bare alias.
- **`auto` mode:** Uses `view` for Parquet and DuckDB, `table` for CSV/JSON/XLSX when materialization improves repeated query latency (within the 8-table limit).
- **Schema introspection:** `DESCRIBE "<alias>"`, mapped to `view_state` types:
  - `VARCHAR` → `STRING`
  - `BIGINT` / `INTEGER` / `SMALLINT` / `TINYINT` / `HUGEINT` / `U*INT` → `INT64`
  - `DOUBLE` / `FLOAT` / `DECIMAL` → `FLOAT64`
  - `DATE` → `DATE`
  - `TIMESTAMP*` → `TIMESTAMP`
  - `BOOLEAN` → `BOOL`
  - Anything else → `OTHER` (non-filterable)
- **Alias rules:** Matches `^[a-z_][a-z0-9_]{0,62}$`. Defaults to normalized file stem, deduplicated with `_2`, `_3`, …

---

## 7. Safety (`paths.py`, `sqlguard.py`)

### Path Allowlist (`paths.py`)
- Default `config.json`:
  ```json
  {
    "allow_roots": ["~"],
    "deny_globs": ["~/Library/**", "~/.ssh/**", "~/.*/*", "**/.git/**"]
  }
  ```
- Every path is resolved via `os.path.realpath` (preventing symlink escapes), verified to sit under an `allow_root`, verified not to match any `deny_glob`, and checked for an allowed extension `{.parquet, .csv, .tsv, .json, .jsonl, .ndjson, .duckdb, .xlsx}` (or a directory/glob containing them).
- Writes are forbidden outside `$STATE`, except `export` to an explicit allowed `dest` path. Existing files are never overwritten.

### Free-Form SQL Guard (`sqlguard.py`)
1. Parse with DuckDB `json_serialize_sql(?)`; reject if parsing fails or the statement is not a single `SELECT`.
2. Walk the JSON AST to collect all `BASE_TABLE` names and `TABLE_FUNCTION` calls. Only pinned source aliases or CTE names are permitted; **all** table functions (`read_*`, `glob`, `query_table`, …) are rejected.
3. Defense in depth: reject keywords `ATTACH|COPY|INSTALL|LOAD|PRAGMA|SET|EXPORT|CALL`.
4. Execute on the external-access-disabled cursor.

---

## 8. Limits & Eviction

- **Materialized tables:** Max **8** `table`-mode sources per session. A 9th raises `TOO_MANY_MATERIALIZED` with a list of LRU candidates to unpin.
- **Disk cap:** Default **20 GiB** across `sessions/*.duckdb` + `results/`. When exceeded:
  1. `DROP` LRU `table`-mode sources in non-active sessions.
  2. Delete oldest result Parquet files (keeping `handles` metadata rows with `evicted = 1`; reading an evicted handle transparently re-runs its SQL).
- **Result size:** `query` returns up to **50** `preview_rows`; full handle Parquet is capped at **1,000,000** rows (`truncated: true` if capped).

---

## 9. Antigravity Plugin Manifests

### `plugin.json`
*(Follows Antigravity's supported top-level schema; kebab-case `name`, no unsupported fields.)*
```json
{
  "name": "data-studio",
  "displayName": "Data Studio",
  "version": "0.1.0",
  "description": "Pin local Parquet, CSV, JSON, Excel, and DuckDB files and explore them in milliseconds with DuckDB, in chat or in the side pane; every number is handle-backed.",
  "logo": "assets/logo.svg",
  "suggestedPrompts": [
    "Pin a local Parquet or CSV file and summarize its schema and top metrics",
    "Explore revenue and latency trends by product in the Data Studio side pane",
    "Find the top segment drivers behind a metric change between two time periods"
  ]
}
```

### `mcp_config.json`
```json
{
  "mcpServers": {
    "data_studio": {
      "command": "/Users/minyaozhu/.local/bin/uv",
      "args": ["run", "--project", "${PLUGIN_ROOT}", "python", "-B", "-m", "data_studio.mcp_server"],
      "description": "Data Studio: pin_source, list_sources, query, read_handle, find_drivers, export, render_insight, session_*"
    }
  }
}
```
*(In Antigravity, the server is automatically namespaced as `data-studio_data_studio`.)*

### `sidecars/data_studio/sidecar.json`
```json
{
  "command": "/Users/minyaozhu/.local/bin/uv",
  "args": ["run", "--project", "${PLUGIN_ROOT}", "python", "-B", "-m", "data_studio.sidecar_server"],
  "restart_policy": "always",
  "display_name": "Data Studio",
  "description": "Interactive DuckDB data exploration, view_state editor, lineage DAG, and driver analysis",
  "has_web_ui": true,
  "sandbox": {
    "allowed_http_hosts": ["127.0.0.1", "extensions.duckdb.org"],
    "read_only_paths": ["${PLUGIN_ROOT}", "${HOME}"],
    "read_write_paths": [
      "${HOME}/Library/Application Support/data_studio",
      "${HOME}/.duckdb",
      "${HOME}/.cache/uv"
    ]
  },
  "ui_config": {
    "display_name": "Data Studio",
    "views": [
      {
        "path": "/",
        "entrypoint": "SIDECAR_UI_ENTRYPOINT_AUX_PANE",
        "title": "Data Studio"
      }
    ]
  }
}
```
> **Note:** On machines where `uv` lives in `/opt/homebrew/bin/uv`, `make dist` / `make install-local` can resolve `$(which uv)` or invoke a thin `bin/run-uv.sh` launcher.

---

## 10. MCP Tools & Sidecar HTTP API

MCP server speaks stdio JSON-RPC 2.0 (protocol `2024-11-05`: `initialize`, `tools/list`, `tools/call`). Every tool accepts an optional `session` argument (defaulting to the session bound to the current conversation, created on first use).

| Tool | Arguments | Returns |
|---|---|---|
| `pin_source` | `path`, `alias?`, `mode? (auto\|view\|table)`, `sheet?`, `table?` (`.duckdb`), `csv_options?` | `{alias, format, mode, row_count, bytes, columns:[{name,type}], sample_rows[5], pin_ms}` |
| `list_sources` | — | Per source: `{alias, path, format, mode, rows, stale}` |
| `unpin_source` | `alias` | `{dropped}` |
| `query` | **Exactly one of** `view_state` (§11) or `sql`; `max_rows?=200`, `timeout_s?` | `{handle:"r7", engine_badge:"⚡ duckdb · 14 ms", l0_hit, row_count, columns, preview_rows, sql, truncated, stale_sources, cite_example:"[r7#row1.revenue]"}` |
| `read_handle` | `handle`, `offset?`, `limit?<=500`, `selector?` (`count`, `rowN.col`, `sum\|mean\|min\|max(col)`) | Rows or scalar + `sha256` |
| `find_drivers` | `source`, `target` (§11.3), `dimensions?[]`, `filters?[]`, `compare?{baseline:filters[], test:filters[]}`, `depth?=2`, `min_share?=0.01`, `top_k?=20` | Handle + ranked segments (§12) |
| `export` | `handle`, `format (csv\|parquet\|json\|markdown)`, `dest?` | `{path, bytes}` |
| `render_insight` | `template` with `{{r7#row1.col:fmt}}` and `{{table:r7:cols=a,b:limit=20}}` | Rendered markdown populated from handle Parquet files |
| `session_open` / `session_list` / `session_use` / `session_archive` / `session_delete` / `session_export` / `session_import` | `title?`, `sid?`, `path?` | Session info. Export creates a `.zip` of metadata rows, result Parquet files, and source *paths* (not raw source data). |

### Uniform Error Shape
`{"error": {"code": "...", "message": "...", "path": "..."}}`

Error codes: `INVALID_VIEW_STATE` (returns one error object per invalid field with exact JSON path), `PATH_NOT_ALLOWED`, `UNSUPPORTED_FORMAT`, `SQL_NOT_ALLOWED`, `SOURCE_NOT_PINNED`, `TOO_MANY_MATERIALIZED`, `TIMEOUT`, `ENGINE_ERROR`, `SIDECAR_UNAVAILABLE`.

### Sidecar HTTP API
- `POST /api/<tool_name>` (1:1 mapping with MCP tools)
- `GET /api/health`
- `GET /api/state?sid=` (returns sources, handles, and lineage for the side pane)
- `GET /api/events` (SSE stream: `source_pinned`, `handle_created`, `session_changed`)

---

## 11. `view_state` v1 Contract (`view_state.py`)

Shared by the side pane, agent, and Code panel:

```json
{
  "v": 1,
  "source": "sales",
  "filters": [{"col": "region", "op": "in", "values": ["US", "CA"]}],
  "date_range": {"col": "dt", "start": "2026-11-01", "end": "2026-11-30"},
  "by": ["product", {"col": "dt", "bucket": "week"}],
  "series": "channel",
  "metrics": [
    {"id": "orders", "fn": "count"},
    {"id": "rev", "fn": "sum", "col": "revenue"},
    {"id": "p90_lat", "fn": "quantile", "col": "latency_ms", "q": 0.9},
    {"id": "refund_rate", "fn": "rate", "where": {"col": "refunded", "op": "eq", "values": [true]}}
  ],
  "having": [{"metric": "orders", "op": ">=", "value": 10}],
  "sort": [{"metric": "rev", "dir": "desc"}],
  "limit": 200,
  "chart": {"type": "bar", "y": ["rev"]}
}
```

### Constraints & Validation Rules
- **Limits:** `filters <= 16`, `by <= 3`, `metrics <= 12`, `columns <= 32`, `limit` in `1..max_rows` (default `200`).
- **Filter ops:** `in`, `not_in`, `eq`, `ne`, `lt`, `le`, `gt`, `ge`, `between`, `is_null`, `not_null`, `like`.
- **Metric fns:** `count`, `sum`, `avg`, `min`, `max`, `count_distinct`, `approx_count_distinct`, `quantile` (`0 < q < 1`), `rate` (requires `where`). Metric `id` matches `^[a-z_][a-z0-9_]*$`. Any metric may include `where` (a filter object).
- **Date buckets:** `day | week | month`.
- **`having` ops:** `>=`, `>`, `<=`, `<`, `=`, `!=`.
- **Chart types:** `bar`, `line`, `hist`, `scatter`, `heatmap`, `pivot`, `table`.
  - `hist`: requires numeric `chart.col`, `scale` in `linear | sym_log_2`, and `bucket_width > 0` for `linear`.
  - `scatter`: requires `chart.x` and `chart.y[0]` metric IDs.
  - `heatmap`: requires 2 keys: `by[0]` × (`by[1]` or `series`).
  - `chart.breakdown{top<=50, other, hidden[]}` is applied client-side in the browser.
- **Detail-rows mode:** `metrics: []` + `columns: [...]` produces a plain projection.

### Core Functions & SQL Compilation
1. `normalize(vs)`: fills defaults (`v=1`, empty lists, `limit=200`, `chart={"type": "table" if no by else "bar", "y": [first metric id]}`; in detail mode fills `columns` from schema). Deterministic output.
2. `validate(vs, schema)`: returns list of `{code: "INVALID_VIEW_STATE", path: "metrics[2].col", message: "..."}` for unknown columns, type mismatches (e.g. numeric fn on `STRING`), unknown sort keys, out-of-range `limit`, or invalid chart fields.
3. `to_sql(vs, schema)`: compiles to deterministic DuckDB SQL:

| Metric `fn` (`where` → `FILTER (WHERE c)`) | DuckDB SQL |
|---|---|
| `count` | `COUNT(*)` (+filter) |
| `sum` | `SUM(col)`; with `where`: `COALESCE(SUM(col) FILTER (WHERE c), 0)` |
| `avg` / `min` / `max` | `AVG(col)` etc. (+filter) |
| `count_distinct` | `COUNT(DISTINCT col)` (+filter) |
| `approx_count_distinct` | `APPROX_COUNT_DISTINCT(col)` (+filter) |
| `quantile` | `APPROX_QUANTILE(col, q)` (+filter) |
| `rate` | `CASE WHEN COUNT(*)=0 THEN NULL ELSE COUNT(*) FILTER (WHERE c)*1.0/COUNT(*) END` |

- Bucketed `by` → `DATE_TRUNC('week', dt) AS dt_week`.
- Escaping: single quotes doubled (`'` → `''`); non-simple identifiers double-quoted.
- Default `ORDER BY`: group keys; `desc` appends `DESC`.
- Fixed clause layout (`SELECT ...\nFROM ...\nWHERE ...\nGROUP BY ...\nHAVING ...\nORDER BY ...\nLIMIT n`) for exact golden-test string matching.
- **Golden tests (§11.2):** ≥12 fixtures in `tests/fixtures/view_state/*.json` (`{view_state, schema, expected_sql}`) covering global aggregate, top-N multi-key sort, detail rows, conditional rate, quantile + having, week bucket + 2 `by`s + `series` (pivot), hist, scatter, heatmap, every filter op, and an invalid fixture asserting exact error paths.
- **Target metric spec (§11.3):** Single metric object for `find_drivers` (`count`, `sum`, `avg`, `rate`).

---

## 12. `find_drivers` (SQL-Only, `drivers.py`)

1. **Candidate dimensions:** If `dimensions` is omitted, pick up to 12 `STRING`/`BOOL`/`DATE` columns with `2..200` `approx_count_distinct` values.
2. **Single-population mode:** Compute segment stats via `GROUP BY GROUPING SETS` over all 1-dim sets and (when `depth=2`) all 2-dim pairs among the top 6 single dimensions. Score with `impact = share * (metric_seg - metric_all)` (for `count`/`sum`, rank by `|metric_seg - share * metric_all|`).
3. **Compare mode (`baseline` vs `test` filters):** Compute `s_b, s_t` and `m_b, m_t` per segment. Perform Oaxaca-style decomposition:
   - `mix = (s_t - s_b) * m_b`
   - `rate = s_t * (m_t - m_b)`
   - `contribution = mix + rate`
   - Drop segments with `max(s_b, s_t) < min_share`; rank by `|contribution|` and report `pct_of_delta`.
4. **Output handle columns:** `dims, values, n, share, metric, metric_all, impact` (or `mix, rate, contribution, pct_of_delta` in compare mode), top `top_k` rows.
5. **Pane interaction:** Renders a diverging bar chart + mix/rate breakdown table; clicking a bar applies that segment as a filter on the active `view_state`.

---

## 13. Side Pane UI (`static/index.html`)

Single self-contained HTML file with vanilla JS and inline SVG (no build step, no CDN). Uses host CSS variables (`--background`, `--foreground`, `--primary`, `--card`) with solid fallbacks; **100% opaque** tooltips and hover cards; light theme by default.

### Layout & Views (3 Collapsible Panels Side by Side)
- **Top header bar:** Plugin title, active session pill, DuckDB version + live RAM/disk usage meters, `Export session` button, settings icon.
- **Three independently collapsible panels side by side — `Sources`, `Flow`, and `Data`:**
  - Any panel collapses to a slim `38px` vertical strip showing its label and expand icon; clicking the strip expands it back.
  - **Last-panel guard:** When any 2 of the 3 panels are collapsed, the remaining open panel fills the full width and its collapse button is disabled so at least one panel always stays open.
  1. **`Sources` panel:** Pinned source cards with format badges (`PARQUET`, `CSV`, `XLSX`, `JSONL`, `DUCKDB`), `view`/`table` mode, row count & byte size, inline schema summary, `stale` badge with one-click `re-pin`, and a `+ Pin file` form.
  2. **`Flow` panel:** Layered SVG lineage DAG built from `parent_hids` — sources (purple), query handles (blue), drivers (yellow), exports (green); thick border on selected node; opaque detail card; clicking a node jumps `Data` to its handle view.
  3. **`Data` panel:** Scoped facet bar (`source`, filter chips, `+ filter`) + handle/engine badge (`⚡ duckdb · 14 ms`, `○ L0 hit`) and tabs:
     - **Viz (`#viz`):** Inline SVG charts (`bar`, `line`, `hist`, `scatter`, `heatmap`, `pivot`) with opaque hover tooltips showing `[rN#rowK.col]` citations.
     - **Table (`#table`):** Scrollable preview grid of the active handle (`rN`) with sticky headers and `sha256` metadata.
     - **Code (`#code`):** Editable `view_state` v1 JSON editor (`▶ Run`, `✓ Apply to Viz`, `Format`) above the read-only generated DuckDB SQL.
     - **Drivers (`#drivers`):** Diverging bar chart of `% of Δ` + Oaxaca mix/rate breakdown table; clicking a bar filters the active `view_state`.
     - **Pin (`#pin`):** Pin result preview table + color-coded banners for `PATH_NOT_ALLOWED`, `SQL_NOT_ALLOWED`, `TOO_MANY_MATERIALIZED`, and `stale_sources` (with `Re-pin` button).
- **Live sync:** Subscribes to `GET /api/events` (SSE) so sources and handles created by the agent appear immediately.

---

## 14. Agent Guidance (`skills/data_studio/SKILL.md` & `rules/AGENTS.md`)

- Pin each file once with `pin_source`, then use `query` for every follow-up.
- Prefer `view_state` over free-form `sql` whenever the question fits so the side pane can render and edit it.
- **Integrity rule:** Never state a number unless an `rN` handle backs it. Cite as `[rN#row1.col]` and display the engine badge.
- Fix `INVALID_VIEW_STATE` errors at the exact field path reported — do not fall back to raw SQL to work around validation errors.
- If `stale_sources` is non-empty, inform the user and offer to re-pin.
- If `insight_lab` is also installed, use `insight_lab` for F1 data and `data_studio` for local files.
- When the Data Studio sidecar is active and visual exploration helps, surface the side-pane pill: `[Data Studio](sidecar://data-studio/data_studio/)`.

---

## 15. Implementation Milestones

| Slice | Scope | Done When |
|---|---|---|
| **S0** | Scaffold, `uv` project, `paths`, `store`, `engine`, `sources` (Parquet + CSV), `view_state`, `handles`, `query`, `read_handle`, sidecar HTTP + MCP stdio client, autostart | `pytest` green; in Antigravity, `"pin ~/Downloads/x.parquet, top 10 by revenue"` returns `r1` with a citation |
| **S1** | JSON/JSONL, XLSX (`read_xlsx` + `openpyxl` fallback), `.duckdb` `ATTACH`, `view`/`table` auto mode, limits & eviction, staleness, L0 cache, `sqlguard` | Negative tests pass: `read_csv('/etc/passwd')`, `ATTACH`, symlink escape, and `~/.ssh` are all rejected |
| **S2** | Side pane (`static/index.html`): Sources/Data rail, Viz/Code panels, facet bar, SSE live sync | Pane matches mockups ① ② ⑤, and clicking `▶ Run` in the pane creates a handle the agent can cite |
| **S3** | `find_drivers` + Flow DAG (mockups ③ ④), `export`, `render_insight`, session export/import | Drivers match a hand-computed pandas/DuckDB check on a fixture |
| **S4** | `make dist` tarball, local install script/doc, smoke test on a clean Mac | Fresh user installs from tarball in under 5 min with no Python preinstalled |

---

## 16. Testing Strategy

- `uv run pytest`:
  - Unit tests: `view_state` golden tests (≥12 fixtures), validator error paths, `sqlguard`, path allowlist & symlink escape, SQLite schema migrations.
  - Integration tests: sidecar on an ephemeral port, MCP stdio JSON-RPC round-trip, SSE events.
  - Format fixtures generated dynamically in `tests/conftest.py` (small Parquet, CSV, JSON, XLSX, `.duckdb`).
- `uv run ruff check` for linting.
- **Performance sanity check:** On a 10M-row Parquet file, a 2-key `GROUP BY` + `COUNT(DISTINCT ...)` should return in `≤500 ms` on an M-series Mac.
