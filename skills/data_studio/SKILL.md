---
name: data-studio
description: Pin local Parquet, CSV/TSV, JSON/JSONL, Excel (.xlsx), and DuckDB (.duckdb) files and query them with DuckDB using structured view_state v1 queries, handle-backed citations, lineage tracking, and SQL-only driver analysis. Use whenever exploring or analyzing local tabular datasets.
---

# Data Studio Workflow

1. **Pin each file once** using `pin_source(path, alias?, mode?)`. Inspect the returned schema and sample rows before querying.
2. **Use `query` for every follow-up.** Prefer `view_state` over free-form `sql` whenever the question fits the `view_state` v1 contract so the side pane can render charts and edit the query live.
3. **Never fabricate numbers.** Every number stated to the user must be backed by an `rN` handle. Cite values as `[rN#row1.col]` and include the engine badge (e.g., `⚡ duckdb · 14 ms` or `○ L0 hit`).
4. **Fix `INVALID_VIEW_STATE` in place.** When `query` returns field-level validation errors (`path`), fix those exact fields in `view_state` instead of switching to raw SQL.
5. **Respect staleness.** If `stale_sources` is non-empty, inform the user which files changed on disk and offer to re-pin them.
6. **Driver analysis.** Use `find_drivers(source, target, compare?, depth?)` to decompose segment drivers (single-population impact or baseline-vs-test Oaxaca mix/rate).
7. **Side pane.** Surface `[Data Studio](sidecar://data-studio/data_studio/)` when the interactive 3-panel view (Sources, Flow, Data) would help the user inspect charts, lineage, or tables.
8. **Coexistence.** If `insight_lab` is also installed, use `insight_lab` for F1 data and `data_studio` for local files.
