"""Tests for S1 format readers: JSON, JSONL, XLSX (with openpyxl fallback), .duckdb ATTACH, and auto mode."""

from __future__ import annotations

from pathlib import Path

from data_studio.service import DataStudioService


def test_all_formats_and_cross_join(state_dir: Path, data_dir: Path) -> None:
    svc = DataStudioService(state_dir=state_dir)
    try:
        r_json = svc.pin_source({"path": str(data_dir / "events.json")})
        assert r_json["format"] == "json"
        assert r_json["mode"] == "table"
        assert r_json["row_count"] == 4

        r_jsonl = svc.pin_source({"path": str(data_dir / "events.jsonl"), "alias": "ev_lines"})
        assert r_jsonl["format"] == "jsonl"
        assert r_jsonl["mode"] == "table"
        assert r_jsonl["row_count"] == 8

        r_xlsx = svc.pin_source({"path": str(data_dir / "targets.xlsx"), "sheet": "Q4"})
        assert r_xlsx["alias"] == "targets"
        assert r_xlsx["format"] == "xlsx"
        assert r_xlsx["row_count"] == 3

        r_ddb = svc.pin_source({"path": str(data_dir / "returns.duckdb"), "table": "returns"})
        assert r_ddb["alias"] == "returns"
        assert r_ddb["format"] == "duckdb"
        assert r_ddb["mode"] == "view"
        assert r_ddb["row_count"] == 2

        # Free-form SQL join across pinned JSONL and XLSX sources
        q = svc.query(
            {
                "sql": (
                    "SELECT t.region, t.product, t.q4_target, SUM(e.revenue) AS actual_rev "
                    "FROM targets t JOIN ev_lines e ON t.region = e.region AND t.product = e.product "
                    "GROUP BY t.region, t.product, t.q4_target "
                    "ORDER BY actual_rev DESC"
                )
            }
        )
        assert q["row_count"] == 1
        assert q["preview_rows"][0]["product"] == "Pixel 10"
        assert q["preview_rows"][0]["actual_rev"] == 3100.0
    finally:
        svc.close()
