"""Shared pytest fixtures generating small Parquet, CSV, JSON, JSONL, XLSX, and .duckdb files."""

from __future__ import annotations

import csv
import json
from pathlib import Path
from typing import Any

import duckdb
import openpyxl
import pytest

SAMPLE_ROWS: list[dict[str, Any]] = [
    {"dt": "2026-10-05", "region": "US", "product": "Pixel 10",   "channel": "web",    "revenue": 1000.0, "latency_ms": 300, "refunded": False},
    {"dt": "2026-10-12", "region": "CA", "product": "Pixel Buds", "channel": "web",    "revenue": 250.0,  "latency_ms": 420, "refunded": True},
    {"dt": "2026-10-19", "region": "US", "product": "Nest Hub",   "channel": "retail", "revenue": 400.0,  "latency_ms": 210, "refunded": False},
    {"dt": "2026-11-02", "region": "US", "product": "Pixel 10",   "channel": "web",    "revenue": 1200.0, "latency_ms": 310, "refunded": False},
    {"dt": "2026-11-16", "region": "CA", "product": "Pixel Buds", "channel": "web",    "revenue": 300.0,  "latency_ms": 480, "refunded": True},
    {"dt": "2026-12-07", "region": "CA", "product": "Pixel Buds", "channel": "web",    "revenue": 280.0,  "latency_ms": 510, "refunded": True},
    {"dt": "2026-12-14", "region": "US", "product": "Pixel 10",   "channel": "retail", "revenue": 900.0,  "latency_ms": 260, "refunded": False},
    {"dt": "2026-12-21", "region": "CA", "product": "Nest Hub",   "channel": "web",    "revenue": 350.0,  "latency_ms": 290, "refunded": False},
]


@pytest.fixture()
def data_dir(tmp_path: Path) -> Path:
    d = tmp_path / "data"
    d.mkdir()

    # CSV
    csv_path = d / "sales.csv"
    with csv_path.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(SAMPLE_ROWS[0].keys()))
        w.writeheader()
        w.writerows(SAMPLE_ROWS)

    # Parquet (written via DuckDB from CSV with proper DATE typing)
    pq_path = d / "sales.parquet"
    con = duckdb.connect(":memory:")
    try:
        con.execute(
            f"COPY (SELECT CAST(dt AS DATE) AS dt, region, product, channel, "
            f"CAST(revenue AS DOUBLE) AS revenue, CAST(latency_ms AS BIGINT) AS latency_ms, "
            f"CAST(refunded AS BOOLEAN) AS refunded FROM read_csv('{csv_path}', auto_detect=true)) "
            f"TO '{pq_path}' (FORMAT PARQUET)"
        )
    finally:
        con.close()

    # JSON array
    json_path = d / "events.json"
    json_path.write_text(json.dumps(SAMPLE_ROWS[:4]), encoding="utf-8")

    # JSONL
    jsonl_path = d / "events.jsonl"
    jsonl_path.write_text("\n".join(json.dumps(r) for r in SAMPLE_ROWS) + "\n", encoding="utf-8")

    # XLSX
    xlsx_path = d / "targets.xlsx"
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = "Q4"
    ws.append(["region", "product", "q4_target", "owner"])
    ws.append(["US", "Pixel 10", 5000000, "ana"])
    ws.append(["CA", "Pixel 10", 900000, "li"])
    ws.append(["US", "Pixel Buds", 2000000, "raj"])
    wb.save(xlsx_path)

    # .duckdb file
    ddb_path = d / "returns.duckdb"
    dcon = duckdb.connect(str(ddb_path))
    try:
        dcon.execute("CREATE TABLE returns(order_id INT, reason VARCHAR, amount DOUBLE)")
        dcon.execute(
            "INSERT INTO returns VALUES (1, 'damaged', 99.5), (2, 'wrong_item', 149.0)"
        )
    finally:
        dcon.close()

    return d


@pytest.fixture()
def state_dir(tmp_path: Path, data_dir: Path) -> Path:
    s = tmp_path / "state"
    s.mkdir()
    cfg = {
        "allow_roots": [str(data_dir), str(tmp_path)],
        "deny_globs": ["~/Library/**", "~/.ssh/**", "**/.git/**"],
        "max_materialized": 8,
        "disk_cap_gib": 20.0,
        "max_result_rows": 1_000_000,
    }
    (s / "config.json").write_text(json.dumps(cfg), encoding="utf-8")
    return s
