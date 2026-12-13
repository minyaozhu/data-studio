"""Negative security tests (sqlguard, symlink escape, ~/.ssh) + L0 cache, staleness & 8-table cap."""

from __future__ import annotations

import os
import time
from pathlib import Path

import pytest

from data_studio.paths import DataStudioError, validate_source_path
from data_studio.service import DataStudioService


def test_sqlguard_rejects_dangerous_sql(state_dir: Path, data_dir: Path) -> None:
    svc = DataStudioService(state_dir=state_dir)
    try:
        svc.pin_source({"path": str(data_dir / "sales.parquet")})

        bad_queries = [
            "SELECT * FROM read_csv('/etc/passwd')",
            "ATTACH '/tmp/evil.duckdb' AS evil",
            "COPY sales TO '/tmp/leak.csv'",
            "PRAGMA database_list",
            "SET enable_external_access=true",
            "SELECT * FROM unpinned_table",
            "SELECT 1; SELECT 2",
        ]
        for sql in bad_queries:
            with pytest.raises(DataStudioError) as exc_info:
                svc.query({"sql": sql})
            assert exc_info.value.code == "SQL_NOT_ALLOWED", f"Failed for SQL: {sql}"

        # CTE referencing pinned source IS allowed
        res = svc.query(
            {"sql": "WITH top AS (SELECT product, SUM(revenue) AS rev FROM sales GROUP BY product) SELECT * FROM top ORDER BY rev DESC"}
        )
        assert res["row_count"] == 3
    finally:
        svc.close()


def test_path_allowlist_rejects_symlink_escape_and_ssh(state_dir: Path, data_dir: Path) -> None:
    svc = DataStudioService(state_dir=state_dir)
    try:
        # Symlink escape pointing to /etc/hosts
        escape_link = data_dir / "escape.csv"
        os.symlink("/etc/hosts", escape_link)
        with pytest.raises(DataStudioError) as exc_info:
            svc.pin_source({"path": str(escape_link)})
        assert exc_info.value.code == "PATH_NOT_ALLOWED"

        # ~/.ssh denied by default config
        ssh_cfg = {"allow_roots": ["~"], "deny_globs": ["~/.ssh/**", "~/Library/**"]}
        ssh_dir = Path("~/.ssh").expanduser()
        if ssh_dir.exists():
            candidates = list(ssh_dir.iterdir())
            if candidates:
                with pytest.raises(DataStudioError) as exc_info2:
                    validate_source_path(str(candidates[0]), ssh_cfg)
                assert exc_info2.value.code == "PATH_NOT_ALLOWED"

        # Also test synthetic deny_glob match inside tmp data_dir
        fake_ssh_dir = data_dir / ".ssh"
        fake_ssh_dir.mkdir()
        fake_file = fake_ssh_dir / "keys.csv"
        fake_file.write_text("a,b\n1,2\n", encoding="utf-8")
        custom_cfg = {"allow_roots": [str(data_dir)], "deny_globs": [f"{data_dir}/.ssh/**"]}
        with pytest.raises(DataStudioError) as exc_info3:
            validate_source_path(str(fake_file), custom_cfg)
        assert exc_info3.value.code == "PATH_NOT_ALLOWED"
    finally:
        svc.close()


def test_l0_cache_staleness_and_eviction_rerun(state_dir: Path, data_dir: Path) -> None:
    svc = DataStudioService(state_dir=state_dir)
    try:
        csv_file = data_dir / "sales.csv"
        svc.pin_source({"path": str(csv_file), "alias": "sales", "mode": "view"})

        vs = {
            "source": "sales",
            "by": ["product"],
            "metrics": [{"id": "rev", "fn": "sum", "col": "revenue"}],
            "sort": [{"metric": "rev", "dir": "desc"}],
        }
        q1 = svc.query({"view_state": vs})
        assert q1["l0_hit"] is False
        assert q1["stale_sources"] == []

        # Second identical query hits L0 cache
        q2 = svc.query({"view_state": vs})
        assert q2["l0_hit"] is True
        assert q2["handle"] == q1["handle"]

        # Simulate eviction of handle parquet -> read_handle transparently re-runs SQL
        pq = state_dir / "results" / q1["session"] / f"{q1['handle']}.parquet"
        pq.unlink()
        svc.store.mark_handle_evicted(q1["session"], q1["handle"], True)
        reread = svc.read_handle({"session": q1["session"], "handle": q1["handle"], "selector": "count"})
        assert reread["value"] == 3

        # Touch/append CSV file -> staleness detected
        time.sleep(0.02)
        with csv_file.open("a", encoding="utf-8") as f:
            f.write("2026-12-28,US,Pixel 10,web,500.0,250,False\n")
        q3 = svc.query({"view_state": vs})
        assert "sales" in q3["stale_sources"]
    finally:
        svc.close()


def test_max_8_materialized_tables_limit(state_dir: Path, data_dir: Path) -> None:
    svc = DataStudioService(state_dir=state_dir)
    try:
        csv_file = str(data_dir / "sales.csv")
        for i in range(1, 9):
            res = svc.pin_source({"path": csv_file, "alias": f"t_{i}", "mode": "table"})
            assert res["mode"] == "table"

        with pytest.raises(DataStudioError) as exc_info:
            svc.pin_source({"path": csv_file, "alias": "t_9", "mode": "table"})
        assert exc_info.value.code == "TOO_MANY_MATERIALIZED"
        assert "t_1" in exc_info.value.message
    finally:
        svc.close()
