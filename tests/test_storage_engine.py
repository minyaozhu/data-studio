"""Unit tests for paths, store, engine, sources (Parquet + CSV), and handles."""

from __future__ import annotations

from pathlib import Path

from data_studio import engine, handles, paths, sources, store, view_state


def test_pin_parquet_and_csv_and_handles(state_dir: Path, data_dir: Path) -> None:
    st_dir = paths.get_state_dir(state_dir)
    cfg = paths.load_config(st_dir)
    meta = store.MetaStore(st_dir)
    pool = engine.EnginePool(st_dir)
    try:
        sess = meta.open_session(title="Unit test")
        sid = sess["sid"]
        eng = pool.get(sid)

        pq_res = sources.pin_source(meta, eng, sid, cfg, str(data_dir / "sales.parquet"))
        assert pq_res["alias"] == "sales"
        assert pq_res["format"] == "parquet"
        assert pq_res["mode"] == "view"
        assert pq_res["row_count"] == 8
        assert len(pq_res["sample_rows"]) == 5

        csv_res = sources.pin_source(meta, eng, sid, cfg, str(data_dir / "sales.csv"))
        assert csv_res["alias"] == "sales_2"
        assert csv_res["format"] == "csv"
        assert csv_res["mode"] == "table"
        assert csv_res["row_count"] == 8

        # Run a view_state query and write handle Parquet
        vs = {
            "source": "sales",
            "by": ["product"],
            "metrics": [{"id": "rev", "fn": "sum", "col": "revenue"}],
            "sort": [{"metric": "rev", "dir": "desc"}],
            "limit": 10,
        }
        sql = view_state.to_sql(vs, pq_res["columns"])
        pq_out = handles.handle_parquet_path(st_dir, sid, "r1")
        cols, row_count, truncated = eng.copy_query_to_parquet(sql, pq_out)
        assert row_count == 3
        assert truncated is False
        sha = handles.file_sha256(pq_out)

        hid = meta.allocate_and_insert_handle(
            {
                "sid": sid,
                "kind": "query",
                "source_aliases": ["sales"],
                "view_state": vs,
                "sql": sql,
                "plan_key": "pk1",
                "row_count": row_count,
                "columns": cols,
                "sha256": sha,
                "wall_ms": 5,
            }
        )
        assert hid == "r1"

        # Read handle & selectors
        full = handles.read_handle_parquet(pq_out, sha)
        assert full["rows"][0]["product"] == "Pixel 10"
        assert full["rows"][0]["rev"] == 3100.0

        sel_row = handles.read_handle_parquet(pq_out, sha, selector="row1.rev")
        assert sel_row["value"] == 3100.0
        sel_cnt = handles.read_handle_parquet(pq_out, sha, selector="count")
        assert sel_cnt["value"] == 3
        sel_sum = handles.read_handle_parquet(pq_out, sha, selector="sum(rev)")
        assert sel_sum["value"] == 4680.0
    finally:
        pool.close_all()
        meta.close()
