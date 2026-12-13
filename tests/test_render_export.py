"""Tests for export (csv/parquet/json/markdown), render_insight templates, and session zip export/import."""

from __future__ import annotations

from pathlib import Path

import pytest

from data_studio.paths import DataStudioError
from data_studio.service import DataStudioService


def test_export_render_and_session_zip(state_dir: Path, data_dir: Path) -> None:
    svc = DataStudioService(state_dir=state_dir)
    try:
        svc.pin_source({"path": str(data_dir / "sales.parquet"), "alias": "sales"})
        q = svc.query(
            {
                "view_state": {
                    "source": "sales",
                    "by": ["product"],
                    "metrics": [{"id": "rev", "fn": "sum", "col": "revenue"}],
                    "sort": [{"metric": "rev", "dir": "desc"}],
                }
            }
        )
        hid = q["handle"]
        sid = q["session"]

        # Export in all 4 formats
        for fmt in ("csv", "parquet", "json", "markdown"):
            ex = svc.export({"session": sid, "handle": hid, "format": fmt})
            assert Path(ex["path"]).exists()
            assert ex["bytes"] > 0

        # Refuses to overwrite existing explicit dest
        existing = Path(ex["path"])
        with pytest.raises(DataStudioError) as exc_info:
            svc.export({"session": sid, "handle": hid, "format": "markdown", "dest": str(existing)})
        assert exc_info.value.code == "PATH_NOT_ALLOWED"

        # render_insight with scalar formatting + markdown table
        rendered = svc.render_insight(
            {
                "session": sid,
                "template": "Top product: {{r1#row1.product}} (${{r1#row1.rev:,.2f}})\n\n{{table:r1:cols=product,rev:limit=2}}",
            }
        )
        md = rendered["markdown"]
        assert "Top product: Pixel 10 ($3,100.00)" in md
        assert "| product | rev |" in md
        assert "| Pixel 10 | 3100.0 |" in md

        # Session export & import round-trip
        z = svc.session_export({"sid": sid})
        assert Path(z["path"]).exists()
        imported = svc.session_import({"path": z["path"]})
        assert imported["sid"] != sid
        imp_state = svc.get_state(imported["sid"])
        assert len(imp_state["sources"]) == 1
        assert len(imp_state["handles"]) == 5  # 1 query + 4 export lineage nodes
        assert all(h["parent_hids"] == ["r1"] for h in imp_state["handles"] if h["kind"] == "export")
        rh = svc.read_handle({"session": imported["sid"], "handle": "r1", "selector": "row1.rev"})
        assert rh["value"] == 3100.0
    finally:
        svc.close()
