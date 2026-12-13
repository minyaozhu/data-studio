"""Golden and validation tests for data_studio.view_state."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from data_studio import view_state

FIXTURE_DIR = Path(__file__).parent / "fixtures" / "view_state"


def _load_fixtures() -> list[Path]:
    return sorted(FIXTURE_DIR.glob("*.json"))


@pytest.mark.parametrize("fixture_path", _load_fixtures(), ids=lambda p: p.stem)
def test_view_state_goldens(fixture_path: Path) -> None:
    data = json.loads(fixture_path.read_text(encoding="utf-8"))
    vs = data["view_state"]
    schema = data["schema"]

    if "expected_error_paths" in data:
        errs = view_state.validate(vs, schema)
        paths = [e["path"] for e in errs]
        assert all(e["code"] == "INVALID_VIEW_STATE" for e in errs)
        for expected_path in data["expected_error_paths"]:
            assert expected_path in paths
    else:
        norm = view_state.normalize(vs, schema)
        assert view_state.validate(norm, schema) == []
        sql = view_state.to_sql(vs, schema)
        assert sql == data["expected_sql"]
        # Determinism check: normalizing twice yields identical SQL
        assert view_state.to_sql(view_state.normalize(norm, schema), schema) == sql


def test_fixture_count_at_least_12() -> None:
    assert len(_load_fixtures()) >= 12
