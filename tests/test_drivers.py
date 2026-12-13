"""Hand-computed verification tests for SQL-only find_drivers (single population & Oaxaca compare)."""

from __future__ import annotations

import csv
from pathlib import Path

from data_studio.service import DataStudioService


def test_find_drivers_compare_oaxaca_matches_hand_calculation(state_dir: Path, tmp_path: Path) -> None:
    """Create a deterministic 2-period dataset and verify Oaxaca mix/rate math to 4 decimals.

    Baseline (period='oct', N=100):
      - channel='web':    50 rows, 5 refunded  -> s_b=0.50, m_b=0.10
      - channel='retail': 50 rows, 5 refunded  -> s_b=0.50, m_b=0.10
      - overall m_b = 0.10
    Test (period='dec', N=100):
      - channel='web':    60 rows, 18 refunded -> s_t=0.60, m_t=0.30
      - channel='retail': 40 rows, 4 refunded  -> s_t=0.40, m_t=0.10
      - overall m_t = 0.22, delta = +0.12

    Hand-computed Oaxaca for channel='web':
      mix  = (0.60 - 0.50) * 0.10 = +0.01
      rate = 0.60 * (0.30 - 0.10) = +0.12
      contribution = +0.13
      pct_of_delta = 0.13 / 0.12 * 100 = 108.3333%
    Hand-computed Oaxaca for channel='retail':
      mix  = (0.40 - 0.50) * 0.10 = -0.01
      rate = 0.40 * (0.10 - 0.10) = 0.00
      contribution = -0.01
      pct_of_delta = -0.01 / 0.12 * 100 = -8.3333%
    Sum of contributions = +0.13 + (-0.01) = +0.12 == exact delta!
    """
    csv_path = tmp_path / "data" / "oaxaca.csv"
    csv_path.parent.mkdir(parents=True, exist_ok=True)
    rows = []
    for i in range(50):
        rows.append({"period": "oct", "channel": "web", "refunded": i < 5})
    for i in range(50):
        rows.append({"period": "oct", "channel": "retail", "refunded": i < 5})
    for i in range(60):
        rows.append({"period": "dec", "channel": "web", "refunded": i < 18})
    for i in range(40):
        rows.append({"period": "dec", "channel": "retail", "refunded": i < 4})

    with csv_path.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=["period", "channel", "refunded"])
        w.writeheader()
        w.writerows(rows)

    svc = DataStudioService(state_dir=state_dir)
    try:
        svc.pin_source({"path": str(csv_path), "alias": "oax"})
        res = svc.find_drivers(
            {
                "source": "oax",
                "target": {"id": "refund_rate", "fn": "rate", "where": {"col": "refunded", "op": "eq", "values": [True]}},
                "dimensions": ["channel"],
                "compare": {
                    "baseline": [{"col": "period", "op": "eq", "values": ["oct"]}],
                    "test": [{"col": "period", "op": "eq", "values": ["dec"]}],
                },
                "depth": 1,
            }
        )
        assert res["handle"] == "r1"
        segs = {s["values"]: s for s in res["segments"]}
        web = segs["web"]
        retail = segs["retail"]

        assert abs(web["mix"] - 0.01) < 1e-6
        assert abs(web["rate"] - 0.12) < 1e-6
        assert abs(web["contribution"] - 0.13) < 1e-6
        assert abs(web["pct_of_delta"] - 108.3333) < 1e-3

        assert abs(retail["mix"] - (-0.01)) < 1e-6
        assert abs(retail["rate"] - 0.0) < 1e-6
        assert abs(retail["contribution"] - (-0.01)) < 1e-6
        assert abs(web["contribution"] + retail["contribution"] - 0.12) < 1e-6
    finally:
        svc.close()


def test_find_drivers_single_population_depth2(state_dir: Path, data_dir: Path) -> None:
    svc = DataStudioService(state_dir=state_dir)
    try:
        svc.pin_source({"path": str(data_dir / "sales.parquet"), "alias": "sales"})
        res = svc.find_drivers(
            {
                "source": "sales",
                "target": {"id": "rev", "fn": "sum", "col": "revenue"},
                "depth": 2,
                "top_k": 5,
            }
        )
        assert res["handle"] == "r1"
        assert len(res["segments"]) > 0
        # Handle is readable via read_handle
        rh = svc.read_handle({"session": res["session"], "handle": res["handle"], "selector": "count"})
        assert rh["value"] == len(res["segments"])
    finally:
        svc.close()
