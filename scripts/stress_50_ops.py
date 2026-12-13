"""50-operation end-to-end stress & complex analysis test against the live Data Studio sidecar."""

from __future__ import annotations

import csv
import json
import os
import random
import time
import urllib.error
import urllib.request
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import duckdb
import openpyxl

OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))
STATE_DIR = Path("~/.gemini/antigravity/plugin_data/data-studio").expanduser()
DATA_DIR = Path(__file__).resolve().parent.parent / "examples" / "stress_50"


def find_sidecar() -> tuple[str, str]:
    info_path = STATE_DIR / "sidecar.json"
    if not info_path.exists():
        alt = Path("~/Library/Application Support/data_studio/sidecar.json").expanduser()
        if alt.exists():
            info_path = alt
        else:
            raise RuntimeError(f"sidecar.json not found at {info_path}")
    info = json.loads(info_path.read_text(encoding="utf-8"))
    return f"http://127.0.0.1:{info['port']}", info["token"]


def api_post(base: str, token: str, tool: str, args: dict[str, Any]) -> tuple[int, dict[str, Any]]:
    req = urllib.request.Request(
        f"{base}/api/{tool}",
        data=json.dumps(args).encode("utf-8"),
        method="POST",
        headers={"Content-Type": "application/json", "X-DS-Token": token},
    )
    try:
        with OPENER.open(req, timeout=60.0) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read().decode("utf-8"))


def generate_datasets() -> dict[str, Path]:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    rng = random.Random(2026)

    # 1. customers.csv (200 customers)
    cust_path = DATA_DIR / "customers.csv"
    tiers = ["free", "pro", "enterprise"]
    countries = ["US", "CA", "UK", "DE"]
    cust_rows = []
    for cid in range(1, 201):
        cust_rows.append(
            {
                "customer_id": f"c_{cid:04d}",
                "tier": rng.choices(tiers, weights=[0.5, 0.35, 0.15])[0],
                "country": rng.choices(countries, weights=[0.5, 0.25, 0.15, 0.10])[0],
                "signup_year": rng.choice([2024, 2025, 2026]),
            }
        )
    with cust_path.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=["customer_id", "tier", "country", "signup_year"], lineterminator="\n")
        w.writeheader()
        w.writerows(cust_rows)

    # 2. promo_codes.tsv
    tsv_path = DATA_DIR / "promo_codes.tsv"
    promos = [
        ("NONE", 0.0, "standard"),
        ("HOLIDAY10", 0.10, "seasonal"),
        ("VIP20", 0.20, "loyalty"),
        ("LAUNCH15", 0.15, "acquisition"),
    ]
    with tsv_path.open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f, delimiter="\t")
        w.writerow(["promo_code", "discount_pct", "campaign"])
        w.writerows(promos)

    # 3. store_meta.json
    json_path = DATA_DIR / "store_meta.json"
    stores = [
        {"region": "US", "currency": "USD", "tax_rate": 0.085, "warehouse": "us-central"},
        {"region": "CA", "currency": "CAD", "tax_rate": 0.13, "warehouse": "ca-east"},
        {"region": "UK", "currency": "GBP", "tax_rate": 0.20, "warehouse": "eu-west"},
        {"region": "DE", "currency": "EUR", "tax_rate": 0.19, "warehouse": "eu-central"},
    ]
    json_path.write_text(json.dumps(stores, indent=2), encoding="utf-8")

    # 4. sales.parquet (2,500 orders)
    pq_path = DATA_DIR / "sales.parquet"
    products = [
        ("Pixel 10", 899.0, 290),
        ("Pixel Buds", 199.0, 390),
        ("Nest Hub", 129.0, 250),
        ("Pixel Watch", 349.0, 330),
        ("Nest Cam", 179.0, 270),
        ("Tablet", 499.0, 310),
    ]
    channels = ["web", "retail", "partner"]
    start = date(2026, 10, 1)
    sales_rows = []
    for oid in range(1, 2501):
        dt = start + timedelta(days=rng.randint(0, 91))
        cid = f"c_{rng.randint(1, 200):04d}"
        region = rng.choices(["US", "CA", "UK", "DE"], weights=[0.50, 0.25, 0.15, 0.10])[0]
        channel = rng.choices(channels, weights=[0.60, 0.30, 0.10])[0]
        prod, price, lat = rng.choices(products, weights=[0.28, 0.22, 0.16, 0.14, 0.10, 0.10])[0]
        promo = rng.choices([p[0] for p in promos], weights=[0.55, 0.25, 0.10, 0.10])[0]
        rev = round(price * rng.uniform(0.85, 1.2), 2)
        latency_ms = max(60, int(rng.gauss(lat, 70)))
        coupon_note = None if promo == "NONE" else f"applied:{promo}"
        refund_p = 0.03
        if dt.month == 12 and channel == "web" and region == "CA":
            refund_p = 0.25
        elif dt.month == 12 and prod == "Pixel Buds":
            refund_p = 0.19
        refunded = rng.random() < refund_p
        sales_rows.append((oid, dt.isoformat(), cid, region, prod, channel, promo, coupon_note, rev, latency_ms, refunded))

    con = duckdb.connect(":memory:")
    con.execute(
        """
        CREATE TABLE s (
            order_id BIGINT, dt DATE, customer_id VARCHAR, region VARCHAR,
            product VARCHAR, channel VARCHAR, promo_code VARCHAR, coupon_note VARCHAR,
            revenue DOUBLE, latency_ms BIGINT, refunded BOOLEAN
        )
        """
    )
    con.executemany("INSERT INTO s VALUES (?,?,?,?,?,?,?,?,?,?,?)", sales_rows)
    con.execute(f"COPY s TO '{pq_path}' (FORMAT PARQUET)")
    con.close()

    # 5. clickstream.jsonl (600 events)
    jsonl_path = DATA_DIR / "clickstream.jsonl"
    events = []
    for i in range(600):
        events.append(
            {
                "event_id": i + 1,
                "customer_id": f"c_{rng.randint(1, 200):04d}",
                "event_type": rng.choices(["view", "add_to_cart", "checkout", "support"], weights=[0.5, 0.25, 0.18, 0.07])[0],
                "duration_ms": rng.randint(200, 12000),
            }
        )
    jsonl_path.write_text("\n".join(json.dumps(e) for e in events) + "\n", encoding="utf-8")

    # 6. targets.xlsx
    xlsx_path = DATA_DIR / "targets.xlsx"
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = "Q4"
    ws.append(["product", "q4_target", "owner"])
    ws.append(["Pixel 10", 600000.0, "ana"])
    ws.append(["Pixel Buds", 110000.0, "raj"])
    ws.append(["Nest Hub", 55000.0, "li"])
    ws.append(["Pixel Watch", 125000.0, "sam"])
    ws.append(["Nest Cam", 45000.0, "maya"])
    ws.append(["Tablet", 120000.0, "chen"])
    wb.save(xlsx_path)

    # 7. returns.duckdb
    ddb_path = DATA_DIR / "returns.duckdb"
    if ddb_path.exists():
        ddb_path.unlink()
    dcon = duckdb.connect(str(ddb_path))
    dcon.execute("CREATE TABLE returns (order_id BIGINT, reason VARCHAR, restocking_fee DOUBLE)")
    ret_rows = [
        (r[0], rng.choice(["defective", "changed_mind", "late_delivery", "wrong_item"]), round(r[8] * 0.05, 2))
        for r in sales_rows
        if r[10]
    ]
    dcon.executemany("INSERT INTO returns VALUES (?,?,?)", ret_rows)
    dcon.close()

    return {
        "sales": pq_path,
        "customers": cust_path,
        "promo_codes": tsv_path,
        "store_meta": json_path,
        "clickstream": jsonl_path,
        "targets": xlsx_path,
        "returns": ddb_path,
    }


def main() -> None:
    base, token = find_sidecar()
    files = generate_datasets()
    results: list[dict[str, Any]] = []

    def run_op(num: int, name: str, fn: Any) -> Any:
        t0 = time.perf_counter()
        out = fn()
        ms = round((time.perf_counter() - t0) * 1000, 1)
        results.append({"op": num, "name": name, "ok": True, "ms": ms, "summary": out.get("summary", "") if isinstance(out, dict) else ""})
        return out

    def must_ok(tool: str, args: dict[str, Any]) -> dict[str, Any]:
        code, body = api_post(base, token, tool, args)
        assert code == 200 and "error" not in body, f"{tool} failed ({code}): {body}"
        return body

    def must_err(tool: str, args: dict[str, Any], expected_code: str) -> dict[str, Any]:
        code, body = api_post(base, token, tool, args)
        assert code >= 400 and body.get("error", {}).get("code") == expected_code, f"Expected {expected_code}, got ({code}): {body}"
        return body

    # --- Phase A: Multi-format pinning (Ops 1-9) ---
    sess = run_op(1, "session_open", lambda: must_ok("session_open", {"title": "50-Op Complex Analysis"}))
    sid = sess["sid"]

    run_op(2, "pin_source(parquet/view)", lambda: must_ok("pin_source", {"session": sid, "path": str(files["sales"]), "alias": "sales", "mode": "auto"}))
    run_op(3, "pin_source(csv/table)", lambda: must_ok("pin_source", {"session": sid, "path": str(files["customers"]), "alias": "customers", "mode": "auto"}))
    run_op(4, "pin_source(tsv/table)", lambda: must_ok("pin_source", {"session": sid, "path": str(files["promo_codes"]), "alias": "promo_codes", "mode": "auto"}))
    run_op(5, "pin_source(json/table)", lambda: must_ok("pin_source", {"session": sid, "path": str(files["store_meta"]), "alias": "store_meta", "mode": "auto"}))
    run_op(6, "pin_source(jsonl/table)", lambda: must_ok("pin_source", {"session": sid, "path": str(files["clickstream"]), "alias": "clickstream", "mode": "auto"}))
    run_op(7, "pin_source(xlsx/Q4)", lambda: must_ok("pin_source", {"session": sid, "path": str(files["targets"]), "alias": "targets", "sheet": "Q4"}))
    run_op(8, "pin_source(duckdb/READ_ONLY)", lambda: must_ok("pin_source", {"session": sid, "path": str(files["returns"]), "alias": "returns", "table": "returns"}))
    ls = run_op(9, "list_sources(7 pinned)", lambda: must_ok("list_sources", {"session": sid}))
    assert len(ls["sources"]) == 7

    # --- Phase B: All view_state filters, metrics, buckets, charts (Ops 10-25) ---
    h_global = run_op(10, "view_state: global 7-metric agg", lambda: must_ok("query", {"session": sid, "view_state": {
        "source": "sales",
        "metrics": [
            {"id": "n", "fn": "count"},
            {"id": "rev", "fn": "sum", "col": "revenue"},
            {"id": "avg_rev", "fn": "avg", "col": "revenue"},
            {"id": "min_lat", "fn": "min", "col": "latency_ms"},
            {"id": "max_lat", "fn": "max", "col": "latency_ms"},
            {"id": "custs", "fn": "count_distinct", "col": "customer_id"},
            {"id": "approx_custs", "fn": "approx_count_distinct", "col": "customer_id"},
        ],
    }}))

    vs_in = {
        "source": "sales",
        "filters": [{"col": "region", "op": "in", "values": ["US", "CA"]}],
        "by": ["product"],
        "metrics": [{"id": "rev", "fn": "sum", "col": "revenue"}, {"id": "orders", "fn": "count"}],
        "sort": [{"metric": "rev", "dir": "desc"}],
        "limit": 10,
    }
    h_in = run_op(11, "view_state: filter in + sort desc", lambda: must_ok("query", {"session": sid, "view_state": vs_in}))

    run_op(12, "view_state: filter not_in", lambda: must_ok("query", {"session": sid, "view_state": {
        "source": "sales",
        "filters": [{"col": "channel", "op": "not_in", "values": ["partner"]}],
        "by": ["channel"],
        "metrics": [{"id": "n", "fn": "count"}],
    }}))

    run_op(13, "view_state: filters eq + ne", lambda: must_ok("query", {"session": sid, "view_state": {
        "source": "sales",
        "filters": [
            {"col": "region", "op": "eq", "values": ["US"]},
            {"col": "product", "op": "ne", "values": ["Tablet"]},
        ],
        "by": ["product"],
        "metrics": [{"id": "rev", "fn": "sum", "col": "revenue"}],
    }}))

    run_op(14, "view_state: filters lt/le/gt/ge", lambda: must_ok("query", {"session": sid, "view_state": {
        "source": "sales",
        "filters": [
            {"col": "latency_ms", "op": "gt", "values": [150]},
            {"col": "latency_ms", "op": "ge", "values": [200]},
            {"col": "latency_ms", "op": "lt", "values": [600]},
            {"col": "latency_ms", "op": "le", "values": [500]},
        ],
        "metrics": [{"id": "n", "fn": "count"}, {"id": "avg_lat", "fn": "avg", "col": "latency_ms"}],
    }}))

    run_op(15, "view_state: between + date_range", lambda: must_ok("query", {"session": sid, "view_state": {
        "source": "sales",
        "filters": [{"col": "revenue", "op": "between", "values": [100, 950]}],
        "date_range": {"col": "dt", "start": "2026-11-01", "end": "2026-12-31"},
        "by": ["region"],
        "metrics": [{"id": "rev", "fn": "sum", "col": "revenue"}],
    }}))

    run_op(16, "view_state: is_null + not_null", lambda: must_ok("query", {"session": sid, "view_state": {
        "source": "sales",
        "filters": [{"col": "coupon_note", "op": "not_null"}],
        "by": ["promo_code"],
        "metrics": [{"id": "n", "fn": "count"}],
    }}))
    # Also test is_null in a combined op check
    must_ok("query", {"session": sid, "view_state": {
        "source": "sales",
        "filters": [{"col": "coupon_note", "op": "is_null"}],
        "metrics": [{"id": "no_coupon_n", "fn": "count"}],
    }})

    run_op(17, "view_state: filter like 'Pixel%'", lambda: must_ok("query", {"session": sid, "view_state": {
        "source": "sales",
        "filters": [{"col": "product", "op": "like", "values": ["Pixel%"]}],
        "by": ["product"],
        "metrics": [{"id": "rev", "fn": "sum", "col": "revenue"}],
    }}))

    run_op(18, "view_state: conditional sum + rate", lambda: must_ok("query", {"session": sid, "view_state": {
        "source": "sales",
        "by": ["region"],
        "metrics": [
            {"id": "web_rev", "fn": "sum", "col": "revenue", "where": {"col": "channel", "op": "eq", "values": ["web"]}},
            {"id": "refund_rate", "fn": "rate", "where": {"col": "refunded", "op": "eq", "values": [True]}},
        ],
    }}))

    run_op(19, "view_state: p50/p90/p99 quantiles + having", lambda: must_ok("query", {"session": sid, "view_state": {
        "source": "sales",
        "by": ["product"],
        "metrics": [
            {"id": "orders", "fn": "count"},
            {"id": "p50", "fn": "quantile", "col": "latency_ms", "q": 0.5},
            {"id": "p90", "fn": "quantile", "col": "latency_ms", "q": 0.9},
            {"id": "p99", "fn": "quantile", "col": "latency_ms", "q": 0.99},
        ],
        "having": [{"metric": "orders", "op": ">=", "value": 100}],
        "sort": [{"metric": "p90", "dir": "desc"}],
    }}))

    run_op(20, "view_state: date bucket day", lambda: must_ok("query", {"session": sid, "view_state": {
        "source": "sales",
        "date_range": {"col": "dt", "start": "2026-12-01", "end": "2026-12-15"},
        "by": [{"col": "dt", "bucket": "day"}],
        "metrics": [{"id": "rev", "fn": "sum", "col": "revenue"}],
    }}))

    run_op(21, "view_state: date bucket week + series line", lambda: must_ok("query", {"session": sid, "view_state": {
        "source": "sales",
        "by": [{"col": "dt", "bucket": "week"}],
        "series": "channel",
        "metrics": [{"id": "rev", "fn": "sum", "col": "revenue"}],
        "chart": {"type": "line", "y": ["rev"]},
    }}))

    run_op(22, "view_state: date bucket month + 2 by pivot", lambda: must_ok("query", {"session": sid, "view_state": {
        "source": "sales",
        "by": [{"col": "dt", "bucket": "month"}, "region"],
        "series": "channel",
        "metrics": [{"id": "rev", "fn": "sum", "col": "revenue"}],
        "chart": {"type": "pivot", "y": ["rev"]},
    }}))

    run_op(23, "view_state: detail rows projection", lambda: must_ok("query", {"session": sid, "view_state": {
        "source": "sales",
        "columns": ["order_id", "dt", "product", "revenue", "refunded"],
        "sort": [{"col": "revenue", "dir": "desc"}],
        "limit": 25,
    }}))

    run_op(24, "view_state: hist chart linear", lambda: must_ok("query", {"session": sid, "view_state": {
        "source": "sales",
        "columns": ["latency_ms"],
        "chart": {"type": "hist", "col": "latency_ms", "scale": "linear", "bucket_width": 50},
        "limit": 200,
    }}))

    run_op(25, "view_state: scatter + heatmap charts", lambda: (
        must_ok("query", {"session": sid, "view_state": {
            "source": "sales",
            "by": ["product"],
            "metrics": [{"id": "rev", "fn": "sum", "col": "revenue"}, {"id": "p90", "fn": "quantile", "col": "latency_ms", "q": 0.9}],
            "chart": {"type": "scatter", "x": "rev", "y": ["p90"]},
        }}),
        must_ok("query", {"session": sid, "view_state": {
            "source": "sales",
            "by": ["region"],
            "series": "channel",
            "metrics": [{"id": "rev", "fn": "sum", "col": "revenue"}],
            "chart": {"type": "heatmap", "y": ["rev"]},
        }}),
    )[1])

    # --- Phase C: Complex Free-Form SQL, Multi-Format Joins & Window Functions (Ops 26-31) ---
    h_join2 = run_op(26, "sql: 2-way join (Parquet x XLSX)", lambda: must_ok("query", {"session": sid, "sql": (
        "SELECT s.product, t.owner, ROUND(SUM(s.revenue), 2) AS actual_rev, t.q4_target, "
        "ROUND(SUM(s.revenue)/t.q4_target*100, 1) AS attainment_pct "
        "FROM sales s JOIN targets t ON s.product = t.product "
        "GROUP BY s.product, t.owner, t.q4_target ORDER BY attainment_pct DESC"
    )}))

    run_op(27, "sql: 3-way join (Parquet x CSV x DuckDB)", lambda: must_ok("query", {"session": sid, "sql": (
        "SELECT c.tier, r.reason, COUNT(*) AS return_cnt, ROUND(SUM(r.restocking_fee), 2) AS total_fees "
        "FROM sales s JOIN customers c ON s.customer_id = c.customer_id "
        "JOIN returns r ON s.order_id = r.order_id "
        "GROUP BY c.tier, r.reason ORDER BY return_cnt DESC LIMIT 10"
    )}))

    run_op(28, "sql: 4-way join (Parquet x TSV x JSON x CSV)", lambda: must_ok("query", {"session": sid, "sql": (
        "SELECT sm.warehouse, p.campaign, c.tier, "
        "ROUND(SUM(s.revenue * (1.0 - p.discount_pct) * (1.0 + sm.tax_rate)), 2) AS net_taxed_rev "
        "FROM sales s "
        "JOIN promo_codes p ON s.promo_code = p.promo_code "
        "JOIN store_meta sm ON s.region = sm.region "
        "JOIN customers c ON s.customer_id = c.customer_id "
        "GROUP BY sm.warehouse, p.campaign, c.tier ORDER BY net_taxed_rev DESC LIMIT 12"
    )}))

    run_op(29, "sql: multi-CTE + window RANK & running sum", lambda: must_ok("query", {"session": sid, "sql": (
        "WITH weekly AS ("
        "  SELECT DATE_TRUNC('week', dt) AS wk, SUM(revenue) AS wk_rev FROM sales GROUP BY 1"
        "), ranked AS ("
        "  SELECT wk, ROUND(wk_rev, 2) AS wk_rev, "
        "         ROUND(SUM(wk_rev) OVER (ORDER BY wk), 2) AS cum_rev, "
        "         RANK() OVER (ORDER BY wk_rev DESC) AS rev_rank "
        "  FROM weekly"
        ") SELECT * FROM ranked ORDER BY wk"
    )}))

    run_op(30, "sql: JSONL clickstream x CSV customers", lambda: must_ok("query", {"session": sid, "sql": (
        "SELECT c.tier, e.event_type, COUNT(*) AS events, ROUND(AVG(e.duration_ms), 1) AS avg_dur_ms "
        "FROM clickstream e JOIN customers c ON e.customer_id = c.customer_id "
        "GROUP BY c.tier, e.event_type ORDER BY c.tier, events DESC"
    )}))

    h_l0 = run_op(31, "query: L0 cache hit verification", lambda: must_ok("query", {"session": sid, "view_state": vs_in}))
    assert h_l0["l0_hit"] is True and h_l0["handle"] == h_in["handle"]

    # --- Phase D: SQL-only find_drivers (Ops 32-35) ---
    run_op(32, "find_drivers: single-pop sum revenue (depth=1)", lambda: must_ok("find_drivers", {
        "session": sid, "source": "sales",
        "target": {"id": "rev", "fn": "sum", "col": "revenue"},
        "depth": 1, "top_k": 5,
    }))

    run_op(33, "find_drivers: single-pop avg latency (depth=2)", lambda: must_ok("find_drivers", {
        "session": sid, "source": "sales",
        "target": {"id": "lat", "fn": "avg", "col": "latency_ms"},
        "depth": 2, "top_k": 5,
    }))

    h_drv_cmp = run_op(34, "find_drivers: compare Oct vs Dec refund_rate", lambda: must_ok("find_drivers", {
        "session": sid, "source": "sales",
        "target": {"id": "refund_rate", "fn": "rate", "where": {"col": "refunded", "op": "eq", "values": [True]}},
        "dimensions": ["region", "channel", "product"],
        "compare": {
            "baseline": [{"col": "dt", "op": "between", "values": ["2026-10-01", "2026-10-31"]}],
            "test": [{"col": "dt", "op": "between", "values": ["2026-12-01", "2026-12-31"]}],
        },
        "depth": 2, "top_k": 6,
    }))

    run_op(35, "find_drivers: compare US vs CA avg revenue", lambda: must_ok("find_drivers", {
        "session": sid, "source": "sales",
        "target": {"id": "avg_rev", "fn": "avg", "col": "revenue"},
        "dimensions": ["product", "channel"],
        "compare": {
            "baseline": [{"col": "region", "op": "eq", "values": ["US"]}],
            "test": [{"col": "region", "op": "eq", "values": ["CA"]}],
        },
        "depth": 1, "min_share": 0.05, "top_k": 5,
    }))

    # --- Phase E: Handles, Selectors, Templates & Exports (Ops 36-43) ---
    run_op(36, "read_handle: paginated offset=2 limit=3", lambda: must_ok("read_handle", {"session": sid, "handle": h_join2["handle"], "offset": 2, "limit": 3}))
    run_op(37, "read_handle: selector count", lambda: must_ok("read_handle", {"session": sid, "handle": h_join2["handle"], "selector": "count"}))
    run_op(38, "read_handle: selector row1.product", lambda: must_ok("read_handle", {"session": sid, "handle": h_join2["handle"], "selector": "row1.product"}))
    run_op(39, "read_handle: selectors sum/mean/min/max", lambda: {
        "sum": must_ok("read_handle", {"session": sid, "handle": h_in["handle"], "selector": "sum(rev)"})["value"],
        "mean": must_ok("read_handle", {"session": sid, "handle": h_in["handle"], "selector": "mean(rev)"})["value"],
        "min": must_ok("read_handle", {"session": sid, "handle": h_in["handle"], "selector": "min(rev)"})["value"],
        "max": must_ok("read_handle", {"session": sid, "handle": h_in["handle"], "selector": "max(rev)"})["value"],
    })

    run_op(40, "render_insight: multi-handle template", lambda: must_ok("render_insight", {
        "session": sid,
        "template": (
            f"Total Q4 revenue: ${{{{{h_global['handle']}#row1.rev:,.2f}}}} across {{{{{h_global['handle']}#row1.n:,d}}}} orders. "
            f"Top attainment: {{{{{h_join2['handle']}#row1.product}}}} ({{{{{h_join2['handle']}#row1.attainment_pct}}}}%).\n\n"
            f"{{{{table:{h_join2['handle']}:cols=product,owner,attainment_pct:limit=4}}}}"
        ),
    }))

    run_op(41, "export(csv)", lambda: must_ok("export", {"session": sid, "handle": h_join2["handle"], "format": "csv"}))
    run_op(42, "export(parquet + json)", lambda: (
        must_ok("export", {"session": sid, "handle": h_join2["handle"], "format": "parquet"}),
        must_ok("export", {"session": sid, "handle": h_join2["handle"], "format": "json"}),
    )[1])
    run_op(43, "export(markdown)", lambda: must_ok("export", {"session": sid, "handle": h_join2["handle"], "format": "markdown"}))

    # --- Phase F: Negative Security, Staleness & Session Lifecycle (Ops 44-50) ---
    run_op(44, "negative: INVALID_VIEW_STATE error paths", lambda: must_err("query", {
        "session": sid,
        "view_state": {
            "source": "sales",
            "filters": [{"col": "nonexistent", "op": "eq", "values": ["x"]}],
            "metrics": [{"id": "bad", "fn": "sum", "col": "product"}, {"id": "bad_rate", "fn": "rate"}],
        },
    }, "INVALID_VIEW_STATE"))

    run_op(45, "negative: sqlguard (read_csv, ATTACH, COPY, PRAGMA, unpinned)", lambda: [
        must_err("query", {"session": sid, "sql": q}, "SQL_NOT_ALLOWED")
        for q in [
            "SELECT * FROM read_csv('/etc/passwd')",
            "ATTACH '/tmp/x.duckdb' AS x",
            "COPY sales TO '/tmp/out.csv'",
            "PRAGMA database_list",
            "SELECT * FROM secret_table",
            "SELECT 1; SELECT 2",
        ]
    ][0])

    esc_link = DATA_DIR / "escape_link.csv"
    if esc_link.exists() or esc_link.is_symlink():
        esc_link.unlink()
    os.symlink("/etc/hosts", esc_link)
    try:
        run_op(46, "negative: PATH_NOT_ALLOWED (symlink escape)", lambda: must_err("pin_source", {
            "session": sid, "path": str(esc_link),
        }, "PATH_NOT_ALLOWED"))
    finally:
        esc_link.unlink()

    def _staleness_and_repin() -> dict[str, Any]:
        time.sleep(0.02)
        with files["customers"].open("a", encoding="utf-8") as f:
            f.write("c_0201,enterprise,US,2026\n")
        q_stale = must_ok("query", {"session": sid, "view_state": {"source": "customers", "metrics": [{"id": "n", "fn": "count"}]}})
        assert "customers" in q_stale["stale_sources"], f"Expected stale customers, got {q_stale}"
        must_ok("pin_source", {"session": sid, "path": str(files["customers"]), "alias": "customers", "mode": "table"})
        q_fresh = must_ok("query", {"session": sid, "view_state": {"source": "customers", "metrics": [{"id": "n", "fn": "count"}]}})
        assert q_fresh["stale_sources"] == [] and q_fresh["preview_rows"][0]["n"] == 201
        return q_fresh

    run_op(47, "staleness detection -> re-pin -> fresh (201 rows)", _staleness_and_repin)

    run_op(48, "unpin_source(promo_codes)", lambda: must_ok("unpin_source", {"session": sid, "alias": "promo_codes"}))

    def _session_zip_roundtrip() -> dict[str, Any]:
        z = must_ok("session_export", {"sid": sid})
        imp = must_ok("session_import", {"path": z["path"]})
        rh = must_ok("read_handle", {"session": imp["sid"], "handle": "r1", "selector": "count"})
        assert rh["value"] >= 1
        return imp

    imp_sess = run_op(49, "session_export + session_import round-trip", _session_zip_roundtrip)

    def _session_lifecycle() -> dict[str, Any]:
        sl = must_ok("session_list", {})
        assert any(s["sid"] == sid for s in sl["sessions"])
        must_ok("session_archive", {"sid": imp_sess["sid"]})
        must_ok("session_delete", {"sid": imp_sess["sid"]})
        return must_ok("session_use", {"sid": sid})

    run_op(50, "session_list + archive + delete + session_use", _session_lifecycle)

    total_ms = sum(r["ms"] for r in results)
    print(json.dumps({
        "passed": len(results),
        "total": 50,
        "total_wall_ms": round(total_ms, 1),
        "session_id": sid,
        "global_handle": h_global["handle"],
        "global_rev": h_global["preview_rows"][0]["rev"],
        "global_orders": h_global["preview_rows"][0]["n"],
        "join_handle": h_join2["handle"],
        "top_attainment": h_join2["preview_rows"][0],
        "drivers_handle": h_drv_cmp["handle"],
        "top_driver": h_drv_cmp["segments"][0],
        "ops": results,
    }, indent=2))


if __name__ == "__main__":
    main()
