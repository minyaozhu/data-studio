"""Core business logic shared by the sidecar HTTP server and MCP server."""

from __future__ import annotations

import os
import queue
import threading
import time
from pathlib import Path
from typing import Any

import duckdb

from . import engine, handles, paths, sources, sqlguard, store, view_state
from .paths import DataStudioError


class EventBroker:
    """Thread-safe pub/sub broker for Server-Sent Events (SSE)."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._subs: list[queue.Queue[dict[str, Any]]] = []

    def subscribe(self) -> queue.Queue[dict[str, Any]]:
        q: queue.Queue[dict[str, Any]] = queue.Queue(maxsize=128)
        with self._lock:
            self._subs.append(q)
        return q

    def unsubscribe(self, q: queue.Queue[dict[str, Any]]) -> None:
        with self._lock:
            if q in self._subs:
                self._subs.remove(q)

    def publish(self, event: str, data: dict[str, Any]) -> None:
        msg = {"event": event, "data": data}
        with self._lock:
            subs = list(self._subs)
        for q in subs:
            try:
                q.put_nowait(msg)
            except queue.Full:
                pass


class DataStudioService:
    def __init__(self, state_dir: str | Path | None = None) -> None:
        self.state_dir = paths.get_state_dir(state_dir)
        self.config = paths.load_config(self.state_dir)
        self.store = store.MetaStore(self.state_dir)
        self.pool = engine.EnginePool(self.state_dir)
        self.events = EventBroker()
        self._active_sid_by_conv: dict[str, str] = {}

    def close(self) -> None:
        self.pool.close_all()
        self.store.close()

    def _resolve_session(self, args: dict[str, Any]) -> str:
        sid = args.get("session") or args.get("sid")
        conv_id = args.get("conversation_id") or os.environ.get("ANTIGRAVITY_CONVERSATION_ID")
        if sid:
            sess = self.store.get_or_create_session(sid=sid, conversation_id=conv_id)
            return sess["sid"]
        if conv_id and conv_id in self._active_sid_by_conv:
            cached_sid = self._active_sid_by_conv[conv_id]
            if self.store.get_session(cached_sid):
                return cached_sid
        sess = self.store.get_or_create_session(conversation_id=conv_id)
        if conv_id:
            self._active_sid_by_conv[conv_id] = sess["sid"]
        return sess["sid"]

    def _disk_usage_bytes(self) -> int:
        total = 0
        for sub in ("sessions", "results"):
            root = self.state_dir / sub
            if not root.exists():
                continue
            for dirpath, _, filenames in os.walk(root):
                for fn in filenames:
                    try:
                        total += os.path.getsize(os.path.join(dirpath, fn))
                    except OSError:
                        pass
        return total

    def _enforce_disk_cap(self, active_sid: str) -> None:
        cap_bytes = int(float(self.config.get("disk_cap_gib", 20.0)) * (1024**3))
        if self._disk_usage_bytes() <= cap_bytes:
            return
        # 1. Drop LRU materialized tables in non-active sessions
        for src in self.store.list_materialized_lru(exclude_sid=active_sid):
            if self._disk_usage_bytes() <= cap_bytes:
                return
            eng = self.pool.get(src["sid"])
            qalias = '"' + src["alias"].replace('"', '""') + '"'
            try:
                eng.execute_with_timeout(f"DROP VIEW IF EXISTS {qalias}")
                eng.execute_with_timeout(f"DROP TABLE IF EXISTS s.{qalias}")
            except Exception:
                pass
            self.store.delete_source(src["sid"], src["alias"])

        # 2. Delete oldest result Parquet files (mark handles evicted=1)
        for h in self.store.list_oldest_non_evicted_handles():
            if self._disk_usage_bytes() <= cap_bytes:
                return
            pq = handles.handle_parquet_path(self.state_dir, h["sid"], h["hid"])
            try:
                if pq.exists():
                    pq.unlink()
            except OSError:
                pass
            self.store.mark_handle_evicted(h["sid"], h["hid"], True)

    # --- Tool Implementations ---

    def pin_source(self, args: dict[str, Any]) -> dict[str, Any]:
        sid = self._resolve_session(args)
        eng = self.pool.get(sid)
        sources.rehydrate_session(self.store, eng, sid)
        res = sources.pin_source(
            store=self.store,
            eng=eng,
            sid=sid,
            config=self.config,
            path=args["path"],
            alias=args.get("alias"),
            mode=args.get("mode", "auto"),
            sheet=args.get("sheet"),
            table=args.get("table"),
            csv_options=args.get("csv_options"),
        )
        self._enforce_disk_cap(sid)
        self.events.publish("source_pinned", {"sid": sid, "alias": res["alias"]})
        return {"session": sid, **res}

    def list_sources(self, args: dict[str, Any]) -> dict[str, Any]:
        sid = self._resolve_session(args)
        srcs = self.store.list_sources(sid)
        out = []
        for s in srcs:
            out.append(
                {
                    "alias": s["alias"],
                    "path": s["path"],
                    "format": s["format"],
                    "mode": s["mode"],
                    "rows": s["row_count"],
                    "bytes": s["bytes"],
                    "pin_ms": (s.get("options") or {}).get("pin_ms"),
                    "columns": s["schema"],
                    "stale": sources.check_staleness(s),
                }
            )
        return {"session": sid, "sources": out}

    def preview_source(self, args: dict[str, Any]) -> dict[str, Any]:
        sid = self._resolve_session(args)
        alias = args.get("alias")
        if not alias:
            raise DataStudioError("INVALID_VIEW_STATE", "alias is required", path="alias")
        src = self.store.get_source(sid, alias)
        if not src:
            raise DataStudioError("SOURCE_NOT_PINNED", f"Source {alias!r} is not pinned in session {sid}", path="alias")
        limit = max(1, min(200, int(args.get("limit", 50))))
        eng = self.pool.get(sid)
        sources.rehydrate_session(self.store, eng, sid)
        qalias = '"' + alias.replace('"', '""') + '"'
        t0 = time.perf_counter()
        cols, raw_rows = eng.execute_with_timeout(f"SELECT * FROM {qalias} LIMIT {limit}")
        wall_ms = max(1, int((time.perf_counter() - t0) * 1000))
        rows = [{c: sources._json_safe(v) for c, v in zip(cols, r, strict=True)} for r in raw_rows]
        return {
            "session": sid,
            "alias": alias,
            "format": src["format"],
            "mode": src["mode"],
            "total_rows": src["row_count"],
            "columns": cols,
            "rows": rows,
            "wall_ms": wall_ms,
        }

    def unpin_source(self, args: dict[str, Any]) -> dict[str, Any]:
        sid = self._resolve_session(args)
        alias = args.get("alias")
        if not alias:
            raise DataStudioError("INVALID_VIEW_STATE", "alias is required", path="alias")
        src = self.store.get_source(sid, alias)
        if not src:
            return {"session": sid, "dropped": False}
        eng = self.pool.get(sid)
        sources.rehydrate_session(self.store, eng, sid)
        qalias = '"' + alias.replace('"', '""') + '"'
        try:
            eng.execute_with_timeout(f"DROP VIEW IF EXISTS {qalias}")
            if src["mode"] == "table":
                eng.execute_with_timeout(f"DROP TABLE IF EXISTS s.{qalias}")
        except Exception:
            pass
        dropped = self.store.delete_source(sid, alias)
        self.events.publish("source_unpinned", {"sid": sid, "alias": alias})
        return {"session": sid, "dropped": dropped}

    def query(self, args: dict[str, Any]) -> dict[str, Any]:
        sid = self._resolve_session(args)
        vs = args.get("view_state")
        raw_sql = args.get("sql")
        if (vs is None and raw_sql is None) or (vs is not None and raw_sql is not None):
            raise DataStudioError(
                "INVALID_VIEW_STATE",
                "Provide exactly one of view_state or sql",
            )

        eng = self.pool.get(sid)
        sources.rehydrate_session(self.store, eng, sid)

        all_sources = {s["alias"]: s for s in self.store.list_sources(sid)}
        timeout_s = float(args.get("timeout_s") or self.config.get("default_timeout_s", 60))
        max_rows = int(args.get("max_rows") or self.config.get("max_result_rows", 1_000_000))
        parent_hids = args.get("parent_hids") or []

        if vs is not None:
            src_alias = vs.get("source") if isinstance(vs, dict) else None
            if not src_alias or src_alias not in all_sources:
                raise DataStudioError(
                    "SOURCE_NOT_PINNED",
                    f"Source {src_alias!r} is not pinned in session {sid}",
                    path="source",
                )
            src_rec = all_sources[src_alias]
            norm_vs = view_state.normalize(vs, src_rec["schema"])
            errs = view_state.validate(norm_vs, src_rec["schema"], max_rows=max(max_rows, 10000))
            if errs:
                raise DataStudioError(
                    "INVALID_VIEW_STATE",
                    f"view_state validation failed with {len(errs)} error(s)",
                    path=errs[0]["path"],
                    details=errs,
                )
            sql = view_state.to_sql(norm_vs, src_rec["schema"])
            kind = "query"
            ref_aliases = [src_alias]
            stored_vs = norm_vs
        else:
            ref_aliases = sqlguard.validate_sql(raw_sql, set(all_sources.keys()))
            sql = raw_sql.strip()
            kind = "sql"
            stored_vs = None

        ref_sources = [all_sources[a] for a in ref_aliases if a in all_sources]
        stale_sources = [s["alias"] for s in ref_sources if sources.check_staleness(s)]
        plan_key = handles.compute_plan_key(sql, ref_sources)
        self.store.touch_sources(sid, ref_aliases)

        # L0 cache lookup
        l0 = self.store.get_l0(plan_key, sid)
        if l0:
            cached_h = self.store.get_handle(sid, l0["hid"])
            if cached_h and not cached_h["evicted"]:
                pq = handles.handle_parquet_path(self.state_dir, sid, cached_h["hid"])
                if pq.exists():
                    preview = handles.read_handle_parquet(pq, cached_h["sha256"], offset=0, limit=50)
                    first_col = cached_h["columns"][0]["name"] if cached_h["columns"] else "col"
                    return {
                        "session": sid,
                        "handle": cached_h["hid"],
                        "engine_badge": "○ L0 hit · 1 ms",
                        "l0_hit": True,
                        "row_count": cached_h["row_count"],
                        "columns": cached_h["columns"],
                        "preview_rows": preview["rows"],
                        "sql": cached_h["sql"],
                        "truncated": False,
                        "stale_sources": stale_sources,
                        "cite_example": f"[{cached_h['hid']}#row1.{first_col}]",
                    }

        # Execute query and materialize handle Parquet
        t0 = time.perf_counter()
        tmp_pq = self.state_dir / "tmp" / f"res_{sid}_{time.time_ns()}.parquet"
        cols, row_count, truncated = eng.copy_query_to_parquet(
            sql,
            tmp_pq,
            max_rows=min(max_rows, int(self.config.get("max_result_rows", 1_000_000))),
            timeout_s=timeout_s,
        )
        wall_ms = max(1, int((time.perf_counter() - t0) * 1000))
        sha = handles.file_sha256(tmp_pq)

        hid = self.store.allocate_and_insert_handle(
            {
                "sid": sid,
                "kind": kind,
                "source_aliases": ref_aliases,
                "view_state": stored_vs,
                "sql": sql,
                "plan_key": plan_key,
                "row_count": row_count,
                "columns": cols,
                "sha256": sha,
                "wall_ms": wall_ms,
                "parent_hids": parent_hids,
            }
        )
        final_pq = handles.handle_parquet_path(self.state_dir, sid, hid)
        final_pq.parent.mkdir(parents=True, exist_ok=True)
        tmp_pq.replace(final_pq)
        self.store.put_l0(plan_key, sid, hid)
        self._enforce_disk_cap(sid)

        preview = handles.read_handle_parquet(final_pq, sha, offset=0, limit=50)
        first_col = cols[0]["name"] if cols else "col"
        self.events.publish("handle_created", {"sid": sid, "hid": hid, "kind": kind})

        return {
            "session": sid,
            "handle": hid,
            "engine_badge": f"⚡ duckdb · {wall_ms} ms",
            "l0_hit": False,
            "row_count": row_count,
            "columns": cols,
            "preview_rows": preview["rows"],
            "sql": sql,
            "truncated": truncated,
            "stale_sources": stale_sources,
            "cite_example": f"[{hid}#row1.{first_col}]",
        }

    def read_handle(self, args: dict[str, Any]) -> dict[str, Any]:
        sid = self._resolve_session(args)
        hid = args.get("handle")
        if not hid:
            raise DataStudioError("INVALID_VIEW_STATE", "handle is required", path="handle")
        h = self.store.get_handle(sid, hid)
        if not h:
            raise DataStudioError("ENGINE_ERROR", f"Handle {hid!r} not found in session {sid}")

        pq = handles.handle_parquet_path(self.state_dir, sid, hid)
        # Re-run SQL transparently if handle was evicted
        if h["evicted"] or not pq.exists():
            eng = self.pool.get(sid)
            sources.rehydrate_session(self.store, eng, sid)
            eng.copy_query_to_parquet(h["sql"], pq)
            self.store.mark_handle_evicted(sid, hid, False)

        return handles.read_handle_parquet(
            pq,
            h["sha256"],
            offset=int(args.get("offset", 0)),
            limit=int(args.get("limit", 50)),
            selector=args.get("selector"),
        )

    def find_drivers(self, args: dict[str, Any]) -> dict[str, Any]:
        from . import drivers

        sid = self._resolve_session(args)
        eng = self.pool.get(sid)
        sources.rehydrate_session(self.store, eng, sid)
        res = drivers.run_find_drivers(
            store=self.store,
            eng=eng,
            state_dir=self.state_dir,
            sid=sid,
            args=args,
        )
        self.events.publish("handle_created", {"sid": sid, "hid": res["handle"], "kind": "drivers"})
        return {"session": sid, **res}

    def export(self, args: dict[str, Any]) -> dict[str, Any]:
        from . import render

        sid = self._resolve_session(args)
        hid = args.get("handle")
        fmt = args.get("format", "csv")
        if not hid:
            raise DataStudioError("INVALID_VIEW_STATE", "handle is required", path="handle")
        h = self.store.get_handle(sid, hid)
        if not h:
            raise DataStudioError("ENGINE_ERROR", f"Handle {hid!r} not found in session {sid}")
        pq = handles.handle_parquet_path(self.state_dir, sid, hid)
        if h["evicted"] or not pq.exists():
            eng = self.pool.get(sid)
            sources.rehydrate_session(self.store, eng, sid)
            eng.copy_query_to_parquet(h["sql"], pq)
            self.store.mark_handle_evicted(sid, hid, False)
        res = render.export_handle(pq, hid, fmt, args.get("dest"), self.state_dir, self.config)
        exp_hid = self.store.allocate_and_insert_handle(
            {
                "sid": sid,
                "kind": "export",
                "source_aliases": h.get("source_aliases") or [],
                "view_state": None,
                "sql": f"-- export {hid} as {fmt} -> {res['path']}",
                "plan_key": None,
                "row_count": h["row_count"],
                "columns": h["columns"],
                "sha256": h["sha256"],
                "wall_ms": 1,
                "parent_hids": [hid],
            }
        )
        self.events.publish("handle_created", {"sid": sid, "hid": exp_hid, "kind": "export"})
        return {**res, "handle": exp_hid, "parent_handle": hid}

    def render_insight(self, args: dict[str, Any]) -> dict[str, Any]:
        from . import render

        sid = self._resolve_session(args)
        template = args.get("template")
        if not isinstance(template, str):
            raise DataStudioError("INVALID_VIEW_STATE", "template string is required", path="template")
        rendered = render.render_insight_template(
            template=template,
            sid=sid,
            read_handle_fn=lambda hid, sel=None, lim=50: self.read_handle(
                {"session": sid, "handle": hid, "selector": sel, "limit": lim}
            ),
        )
        return {"session": sid, "markdown": rendered}

    # --- Sessions ---

    def session_open(self, args: dict[str, Any]) -> dict[str, Any]:
        conv_id = args.get("conversation_id") or os.environ.get("ANTIGRAVITY_CONVERSATION_ID")
        sess = self.store.open_session(title=args.get("title"), conversation_id=conv_id)
        if conv_id:
            self._active_sid_by_conv[conv_id] = sess["sid"]
        self.events.publish("session_changed", {"sid": sess["sid"]})
        return sess

    def session_list(self, args: dict[str, Any]) -> dict[str, Any]:
        return {"sessions": self.store.list_sessions(include_archived=bool(args.get("include_archived")))}

    def session_use(self, args: dict[str, Any]) -> dict[str, Any]:
        sid = args.get("sid")
        if not sid:
            raise DataStudioError("INVALID_VIEW_STATE", "sid is required", path="sid")
        sess = self.store.get_session(sid)
        if not sess:
            raise DataStudioError("ENGINE_ERROR", f"Session {sid!r} not found")
        conv_id = args.get("conversation_id") or os.environ.get("ANTIGRAVITY_CONVERSATION_ID")
        if conv_id:
            self._active_sid_by_conv[conv_id] = sid
        self.store.touch_session(sid)
        self.events.publish("session_changed", {"sid": sid})
        return sess

    def session_archive(self, args: dict[str, Any]) -> dict[str, Any]:
        sid = args.get("sid") or self._resolve_session(args)
        ok = self.store.archive_session(sid)
        self.pool.close_session(sid)
        return {"sid": sid, "archived": ok}

    def session_delete(self, args: dict[str, Any]) -> dict[str, Any]:
        sid = args.get("sid")
        if not sid:
            raise DataStudioError("INVALID_VIEW_STATE", "sid is required", path="sid")
        self.pool.close_session(sid)
        ok = self.store.delete_session(sid)
        db_file = self.state_dir / "sessions" / f"{sid}.duckdb"
        if db_file.exists():
            db_file.unlink()
        res_dir = self.state_dir / "results" / sid
        if res_dir.exists():
            for p in res_dir.glob("*"):
                p.unlink()
            res_dir.rmdir()
        return {"sid": sid, "deleted": ok}

    def session_export(self, args: dict[str, Any]) -> dict[str, Any]:
        from . import render

        sid = args.get("sid") or self._resolve_session(args)
        return render.export_session_zip(
            store=self.store,
            state_dir=self.state_dir,
            config=self.config,
            sid=sid,
            dest=args.get("path"),
        )

    def session_import(self, args: dict[str, Any]) -> dict[str, Any]:
        from . import render

        path = args.get("path")
        if not path:
            raise DataStudioError("INVALID_VIEW_STATE", "path is required", path="path")
        sess = render.import_session_zip(
            store=self.store,
            state_dir=self.state_dir,
            zip_path=Path(os.path.expanduser(path)),
        )
        self.events.publish("session_changed", {"sid": sess["sid"]})
        return sess

    def list_exports(self, args: dict[str, Any]) -> dict[str, Any]:
        exports_dir = self.state_dir / "exports"
        exports_dir.mkdir(parents=True, exist_ok=True)
        zips = []
        for p in sorted(exports_dir.glob("*.zip"), key=lambda x: x.stat().st_mtime, reverse=True):
            st = p.stat()
            zips.append({"name": p.name, "path": str(p), "bytes": st.st_size, "mtime": st.st_mtime})
        return {"exports_dir": str(exports_dir), "archives": zips}

    def browse_files(self, args: dict[str, Any]) -> dict[str, Any]:
        raw_dir = args.get("dir") or os.getcwd()
        target = os.path.realpath(os.path.expanduser(raw_dir))
        allow_roots = self.config.get("allow_roots", paths.DEFAULT_CONFIG["allow_roots"])
        deny_globs = self.config.get("deny_globs", paths.DEFAULT_CONFIG["deny_globs"])
        if not os.path.isdir(target) or not any(paths._is_under_root(target, r) for r in allow_roots):
            target = os.path.realpath(os.path.expanduser("~"))

        dirs: list[dict[str, str]] = []
        files: list[dict[str, Any]] = []
        try:
            for entry in sorted(os.scandir(target), key=lambda e: e.name.lower()):
                if entry.name.startswith("."):
                    continue
                real_p = os.path.realpath(entry.path)
                if paths._matches_deny(real_p, deny_globs) is not None:
                    continue
                if entry.is_dir():
                    dirs.append({"name": entry.name, "path": real_p})
                elif entry.is_file() and Path(real_p).suffix.lower() in paths.ALLOWED_EXTENSIONS:
                    files.append({"name": entry.name, "path": real_p, "bytes": entry.stat().st_size})
        except OSError:
            pass
        parent = str(Path(target).parent) if target != "/" else None
        if parent and not any(paths._is_under_root(parent, r) for r in allow_roots):
            parent = None
        return {"dir": target, "parent": parent, "dirs": dirs[:80], "files": files[:100]}

    def get_state(self, sid: str | None = None) -> dict[str, Any]:
        active_sid = self._resolve_session({"sid": sid} if sid else {})
        sess = self.store.get_session(active_sid)
        srcs = self.list_sources({"session": active_sid})["sources"]
        hdls = self.store.list_handles(active_sid)
        return {
            "session": sess,
            "sessions": self.store.list_sessions(),
            "sources": srcs,
            "handles": hdls,
            "duckdb_version": duckdb.__version__,
            "disk_bytes": self._disk_usage_bytes(),
            "disk_cap_gib": float(self.config.get("disk_cap_gib", 20.0)),
        }

    def dispatch(self, tool_name: str, args: dict[str, Any]) -> dict[str, Any]:
        handlers = {
            "pin_source": self.pin_source,
            "list_sources": self.list_sources,
            "preview_source": self.preview_source,
            "unpin_source": self.unpin_source,
            "query": self.query,
            "read_handle": self.read_handle,
            "find_drivers": self.find_drivers,
            "export": self.export,
            "render_insight": self.render_insight,
            "session_open": self.session_open,
            "session_list": self.session_list,
            "session_use": self.session_use,
            "session_archive": self.session_archive,
            "session_delete": self.session_delete,
            "session_export": self.session_export,
            "session_import": self.session_import,
            "list_exports": self.list_exports,
            "browse_files": self.browse_files,
        }
        fn = handlers.get(tool_name)
        if fn is None:
            raise DataStudioError("ENGINE_ERROR", f"Unknown tool: {tool_name}")
        return fn(args or {})
