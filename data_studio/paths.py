"""State directory, config, structured errors, and symlink-safe path allowlist."""

from __future__ import annotations

import fnmatch
import glob as glob_mod
import json
import os
from pathlib import Path
from typing import Any

ALLOWED_EXTENSIONS = frozenset(
    {".parquet", ".csv", ".tsv", ".json", ".jsonl", ".ndjson", ".duckdb", ".xlsx"}
)

DEFAULT_CONFIG: dict[str, Any] = {
    "allow_roots": ["~"],
    "deny_globs": ["~/Library/**", "~/.ssh/**", "~/.*/*", "**/.git/**"],
    "max_materialized": 8,
    "disk_cap_gib": 20.0,
    "max_result_rows": 1_000_000,
    "default_timeout_s": 60,
}


class DataStudioError(Exception):
    """Structured error carrying {code, message, path?}."""

    def __init__(
        self,
        code: str,
        message: str,
        path: str | None = None,
        details: Any | None = None,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.path = path
        self.details = details

    def to_dict(self) -> dict[str, Any]:
        err: dict[str, Any] = {"code": self.code, "message": self.message}
        if self.path is not None:
            err["path"] = self.path
        if self.details is not None:
            err["details"] = self.details
        return {"error": err}


def get_state_dir(override: str | Path | None = None) -> Path:
    if override is not None:
        p = Path(override).expanduser().resolve()
    elif os.environ.get("DATA_STUDIO_STATE_DIR"):
        p = Path(os.environ["DATA_STUDIO_STATE_DIR"]).expanduser().resolve()
    elif os.environ.get("PLUGIN_DATA"):
        p = Path(os.environ["PLUGIN_DATA"]).expanduser().resolve()
    else:
        p = Path("~/Library/Application Support/data_studio").expanduser().resolve()
    for sub in ("", "sessions", "results", "exports", "tmp"):
        (p / sub).mkdir(parents=True, exist_ok=True)
    return p


def load_config(state_dir: Path) -> dict[str, Any]:
    cfg_path = state_dir / "config.json"
    cfg = dict(DEFAULT_CONFIG)
    if cfg_path.exists():
        try:
            loaded = json.loads(cfg_path.read_text(encoding="utf-8"))
            if isinstance(loaded, dict):
                cfg.update(loaded)
        except Exception:
            pass
    else:
        cfg_path.write_text(json.dumps(cfg, indent=2) + "\n", encoding="utf-8")
    return cfg


def _is_under_root(resolved: str, root: str) -> bool:
    r = os.path.realpath(os.path.expanduser(root))
    if resolved == r:
        return True
    sep = os.sep
    return resolved.startswith(r.rstrip(sep) + sep)


def _matches_deny(resolved: str, deny_globs: list[str]) -> str | None:
    home = os.path.realpath(os.path.expanduser("~"))
    rel_from_home: str | None = None
    if resolved.startswith(home + os.sep):
        rel_from_home = resolved[len(home) + 1 :]

    for pattern in deny_globs:
        exp_pat = os.path.expanduser(pattern)
        # Convert leading ~/ to real home
        if pattern.startswith("~/"):
            exp_pat = os.path.join(home, pattern[2:])
        # Check direct fnmatch and prefix-based ** matching
        candidates = [resolved]
        if rel_from_home is not None and pattern.startswith("~/"):
            if _glob_match(rel_from_home, pattern[2:]):
                return pattern
        for cand in candidates:
            if _glob_match(cand, exp_pat):
                return pattern
    return None


def _glob_match(path_str: str, pattern: str) -> bool:
    """Match a POSIX path against a glob pattern supporting **."""
    norm_path = path_str.replace("\\", "/")
    norm_pat = pattern.replace("\\", "/")
    if norm_pat.endswith("/**"):
        prefix = norm_pat[:-3].rstrip("/")
        if norm_path == prefix or norm_path.startswith(prefix + "/"):
            return True
    if norm_pat.startswith("**/") and norm_pat.endswith("/**"):
        seg = norm_pat[3:-3].strip("/")
        if f"/{seg}/" in f"/{norm_path}/":
            return True
    if fnmatch.fnmatch(norm_path, norm_pat):
        return True
    # Also check hidden-directory pattern like ~/.*/** or ~/.*/*
    parts = norm_path.split("/")
    pat_parts = norm_pat.split("/")
    if len(pat_parts) >= 2 and pat_parts[-2] == ".*" and pat_parts[-1] in {"*", "**"}:
        # Check if parent prefix matches and next segment starts with '.'
        prefix = "/".join(pat_parts[:-2])
        if not prefix:
            return any(p.startswith(".") and p not in {".", ".."} for p in parts[:-1])
        if norm_path.startswith(prefix + "/"):
            rest = norm_path[len(prefix) + 1 :].split("/")
            if len(rest) >= 2 and rest[0].startswith("."):
                return True
    return False


def _has_glob_chars(raw: str) -> bool:
    return any(ch in raw for ch in ("*", "?", "["))


def validate_source_path(raw_path: str, config: dict[str, Any]) -> tuple[str, list[str]]:
    """Validate a source file, directory, or glob against allow_roots, deny_globs, and extensions.

    Returns (normalized_path_or_glob, matched_real_files).
    """
    if not raw_path or not isinstance(raw_path, str):
        raise DataStudioError("PATH_NOT_ALLOWED", "Source path must be a non-empty string")

    expanded = os.path.expanduser(raw_path)
    allow_roots: list[str] = config.get("allow_roots", DEFAULT_CONFIG["allow_roots"])
    deny_globs: list[str] = config.get("deny_globs", DEFAULT_CONFIG["deny_globs"])

    def _check_single_real(real_p: str) -> None:
        if not any(_is_under_root(real_p, r) for r in allow_roots):
            raise DataStudioError(
                "PATH_NOT_ALLOWED",
                f"{raw_path} resolves outside allowed roots",
                path=raw_path,
            )
        denied = _matches_deny(real_p, deny_globs)
        if denied is not None:
            raise DataStudioError(
                "PATH_NOT_ALLOWED",
                f"{raw_path} matches deny_glob {denied!r}",
                path=raw_path,
            )

    if _has_glob_chars(expanded):
        matches = sorted(glob_mod.glob(expanded, recursive=True))
        if not matches:
            raise DataStudioError(
                "PATH_NOT_ALLOWED",
                f"Glob matched no files: {raw_path}",
                path=raw_path,
            )
        real_files: list[str] = []
        for m in matches:
            if os.path.isfile(m):
                rp = os.path.realpath(m)
                _check_single_real(rp)
                ext = Path(rp).suffix.lower()
                if ext not in ALLOWED_EXTENSIONS:
                    raise DataStudioError(
                        "UNSUPPORTED_FORMAT",
                        f"Unsupported file extension {ext!r} in glob {raw_path}",
                        path=raw_path,
                    )
                real_files.append(rp)
        if not real_files:
            raise DataStudioError("PATH_NOT_ALLOWED", f"No files matched glob: {raw_path}")
        return os.path.abspath(expanded), real_files

    if not os.path.exists(expanded):
        raise DataStudioError("PATH_NOT_ALLOWED", f"Path does not exist: {raw_path}", path=raw_path)

    real_target = os.path.realpath(expanded)
    _check_single_real(real_target)

    if os.path.isdir(real_target):
        real_files = []
        for root, _, files in os.walk(real_target):
            for fname in sorted(files):
                fp = os.path.realpath(os.path.join(root, fname))
                if Path(fp).suffix.lower() in ALLOWED_EXTENSIONS:
                    _check_single_real(fp)
                    real_files.append(fp)
        if not real_files:
            raise DataStudioError(
                "UNSUPPORTED_FORMAT",
                f"Directory contains no supported data files: {raw_path}",
                path=raw_path,
            )
        return real_target, real_files

    ext = Path(real_target).suffix.lower()
    if ext not in ALLOWED_EXTENSIONS:
        raise DataStudioError(
            "UNSUPPORTED_FORMAT",
            f"Unsupported extension {ext!r}; allowed: {sorted(ALLOWED_EXTENSIONS)}",
            path=raw_path,
        )
    return real_target, [real_target]


def validate_export_path(
    dest: str | None,
    default_filename: str,
    state_dir: Path,
    config: dict[str, Any],
) -> Path:
    """Resolve and validate an export destination path; never overwrite existing files."""
    if not dest:
        exports_dir = state_dir / "exports"
        exports_dir.mkdir(parents=True, exist_ok=True)
        candidate = exports_dir / default_filename
        if candidate.exists():
            stem = candidate.stem
            suffix = candidate.suffix
            idx = 2
            while (exports_dir / f"{stem}_{idx}{suffix}").exists():
                idx += 1
            candidate = exports_dir / f"{stem}_{idx}{suffix}"
        return candidate

    expanded = os.path.expanduser(dest)
    parent_real = os.path.realpath(os.path.dirname(os.path.abspath(expanded)))
    target_real = os.path.join(parent_real, os.path.basename(expanded))

    allow_roots = list(config.get("allow_roots", DEFAULT_CONFIG["allow_roots"])) + [str(state_dir)]
    deny_globs = config.get("deny_globs", DEFAULT_CONFIG["deny_globs"])

    if not any(_is_under_root(target_real, r) for r in allow_roots):
        raise DataStudioError("PATH_NOT_ALLOWED", f"Export destination outside allowed roots: {dest}")
    # Skip deny check if explicitly writing inside $STATE/exports
    exports_real = os.path.realpath(str(state_dir / "exports"))
    if not _is_under_root(target_real, exports_real):
        denied = _matches_deny(target_real, deny_globs)
        if denied is not None:
            raise DataStudioError(
                "PATH_NOT_ALLOWED", f"Export destination matches deny_glob {denied!r}"
            )

    out_path = Path(target_real)
    if out_path.exists():
        raise DataStudioError(
            "PATH_NOT_ALLOWED", f"Refusing to overwrite existing file: {dest}"
        )
    out_path.parent.mkdir(parents=True, exist_ok=True)
    return out_path
