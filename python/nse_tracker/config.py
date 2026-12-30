"""Load the single tracker config file. Thresholds are not hard-coded in jobs."""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[2]
DEFAULT_CONFIG = ROOT / "config" / "tracker.json"


def load_config(path: str | Path | None = None) -> dict[str, Any]:
    cfg_path = Path(path) if path else DEFAULT_CONFIG
    with cfg_path.open(encoding="utf-8") as fh:
        cfg = json.load(fh)
    if cfg.get("version") != "v4.0.0":
        raise ValueError(f"Unexpected config version: {cfg.get('version')}")
    return cfg


# Used only until the SHEET_ID Actions secret is set. Not stored in config files.
_SHEET_ID_FALLBACK = "1ZAbHyig9vZBjSLQi4jv2-5PQcNx13aMPp8tT5A65Jf0"


def tracker_sheet_id(cfg: dict[str, Any] | None = None) -> str:
    for name in ("SHEET_ID", "GOOGLE_SHEET_ID"):
        env = os.environ.get(name, "").strip()
        if env:
            return env
    sheets = (cfg or {}).get("sheets") or {}
    sheet_id = str(sheets.get("tracker_id") or "").strip()
    if sheet_id:
        return sheet_id
    if _SHEET_ID_FALLBACK:
        return _SHEET_ID_FALLBACK
    raise RuntimeError("Tracker sheet id is missing. Set SHEET_ID.")


def rule(cfg: dict[str, Any], key: str) -> Any:
    return cfg["rules"][key]


def output_enabled(cfg: dict[str, Any] | None, name: str, channel: str) -> bool:
    """Each published output can turn CSV and Sheets API writes on or off independently."""
    outputs = (cfg or {}).get("outputs") or {}
    item = outputs.get(name) or {}
    if channel not in item:
        return True
    return bool(item[channel])
