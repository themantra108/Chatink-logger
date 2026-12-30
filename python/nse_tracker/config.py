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


def tracker_sheet_id(cfg: dict[str, Any] | None = None) -> str:
    env = os.environ.get("GOOGLE_SHEET_ID", "").strip()
    if env:
        return env
    sheets = (cfg or {}).get("sheets") or {}
    sheet_id = str(sheets.get("tracker_id") or "").strip()
    if not sheet_id:
        raise RuntimeError("Tracker sheet id is missing. Set GOOGLE_SHEET_ID or config sheets.tracker_id.")
    return sheet_id


def rule(cfg: dict[str, Any], key: str) -> Any:
    return cfg["rules"][key]


def output_enabled(cfg: dict[str, Any] | None, name: str, channel: str) -> bool:
    """Each published output can turn CSV and Sheets API writes on or off independently."""
    outputs = (cfg or {}).get("outputs") or {}
    item = outputs.get(name) or {}
    if channel not in item:
        return True
    return bool(item[channel])
