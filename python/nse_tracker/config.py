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
    if cfg.get("version") != "v3.9.0":
        raise ValueError(f"Unexpected config version: {cfg.get('version')}")
    return cfg


def tracker_sheet_id(cfg: dict[str, Any] | None = None) -> str:
    env = os.environ.get("GOOGLE_SHEET_ID", "").strip()
    if env:
        return env
    sheets = (cfg or {}).get("sheets") or {}
    return str(sheets.get("tracker_id") or "1ZAbHyig9vZBjSLQi4jv2-5PQcNx13aMPp8tT5A65Jf0")


def chartink_dashboard_id(cfg: dict[str, Any] | None = None) -> str:
    env = os.environ.get("CHARTINK_SHEET_ID", "").strip()
    if env:
        return env
    sheets = (cfg or {}).get("sheets") or {}
    return str(sheets.get("chartink_dashboard_id") or "")


def rule(cfg: dict[str, Any], key: str) -> Any:
    return cfg["rules"][key]
