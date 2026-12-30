#!/usr/bin/env python3
"""Report Jeff guide-rule coverage and fail CI when an implemented rule has no passing test."""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
CATALOGUE = ROOT / "docs" / "jeff_guide_rules.yaml"
PYTHON = ROOT / "python"


class RuleRecorder:
    def __init__(self) -> None:
        self.outcomes: dict[str, list[str]] = {}
        self.item_rules: dict[str, list[str]] = {}

    def pytest_collection_modifyitems(self, items: list[pytest.Item]) -> None:
        for item in items:
            ids = [str(mark.args[0]) for mark in item.iter_markers(name="rule") if mark.args]
            self.item_rules[item.nodeid] = ids

    def pytest_runtest_logreport(self, report: pytest.TestReport) -> None:
        if report.when != "call":
            return
        for rule_id in self.item_rules.get(report.nodeid, []):
            self.outcomes.setdefault(rule_id, []).append(report.outcome)


def load_rules() -> list[dict]:
    data = yaml.safe_load(CATALOGUE.read_text(encoding="utf-8"))
    return list(data.get("rules") or [])


def run_rule_tests() -> RuleRecorder:
    recorder = RuleRecorder()
    sys.path.insert(0, str(PYTHON))
    code = pytest.main(
        ["-q", str(PYTHON / "tests" / "test_guide_rules.py"), "-p", "no:cacheprovider"],
        plugins=[recorder],
    )
    recorder.exit_code = code  # type: ignore[attr-defined]
    return recorder


def summarise(rules: list[dict], recorder: RuleRecorder) -> dict:
    implemented = [rule for rule in rules if rule.get("status") == "implemented"]
    covered = []
    uncovered = []
    for rule in implemented:
        outcomes = recorder.outcomes.get(rule["id"]) or []
        if outcomes and all(item == "passed" for item in outcomes):
            covered.append(rule["id"])
        else:
            uncovered.append(rule["id"])
    proposed = [rule["id"] for rule in rules if rule.get("status") == "proposed"]
    skipped = [rule["id"] for rule in rules if rule.get("status") == "not-applicable-India"]
    total = len(implemented)
    pct = (100.0 * len(covered) / total) if total else 0.0
    return {
        "implemented": total,
        "covered": len(covered),
        "percent": pct,
        "uncovered": uncovered,
        "proposed": proposed,
        "not_applicable": skipped,
    }


def render(summary: dict) -> str:
    lines = [
        f"Guide-rule coverage: {summary['covered']} of {summary['implemented']} implemented rules "
        f"({summary['percent']:.1f}%) have at least one passing test.",
        "Uncovered implemented rules: " + (", ".join(summary["uncovered"]) or "none"),
        "Proposed rules: " + (", ".join(summary["proposed"]) or "none"),
        "Not applicable in India: " + (", ".join(summary["not_applicable"]) or "none"),
    ]
    return "\n".join(lines)


def write_job_summary(text: str) -> None:
    path = os.environ.get("GITHUB_STEP_SUMMARY")
    if not path:
        return
    with open(path, "a", encoding="utf-8") as fh:
        fh.write("## Jeff guide coverage\n\n")
        fh.write(text + "\n")


def write_compute_status(summary: dict, sheet: bool = True) -> None:
    sys.path.insert(0, str(PYTHON))
    from nse_tracker.csv_export import upsert_compute_status

    data_dir = ROOT / "data"
    data_dir.mkdir(parents=True, exist_ok=True)
    message = (
        f"{summary['covered']}/{summary['implemented']} implemented rules covered "
        f"({summary['percent']:.1f}%)"
    )
    status = "OK" if not summary["uncovered"] else "FAILED"
    upsert_compute_status(
        data_dir / "compute_status.csv",
        "guide-coverage",
        "ci",
        status,
        message,
    )
    if not sheet:
        return
    if not os.environ.get("GCP_SERVICE_ACCOUNT") and not os.environ.get("GOOGLE_SERVICE_ACCOUNT_JSON"):
        return
    try:
        from nse_tracker.config import load_config
        from nse_tracker.sheets import open_sheet, write_status

        cfg = load_config()
        write_status(
            open_sheet(cfg=cfg),
            "guide-coverage",
            status,
            message,
            "ci",
            "",
            cfg["version"],
            cfg=cfg,
        )
    except Exception as exc:
        print(f"Compute_Status sheet write skipped: {exc}")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--skip-sheet", action="store_true")
    args = parser.parse_args(argv)
    rules = load_rules()
    recorder = run_rule_tests()
    summary = summarise(rules, recorder)
    text = render(summary)
    print(text)
    write_job_summary(text)
    write_compute_status(summary, sheet=not args.skip_sheet)
    if getattr(recorder, "exit_code", 1) != 0 or summary["uncovered"]:
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
