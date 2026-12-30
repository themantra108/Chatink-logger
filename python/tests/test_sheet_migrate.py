import json
from datetime import date
from pathlib import Path

from nse_tracker.fetch_cache import load_eod_bars, write_eod_bars
from nse_tracker.sheet_migrate import apply_migration, backup_formulas, collect_formulas
from tests.conftest import make_history


class FormulaSheet:
    def __init__(self):
        self.formulas = {
            "'Live Auto-Scanner'!C3:C38": [["=1+1"], [""]],
            "'9:45 AM Execution'!A1:P36": [["=A4"]],
            "'Dashboard & Sizing'!I12": [['=COUNTIF(\'9:45 AM Execution\'!A4:A18,"?*")']],
            "'Dashboard & Sizing'!A56": [["=1"]],
            "'System CI & Releases'!A1:Z120": [[""]],
            "'Dashboard & Sizing'!A1:Z120": [[""]],
            "'TODAY'!A1:Z120": [[""]],
            "'Focus & Watchlist'!A1:Z120": [[""]],
            "'Scan Candidates'!A1:Z120": [[""]],
        }
        self.values = {
            "'Live Auto-Scanner'!C3:C38": [["FOCUS READY"], [""]],
        }
        self.updated = []
        self.cleared = []

    def values_get(self, a1, params=None):
        if params and params.get("valueRenderOption") == "FORMULA":
            return {"values": self.formulas.get(a1, [])}
        return {"values": self.values.get(a1, self.formulas.get(a1, []))}

    def values_update(self, a1, params=None, body=None):
        self.updated.append(a1)
        self.values[a1] = (body or {}).get("values") or []
        self.formulas[a1] = self.values[a1]

    def values_clear(self, a1):
        self.cleared.append(a1)
        self.formulas[a1] = []
        self.values[a1] = []

    def fetch_sheet_metadata(self):
        return {"sheets": [
            {"properties": {"title": "Scan Candidates", "sheetId": 1, "gridProperties": {"rowCount": 1000}}},
            {"properties": {"title": "Market Diary", "sheetId": 2, "gridProperties": {"rowCount": 1000}}},
            {"properties": {"title": "Config_Export", "sheetId": 3, "gridProperties": {"rowCount": 1000}}},
        ]}

    def batch_update(self, body):
        self.updated.append("trim")


def test_backup_happens_before_formula_replacement(tmp_path, monkeypatch):
    monkeypatch.setattr("nse_tracker.sheet_migrate.BACKUP_DIR", tmp_path)
    sheet = FormulaSheet()
    found = collect_formulas(sheet, ["'Live Auto-Scanner'!C3:C38"])
    assert found[0]["formula"] == "=1+1"
    path = backup_formulas(sheet, date(2026, 12, 30))
    saved = json.loads(path.read_text(encoding="utf-8"))
    assert saved["formulas"]
    assert sheet.cleared == []
    result = apply_migration(sheet, path)
    assert "'Live Auto-Scanner'!C3:C38" in sheet.updated
    assert "'9:45 AM Execution'!A1:P36" in sheet.cleared
    assert result["trimmed"]["Market Diary"] == 400
    assert result["trimmed"]["Scan Candidates"] == 200


def test_cleared_formulas_are_a_noop(tmp_path, monkeypatch):
    monkeypatch.setattr("nse_tracker.sheet_migrate.BACKUP_DIR", tmp_path)
    sheet = FormulaSheet()
    path = backup_formulas(sheet, date(2026, 12, 30))
    apply_migration(sheet, path)
    sheet.updated.clear()
    sheet.cleared.clear()
    again = apply_migration(sheet, path)
    assert again["noop"] is True
    assert sheet.cleared == []


def test_backup_keeps_the_fuller_file(tmp_path, monkeypatch):
    monkeypatch.setattr("nse_tracker.sheet_migrate.BACKUP_DIR", tmp_path)
    sheet = FormulaSheet()
    path = backup_formulas(sheet, date(2026, 12, 30))
    first = json.loads(path.read_text(encoding="utf-8"))
    sheet.formulas["'Live Auto-Scanner'!C3:C38"] = [[""], [""]]
    backup_formulas(sheet, date(2026, 12, 30))
    second = json.loads(path.read_text(encoding="utf-8"))
    assert len(second["formulas"]) == len(first["formulas"])


def test_eod_bars_round_trip(tmp_path: Path):
    history = make_history(n=30, seed=1)
    write_eod_bars({"AAA": history}, tmp_path)
    loaded = load_eod_bars(tmp_path, download=False)
    assert len(loaded["AAA"]) == 30
