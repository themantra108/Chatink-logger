"""In-memory Google Sheet used by integration tests. No network."""

from __future__ import annotations

from typing import Any


class FakeWorksheet:
    def __init__(self, title: str, sheet_id: int = 1, row_count: int = 420):
        self.title = title
        self.id = sheet_id
        self.row_count = row_count


class FakeSpreadsheet:
    def __init__(self, ranges: dict[str, list[list[Any]]] | None = None):
        self.ranges = dict(ranges or {})
        self.cleared: list[str] = []
        self.updated: list[str] = []
        self.tabs: dict[str, FakeWorksheet] = {}

    def values_get(self, a1: str) -> dict[str, Any]:
        return {"values": self.ranges.get(a1, [])}

    def values_batch_update(self, body: dict[str, Any]) -> None:
        for item in body.get("data") or []:
            self.ranges[item["range"]] = item["values"]
            self.updated.append(item["range"])

    def values_clear(self, a1: str) -> None:
        self.cleared.append(a1)
        self.ranges.pop(a1, None)

    def values_update(self, a1: str, params=None, body=None) -> None:
        self.ranges[a1] = (body or {}).get("values") or []
        self.updated.append(a1)

    def worksheet(self, title: str) -> FakeWorksheet:
        if title not in self.tabs:
            raise KeyError(title)
        return self.tabs[title]

    def add_worksheet(self, title: str, rows: int, cols: int) -> FakeWorksheet:
        ws = FakeWorksheet(title, sheet_id=len(self.tabs) + 1, row_count=rows)
        self.tabs[title] = ws
        return ws

    def batch_update(self, body: dict[str, Any]) -> None:
        return None
