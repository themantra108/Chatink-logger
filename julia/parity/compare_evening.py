"""Assert Python and Julia evening analyses match on fixtures."""

from __future__ import annotations

import json
import math
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
FIX = ROOT / "julia" / "test" / "fixtures" / "evening"


def close(a, b, tol=1e-6):
    if a in ("", None) and b in ("", None):
        return True
    if isinstance(a, (int, float)) and isinstance(b, (int, float)):
        if isinstance(a, float) and math.isnan(a) and isinstance(b, float) and math.isnan(b):
            return True
        return abs(float(a) - float(b)) <= tol
    return a == b


def walk(path, a, b, diffs):
    if isinstance(a, dict) and isinstance(b, dict):
        keys = set(a) | set(b)
        for key in sorted(keys):
            if key not in a or key not in b:
                diffs.append(f"{path}.{key}: missing")
                continue
            walk(f"{path}.{key}", a[key], b[key], diffs)
        return
    if isinstance(a, list) and isinstance(b, list):
        if len(a) != len(b):
            diffs.append(f"{path}: length {len(a)} != {len(b)}")
            return
        for i, (x, y) in enumerate(zip(a, b)):
            walk(f"{path}[{i}]", x, y, diffs)
        return
    if not close(a, b):
        diffs.append(f"{path}: {a!r} != {b!r}")


def slim_python(payload):
    analysis = payload["analysis"]
    return {
        "asOf": analysis["asOf"],
        "valid_n": analysis["valid_n"],
        "uniN": analysis["uniN"],
        "niftyClose": analysis["niftyClose"],
        "ewRatio": analysis["ewRatio"],
        "pct20": analysis["pct20"],
        "pct50": analysis["pct50"],
        "pct200": analysis["pct200"],
        "nh": analysis["nh"],
        "nl": analysis["nl"],
        "notes": analysis["notes"],
        "failNote": analysis["failNote"],
        "regime": analysis["regime"],
        "niftyStreak": analysis["niftyStreak"],
        "candidates": [row["Symbol"] for row in analysis["candidates"]],
        "candMat": analysis["candMat"],
        "indMat": analysis["indMat"],
        "rsMat": analysis["rsMat"],
        "screenMat": analysis["screenMat"],
        "industries": analysis["industries"],
    }


def main() -> int:
    py = slim_python(json.loads((FIX / "python_evening.json").read_text(encoding="utf-8")))
    jl = json.loads((FIX / "julia_evening.json").read_text(encoding="utf-8"))
    diffs = []
    walk("evening", py, jl, diffs)
    if diffs:
        print(f"{len(diffs)} differences")
        for line in diffs[:40]:
            print(line)
        return 1
    print("evening parity: 0 differences")
    print("candidates", py["candidates"])
    return 0


if __name__ == "__main__":
    sys.exit(main())
