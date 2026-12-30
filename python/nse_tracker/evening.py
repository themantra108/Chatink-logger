"""Evening Nifty 500 scan. Same filters, RS rank, screens, diary fields as Code.gs."""

from __future__ import annotations

from collections import Counter
from collections.abc import Callable
from statistics import median
from typing import Any

import pandas as pd

from .calendar import now_ist
from .fetch_cache import map_symbols, polite_call
from .indicators import compute_metrics, nifty_up_streak, rs_rankings
from .screens import compute_screens
from .universe import load_universe
from .yahoo import fetch_daily


def _round(value: float | None, digits: int) -> float | str:
    if value is None or not pd.notna(value):
        return ""
    return round(float(value), digits)


def _ticket(px: float, cfg: dict) -> str:
    rules = cfg["rules"]
    if px <= rules["ticket_size_soft_cap_inr"]:
        return "OK (<=₹1,500)"
    if px <= rules["capital_inr"] * rules["max_single_pos_pct"] / 3.0:
        return "Mid (3-stop ok)"
    return "High (>₹4,583, <3 sh)"


def analyse_evening(
    stock_rows: list[dict[str, Any]],
    bench: dict[str, pd.DataFrame],
    cfg: dict,
    failed: list[list[str]] | None = None,
    universe_n: int | None = None,
) -> dict[str, Any]:
    if not stock_rows:
        raise RuntimeError("No stocks fetched; not overwriting the sheet.")
    counts = Counter(r["Date"] for r in stock_rows)
    as_of = counts.most_common(1)[0][0]
    valid = [r for r in stock_rows if abs((pd.Timestamp(as_of) - pd.Timestamp(r["Date"])).days) <= 3]
    uni_n = universe_n or len(stock_rows)
    if len(valid) < cfg["evening"]["min_coverage"] and universe_n and universe_n >= cfg["evening"]["min_coverage"]:
        raise RuntimeError(f"Only {len(valid)}/{uni_n} stocks fetched; not overwriting the sheet.")

    nifty = bench.get("^NSEI")
    nifty_close = _round(float(nifty["Close"].iloc[-1]), 2) if nifty is not None and len(nifty) else None
    nifty_ret_1m = 0.0
    if nifty is not None and len(nifty) >= 22:
        nifty_ret_1m = (float(nifty["Close"].iloc[-1]) / float(nifty["Close"].iloc[-22]) - 1.0) * 100.0
    ew, nb = bench.get("EQUAL50ADD.NS"), bench.get("NIFTYBEES.NS")
    ew_ratio = None
    if ew is not None and nb is not None and len(ew) and len(nb):
        ew_ratio = _round(float(ew["Close"].iloc[-1]) / float(nb["Close"].iloc[-1]), 4)

    for row in valid:
        row["RS_1M_vs_Nifty"] = (row["Ret_1M_pct"] - nifty_ret_1m) if row.get("Ret_1M_pct") is not None else None

    def mean_bool(key: str) -> float:
        return sum(1 for r in valid if r.get(key)) / len(valid)

    pct20 = round(mean_bool("Above_20DMA") * 100.0, 1)
    pct50 = round(mean_bool("Above_50DMA") * 100.0, 1)
    pct200 = round(mean_bool("Above_200DMA") * 100.0, 1)
    nh = sum(1 for r in valid if r.get("Is_52W_NH"))
    nl = sum(1 for r in valid if r.get("Is_52W_NL"))

    groups: dict[str, list] = {}
    for row in valid:
        groups.setdefault(row["Industry"], []).append(row)
    industries = []
    for industry, rows in groups.items():
        industries.append(
            {
                "Industry": industry,
                "Stocks": len(rows),
                "Pct_Gt_50DMA": round(sum(1 for r in rows if r["Above_50DMA"]) / len(rows) * 100.0, 1),
                "Pct_Gt_20DMA": round(sum(1 for r in rows if r["Above_20DMA"]) / len(rows) * 100.0, 1),
                "Med_1M_Ret": round(median([r["Ret_1M_pct"] for r in rows if r.get("Ret_1M_pct") is not None]), 2)
                if any(r.get("Ret_1M_pct") is not None for r in rows)
                else None,
                "Med_3M_Ret": round(median([r["Ret_3M_pct"] for r in rows if r.get("Ret_3M_pct") is not None]), 2)
                if any(r.get("Ret_3M_pct") is not None for r in rows)
                else None,
            }
        )
    industries = sorted(
        enumerate(industries),
        key=lambda item: (-item[1]["Pct_Gt_50DMA"], -(item[1]["Med_1M_Ret"] or -1e18), item[0]),
    )
    industries = [row for _, row in industries]
    for i, row in enumerate(industries, start=1):
        row["Rank"] = i

    dispatch = cfg["dispatch"][f"Equity|{cfg['rules']['active_regime']}"]
    cands = [
        r
        for r in valid
        if r.get("Stage2")
        and r.get("ADR20_pct") is not None
        and r["ADR20_pct"] >= dispatch["min_adr20_pct"]
        and r.get("Avg_TO_Cr") is not None
        and r["Avg_TO_Cr"] >= dispatch["min_liq_cr"]
        and r.get("Ext_50MA_ATR") is not None
        and 0.0 <= r["Ext_50MA_ATR"] <= dispatch["max_ext_50ma_atr"]
    ]
    cands = sorted(
        enumerate(cands),
        key=lambda item: (
            -(item[1].get("RS_1M_vs_Nifty") if item[1].get("RS_1M_vs_Nifty") is not None else -1e18),
            -(item[1].get("ADR20_pct") or -1e18),
            item[0],
        ),
    )
    cands = [row for _, row in cands][: cfg["evening"]["max_candidates"]]

    rs_rows = []
    for row in cands:
        sts, thrust = rs_rankings(row["history"], nifty) if nifty is not None else (None, None)
        rs_rows.append((row["Symbol"], sts, thrust))
        row["Screens"] = compute_screens(row["history"])

    failed = failed or []
    fail_note = f"{len(failed)} failed" if failed else "0 failed"
    top_ind = ", ".join(
        f"{r['Industry']} ({r['Pct_Gt_50DMA']:.0f}% >50D)" for r in industries if r["Stocks"] >= 5
    )[:200]
    # keep first two industries with >=5 names, matching Code.gs
    top_bits = [r for r in industries if r["Stocks"] >= 5][:2]
    top_ind = ", ".join(f"{r['Industry']} ({r['Pct_Gt_50DMA']:.0f}% >50D)" for r in top_bits)
    notes = f">50D: {pct50}% | >200D: {pct200}% | Stage2 Cand: {len(cands)} | Top Ind: {top_ind} [auto, as-of {as_of}]"

    cand_mat = []
    for i in range(60):
        if i < len(cands):
            r = cands[i]
            cand_mat.append(
                [
                    i + 1,
                    r["Symbol"],
                    r["Industry"],
                    _round(r["Close"], 2),
                    f"{r['ADR20_pct']:.2f}%",
                    _round(r["ATR14"], 2),
                    f"{r['Ext_50MA_ATR']:.2f}x",
                    _round(r["Avg_TO_Cr"], 1),
                    f"{r['RVOL20']:.2f}x" if r.get("RVOL20") is not None else "",
                    _round((r["RS_1M_vs_Nifty"] or 0) / 100.0, 4) if r.get("RS_1M_vs_Nifty") is not None else "",
                    _round((r["Ret_3M_pct"] or 0) / 100.0, 4) if r.get("Ret_3M_pct") is not None else "",
                    _round((r["Off_52W_High_pct"] or 0) / 100.0, 4) if r.get("Off_52W_High_pct") is not None else "",
                    _ticket(r["Close"], cfg),
                    f"Yahoo EOD ({r['Date']})",
                ]
            )
        else:
            cand_mat.append([""] * 14)

    ind_mat = []
    for i in range(25):
        if i < len(industries):
            q = industries[i]
            ind_mat.append(
                [
                    q["Rank"],
                    q["Industry"],
                    q["Stocks"],
                    f"{q['Pct_Gt_50DMA']:.1f}%",
                    f"{q['Pct_Gt_20DMA']:.1f}%",
                    _round((q["Med_1M_Ret"] or 0) / 100.0, 4) if q["Med_1M_Ret"] is not None else "",
                    _round((q["Med_3M_Ret"] or 0) / 100.0, 4) if q["Med_3M_Ret"] is not None else "",
                ]
            )
        else:
            ind_mat.append([""] * 7)

    rs_mat = [["RS_STS% (25D)", "RS Thrust Rate %"]]
    screen_mat = [["R84 Tight (5EMA)", "R90 Daily Tight*", "R95 Harami+ADR*", "R85 Reversal"]]
    for i in range(60):
        if i < len(rs_rows):
            rs_mat.append(
                [
                    _round(rs_rows[i][1], 4) if rs_rows[i][1] is not None else "",
                    _round(rs_rows[i][2], 4) if rs_rows[i][2] is not None else "",
                ]
            )
            sc = cands[i].get("Screens") or {}
            screen_mat.append([sc.get("r84", ""), sc.get("r90", ""), sc.get("r95", ""), sc.get("r85", "")])
        else:
            rs_mat.append(["", ""])
            screen_mat.append(["", "", "", ""])

    streak = nifty_up_streak(nifty["Close"]) if nifty is not None else None
    return {
        "asOf": as_of,
        "valid_n": len(valid),
        "uniN": uni_n,
        "niftyClose": nifty_close,
        "ewRatio": ew_ratio,
        "pct20": pct20,
        "pct50": pct50,
        "pct200": pct200,
        "nh": nh,
        "nl": nl,
        "industries": industries,
        "candidates": [{k: v for k, v in r.items() if k != "history"} for r in cands],
        "candMat": cand_mat,
        "indMat": ind_mat,
        "rsMat": rs_mat,
        "screenMat": screen_mat,
        "notes": notes,
        "failNote": fail_note,
        "regime": cfg["rules"]["active_regime"],
        "niftyStreak": streak,
        "failed": failed,
    }


def run_evening(
    cfg: dict,
    fetcher: Callable[[str], pd.DataFrame] | None = None,
    universe: list[tuple[str, str]] | None = None,
    scanner_symbols: list[str] | None = None,
    prefer_nse: bool = True,
    drop_session: str | None = None,
) -> dict[str, Any]:
    raw_fetch = fetcher or (lambda sym: polite_call(fetch_daily, sym, cfg["evening"]["yahoo_range"]))
    parallel = fetcher is None

    def fetch(sym: str) -> pd.DataFrame:
        df = raw_fetch(sym)
        if not drop_session or df is None or df.empty:
            return df
        trimmed = df[df.index < pd.Timestamp(drop_session)]
        if trimmed.empty:
            raise RuntimeError(f"{sym}: no bar before {drop_session}")
        return trimmed
    if universe is None:
        universe, source = load_universe(prefer_nse=prefer_nse)
    else:
        source = "provided universe"
    scanner_symbols = scanner_symbols or list(cfg["scanner_symbols"])

    bench: dict[str, pd.DataFrame] = {}
    for key, ysym in (("^NSEI", "^NSEI"), ("EQUAL50ADD.NS", "EQUAL50ADD.NS"), ("NIFTYBEES.NS", "NIFTYBEES.NS")):
        try:
            bench[key] = fetch(ysym)
        except Exception:
            continue

    rows = []
    failed = []
    scanner_rows = []
    histories: dict[str, pd.DataFrame] = {}
    uni_set = {sym for sym, _ in universe}
    fetched: dict[str, pd.DataFrame | Exception] = {}
    if parallel:
        def _one(sym: str):
            try:
                return fetch(sym)
            except Exception as exc:
                return exc
        fetched = map_symbols([sym for sym, _ in universe], _one)
    for sym, industry in universe:
        try:
            df = fetched[sym] if parallel else fetch(sym)
            if isinstance(df, Exception):
                raise df
            histories[sym] = df
            met = compute_metrics(sym, industry, df)
            met["Screens"] = compute_screens(df)
            rows.append(met)
        except Exception as exc:
            failed.append([sym, str(exc)[:80]])

    for sym in list(cfg.get("sector_etfs") or []):
        if sym in histories or sym in uni_set:
            continue
        try:
            histories[sym] = fetch(sym)
        except Exception:
            continue

    for sym in scanner_symbols:
        if sym in uni_set:
            match = next((r for r in rows if r["Symbol"] == sym), None)
            if match:
                scanner_rows.append(match)
            continue
        try:
            df = fetch(sym)
            histories[sym] = df
            scanner_rows.append(compute_metrics(sym, "", df))
        except Exception as exc:
            scanner_rows.append({"Symbol": sym, "Industry": "", "missing": True, "err": str(exc)[:80]})

    # Sample/offline runs use a lower coverage floor so tests can pass on fixtures.
    analysis_cfg = cfg
    if len(universe) < cfg["evening"]["min_coverage"]:
        analysis_cfg = {**cfg, "evening": {**cfg["evening"], "min_coverage": max(1, int(len(universe) * 0.8))}}

    analysis = analyse_evening(rows, bench, analysis_cfg, failed=failed, universe_n=len(universe))
    run_ist = now_ist().strftime("%Y-%m-%d %H:%M") + " IST"
    cache = []
    by_sym = {r["Symbol"]: r for r in rows}
    for r in scanner_rows:
        by_sym.setdefault(r["Symbol"], r)
    order = list(scanner_symbols) + [r["Symbol"] for r in rows if r["Symbol"] not in set(scanner_symbols)]
    seen = set()
    for sym in order:
        if sym in seen:
            continue
        seen.add(sym)
        r = by_sym.get(sym)
        if not r or r.get("missing"):
            cache.append({"Symbol": sym, "Status": "NOT FETCHED", "err": (r or {}).get("err", "")})
            continue
        cache.append(
            {
                "Symbol": sym,
                "Industry": r.get("Industry", ""),
                "Date": r.get("Date"),
                "Close": r.get("Close"),
                "SMA50": r.get("SMA50"),
                "SMA200": r.get("SMA200"),
                "ATR14": r.get("ATR14"),
                "ADR20_pct": r.get("ADR20_pct"),
                "AvgVol20": r.get("AvgVol20"),
                "AvgRupeeVol20": r.get("AvgRupeeVol20"),
                "Status": "OK",
            }
        )

    return {
        "job": "evening",
        "version": cfg["version"],
        "status": "OK",
        "run_ist": run_ist,
        "source": source + (" + Yahoo previous-session EOD" if drop_session else " + Yahoo EOD"),
        "delay_label": "EOD Yahoo Finance daily bars (not a live quote).",
        "analysis": analysis,
        "cache": cache,
        "scanner_rows": [
            {k: v for k, v in r.items() if k != "history"} for r in scanner_rows if not r.get("missing")
        ],
        "histories": {**bench, **histories},
    }
