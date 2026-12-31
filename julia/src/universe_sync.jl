"""
Self-updating All-India (NSE + BSE) mainboard equity universe in pure Julia 1.13+.
Uses official zero-auth exchange archives:
- NSE Equity Master:  https://nsearchives.nseindia.com/content/equities/EQUITY_L.csv (`EQ`/`BE`)
- NSE UDiFF Bhavcopy: https://nsearchives.nseindia.com/content/cm/BhavCopy_NSE_CM_0_0_0_YYYYMMDD_F_0000.csv.zip
- BSE UDiFF Bhavcopy: https://www.bseindia.com/download/BhavCopy/Equity/BhavCopy_BSE_CM_0_0_0_YYYYMMDD_F_0000.CSV

Deduplicates by ISIN:
- NSE or dual-listed ISIN -> exchange="NSE", yahoo_ticker="<SYMBOL>.NS"
- BSE-only ISIN           -> exchange="BSE", yahoo_ticker="<SYMBOL>.BO"

Supports:
- Automatic detection of new additions, IPOs (listing_date <= 180 days), and delisted retirements
- Fast 2-stage funnel: Stage 1 drops illiquid micro-caps / penny stocks using official Bhavcopy
  turnover & close price before fetching Yahoo Finance daily histories in Stage 2
"""

const NSE_EQUITY_L_URL = "https://nsearchives.nseindia.com/content/equities/EQUITY_L.csv"
const NSE_BHAVCOPY_FMT = "https://nsearchives.nseindia.com/content/cm/BhavCopy_NSE_CM_0_0_0_%s_F_0000.csv.zip"
const BSE_BHAVCOPY_FMT = "https://www.bseindia.com/download/BhavCopy/Equity/BhavCopy_BSE_CM_0_0_0_%s_F_0000.CSV"
const EXCHANGE_HEADERS = [
    "User-Agent" => "Mozilla/5.0 (compatible; JeffSunNSE-UniverseSync/4.2)",
    "Accept" => "*/*",
]
const NSE_MAINBOARD_SERIES = Set(["EQ", "BE"])
const BSE_MAINBOARD_SERIES = Set(["A", "B", "T", "X", "XT"])
const DEFAULT_INDIA_UNIVERSE_PATH = joinpath(REPO_ROOT, "config", "india_universe.csv")

struct IndiaUniverseRow
    symbol::String
    yahoo_ticker::String
    isin::String
    exchange::String       # "NSE" or "BSE"
    series::String         # EQ/BE for NSE; A/B/T/X/XT for BSE
    listing_date::Union{Date, Nothing}
    industry::String
    active_flag::Bool
    last_turnover_cr::Float64
    last_close::Float64
end

struct BhavcopyRow
    symbol::String
    isin::String
    series::String
    exchange::String
    name::String
    close::Float64
    turnover_cr::Float64
end

struct UniverseDiff
    added::Vector{IndiaUniverseRow}
    delisted::Vector{IndiaUniverseRow}
    ipos_180d::Vector{IndiaUniverseRow}
end

const _MONTH_MAP = Dict(
    "JAN" => 1, "FEB" => 2, "MAR" => 3, "APR" => 4, "MAY" => 5, "JUN" => 6,
    "JUL" => 7, "AUG" => 8, "SEP" => 9, "OCT" => 10, "NOV" => 11, "DEC" => 12,
)

function _parse_nse_listing_date(raw::AbstractString)::Union{Date, Nothing}
    s = strip(raw)
    isempty(s) && return nothing
    # ISO YYYY-MM-DD
    if occursin(r"^\d{4}-\d{2}-\d{2}", s)
        try
            return Date(s[1:10], dateformat"yyyy-mm-dd")
        catch
        end
    end
    # NSE format: DD-MON-YYYY (e.g. 06-OCT-2008)
    m = match(r"^(\d{1,2})-([A-Za-z]{3})-(\d{4})$", s)
    if m !== nothing
        d = parse(Int, m.captures[1])
        mon = get(_MONTH_MAP, uppercase(m.captures[2]), 0)
        y = parse(Int, m.captures[3])
        if mon > 0
            try
                return Date(y, mon, d)
            catch
            end
        end
    end
    return nothing
end

function _csv_col_map(header_line::AbstractString)::Dict{String, Int}
    cols = _split_csv_line(header_line)
    return Dict(uppercase(strip(c)) => i for (i, c) in enumerate(cols))
end

_col_get(fields::Vector{String}, idx::Int)::String = (1 <= idx <= length(fields)) ? strip(fields[idx]) : ""

function _parse_f64_safe(s::AbstractString)::Float64
    t = strip(s)
    isempty(t) && return 0.0
    v = tryparse(Float64, t)
    return v === nothing ? 0.0 : (isfinite(v) ? v : 0.0)
end

"""
    parse_nse_equity_l(csv_text) -> Dict{String, NamedTuple}

Parse official NSE `EQUITY_L.csv`, filtering to active `EQ`/`BE` mainboard series
and returning `ISIN => (symbol, series, listing_date, name)`.
"""
function parse_nse_equity_l(csv_text::AbstractString)
    lines = split(replace(csv_text, "\r\n" => "\n", '\r' => '\n'), '\n')
    out = Dict{String, NamedTuple{(:symbol, :series, :listing_date, :name), Tuple{String, String, Union{Date, Nothing}, String}}}()
    hdr_idx = findfirst(l -> occursin("ISIN NUMBER", uppercase(l)), lines)
    hdr_idx === nothing && return out
    cmap = _csv_col_map(lines[hdr_idx])
    i_sym = get(cmap, "SYMBOL", 0)
    i_name = get(cmap, "NAME OF COMPANY", 0)
    i_srs = get(cmap, "SERIES", 0)
    i_dt = get(cmap, "DATE OF LISTING", 0)
    i_isin = get(cmap, "ISIN NUMBER", 0)
    (i_sym == 0 || i_srs == 0 || i_isin == 0) && return out

    for l in @view lines[(hdr_idx + 1):end]
        isempty(strip(l)) && continue
        f = _split_csv_line(l)
        srs = uppercase(_col_get(f, i_srs))
        srs in NSE_MAINBOARD_SERIES || continue
        isin = uppercase(_col_get(f, i_isin))
        sym = uppercase(_col_get(f, i_sym))
        (startswith(isin, "INE") && !isempty(sym)) || continue
        out[isin] = (
            symbol = sym,
            series = srs,
            listing_date = _parse_nse_listing_date(_col_get(f, i_dt)),
            name = _col_get(f, i_name),
        )
    end
    return out
end

"""
    parse_udiff_bhavcopy(csv_text, exchange; allowed_series) -> Dict{String, BhavcopyRow}

Parse SEBI standard UDiFF CM Bhavcopy CSV for either `"NSE"` or `"BSE"`,
returning `ISIN => BhavcopyRow` with turnover converted to `₹ Crore`.
"""
function parse_udiff_bhavcopy(
    csv_text::AbstractString,
    exchange::AbstractString;
    allowed_series::Set{String} = exchange == "NSE" ? NSE_MAINBOARD_SERIES : BSE_MAINBOARD_SERIES,
)::Dict{String, BhavcopyRow}
    lines = split(replace(csv_text, "\r\n" => "\n", '\r' => '\n'), '\n')
    out = Dict{String, BhavcopyRow}()
    hdr_idx = findfirst(l -> occursin("TCKRSYMB", uppercase(l)) && occursin("ISIN", uppercase(l)), lines)
    hdr_idx === nothing && return out
    cmap = _csv_col_map(lines[hdr_idx])
    i_tp = get(cmap, "FININSTRMTP", 0)
    i_isin = get(cmap, "ISIN", 0)
    i_sym = get(cmap, "TCKRSYMB", 0)
    i_srs = get(cmap, "SCTYSRS", 0)
    i_nm = get(cmap, "FININSTRMNM", 0)
    i_cls = get(cmap, "CLSPRIC", 0)
    i_val = get(cmap, "TTLTRFVAL", 0)
    (i_isin == 0 || i_sym == 0 || i_srs == 0) && return out

    ex_up = uppercase(strip(exchange))
    for l in @view lines[(hdr_idx + 1):end]
        isempty(strip(l)) && continue
        f = _split_csv_line(l)
        i_tp > 0 && uppercase(_col_get(f, i_tp)) != "STK" && continue
        srs = uppercase(_col_get(f, i_srs))
        srs in allowed_series || continue
        isin = uppercase(_col_get(f, i_isin))
        sym = uppercase(_col_get(f, i_sym))
        (startswith(isin, "INE") && !isempty(sym)) || continue
        cls = _parse_f64_safe(_col_get(f, i_cls))
        to_cr = _parse_f64_safe(_col_get(f, i_val)) / 1.0e7
        prev = get(out, isin, nothing)
        # Keep highest-turnover entry if duplicate series exist for the same ISIN
        if prev === nothing || to_cr > prev.turnover_cr
            out[isin] = BhavcopyRow(sym, isin, srs, ex_up, _col_get(f, i_nm), cls, round(to_cr; digits = 3))
        end
    end
    return out
end

"""
    merge_india_universe(nse_master, nse_bhav, bse_bhav; industry_map, prev_rows) -> Vector{IndiaUniverseRow}

Deduplicate NSE + BSE active mainboard equities strictly by ISIN:
- NSE or dual-listed ISIN -> `exchange="NSE"`, `yahoo_ticker="<SYMBOL>.NS"`
- BSE-only ISIN           -> `exchange="BSE"`, `yahoo_ticker="<SYMBOL>.BO"`
- Previously active ISINs absent from current feeds are retained with `active_flag=false`.
"""
function merge_india_universe(
    nse_master::AbstractDict,
    nse_bhav::AbstractDict,
    bse_bhav::AbstractDict;
    industry_map::Dict{String, String} = Dict{String, String}(),
    prev_rows::AbstractVector{IndiaUniverseRow} = IndiaUniverseRow[],
)::Vector{IndiaUniverseRow}
    prev_by_isin = Dict(r.isin => r for r in prev_rows if !isempty(r.isin))
    active_isins = Set{String}()
    rows = IndiaUniverseRow[]

    # 1. All active NSE / dual-listed ISINs (NSE takes priority)
    nse_all = union(Set(keys(nse_master)), Set(keys(nse_bhav)))
    for isin in nse_all
        m = get(nse_master, isin, nothing)
        b = get(nse_bhav, isin, nothing)
        sym = m !== nothing ? m.symbol : b.symbol
        srs = m !== nothing ? m.series : b.series
        ldt = m !== nothing ? m.listing_date : (haskey(prev_by_isin, isin) ? prev_by_isin[isin].listing_date : nothing)
        ind = get(industry_map, sym, haskey(prev_by_isin, isin) ? prev_by_isin[isin].industry : "Unclassified")
        to_cr = b !== nothing ? b.turnover_cr : (haskey(prev_by_isin, isin) ? prev_by_isin[isin].last_turnover_cr : 0.0)
        cls = b !== nothing ? b.close : (haskey(prev_by_isin, isin) ? prev_by_isin[isin].last_close : 0.0)
        push!(rows, IndiaUniverseRow(sym, "$(sym).NS", isin, "NSE", srs, ldt, ind, true, to_cr, cls))
        push!(active_isins, isin)
    end

    # 2. BSE-only ISINs (skip any ISIN already present on NSE)
    for (isin, b) in bse_bhav
        isin in active_isins && continue
        sym = b.symbol
        prev = get(prev_by_isin, isin, nothing)
        ldt = prev === nothing ? nothing : prev.listing_date
        ind = get(industry_map, sym, prev === nothing ? "Unclassified" : prev.industry)
        push!(rows, IndiaUniverseRow(sym, "$(sym).BO", isin, "BSE", b.series, ldt, ind, true, b.turnover_cr, b.close))
        push!(active_isins, isin)
    end

    # 3. Retire delisted ISINs (active_flag = false) rather than silently losing history
    for (isin, p) in prev_by_isin
        if !(isin in active_isins)
            push!(rows, IndiaUniverseRow(p.symbol, p.yahoo_ticker, p.isin, p.exchange, p.series, p.listing_date, p.industry, false, p.last_turnover_cr, p.last_close))
        end
    end

    return sort!(rows; by = r -> (!r.active_flag, -r.last_turnover_cr, r.symbol))
end

"""Check whether a universe row is a recent IPO (`listing_date` within `max_age_days`)."""
function is_recent_ipo(r::IndiaUniverseRow, today::Date; max_age_days::Int = 180)::Bool
    (r.active_flag && r.listing_date !== nothing) || return false
    age = Dates.value(today - r.listing_date)
    return 0 <= age <= max_age_days
end

"""Diff previous and updated universes to surface new additions, delistings, and <=180d IPOs."""
function diff_india_universe(
    old_rows::AbstractVector{IndiaUniverseRow},
    new_rows::AbstractVector{IndiaUniverseRow};
    today::Date = Date(now_ist()),
    ipo_days::Int = 180,
)::UniverseDiff
    old_active = Set(r.isin for r in old_rows if r.active_flag)
    new_active = Set(r.isin for r in new_rows if r.active_flag)
    added = [r for r in new_rows if r.active_flag && !(r.isin in old_active)]
    delisted = [r for r in old_rows if r.active_flag && !(r.isin in new_active)]
    ipos = sort!([r for r in new_rows if is_recent_ipo(r, today; max_age_days = ipo_days)]; by = r -> -Dates.value(r.listing_date))
    return UniverseDiff(added, delisted, ipos)
end

"""
    stage1_bhavcopy_filter(rows; min_liq_cr = 7.5, min_price = 10.0, always_keep = Set())

Fast Stage-1 pre-filter dropping illiquid micro-caps and penny stocks using official
daily Bhavcopy turnover (`₹ Cr`) and close price before Stage-2 Yahoo history fetches.
"""
function stage1_bhavcopy_filter(
    rows::AbstractVector{IndiaUniverseRow};
    min_liq_cr::Real = 7.5,
    min_price::Real = 10.0,
    always_keep::Set{String} = Set{String}(),
    today::Date = Date(now_ist()),
    keep_recent_ipos::Bool = true,
)::Vector{IndiaUniverseRow}
    return [
        r for r in rows if r.active_flag && (
            (r.symbol in always_keep) ||
            (r.yahoo_ticker in always_keep) ||
            (keep_recent_ipos && is_recent_ipo(r, today) && r.last_turnover_cr >= 1.0 && r.last_close >= min_price) ||
            (r.last_turnover_cr >= min_liq_cr && r.last_close >= min_price)
        )
    ]
end

const INDIA_UNIVERSE_HEADERS = [
    "symbol", "yahoo_ticker", "isin", "exchange", "series",
    "listing_date", "industry", "active_flag", "last_turnover_cr", "last_close",
]

function save_india_universe(path::AbstractString, rows::AbstractVector{IndiaUniverseRow})::String
    data = [
        Any[
            r.symbol, r.yahoo_ticker, r.isin, r.exchange, r.series,
            r.listing_date === nothing ? "" : string(r.listing_date),
            r.industry, r.active_flag ? "true" : "false",
            round(r.last_turnover_cr; digits = 3),
            round(r.last_close; digits = 2),
        ]
        for r in rows
    ]
    return write_safe_csv(path, INDIA_UNIVERSE_HEADERS, data)
end

function load_india_universe(path::AbstractString = DEFAULT_INDIA_UNIVERSE_PATH)::Vector{IndiaUniverseRow}
    isfile(path) || return IndiaUniverseRow[]
    lines = readlines(path)
    length(lines) <= 1 && return IndiaUniverseRow[]
    cmap = _csv_col_map(lines[1])
    rows = IndiaUniverseRow[]
    for l in @view lines[2:end]
        isempty(strip(l)) && continue
        f = _split_csv_line(l)
        sym = uppercase(_col_get(f, get(cmap, "SYMBOL", 1)))
        isempty(sym) && continue
        yt = _col_get(f, get(cmap, "YAHOO_TICKER", 2))
        isin = uppercase(_col_get(f, get(cmap, "ISIN", 3)))
        ex = uppercase(_col_get(f, get(cmap, "EXCHANGE", 4)))
        srs = uppercase(_col_get(f, get(cmap, "SERIES", 5)))
        ldt = _parse_nse_listing_date(_col_get(f, get(cmap, "LISTING_DATE", 6)))
        ind = _col_get(f, get(cmap, "INDUSTRY", 7))
        act = lowercase(_col_get(f, get(cmap, "ACTIVE_FLAG", 8))) != "false"
        to_cr = _parse_f64_safe(_col_get(f, get(cmap, "LAST_TURNOVER_CR", 9)))
        cls = _parse_f64_safe(_col_get(f, get(cmap, "LAST_CLOSE", 10)))
        push!(rows, IndiaUniverseRow(sym, yt, isin, ex, srs, ldt, isempty(ind) ? "Unclassified" : ind, act, to_cr, cls))
    end
    return rows
end

"""Convert `IndiaUniverseRow`s into `UniverseEntry`s carrying `.NS`/`.BO` Yahoo tickers."""
function to_universe_entries(rows::AbstractVector{IndiaUniverseRow})::Vector{UniverseEntry}
    return [UniverseEntry(r.yahoo_ticker, r.industry) for r in rows]
end

"""Download official NSE `EQUITY_L.csv`."""
function fetch_nse_equity_l(; timeout::Int = 25)::String
    resp = HTTP.get(NSE_EQUITY_L_URL, EXCHANGE_HEADERS; request_timeout = timeout, connect_timeout = timeout, status_exception = true)
    return String(resp.body)
end

"""
    fetch_latest_bhavcopy(exchange; start_date = Date(now_ist()), lookback_days = 10) -> (date, csv_text)

Walk backwards from `start_date` to find the most recent published official UDiFF Bhavcopy
for `"NSE"` (zipped CSV extracted via `unzip -p`) or `"BSE"` (plain CSV).
"""
function fetch_latest_bhavcopy(
    exchange::AbstractString;
    start_date::Date = Date(now_ist()),
    lookback_days::Int = 10,
    timeout::Int = 25,
)
    ex = uppercase(strip(exchange))
    for offset in 0:lookback_days
        d = start_date - Day(offset)
        dayofweek(d) >= 6 && continue
        tag = Dates.format(d, dateformat"yyyymmdd")
        url = ex == "NSE" ? replace(NSE_BHAVCOPY_FMT, "%s" => tag) : replace(BSE_BHAVCOPY_FMT, "%s" => tag)
        try
            resp = HTTP.get(url, EXCHANGE_HEADERS; request_timeout = timeout, connect_timeout = timeout, status_exception = false)
            resp.status == 200 && length(resp.body) > 1000 || continue
            if ex == "NSE"
                zp, io = mktemp()
                try
                    write(io, resp.body)
                    close(io)
                    csv_text = read(`unzip -p $(zp)`, String)
                    up = uppercase(first(csv_text, min(1024, lastindex(csv_text))))
                    if !isempty(csv_text) && occursin("TCKRSYMB", up) && occursin("ISIN", up)
                        return (date = d, csv = csv_text)
                    end
                finally
                    isopen(io) && close(io)
                    isfile(zp) && rm(zp; force = true)
                end
            else
                csv_text = String(resp.body)
                up = uppercase(first(csv_text, min(1024, lastindex(csv_text))))
                if occursin("TCKRSYMB", up) && occursin("ISIN", up)
                    return (date = d, csv = csv_text)
                end
            end
        catch
        end
    end
    error("No $(ex) Bhavcopy found within $(lookback_days) days of $(start_date)")
end

"""
    sync_india_universe(; out_path, nifty500_path, today)

Fetch official NSE `EQUITY_L.csv` + latest NSE & BSE UDiFF Bhavcopies, merge/deduplicate by
ISIN, detect additions/delistings/<=180d IPOs, and persist `config/india_universe.csv`.
"""
function sync_india_universe(;
    out_path::AbstractString = DEFAULT_INDIA_UNIVERSE_PATH,
    nifty500_path::AbstractString = DEFAULT_UNIVERSE_PATH,
    today::Date = Date(now_ist()),
)
    prev = load_india_universe(out_path)
    ind_map = Dict{String, String}()
    if isfile(nifty500_path)
        for e in load_universe(nifty500_path)
            ind_map[uppercase(strip(e.symbol))] = e.industry
        end
    end
    nse_master = parse_nse_equity_l(fetch_nse_equity_l())
    nse_bc = fetch_latest_bhavcopy("NSE"; start_date = today)
    bse_bc = fetch_latest_bhavcopy("BSE"; start_date = today)
    nse_bhav = parse_udiff_bhavcopy(nse_bc.csv, "NSE")
    bse_bhav = parse_udiff_bhavcopy(bse_bc.csv, "BSE")
    merged = merge_india_universe(nse_master, nse_bhav, bse_bhav; industry_map = ind_map, prev_rows = prev)
    diff = diff_india_universe(prev, merged; today = today)
    save_india_universe(out_path, merged)
    return (
        rows = merged,
        diff = diff,
        nse_bhav_date = nse_bc.date,
        bse_bhav_date = bse_bc.date,
        nse_count = count(r -> r.active_flag && r.exchange == "NSE", merged),
        bse_only_count = count(r -> r.active_flag && r.exchange == "BSE", merged),
        retired_count = count(r -> !r.active_flag, merged),
    )
end
