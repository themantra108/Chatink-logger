"""
Free Indian Market Tool Providers & Cross-Verification Layer (Pure Julia 1.13+):
- `ScreenerInSource`: fail-soft public company page parser for exact NSE sector/industry,
  Market Cap, Stock P/E, ROCE/ROE, quarterly Sales & EPS YoY %, and Promoter% (free float proxy).
  Persists a local cache (`config/fundamentals_cache.csv`) so daily runs only query missing/stale names.
- `ChartinkSource`: fail-soft CSRF-aware client for Chartink server-side scans (never bypasses
  any HTTP 403/429/bot challenge; degrades gracefully to `FALLBACK`).
- `verify_bhavcopy_vs_yahoo`: cross-checks Yahoo Finance closes against official NSE/BSE UDiFF
  Bhavcopy closes and returns a `ProviderStatus` telemetry summary for `Compute_Status`.
- `is_health_pharma_excluded`: strict Healthcare/Pharma/Biotech/Diagnostic/Hospital guard that
  checks both industry labels and known ticker tokens so unclassified Pharma stocks cannot leak
  into the Focus List.
"""

const DEFAULT_FUNDAMENTALS_CACHE_PATH = joinpath(REPO_ROOT, "config", "fundamentals_cache.csv")
const SCREENER_HEADERS = [
    "User-Agent" => "Mozilla/5.0 (compatible; JeffSunNSE-Julia/5.3.0)",
    "Accept" => "text/html,application/xhtml+xml",
]
const ATLAS10X_CHARTINK_CLAUSE = "( {cash} ( latest close > latest sma( close , 50 ) and latest sma( close , 50 ) > latest sma( close , 200 ) and latest close * latest volume >= 50000000 ) )"

const HEALTH_EXCL_TOKENS = (
    "pharma", "biotech", "health", "diagnostic", "hospital",
    "medica", "lifesci", "life science", "healthcare", "labs",
    "clinic", "pathlab", "api drug", "formulation",
)

const HEALTH_SYMBOL_TOKENS = (
    "PHARMA", "PHRM", "BIOTECH", "BIOCON", "HEALTH", "HOSP",
    "DIAGN", "METROPOLIS", "LALPATH", "DRREDDY", "SUNPHARM",
    "CIPLA", "LUPIN", "AUROPHAR", "DIVISLAB", "ZYDUSLIFE",
    "TORNTPHARM", "ALKEM", "GLENMARK", "APOLLOHOSP", "MAXHEALTH",
    "FORTIS", "NARAYANA", "ASTERDM", "SYNGENE", "LAURUSLABS",
    "IPCALAB", "NATCOPHARM", "GRANULES", "JUBLPHARMA", "SUDEEPPHRM",
    "UJINPHARMA", "AJANTPHARM", "GLAND", "ERIS", "MEDANTA", "YATHARTH",
)

"""
    is_health_pharma_excluded(symbol, industry, excluded_list) -> Bool

Strict Healthcare/Pharma/Biotech exclusion check matching both industry strings
and high-confidence Pharma/Healthcare symbol tokens when any health/pharma/biotech
exclusion is active in `excluded_list`.
"""
function is_health_pharma_excluded(
    symbol::AbstractString,
    industry::AbstractString,
    excluded_list::AbstractVector{<:AbstractString},
)::Bool
    isempty(excluded_list) && return false
    excl_low = lowercase.(strip.(excluded_list))
    low_ind = lowercase(strip(industry))
    any(tok -> occursin(tok, low_ind), excl_low) && return true

    health_active = any(t -> occursin("pharma", t) || occursin("health", t) || occursin("biotech", t), excl_low)
    if health_active
        if any(tok -> occursin(tok, low_ind), HEALTH_EXCL_TOKENS)
            return true
        end
        # Only inspect ticker tokens when industry is missing/unclassified or generic
        if isempty(low_ind) || low_ind == "unclassified" || low_ind == "unknown" || low_ind == "other"
            sym_up = uppercase(replace(strip(symbol), r"\.(NS|BO)$" => ""))
            for tok in HEALTH_SYMBOL_TOKENS
                occursin(tok, sym_up) && return true
            end
        end
    end
    return false
end

struct FundamentalsRecord
    symbol::String
    sector::String
    industry::String
    market_cap_cr::Union{Float64, Nothing}
    stock_pe::Union{Float64, Nothing}
    roce_pct::Union{Float64, Nothing}
    roe_pct::Union{Float64, Nothing}
    sales_yoy_pct::Union{Float64, Nothing}
    eps_yoy_pct::Union{Float64, Nothing}
    promoter_pct::Union{Float64, Nothing}
    free_float_pct::Union{Float64, Nothing}
    source::String
    fetched_at::Date
end

const FUNDAMENTALS_HEADERS = [
    "symbol", "sector", "industry", "market_cap_cr", "stock_pe",
    "roce_pct", "roe_pct", "sales_yoy_pct", "eps_yoy_pct",
    "promoter_pct", "free_float_pct", "source", "fetched_at",
]

function _parse_num_clean(raw::AbstractString)::Union{Float64, Nothing}
    s = replace(strip(raw), "," => "", "₹" => "", "%" => "", "Cr." => "", "Cr" => "", " " => "")
    isempty(s) && return nothing
    try
        v = parse(Float64, s)
        return isfinite(v) ? v : nothing
    catch
        return nothing
    end
end

function _strip_html_tags(s::AbstractString)::String
    t = replace(s, r"<[^>]+>" => " ")
    t = replace(t, "&amp;" => "&", "&nbsp;" => " ", "&lt;" => "<", "&gt;" => ">", "&#39;" => "'")
    return strip(replace(t, r"\s+" => " "))
end

function _extract_top_ratio(html::AbstractString, label::AbstractString)::Union{Float64, Nothing}
    pat = Regex("<span\\s+class=\"name\">\\s*" * replace(label, "/" => "\\/") * "\\s*</span>.*?<span\\s+class=\"number\">([0-9,\\.\\-]+)</span>", "s")
    m = match(pat, html)
    m === nothing && return nothing
    return _parse_num_clean(m.captures[1])
end

function _extract_table_section(html::AbstractString, section_id::AbstractString)::String
    pat = Regex("<section[^>]*id=\"$(section_id)\".*?</section>", "s")
    m = match(pat, html)
    return m === nothing ? "" : String(m.match)
end

function _extract_row_values(section_html::AbstractString, row_label::AbstractString)::Vector{Float64}
    isempty(section_html) && return Float64[]
    for tr_m in eachmatch(r"<tr[^>]*>(.*?)</tr>"s, section_html)
        tr = tr_m.captures[1]
        if occursin(Regex(">\\s*" * row_label * "(?:\\s*\\+|\\s*in\\s*Rs|\\s*&nbsp;)?\\s*<", "i"), tr) ||
           occursin(Regex(">\\s*" * row_label * "\\s*(?:</button>|</td>)", "i"), tr)
            vals = Float64[]
            for td_m in eachmatch(r"<td[^>]*>(.*?)</td>"s, tr)
                v = _parse_num_clean(_strip_html_tags(td_m.captures[1]))
                v !== nothing && push!(vals, v)
            end
            !isempty(vals) && return vals
        end
    end
    return Float64[]
end

function _yoy_pct(vals::Vector{Float64})::Union{Float64, Nothing}
    length(vals) >= 5 || return nothing
    cur = vals[end]
    prev = vals[end - 4] # 4 quarters ago in quarterly table
    abs(prev) < 1e-9 && return nothing
    return round((cur - prev) / abs(prev) * 100.0; digits = 1)
end

"""
    parse_screener_html(symbol, html; fetched_at = Date(now_ist())) -> FundamentalsRecord

Pure-Julia HTML parser for public Screener.in company pages.
Extracts sector, industry, Market Cap (₹ Cr), P/E, ROCE, ROE, YoY quarterly Sales & EPS growth,
and Promoter% (free float proxy = 100 - Promoter%).
"""
function parse_screener_html(
    symbol::AbstractString,
    html::AbstractString;
    fetched_at::Date = Date(now_ist()),
)::FundamentalsRecord
    sym = uppercase(replace(strip(symbol), r"\.(NS|BO)$" => ""))

    # Extract sector & industry breadcrumbs from <a href="/market/...">
    market_links = String[]
    for m in eachmatch(r"<a[^>]*href=\"/market/[^\"]+\"[^>]*>(.*?)</a>"s, html)
        txt = _strip_html_tags(m.captures[1])
        isempty(txt) || txt in market_links || push!(market_links, txt)
    end
    sector = length(market_links) >= 1 ? market_links[1] : ""
    industry = length(market_links) >= 2 ? market_links[2] : (length(market_links) == 1 ? market_links[1] : "")

    mcap = _extract_top_ratio(html, "Market Cap")
    pe = _extract_top_ratio(html, "Stock P/E")
    roce = _extract_top_ratio(html, "ROCE")
    roe = _extract_top_ratio(html, "ROE")

    q_sec = _extract_table_section(html, "quarters")
    sales_vals = _extract_row_values(q_sec, "Sales")
    eps_vals = _extract_row_values(q_sec, "EPS")
    sales_yoy = _yoy_pct(sales_vals)
    eps_yoy = _yoy_pct(eps_vals)

    sh_sec = _extract_table_section(html, "shareholding")
    prom_vals = _extract_row_values(sh_sec, "Promoters")
    prom = isempty(prom_vals) ? nothing : clamp(prom_vals[end], 0.0, 100.0)
    ff = prom === nothing ? nothing : round(100.0 - prom; digits = 2)

    return FundamentalsRecord(sym, sector, industry, mcap, pe, roce, roe, sales_yoy, eps_yoy, prom, ff, "screener.in", fetched_at)
end

function fetch_data(
    ::ScreenerInSource,
    symbol::AbstractString;
    timeout::Int = 15,
    http_get::Function = (url, hdrs) -> HTTP.get(url, hdrs; request_timeout = timeout, connect_timeout = timeout, status_exception = false),
)::Union{FundamentalsRecord, Nothing}
    clean = uppercase(replace(strip(symbol), r"\.(NS|BO)$" => ""))
    urls = (
        "https://www.screener.in/company/$(HTTP.escapeuri(clean))/consolidated/",
        "https://www.screener.in/company/$(HTTP.escapeuri(clean))/",
    )
    for url in urls
        try
            resp = http_get(url, SCREENER_HEADERS)
            if resp.status == 200
                body = String(resp.body)
                if occursin("id=\"top-ratios\"", body) || occursin("href=\"/market/", body)
                    rec = parse_screener_html(clean, body)
                    if !isempty(rec.industry) || rec.market_cap_cr !== nothing
                        return rec
                    end
                end
            elseif resp.status == 429 || resp.status == 403
                # Respect rate limit / block immediately; do not retry aggressively
                return nothing
            end
        catch
        end
    end
    return nothing
end

function load_fundamentals_cache(path::AbstractString = DEFAULT_FUNDAMENTALS_CACHE_PATH)::Dict{String, FundamentalsRecord}
    out = Dict{String, FundamentalsRecord}()
    isfile(path) || return out
    lines = readlines(path)
    length(lines) <= 1 && return out
    for line in lines[2:end]
        isempty(strip(line)) && continue
        cols = _split_csv_line(line)
        length(cols) >= 13 || continue
        sym = uppercase(strip(cols[1]))
        isempty(sym) && continue
        d = _parse_iso_date(cols[13])
        dt = d === nothing ? Date(1970, 1, 1) : d
        out[sym] = FundamentalsRecord(
            sym, cols[2], cols[3],
            _parse_num_clean(cols[4]), _parse_num_clean(cols[5]),
            _parse_num_clean(cols[6]), _parse_num_clean(cols[7]),
            _parse_num_clean(cols[8]), _parse_num_clean(cols[9]),
            _parse_num_clean(cols[10]), _parse_num_clean(cols[11]),
            cols[12], dt,
        )
    end
    return out
end

function save_fundamentals_cache(path::AbstractString, cache::AbstractDict{String, FundamentalsRecord})::String
    mkpath(dirname(path))
    open(path, "w") do io
        println(io, join(FUNDAMENTALS_HEADERS, ","))
        for sym in sort!(collect(keys(cache)))
            r = cache[sym]
            fmt(x) = x === nothing ? "" : @sprintf("%.2f", x)
            vals = (
                r.symbol, r.sector, r.industry, fmt(r.market_cap_cr), fmt(r.stock_pe),
                fmt(r.roce_pct), fmt(r.roe_pct), fmt(r.sales_yoy_pct), fmt(r.eps_yoy_pct),
                fmt(r.promoter_pct), fmt(r.free_float_pct), r.source, string(r.fetched_at),
            )
            println(io, join([_csv_escape(v) for v in vals], ","))
        end
    end
    return path
end

"""
    load_industry_map(; india_universe_path, nifty500_path, fundamentals_cache_path) -> Dict{String, String}

Build a clean uppercase-symbol → NSE/Screener.in industry map by layering
`nifty500.csv` < `india_universe.csv` < `fundamentals_cache.csv`, stripping `.NS`/`.BO`
suffixes and skipping blank or `"Unclassified"` placeholders.
"""
function load_industry_map(;
    india_universe_path::AbstractString = DEFAULT_INDIA_UNIVERSE_PATH,
    nifty500_path::AbstractString = DEFAULT_UNIVERSE_PATH,
    fundamentals_cache_path::AbstractString = DEFAULT_FUNDAMENTALS_CACHE_PATH,
)::Dict{String, String}
    out = Dict{String, String}()
    valid_ind(s) = !isempty(strip(s)) && !(lowercase(strip(s)) in ("unclassified", "unknown", "other"))
    clean_sym(s) = uppercase(replace(strip(s), r"\.(NS|BO)$" => ""))

    if isfile(nifty500_path)
        for u in load_universe(nifty500_path)
            valid_ind(u.industry) && (out[clean_sym(u.symbol)] = strip(u.industry))
        end
    end
    if isfile(india_universe_path)
        for r in load_india_universe(india_universe_path)
            valid_ind(r.industry) && (out[clean_sym(r.symbol)] = strip(r.industry))
        end
    end
    if isfile(fundamentals_cache_path)
        for (sym, rec) in load_fundamentals_cache(fundamentals_cache_path)
            valid_ind(rec.industry) && (out[clean_sym(sym)] = strip(rec.industry))
        end
    end
    return out
end

"""
    enrich_fundamentals_batch(symbols; cache_path, max_fetch, stale_days, sleep_sec, fetcher)

Fail-soft Screener.in enrichment for top candidates / unclassified symbols.
Returns `(records::Dict{String,FundamentalsRecord}, status::ProviderStatus)`.
"""
function enrich_fundamentals_batch(
    symbols::AbstractVector{<:AbstractString};
    cache_path::AbstractString = DEFAULT_FUNDAMENTALS_CACHE_PATH,
    max_fetch::Int = 25,
    stale_days::Int = 7,
    sleep_sec::Float64 = 0.25,
    today::Date = Date(now_ist()),
    fetcher::Function = sym -> fetch_data(ScreenerInSource(), sym),
)
    t0 = time_ns()
    cache = load_fundamentals_cache(cache_path)
    fetched = 0
    failed = 0
    dirty = false

    for raw_sym in unique([uppercase(replace(strip(s), r"\.(NS|BO)$" => "")) for s in symbols])
        fetched >= max_fetch && break
        existing = get(cache, raw_sym, nothing)
        if existing !== nothing && Dates.value(today - existing.fetched_at) < stale_days && !isempty(existing.industry)
            continue
        end
        rec = try
            fetcher(raw_sym)
        catch
            nothing
        end
        if rec !== nothing
            cache[raw_sym] = rec
            fetched += 1
            dirty = true
        else
            failed += 1
            # Bail early if source appears to be throttling (3+ consecutive failures with 0 success)
            if failed >= 3 && fetched == 0
                break
            end
        end
        sleep_sec > 0.0 && sleep(sleep_sec)
    end

    dirty && save_fundamentals_cache(cache_path, cache)
    ms = round(Int, (time_ns() - t0) / 1e6)
    status = if fetched > 0 || (failed == 0 && !isempty(cache))
        failed == 0 ? "OK" : "PARTIAL"
    elseif !isempty(cache)
        "FALLBACK"
    else
        "SKIPPED"
    end
    note = "fetched=$(fetched) cached=$(length(cache)) fail=$(failed)"
    return (records = cache, status = ProviderStatus("ScreenerIn", status, ms, length(cache), note))
end

# ---------------------------------------------------------------------------
# Chartink Source (Strictly fail-soft CSRF-aware client; never bypasses bot gates)
# ---------------------------------------------------------------------------

"""
    fetch_data(::ChartinkSource, scan_clause; timeout = 15, http_fn = nothing)

Fail-soft query against Chartink's public screener endpoint.
Returns `(symbols::Vector{String}, status::ProviderStatus)`.
On any HTTP 403/429/Cloudflare/CSRF failure, returns empty list with `status = "FALLBACK"`.
"""
function fetch_data(
    ::ChartinkSource,
    scan_clause::AbstractString;
    timeout::Int = 15,
    get_fn::Function = url -> HTTP.get(url, SCREENER_HEADERS; request_timeout = timeout, connect_timeout = timeout, status_exception = false),
    post_fn::Function = (url, hdrs, body) -> HTTP.post(url, hdrs, body; request_timeout = timeout, connect_timeout = timeout, status_exception = false),
)
    t0 = time_ns()
    try
        r_page = get_fn("https://chartink.com/screener/")
        if r_page.status != 200
            ms = round(Int, (time_ns() - t0) / 1e6)
            return (symbols = String[], status = ProviderStatus("Chartink", "FALLBACK", ms, 0, "HTTP $(r_page.status) on CSRF page"))
        end
        page_html = String(r_page.body)
        m_csrf = match(r"<meta[^>]+name=\"csrf-token\"[^>]+content=\"([^\"]+)\"", page_html)
        if m_csrf === nothing
            ms = round(Int, (time_ns() - t0) / 1e6)
            return (symbols = String[], status = ProviderStatus("Chartink", "FALLBACK", ms, 0, "CSRF token absent (HTML/bot gate)"))
        end
        csrf = m_csrf.captures[1]
        hdrs = [
            "User-Agent" => "Mozilla/5.0 (compatible; JeffSunNSE-Julia/5.3.0)",
            "X-CSRF-TOKEN" => csrf,
            "Content-Type" => "application/x-www-form-urlencoded; charset=UTF-8",
            "X-Requested-With" => "XMLHttpRequest",
            "Referer" => "https://chartink.com/screener/",
        ]
        # Attach cookies if present
        cookie_parts = String[]
        for (k, v) in r_page.headers
            if lowercase(k) == "set-cookie"
                push!(cookie_parts, first(split(v, ';')))
            end
        end
        !isempty(cookie_parts) && push!(hdrs, "Cookie" => join(cookie_parts, "; "))

        body = "scan_clause=" * HTTP.escapeuri(scan_clause)
        r_post = post_fn("https://chartink.com/screener/process", hdrs, body)
        if r_post.status != 200
            ms = round(Int, (time_ns() - t0) / 1e6)
            return (symbols = String[], status = ProviderStatus("Chartink", "FALLBACK", ms, 0, "HTTP $(r_post.status) on process"))
        end
        raw = JSON.parse(String(r_post.body))
        rows = get(raw, "data", Any[])
        syms = String[uppercase(string(r["nsecode"])) for r in rows if r isa AbstractDict && haskey(r, "nsecode")]
        ms = round(Int, (time_ns() - t0) / 1e6)
        return (symbols = syms, status = ProviderStatus("Chartink", "OK", ms, length(syms), "server-side shortlist"))
    catch err
        ms = round(Int, (time_ns() - t0) / 1e6)
        return (symbols = String[], status = ProviderStatus("Chartink", "FALLBACK", ms, 0, first(sprint(showerror, err), 60)))
    end
end

# ---------------------------------------------------------------------------
# NSE/BSE UDiFF Bhavcopy vs Yahoo Finance Cross-Verification
# ---------------------------------------------------------------------------

"""
    verify_bhavcopy_vs_yahoo(india_rows, metrics; tol_pct = 2.0)

Compare Yahoo Finance latest close prices against official NSE/BSE UDiFF Bhavcopy closes.
Flags >`tol_pct` discrepancies (splits, bonus, stale feed) without halting the scan.
"""
function verify_bhavcopy_vs_yahoo(
    india_rows::AbstractVector{IndiaUniverseRow},
    metrics::AbstractVector{StockMetrics};
    tol_pct::Float64 = 2.0,
)
    t0 = time_ns()
    bhav_by_sym = Dict{String, Float64}()
    for r in india_rows
        if r.active_flag && r.last_close > 0.0
            bhav_by_sym[uppercase(r.symbol)] = r.last_close
        end
    end
    diffs = Float64[]
    mismatches = Tuple{String, Float64, Float64, Float64}[]
    for m in metrics
        bc = get(bhav_by_sym, uppercase(replace(m.symbol, r"\.(NS|BO)$" => "")), 0.0)
        if bc > 0.0 && m.close > 0.0
            d = abs(m.close - bc) / bc * 100.0
            push!(diffs, d)
            if d > tol_pct
                push!(mismatches, (m.symbol, round(bc; digits = 2), round(m.close; digits = 2), round(d; digits = 2)))
            end
        end
    end
    ms = round(Int, (time_ns() - t0) / 1e6)
    avg_d = isempty(diffs) ? 0.0 : round(mean(diffs); digits = 3)
    max_d = isempty(diffs) ? 0.0 : round(maximum(diffs); digits = 3)
    st = isempty(diffs) ? "SKIPPED" : (length(mismatches) <= max(5, round(Int, length(diffs) * 0.05)) ? "OK" : "PARTIAL")
    note = "compared=$(length(diffs)) avg_diff=$(avg_d)% max_diff=$(max_d)% drift>$(tol_pct)%=$(length(mismatches))"
    return (
        compared_n = length(diffs),
        avg_diff_pct = avg_d,
        max_diff_pct = max_d,
        mismatches = mismatches,
        status = ProviderStatus("Bhavcopy_vs_Yahoo", st, ms, length(diffs), note),
    )
end
