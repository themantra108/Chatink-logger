"""
Shared zero-dependency Julia 1.13+ core for `research/` scripts.

Centralizes universe/surveillance constants, CSV/metadata parsing, generic
zero-allocation rolling indicators, Zerodha Cash CNC statutory charges, and
point-in-time cross-sectional IBD RS ranking so every research script stays
concise, type-stable, and single-source-of-truth.
"""
module ResearchCore

using Dates

public REPO_ROOT, HEALTH_EXCL_TOKENS, HEALTH_SYM_TOKENS, T2T_SERIES, STCG_TAX_RATE
public is_health_excluded, split_csv, load_meta_maps
public rolling_sma, rolling_sum, ema_vec, prev_max, rolling_max, rolling_min
public cnc_stat_charges, universe_ibd_rs_map

const REPO_ROOT = normpath(joinpath(@__DIR__, ".."))
const HEALTH_EXCL_TOKENS = (
    "health", "pharma", "biotech", "bio-tech", "hospital",
    "diagnostic", "life science", "lifescience", "medical", "drug", "vaccine",
)
const HEALTH_SYM_TOKENS = (
    "PHARMA", "PHRM", "BIOCON", "CIPLA", "LUPIN", "AUROPHARMA", "DRREDDY",
    "SUNPHARMA", "DIVISLAB", "TORNTPHARM", "ALKEM", "GLENMARK", "APOLLOHOSP",
    "MAXHEALTH", "FORTIS", "LALPATHLAB", "METROPOLIS", "SYNGENE", "LAURUSLABS",
    "IPCALAB", "ZYDUSLIFE", "NATCOPHARM", "GRANULES", "AJANTPHARM", "GLAND",
    "JUBLPHARMA", "ERIS", "MANKIND", "ABBOTINDIA",
)
const T2T_SERIES = Set(["BE", "BZ", "Z", "T", "XT", "MT", "TS", "ST", "SM"])
const STCG_TAX_RATE = 0.208 # Section 196, Income-tax Act, 2025 (excl. surcharge >₹50L)

@inline function is_health_excluded(sym::AbstractString, ind::AbstractString)::Bool
    s = uppercase(replace(strip(sym), r"\.(NS|BO)$" => ""))
    il = lowercase(strip(ind))
    return any(t -> occursin(t, il), HEALTH_EXCL_TOKENS) || any(t -> occursin(t, s), HEALTH_SYM_TOKENS)
end

function split_csv(line::AbstractString)::Vector{String}
    out = String[]
    buf = IOBuffer()
    inq = false
    for ch in line
        if ch == '"'
            inq = !inq
        elseif ch == ',' && !inq
            push!(out, strip(String(take!(buf))))
        else
            write(buf, ch)
        end
    end
    push!(out, strip(String(take!(buf))))
    return out
end

function load_meta_maps(uni_path::AbstractString)::Tuple{Dict{String, String}, Dict{String, String}}
    ind_map = Dict{String, String}()
    series_map = Dict{String, String}()
    isfile(uni_path) || return ind_map, series_map
    lines = readlines(uni_path)
    length(lines) > 1 || return ind_map, series_map
    hdr = uppercase.(split_csv(lines[1]))
    si = something(findfirst(==("SYMBOL"), hdr), 1)
    sri = findfirst(==("SERIES"), hdr)
    ii = findfirst(x -> x in ("INDUSTRY", "SECTOR"), hdr)
    for l in @view lines[2:end]
        isempty(strip(l)) && continue
        p = split_csv(l)
        length(p) >= si || continue
        sym = uppercase(replace(p[si], r"\.(NS|BO)$" => ""))
        isempty(sym) && continue
        sri !== nothing && length(p) >= sri && (series_map[sym] = uppercase(p[sri]))
        if ii !== nothing && length(p) >= ii
            ind = p[ii]
            !isempty(ind) && lowercase(ind) != "unclassified" && (ind_map[sym] = ind)
        end
    end
    return ind_map, series_map
end

function rolling_sma(v::AbstractVector{<:Real}, w::Int)
    T = float(eltype(v))
    n = length(v)
    out = fill(T(NaN), n)
    w <= 0 && return out
    s = zero(T)
    bad = 0
    @inbounds for (k, i) in enumerate(eachindex(v))
        x = T(v[i])
        isfinite(x) ? (s += x) : (bad += 1)
        if k > w
            y = T(v[i - w])
            isfinite(y) ? (s -= y) : (bad -= 1)
        end
        (k >= w && bad == 0) && (out[k] = s / T(w))
    end
    return out
end

function rolling_sum(v::AbstractVector{<:Real}, w::Int)
    T = float(eltype(v))
    n = length(v)
    out = fill(T(NaN), n)
    w <= 0 && return out
    s = zero(T)
    bad = 0
    @inbounds for (k, i) in enumerate(eachindex(v))
        x = T(v[i])
        isfinite(x) ? (s += x) : (bad += 1)
        if k > w
            y = T(v[i - w])
            isfinite(y) ? (s -= y) : (bad -= 1)
        end
        (k >= w && bad == 0) && (out[k] = s)
    end
    return out
end

function ema_vec(v::AbstractVector{<:Real}, p::Int)
    T = float(eltype(v))
    n = length(v)
    out = fill(T(NaN), n)
    (p <= 0 || n < p) && return out
    k = T(2) / T(p + 1)
    omk = one(T) - k
    acc = zero(T)
    @inbounds for i in 1:p
        acc += T(v[i])
    end
    e = acc / T(p)
    out[p] = e
    @inbounds for i in (p + 1):n
        e = T(v[i]) * k + e * omk
        out[i] = e
    end
    return out
end

function prev_max(v::AbstractVector{<:Real}, w::Int)
    T = float(eltype(v))
    n = length(v)
    out = fill(T(NaN), n)
    (w <= 0 || n <= w) && return out
    @inbounds for i in (w + 1):n
        mx = T(-Inf)
        for j in (i - w):(i - 1)
            mx = max(mx, T(v[j]))
        end
        out[i] = mx
    end
    return out
end

function rolling_max(v::AbstractVector{<:Real}, w::Int)
    T = float(eltype(v))
    n = length(v)
    out = fill(T(NaN), n)
    w <= 0 && return out
    @inbounds for i in 1:n
        mx = T(-Inf)
        for j in max(1, i - w + 1):i
            mx = max(mx, T(v[j]))
        end
        out[i] = mx
    end
    return out
end

function rolling_min(v::AbstractVector{<:Real}, w::Int)
    T = float(eltype(v))
    n = length(v)
    out = fill(T(NaN), n)
    w <= 0 && return out
    @inbounds for i in 1:n
        mn = T(Inf)
        for j in max(1, i - w + 1):i
            mn = min(mn, T(v[j]))
        end
        out[i] = mn
    end
    return out
end

@inline function cnc_stat_charges(buy_val::Real, sell_val::Real, ch)::Float64
    bv = Float64(buy_val); sv = Float64(sell_val)
    brok = Float64(get(ch, "brokerage_cnc_inr", 0.0)) * 2.0
    stt = bv * Float64(ch["stt_buy_pct"]) + sv * Float64(ch["stt_sell_pct"])
    exch = (bv + sv) * Float64(ch["exchange_txn_pct"])
    sebi = (bv + sv) * Float64(ch["sebi_pct"])
    stamp = bv * Float64(ch["stamp_buy_pct"])
    gst = (brok + exch + sebi) * Float64(ch["gst_pct"])
    return brok + stt + exch + sebi + stamp + gst
end

"""
    universe_ibd_rs_map(syms, series_map) -> Dict{Date, Dict{String, Int}}

True point-in-time cross-sectional IBD RS rating (`1..99`) ranked across the
full eligible equity universe on each trading date (expects `.dates` and `.ibd_raw`).
"""
function universe_ibd_rs_map(syms::AbstractVector{String}, series_map::AbstractDict)::Dict{Date, Dict{String, Int}}
    raw_by_date = Dict{Date, Vector{Tuple{String, Float64}}}()
    for sym in syms
        sd = series_map[sym]
        @inbounds for i in 253:length(sd.dates)
            v = sd.ibd_raw[i]
            isfinite(v) || continue
            push!(get!(raw_by_date, sd.dates[i], Tuple{String, Float64}[]), (sym, v))
        end
    end
    out = Dict{Date, Dict{String, Int}}()
    for (d, vec) in raw_by_date
        sort!(vec; by = last)
        n = length(vec)
        dm = Dict{String, Int}()
        sizehint!(dm, n)
        if n == 1
            dm[vec[1][1]] = 50
        else
            for (k, (sym, _)) in enumerate(vec)
                dm[sym] = clamp(round(Int, 1 + 98 * (k - 1) / (n - 1)), 1, 99)
            end
        end
        out[d] = dm
    end
    return out
end

end # module ResearchCore
