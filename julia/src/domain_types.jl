"""
Idiomatic Julia 1.13 domain types, multiple dispatch, and declarative macros
(`@screener`, `@guide_rule`) for JeffSunNSE.

Single source of truth for:
- Market regimes (`AggressiveRegime`, `SelectiveRegime`, `DefensiveRegime`)
- Asset classes (`CashEquity`, `LiquidETF`, `MegaCapEquity`)
- Screener definitions (`AbstractScreener`, `ScreenerSpec`, `REGISTERED_SCREENERS`)
- Guide rule metadata (`GuideRuleMeta`, `REGISTERED_GUIDE_RULES`)
- Data providers (`AbstractDataProvider`, `NSEMasterSource`, `BSEMasterSource`,
  `ChartinkSource`, `ScreenerInSource`, `YahooSource`)
"""

# ---------------------------------------------------------------------------
# 1. Market Regimes & Asset Classes (Zero-allocation singleton types)
# ---------------------------------------------------------------------------

abstract type AbstractMarketRegime end
struct AggressiveRegime <: AbstractMarketRegime end
struct SelectiveRegime <: AbstractMarketRegime end
struct DefensiveRegime <: AbstractMarketRegime end

regime_name(::AggressiveRegime) = "Aggressive"
regime_name(::SelectiveRegime) = "Selective"
regime_name(::DefensiveRegime) = "Defensive"

function parse_regime(s::AbstractString)::AbstractMarketRegime
    low = lowercase(strip(s))
    low == "aggressive" && return AggressiveRegime()
    low == "defensive" && return DefensiveRegime()
    return SelectiveRegime()
end

abstract type AbstractAssetClass end
struct CashEquity <: AbstractAssetClass end
struct LiquidETF <: AbstractAssetClass end
struct MegaCapEquity <: AbstractAssetClass end

asset_class_name(::CashEquity) = "Equity"
asset_class_name(::LiquidETF) = "ETF"
asset_class_name(::MegaCapEquity) = "MegaCap"

function parse_asset_class(s::AbstractString)::AbstractAssetClass
    low = lowercase(strip(s))
    occursin("etf", low) && return LiquidETF()
    occursin("mega", low) && return MegaCapEquity()
    return CashEquity()
end

# Multiple-dispatch rule resolution (zero Dict lookups in typed callers)
regime_risk_pct(::AggressiveRegime, cfg::TrackerConfig)::Float64 = get(cfg.rules.risk_pct, "Aggressive", 0.005)
regime_risk_pct(::SelectiveRegime, cfg::TrackerConfig)::Float64 = get(cfg.rules.risk_pct, "Selective", 0.0035)
regime_risk_pct(::DefensiveRegime, cfg::TrackerConfig)::Float64 = get(cfg.rules.risk_pct, "Defensive", 0.0025)

lod_cap_atr(::AggressiveRegime, cfg::TrackerConfig)::Float64 = cfg.rules.lod_cap_atr
lod_cap_atr(::SelectiveRegime, cfg::TrackerConfig)::Float64 = cfg.rules.lod_cap_atr
lod_cap_atr(::DefensiveRegime, cfg::TrackerConfig)::Float64 = cfg.rules.lod_cap_atr_strict

asset_dispatch_rule(a::AbstractAssetClass, r::AbstractMarketRegime, cfg::TrackerConfig)::DispatchRule =
    dispatch_rule(cfg, asset_class_name(a); regime = regime_name(r))

max_ext_cap(a::AbstractAssetClass, r::AbstractMarketRegime, cfg::TrackerConfig)::Float64 =
    asset_dispatch_rule(a, r, cfg).max_ext_50ma_atr

requires_rvol(::CashEquity, ::AbstractMarketRegime) = true
requires_rvol(::LiquidETF, ::AbstractMarketRegime) = false
requires_rvol(::MegaCapEquity, ::AbstractMarketRegime) = false

# ---------------------------------------------------------------------------
# 2. Data Providers (Concrete singleton types + status telemetry)
# ---------------------------------------------------------------------------

abstract type AbstractDataProvider end
struct NSEMasterSource <: AbstractDataProvider end
struct BSEMasterSource <: AbstractDataProvider end
struct ChartinkSource <: AbstractDataProvider end
struct ScreenerInSource <: AbstractDataProvider end
struct YahooSource <: AbstractDataProvider end

provider_name(::NSEMasterSource) = "NSE_Master"
provider_name(::BSEMasterSource) = "BSE_Master"
provider_name(::ChartinkSource) = "Chartink"
provider_name(::ScreenerInSource) = "ScreenerIn"
provider_name(::YahooSource) = "YahooFinance"

struct ProviderStatus
    provider::String
    status::String      # "OK", "PARTIAL", "FALLBACK", "SKIPPED"
    latency_ms::Int
    items::Int
    note::String
end

"""Generic multiple-dispatch hook implemented by concrete providers."""
function fetch_data(provider::AbstractDataProvider, args...; kwargs...)
    error("fetch_data not implemented for provider $(typeof(provider))")
end

fetch_data(::YahooSource, symbol::AbstractString; range_str::AbstractString = "15mo") =
    fetch_daily(symbol, range_str)

fetch_data(::NSEMasterSource) = fetch_nse_equity_l()

fetch_data(::BSEMasterSource; as_of::Date = Date(now_ist()), lookback_days::Int = 10) =
    fetch_latest_bhavcopy("BSE"; as_of = as_of, lookback_days = lookback_days)

# ---------------------------------------------------------------------------
# 3. Declarative Metaprogramming: @screener and @guide_rule
# ---------------------------------------------------------------------------

abstract type AbstractScreener end

struct ScreenerSpec{F} <: AbstractScreener
    id::String
    name::String
    description::String
    predicate::F
end

struct GuideRuleMeta
    id::String
    title::String
    category::String
    status::String        # "implemented" | "adapted" | "partial" | "missing"
    code_ref::String
    nse_note::String
end

const REGISTERED_SCREENERS = ScreenerSpec[]
const REGISTERED_GUIDE_RULES = GuideRuleMeta[]

function _register_screener!(spec::ScreenerSpec)
    idx = findfirst(s -> s.id == spec.id, REGISTERED_SCREENERS)
    if idx === nothing
        push!(REGISTERED_SCREENERS, spec)
    else
        REGISTERED_SCREENERS[idx] = spec
    end
    return spec
end

function _register_guide_rule!(meta::GuideRuleMeta)
    idx = findfirst(r -> r.id == meta.id, REGISTERED_GUIDE_RULES)
    if idx === nothing
        push!(REGISTERED_GUIDE_RULES, meta)
    else
        REGISTERED_GUIDE_RULES[idx] = meta
    end
    return meta
end

"""
    @screener name id description fn

Declaratively register a compiled screener predicate into `REGISTERED_SCREENERS`
and bind `name::ScreenerSpec` so runtime evaluation, auditing, and testing share
one single definition.

Example:
```julia
@screener tight_vcp_predicate "SCR-VCP" "Daily range contraction VCP" (m, cfg) -> begin
    m.stage2 && m.adr20_pct !== nothing && m.adr20_pct >= 3.0
end
```
"""
macro screener(sym, id, desc, fn_expr)
    sname = String(sym)
    return esc(quote
        const $sym = _register_screener!(ScreenerSpec($id, $sname, $desc, $fn_expr))
    end)
end

"""
    @guide_rule id title category status code_ref nse_note

Register structured Jeff Sun Guide rule metadata for deterministic auditing
(`docs/JEFF_GUIDE_AUDIT.md`) and `@testset` parity checks.
"""
macro guide_rule(id, title, category, status, code_ref, nse_note)
    return quote
        _register_guide_rule!(GuideRuleMeta($id, $title, $category, $status, $code_ref, $nse_note))
    end
end

# Canonical declarative screener specs (compiled zero-overhead predicates)
@screener SCR_STAGE2_CORE "SCR-01" "Stage 2 Trend Leaders inside active regime extension cap" (m, cfg) -> begin
    rule = asset_dispatch_rule(CashEquity(), parse_regime(cfg.rules.active_regime), cfg)
    m.stage2 &&
    m.adr20_pct !== nothing && m.adr20_pct >= rule.min_adr20_pct &&
    m.avg_to_cr !== nothing && m.avg_to_cr >= rule.min_liq_cr &&
    m.ext_50ma_atr !== nothing && 0.0 <= m.ext_50ma_atr <= rule.max_ext_50ma_atr
end

@screener SCR_HIGH_ADR "SCR-05" "High-ADR Momentum (ADR20 >= 5.0%, Stage 2)" (m, cfg) -> begin
    m.stage2 && m.adr20_pct !== nothing && m.adr20_pct >= 5.0
end

@screener SCR_MEGACAP_CORE "SCR-08" "Mega-Cap Liquid (AvgTO >= Rs 500 Cr, RVOL-exempt)" (m, cfg) -> begin
    rule = asset_dispatch_rule(MegaCapEquity(), parse_regime(cfg.rules.active_regime), cfg)
    m.stage2 && m.avg_to_cr !== nothing && m.avg_to_cr >= rule.min_liq_cr
end

@screener SCR_IPO_CORE "SCR-06" "Recent IPO Base (<252 bars, liquid)" (m, cfg) -> begin
    length(m.history) < 252 && m.avg_to_cr !== nothing && m.avg_to_cr >= 10.0
end

# Core guide rule registry entries (complementing docs/jeff_guide_rules.yaml)
@guide_rule "JS-LOD-02" "Hard 60% ATR LoD Cap (Strict 50%)" "Entry & Risk" "implemented" "julia/src/queue.jl" "Dispatched via lod_cap_atr(::AbstractMarketRegime, cfg)"
@guide_rule "JS-ENTRY-01" "09:45 IST M30 ORH Trigger" "Execution" "implemented" "julia/src/live.jl" "Adapted from US 09:30-10:00 ET to NSE 09:15-09:45 IST"
@guide_rule "JS-EXIT-DAY0" "15:05 IST Day-0 Below-Entry 50% Cut" "Exit Management" "adapted" "julia/src/confluence.jl" "Adapted from US close window to NSE 15:05-15:30 IST CNC"
@guide_rule "JS-EXIT-DAY3" "15:05 IST Day-3 (T+3) Trim 1/3 + BE" "Exit Management" "implemented" "julia/src/confluence.jl" "Checks trading_days_held == 3 into close"
@guide_rule "JS-HEALTH-EXCL" "Exclude Healthcare/Pharma/Biotech" "Universe Filter" "adapted" "julia/src/providers.jl" "Screener.in industry backfill + ticker-token guard"
@guide_rule "JS-UNIV-INDIA" "All-India NSE+BSE ISIN-Deduplicated Universe" "Universe Filter" "adapted" "julia/src/universe_sync.jl" "EQUITY_L + NSE/BSE UDiFF Bhavcopies, 2-stage funnel"
@guide_rule "JS-FUND-SCR" "Fundamental Backfill (Sales/EPS YoY, MCap, Float)" "Fundamentals" "implemented" "julia/src/providers.jl" "Fail-soft public Screener.in parser + CSV cache"
@guide_rule "JS-CROSS-VERIFY" "Bhavcopy vs Yahoo Close Cross-Verification" "Data Integrity" "implemented" "julia/src/providers.jl" "Logs mean/max price drift in Compute_Status"
