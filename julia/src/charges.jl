"""
Zerodha CNC cash delivery charges used by backtests and P&L math.
Equity delivery brokerage is ₹0.
"""

function cnc_charges(buy_value::Real, sell_value::Real, cfg::TrackerConfig; sell_days::Int = 1)::Float64
    ch = cfg.charges
    bv = Float64(buy_value)
    sv = Float64(sell_value)
    brokerage = ch.brokerage_cnc_inr * 2.0
    stt = bv * ch.stt_buy_pct + sv * ch.stt_sell_pct
    exchange = (bv + sv) * ch.exchange_txn_pct
    sebi = (bv + sv) * ch.sebi_pct
    stamp = bv * ch.stamp_buy_pct
    gst = (brokerage + exchange + sebi) * ch.gst_pct
    dp = ch.dp_charge_per_sell_day_inr * max(1, sell_days)
    return brokerage + stt + exchange + sebi + stamp + gst + dp
end

function net_pnl(buy_value::Real, sell_value::Real, cfg::TrackerConfig; sell_days::Int = 1)::Float64
    return Float64(sell_value) - Float64(buy_value) - cnc_charges(buy_value, sell_value, cfg; sell_days = sell_days)
end
