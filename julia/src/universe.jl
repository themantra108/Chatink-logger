"""Nifty 500 universe: NSE public CSV, with config/nifty500.csv as fallback."""

const UNIVERSE_CSV = joinpath(REPO_ROOT, "config", "nifty500.csv")
const NSE_CSV_URLS = (
    "https://nsearchives.nseindia.com/content/indices/ind_nifty500list.csv",
    "https://archives.nseindia.com/content/indices/ind_nifty500list.csv",
)

function parse_nse_csv(text::AbstractString)::Vector{Tuple{String,String}}
    lines = split(replace(String(text), "\r\n" => "\n"), '\n')
    isempty(lines) && return Tuple{String,String}[]
    header = split(lines[1], ',')
    sym_idx = findfirst(h -> uppercase(strip(h, ['"', ' '])) in ("SYMBOL",), header)
    ind_idx = findfirst(h -> uppercase(strip(h, ['"', ' '])) in ("INDUSTRY",), header)
    sym_idx === nothing && return Tuple{String,String}[]
    out = Tuple{String,String}[]
    seen = Set{String}()
    for line in lines[2:end]
        isempty(strip(line)) && continue
        cols = _split_csv_line(line)
        length(cols) < sym_idx && continue
        sym = uppercase(strip(cols[sym_idx], ['"', ' ']))
        industry = if ind_idx === nothing || length(cols) < ind_idx
            ""
        else
            strip(cols[ind_idx], ['"', ' '])
        end
        if !isempty(sym) && !(sym in seen)
            push!(seen, sym)
            push!(out, (String(sym), String(industry)))
        end
    end
    return out
end

function _split_csv_line(line::AbstractString)::Vector{String}
    cols = String[]
    buf = IOBuffer()
    in_quotes = false
    for ch in line
        if ch == '"'
            in_quotes = !in_quotes
        elseif ch == ',' && !in_quotes
            push!(cols, String(take!(buf)))
        else
            print(buf, ch)
        end
    end
    push!(cols, String(take!(buf)))
    return cols
end

function load_bundled_universe(
    path::AbstractString=UNIVERSE_CSV
)::Vector{Tuple{String,String}}
    rows = parse_nse_csv(read(path, String))
    length(rows) < 400 &&
        throw(DataError("Bundled universe looks short: $(length(rows)) symbols"))
    return rows
end

function load_universe(; prefer_nse::Bool=true)::Tuple{Vector{Tuple{String,String}},String}
    if prefer_nse
        headers = ["User-Agent" => "Mozilla/5.0", "Accept" => "text/csv"]
        for url in NSE_CSV_URLS
            try
                resp = HTTP.get(
                    url, headers; readtimeout=20, retry=false, status_exception=false
                )
                if resp.status == 200 && occursin(
                    "Symbol", String(resp.body)[1:min(200, ncodeunits(String(resp.body)))]
                )
                    rows = parse_nse_csv(String(resp.body))
                    length(rows) >= 400 && return rows, "NSE public CSV ($url)"
                end
            catch
                continue
            end
        end
    end
    return load_bundled_universe(), "Bundled config/nifty500.csv fallback"
end
