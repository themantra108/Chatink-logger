"""
Pure-Julia Google Sheets API v4 transport, RS256 JWT auth, retry, and privacy guard.
- Zero Python dependencies, zero `gspread`, zero deprecated JSON packages.
- Hard runtime privacy guard refuses ANY write to `Trade Journal` or `AI Messages`.
- Read-only `read_open_journal_entries` parses open rows in memory only (never logged, committed, or uploaded).
"""

const SHEETS_TOKEN_URL = "https://oauth2.googleapis.com/token"
const SHEETS_API_BASE = "https://sheets.googleapis.com/v4/spreadsheets"
const SHEETS_SCOPE = "https://www.googleapis.com/auth/spreadsheets"
const FORBIDDEN_WRITE_TABS = ("trade journal", "ai messages")

function _b64url(bytes::AbstractVector{UInt8})::String
    s = base64encode(bytes)
    s = replace(s, '+' => '-', '/' => '_')
    return rstrip(s, '=')
end

_b64url(str::AbstractString)::String = _b64url(Vector{UInt8}(codeunits(str)))

"""Refuse any Sheets API write targeting private user-owned tabs."""
function _assert_sheet_write_safe(range_str::AbstractString)
    low = lowercase(strip(range_str))
    for tab in FORBIDDEN_WRITE_TABS
        if startswith(low, tab) || startswith(low, "'" * tab)
            throw(ArgumentError("Refusing to write to protected tab in range '$(range_str)'"))
        end
    end
end

"""
    sign_rs256_jwt(sa_dict; scope, aud, now_epoch) -> String

Build and RS256-sign a Google OAuth2 service-account JWT using `openssl dgst -sha256 -sign`.
Private key material is written only inside a `0700` temp directory with a `0600` key file and unconditionally deleted.
"""
function sign_rs256_jwt(
    sa_dict::AbstractDict;
    scope::AbstractString = SHEETS_SCOPE,
    aud::AbstractString = SHEETS_TOKEN_URL,
    now_epoch::Int = floor(Int, time()),
)::String
    client_email = String(sa_dict["client_email"])
    private_key = String(sa_dict["private_key"])

    header_json = JSON.json(Dict("alg" => "RS256", "typ" => "JWT"))
    claims_json = JSON.json(Dict(
        "iss" => client_email,
        "scope" => scope,
        "aud" => aud,
        "iat" => now_epoch,
        "exp" => now_epoch + 3600,
    ))
    signing_input = _b64url(header_json) * "." * _b64url(claims_json)

    return mktempdir() do dir
        chmod(dir, 0o700)
        key_path = joinpath(dir, "sa_key.pem")
        open(key_path, "w") do io
            write(io, private_key)
        end
        chmod(key_path, 0o600)
        sig_buf = IOBuffer()
        cmd = pipeline(`openssl dgst -sha256 -sign $(key_path) -binary`; stdin = IOBuffer(signing_input), stdout = sig_buf)
        run(cmd)
        return signing_input * "." * _b64url(take!(sig_buf))
    end
end

_is_retryable_status(status::Int)::Bool = status == 429 || (500 <= status <= 599)

function _http_with_retry(fn::F; max_retries::Int = 2, base_delay_s::Float64 = 1.0) where {F}
    attempt = 0
    while true
        attempt += 1
        try
            resp = fn()
            if _is_retryable_status(resp.status) && attempt <= max_retries
                sleep(base_delay_s * (2.0^(attempt - 1)))
                continue
            end
            return resp
        catch err
            if attempt <= max_retries && !(err isa SheetsAPIError)
                sleep(base_delay_s * (2.0^(attempt - 1)))
                continue
            end
            rethrow(err)
        end
    end
end

"""Exchange a signed service-account JWT for a short-lived Google OAuth2 access token."""
function fetch_sheets_access_token(sa_json::AbstractString; timeout::Int = 20)::String
    sa = JSON.parse(sa_json)
    jwt = sign_rs256_jwt(sa)
    body = "grant_type=" * HTTP.escapeuri("urn:ietf:params:oauth:grant-type:jwt-bearer") *
           "&assertion=" * HTTP.escapeuri(jwt)
    resp = _http_with_retry(() -> HTTP.post(
        SHEETS_TOKEN_URL,
        ["Content-Type" => "application/x-www-form-urlencoded"],
        body;
        request_timeout = timeout,
        connect_timeout = timeout,
        status_exception = false,
    ))
    body_str = String(resp.body)
    resp.status >= 300 && throw(SheetsAPIError("oauth:token", resp.status, body_str))
    tok = JSON.parse(body_str)
    return String(tok["access_token"])
end

"""Read cell values from Google Sheets API v4 (read-only helper)."""
function sheets_read_values(
    token::AbstractString,
    sheet_id::AbstractString,
    range_str::AbstractString;
    timeout::Int = 25,
)::Vector{Vector{Any}}
    enc_range = HTTP.escapeuri(range_str)
    url = "$(SHEETS_API_BASE)/$(sheet_id)/values/$(enc_range)"
    resp = _http_with_retry(() -> HTTP.get(
        url,
        ["Authorization" => "Bearer $(token)"];
        request_timeout = timeout,
        connect_timeout = timeout,
        status_exception = false,
    ))
    body_str = String(resp.body)
    resp.status >= 300 && throw(SheetsAPIError("values:get", resp.status, body_str))
    data = JSON.parse(body_str)
    raw = get(data, "values", Any[])
    return [Vector{Any}(r) for r in raw]
end

"""
    sheets_batch_update_values(token, sheet_id, updates; value_input_option = "RAW")

Atomically update multiple tab ranges in one Sheets API v4 `values:batchUpdate` call.
Refuses any write targeting `Trade Journal` or `AI Messages`.
"""
function sheets_batch_update_values(
    token::AbstractString,
    sheet_id::AbstractString,
    updates::AbstractVector{<:Pair{String, <:AbstractVector}};
    value_input_option::AbstractString = "RAW",
    timeout::Int = 30,
)
    isempty(updates) && return Dict("totalUpdatedCells" => 0)
    data = Vector{Dict{String, Any}}()
    for (rng, rows) in updates
        _assert_sheet_write_safe(rng)
        push!(data, Dict("range" => rng, "values" => rows))
    end
    payload = JSON.json(Dict("valueInputOption" => value_input_option, "data" => data))
    url = "$(SHEETS_API_BASE)/$(sheet_id)/values:batchUpdate"
    resp = _http_with_retry(() -> HTTP.post(
        url,
        [
            "Authorization" => "Bearer $(token)",
            "Content-Type" => "application/json",
        ],
        payload;
        request_timeout = timeout,
        connect_timeout = timeout,
        status_exception = false,
    ))
    body_str = String(resp.body)
    resp.status >= 300 && throw(SheetsAPIError("values:batchUpdate", resp.status, body_str))
    return JSON.parse(body_str)
end

"""
    ensure_sheet_tab!(token, sheet_id, tab_name; rows = 120, cols = 10) -> Bool

Ensure a non-protected tab exists via Google Sheets API v4 `spreadsheets:batchUpdate` (`addSheet`).
"""
function ensure_sheet_tab!(
    token::AbstractString,
    sheet_id::AbstractString,
    tab_name::AbstractString;
    rows::Int = 120,
    cols::Int = 10,
    timeout::Int = 25,
)::Bool
    _assert_sheet_write_safe(tab_name)
    meta_url = "$(SHEETS_API_BASE)/$(sheet_id)?fields=sheets.properties.title"
    resp = _http_with_retry(() -> HTTP.get(
        meta_url,
        ["Authorization" => "Bearer $(token)"];
        request_timeout = timeout,
        connect_timeout = timeout,
        status_exception = false,
    ))
    resp.status >= 300 && throw(SheetsAPIError("spreadsheets:get", resp.status, String(resp.body)))
    meta = JSON.parse(String(resp.body))
    existing = Set{String}()
    for sh in get(meta, "sheets", Any[])
        props = get(sh, "properties", Dict())
        haskey(props, "title") && push!(existing, String(props["title"]))
    end
    tab_name in existing && return false

    payload = JSON.json(Dict(
        "requests" => [Dict(
            "addSheet" => Dict(
                "properties" => Dict(
                    "title" => tab_name,
                    "gridProperties" => Dict("rowCount" => rows, "columnCount" => cols),
                ),
            ),
        )],
    ))
    add_url = "$(SHEETS_API_BASE)/$(sheet_id):batchUpdate"
    r2 = _http_with_retry(() -> HTTP.post(
        add_url,
        [
            "Authorization" => "Bearer $(token)",
            "Content-Type" => "application/json",
        ],
        payload;
        request_timeout = timeout,
        connect_timeout = timeout,
        status_exception = false,
    ))
    r2.status >= 300 && throw(SheetsAPIError("addSheet:$(tab_name)", r2.status, String(r2.body)))
    return true
end

"""Execute structural Google Sheets API v4 `spreadsheets:batchUpdate` requests (tabs, ordering, formatting)."""
function sheets_apply_batch_requests(
    token::AbstractString,
    sheet_id::AbstractString,
    requests::AbstractVector;
    timeout::Int = 45,
)
    isempty(requests) && return Dict("replies" => Any[])
    url = "$(SHEETS_API_BASE)/$(sheet_id):batchUpdate"
    payload = JSON.json(Dict("requests" => requests))
    resp = _http_with_retry(() -> HTTP.post(
        url,
        [
            "Authorization" => "Bearer $(token)",
            "Content-Type" => "application/json",
        ],
        payload;
        request_timeout = timeout,
        connect_timeout = timeout,
        status_exception = false,
    ))
    body_str = String(resp.body)
    resp.status >= 300 && throw(SheetsAPIError("spreadsheets:batchUpdate", resp.status, body_str))
    return JSON.parse(body_str)
end

"""
    sync_to_google_sheets(updates; sa_json, sheet_id, dry_run = false, value_input_option = "RAW") -> NamedTuple

Safely execute a `values:batchUpdate` call using `GCP_SERVICE_ACCOUNT` + `TRACKER_SHEET_ID`.
Returns `(ok, status, updated_cells, message)` and never crashes CI when credentials are absent.
"""
function sync_to_google_sheets(
    updates::AbstractVector{<:Pair{String, <:AbstractVector}};
    sa_json::AbstractString = get(ENV, "GCP_SERVICE_ACCOUNT", ""),
    sheet_id::AbstractString = get(ENV, "TRACKER_SHEET_ID", ""),
    dry_run::Bool = false,
    value_input_option::AbstractString = "RAW",
)
    for (rng, _) in updates
        _assert_sheet_write_safe(rng)
    end
    if dry_run
        return (ok = true, status = "DRY_RUN", updated_cells = 0, message = "Validated $(length(updates)) safe tab range(s); no API write performed.")
    end
    if isempty(strip(sa_json)) || isempty(strip(sheet_id))
        missing = String[]
        isempty(strip(sa_json)) && push!(missing, "GCP_SERVICE_ACCOUNT")
        isempty(strip(sheet_id)) && push!(missing, "TRACKER_SHEET_ID")
        return (ok = true, status = "SKIPPED", updated_cells = 0, message = "Missing env: $(join(missing, ", "))")
    end
    token = fetch_sheets_access_token(sa_json)
    resp = sheets_batch_update_values(token, strip(sheet_id), updates; value_input_option = value_input_option)
    n_cells = Int(get(resp, "totalUpdatedCells", 0))
    return (ok = true, status = "SYNCED", updated_cells = n_cells, message = "Updated $(n_cells) cell(s) across $(length(updates)) range(s).")
end

function _parse_sheet_date(val)::Union{Date, Nothing}
    val === nothing && return nothing
    if val isa Real
        return Date(1899, 12, 30) + Day(Int(round(Float64(val))))
    end
    s = strip(string(val))
    isempty(s) && return nothing
    for fmt in (dateformat"yyyy-mm-dd", dateformat"d-u-yyyy", dateformat"dd-u-yy", dateformat"d-u-yy", dateformat"dd/mm/yyyy", dateformat"d/m/yyyy")
        try
            d = Date(s, fmt)
            return Dates.year(d) < 100 ? d + Year(2000) : d
        catch
        end
    end
    return nothing
end

function _parse_sheet_float(val)::Union{Float64, Nothing}
    val === nothing && return nothing
    val isa Real && return (isfinite(Float64(val)) ? Float64(val) : nothing)
    s = replace(strip(string(val)), "," => "", "₹" => "", " " => "")
    isempty(s) && return nothing
    v = tryparse(Float64, s)
    return (v !== nothing && isfinite(v)) ? v : nothing
end

"""
    parse_open_journal_entries(rows::AbstractVector{<:AbstractVector}) -> Vector{JournalEntry}

Header-matched read-only parser for private `Trade Journal` rows.
Returns ONLY active `OPEN` positions (or rows with symbol + entry price + blank exit date/price).
Never logs, writes, or prints personal trade values.
"""
function parse_open_journal_entries(rows::AbstractVector{<:AbstractVector})::Vector{JournalEntry}
    isempty(rows) && return JournalEntry[]
    # Find the header row within the first 5 rows (must contain a symbol/ticker column + entry price column)
    hdr_idx = 0
    col_map = Dict{Symbol, Int}()
    for ridx in 1:min(5, length(rows))
        row = rows[ridx]
        tmp = Dict{Symbol, Int}()
        for (cidx, cell) in enumerate(row)
            h = lowercase(strip(string(cell)))
            isempty(h) && continue
            if !haskey(tmp, :symbol) && (h in ("symbol", "ticker", "stock", "nse ticker") || occursin("ticker", h) || occursin("symbol", h))
                tmp[:symbol] = cidx
            elseif !haskey(tmp, :entry_date) && occursin("entry", h) && occursin("date", h)
                tmp[:entry_date] = cidx
            elseif !haskey(tmp, :entry_price) && occursin("entry", h) && occursin("price", h)
                tmp[:entry_price] = cidx
            elseif !haskey(tmp, :stop_price) && (occursin("current stop", h) || (occursin("stop", h) && !occursin("s1", h) && !occursin("s2", h)))
                tmp[:stop_price] = cidx
            elseif !haskey(tmp, :qty) && (h in ("qty", "quantity", "shares") || occursin("qty", h))
                tmp[:qty] = cidx
            elseif !haskey(tmp, :status) && occursin("status", h)
                tmp[:status] = cidx
            elseif !haskey(tmp, :exit_date) && occursin("exit", h) && occursin("date", h)
                tmp[:exit_date] = cidx
            elseif !haskey(tmp, :exit_price) && occursin("exit", h) && occursin("price", h)
                tmp[:exit_price] = cidx
            elseif !haskey(tmp, :industry) && (occursin("industry", h) || occursin("sector", h))
                tmp[:industry] = cidx
            end
        end
        if haskey(tmp, :symbol) && haskey(tmp, :entry_price)
            hdr_idx = ridx
            col_map = tmp
            break
        end
    end
    hdr_idx == 0 && return JournalEntry[]

    get_cell(r, k) = (idx = get(col_map, k, 0); idx > 0 && idx <= length(r) ? r[idx] : nothing)
    out = JournalEntry[]
    for ridx in (hdr_idx + 1):length(rows)
        r = rows[ridx]
        raw_sym = get_cell(r, :symbol)
        raw_sym === nothing && continue
        sym = uppercase(replace(strip(string(raw_sym)), r"\.(NS|BO)$" => ""))
        (isempty(sym) || startswith(lowercase(sym), "total") || startswith(lowercase(sym), "summary")) && continue
        ep = _parse_sheet_float(get_cell(r, :entry_price))
        ep === nothing && continue
        ep > 0.0 || continue

        st_raw = get_cell(r, :status)
        st = st_raw === nothing ? "" : uppercase(strip(string(st_raw)))
        ex_d = _parse_sheet_date(get_cell(r, :exit_date))
        ex_p = _parse_sheet_float(get_cell(r, :exit_price))
        is_open = if !isempty(st)
            st == "OPEN" || startswith(st, "OPEN")
        else
            ex_d === nothing && ex_p === nothing
        end
        is_open || continue

        ed = something(_parse_sheet_date(get_cell(r, :entry_date)), Date(now_ist()))
        sp = something(_parse_sheet_float(get_cell(r, :stop_price)), ep * 0.95)
        qf = _parse_sheet_float(get_cell(r, :qty))
        qty = qf === nothing ? 1 : max(1, round(Int, qf))
        ind_raw = get_cell(r, :industry)
        ind = ind_raw === nothing ? "" : strip(string(ind_raw))
        push!(out, JournalEntry(; entry_date = ed, symbol = sym, entry_price = ep, stop_price = sp, qty = qty, status = "OPEN", industry = ind))
    end
    return out
end

"""Read-only fetch of open `Trade Journal` positions in memory for `15:05_EXIT` alerts (fail-soft)."""
function read_open_journal_entries(
    token::AbstractString,
    sheet_id::AbstractString;
    tab::AbstractString = "Trade Journal",
    range_str::AbstractString = "A1:Z40",
)::Vector{JournalEntry}
    try
        rows = sheets_read_values(token, strip(sheet_id), "'$(tab)'!$(range_str)")
        return parse_open_journal_entries(rows)
    catch
        return JournalEntry[]
    end
end

const DRIVE_API_BASE = "https://www.googleapis.com/drive/v3/files"
const DRIVE_UPLOAD_BASE = "https://www.googleapis.com/upload/drive/v3/files"
const DRIVE_SCOPE = "https://www.googleapis.com/auth/drive"

"""Ensure a non-protected sheet tab has at least `min_cols` columns (expands via `appendDimension`)."""
function ensure_sheet_columns!(
    token::AbstractString,
    sheet_id::AbstractString,
    tab_name::AbstractString,
    min_cols::Int;
    timeout::Int = 25,
)::Bool
    _assert_sheet_write_safe(tab_name)
    meta_url = "$(SHEETS_API_BASE)/$(sheet_id)?fields=sheets.properties(sheetId,title,gridProperties.columnCount)"
    resp = _http_with_retry(() -> HTTP.get(
        meta_url,
        ["Authorization" => "Bearer $(token)"];
        request_timeout = timeout,
        connect_timeout = timeout,
        status_exception = false,
    ))
    resp.status >= 300 && throw(SheetsAPIError("spreadsheets:get:cols", resp.status, String(resp.body)))
    meta = JSON.parse(String(resp.body))
    for sh in get(meta, "sheets", Any[])
        props = get(sh, "properties", Dict())
        String(get(props, "title", "")) == tab_name || continue
        gp = get(props, "gridProperties", Dict())
        cur_cols = Int(get(gp, "columnCount", 0))
        cur_cols >= min_cols && return false
        sid = Int(props["sheetId"])
        req = [Dict(
            "appendDimension" => Dict(
                "sheetId" => sid,
                "dimension" => "COLUMNS",
                "length" => min_cols - cur_cols,
            ),
        )]
        sheets_apply_batch_requests(token, sheet_id, req; timeout = timeout)
        return true
    end
    return false
end

"""Exchange a signed service-account JWT for a short-lived Google Drive v3 OAuth2 access token."""
function fetch_drive_access_token(sa_json::AbstractString; scope::AbstractString = DRIVE_SCOPE, timeout::Int = 20)::String
    sa = JSON.parse(sa_json)
    jwt = sign_rs256_jwt(sa; scope = scope)
    body = "grant_type=" * HTTP.escapeuri("urn:ietf:params:oauth:grant-type:jwt-bearer") *
           "&assertion=" * HTTP.escapeuri(jwt)
    resp = _http_with_retry(() -> HTTP.post(
        SHEETS_TOKEN_URL,
        ["Content-Type" => "application/x-www-form-urlencoded"],
        body;
        request_timeout = timeout,
        connect_timeout = timeout,
        status_exception = false,
    ))
    body_str = String(resp.body)
    resp.status >= 300 && throw(SheetsAPIError("oauth:drive_token", resp.status, body_str))
    return String(JSON.parse(body_str)["access_token"])
end

function _find_drive_file_id(
    token::AbstractString,
    folder_id::AbstractString,
    filename::AbstractString;
    timeout::Int = 20,
)::Union{String, Nothing}
    safe_name = replace(filename, "'" => "\\'")
    q = "name = '$(safe_name)' and '$(folder_id)' in parents and trashed = false"
    url = "$(DRIVE_API_BASE)?q=" * HTTP.escapeuri(q) * "&fields=files(id,name)&pageSize=5"
    resp = _http_with_retry(() -> HTTP.get(
        url,
        ["Authorization" => "Bearer $(token)"];
        request_timeout = timeout,
        connect_timeout = timeout,
        status_exception = false,
    ))
    body_str = String(resp.body)
    resp.status >= 300 && throw(SheetsAPIError("drive:list", resp.status, body_str))
    files = get(JSON.parse(body_str), "files", Any[])
    isempty(files) && return nothing
    return String(files[1]["id"])
end

"""Upload or overwrite a file inside a shared Google Drive folder via Drive API v3 (pure Julia)."""
function drive_upload_or_update(
    token::AbstractString,
    folder_id::AbstractString,
    filename::AbstractString,
    content::Vector{UInt8};
    mime_type::AbstractString = "text/markdown",
    timeout::Int = 45,
)
    fid = _find_drive_file_id(token, folder_id, filename; timeout = timeout)
    if fid !== nothing
        url = "$(DRIVE_UPLOAD_BASE)/$(fid)?uploadType=media&fields=id,name"
        resp = _http_with_retry(() -> HTTP.patch(
            url,
            ["Authorization" => "Bearer $(token)", "Content-Type" => mime_type],
            content;
            request_timeout = timeout,
            connect_timeout = timeout,
            status_exception = false,
        ))
        body_str = String(resp.body)
        resp.status >= 300 && throw(SheetsAPIError("drive:update", resp.status, body_str))
        return (ok = true, status = "UPDATED", file_id = fid, action = "PATCH")
    else
        boundary = "jeffsun_boundary_$(bytes2hex(SHA.sha256(Vector{UInt8}(codeunits(filename * string(time_ns())))))[1:12])"
        meta = JSON.json(Dict("name" => filename, "parents" => [folder_id]))
        buf = IOBuffer()
        write(buf, "--$(boundary)\r\nContent-Type: application/json; charset=UTF-8\r\n\r\n$(meta)\r\n")
        write(buf, "--$(boundary)\r\nContent-Type: $(mime_type)\r\n\r\n")
        write(buf, content)
        write(buf, "\r\n--$(boundary)--\r\n")
        payload = take!(buf)
        url = "$(DRIVE_UPLOAD_BASE)?uploadType=multipart&fields=id,name"
        resp = _http_with_retry(() -> HTTP.post(
            url,
            ["Authorization" => "Bearer $(token)", "Content-Type" => "multipart/related; boundary=$(boundary)"],
            payload;
            request_timeout = timeout,
            connect_timeout = timeout,
            status_exception = false,
        ))
        body_str = String(resp.body)
        resp.status >= 300 && throw(SheetsAPIError("drive:create", resp.status, body_str))
        new_id = String(get(JSON.parse(body_str), "id", ""))
        return (ok = true, status = "CREATED", file_id = new_id, action = "POST")
    end
end

"""
    sync_file_to_drive(local_path, folder_id; sa_json, remote_name, mime_type, dry_run = false)

Upload/overwrite `local_path` into a shared Google Drive folder using `GCP_SERVICE_ACCOUNT`.
Skips cleanly (`status = "SKIPPED"`) when `sa_json` or `folder_id` is unset.
"""
function sync_file_to_drive(
    local_path::AbstractString,
    folder_id::AbstractString;
    sa_json::AbstractString = get(ENV, "GCP_SERVICE_ACCOUNT", ""),
    remote_name::AbstractString = basename(local_path),
    mime_type::AbstractString = endswith(lowercase(local_path), ".html") ? "text/html" : "text/markdown",
    dry_run::Bool = false,
)
    if isempty(strip(sa_json)) || isempty(strip(folder_id))
        missing = String[]
        isempty(strip(sa_json)) && push!(missing, "GCP_SERVICE_ACCOUNT")
        isempty(strip(folder_id)) && push!(missing, "DRIVE_FOLDER_ID")
        return (ok = true, status = "SKIPPED", file_id = "", message = "Missing env: $(join(missing, ", "))")
    end
    isfile(local_path) || return (ok = false, status = "MISSING_FILE", file_id = "", message = "File not found: $(local_path)")
    bytes = read(local_path)
    if dry_run
        return (ok = true, status = "DRY_RUN", file_id = "", message = "Validated $(remote_name) ($(length(bytes)) bytes); no upload performed.")
    end
    tok = fetch_drive_access_token(sa_json)
    res = drive_upload_or_update(tok, strip(folder_id), remote_name, bytes; mime_type = mime_type)
    return (ok = true, status = res.status, file_id = res.file_id, message = "$(res.status) $(remote_name) ($(length(bytes)) bytes)")
end

"""
    parse_closed_journal_entries(rows) -> Vector{Tuple{JournalEntry, Union{Float64, Nothing}}}

Header-matched read-only parser returning `(entry, trigger_price)` pairs for CLOSED rows only.
Never logs, writes, or commits personal trade values.
"""
function parse_closed_journal_entries(rows::AbstractVector{<:AbstractVector})
    isempty(rows) && return Tuple{JournalEntry, Union{Float64, Nothing}}[]
    hdr_idx = 0
    col_map = Dict{Symbol, Int}()
    for ridx in 1:min(5, length(rows))
        row = rows[ridx]
        tmp = Dict{Symbol, Int}()
        for (cidx, cell) in enumerate(row)
            h = lowercase(strip(string(cell)))
            isempty(h) && continue
            if !haskey(tmp, :symbol) && (h in ("symbol", "ticker", "stock", "nse ticker") || occursin("ticker", h) || occursin("symbol", h))
                tmp[:symbol] = cidx
            elseif !haskey(tmp, :entry_date) && occursin("entry", h) && occursin("date", h)
                tmp[:entry_date] = cidx
            elseif !haskey(tmp, :entry_price) && occursin("entry", h) && occursin("price", h)
                tmp[:entry_price] = cidx
            elseif !haskey(tmp, :stop_price) && (occursin("orig", h) && occursin("stop", h) || occursin("initial stop", h) || (occursin("stop", h) && !occursin("s1", h) && !occursin("s2", h) && !occursin("current", h)))
                tmp[:stop_price] = cidx
            elseif !haskey(tmp, :trigger_price) && occursin("trigger", h)
                tmp[:trigger_price] = cidx
            elseif !haskey(tmp, :qty) && (h in ("qty", "quantity", "shares") || occursin("qty", h))
                tmp[:qty] = cidx
            elseif !haskey(tmp, :status) && occursin("status", h)
                tmp[:status] = cidx
            elseif !haskey(tmp, :exit_date) && occursin("exit", h) && occursin("date", h)
                tmp[:exit_date] = cidx
            elseif !haskey(tmp, :exit_price) && occursin("exit", h) && occursin("price", h)
                tmp[:exit_price] = cidx
            elseif !haskey(tmp, :industry) && (occursin("industry", h) || occursin("sector", h))
                tmp[:industry] = cidx
            end
        end
        if haskey(tmp, :symbol) && haskey(tmp, :entry_price)
            hdr_idx = ridx
            col_map = tmp
            break
        end
    end
    hdr_idx == 0 && return Tuple{JournalEntry, Union{Float64, Nothing}}[]

    get_cell(r, k) = (idx = get(col_map, k, 0); idx > 0 && idx <= length(r) ? r[idx] : nothing)
    out = Tuple{JournalEntry, Union{Float64, Nothing}}[]
    for ridx in (hdr_idx + 1):length(rows)
        r = rows[ridx]
        raw_sym = get_cell(r, :symbol)
        raw_sym === nothing && continue
        sym = uppercase(replace(strip(string(raw_sym)), r"\.(NS|BO)$" => ""))
        (isempty(sym) || startswith(lowercase(sym), "total") || startswith(lowercase(sym), "summary")) && continue
        ep = _parse_sheet_float(get_cell(r, :entry_price))
        ex_p = _parse_sheet_float(get_cell(r, :exit_price))
        (ep === nothing || ex_p === nothing || ep <= 0.0 || ex_p <= 0.0) && continue
        st_raw = get_cell(r, :status)
        st = st_raw === nothing ? "CLOSED" : uppercase(strip(string(st_raw)))
        (st == "OPEN" || startswith(st, "OPEN")) && continue
        ed = something(_parse_sheet_date(get_cell(r, :entry_date)), Date(now_ist()))
        ex_d = _parse_sheet_date(get_cell(r, :exit_date))
        sp = something(_parse_sheet_float(get_cell(r, :stop_price)), ep * 0.95)
        qf = _parse_sheet_float(get_cell(r, :qty))
        qty = qf === nothing ? 1 : max(1, round(Int, qf))
        ind_raw = get_cell(r, :industry)
        ind = ind_raw === nothing ? "" : strip(string(ind_raw))
        trig = _parse_sheet_float(get_cell(r, :trigger_price))
        push!(out, (JournalEntry(; entry_date = ed, symbol = sym, entry_price = ep, stop_price = sp, qty = qty, exit_date = ex_d, exit_price = ex_p, status = "CLOSED", industry = ind), trig))
    end
    return out
end

"""Read-only fetch of closed `Trade Journal` rows in memory for weekly-review (fail-soft)."""
function read_closed_journal_entries(
    token::AbstractString,
    sheet_id::AbstractString;
    tab::AbstractString = "Trade Journal",
    range_str::AbstractString = "A1:Z500",
)
    try
        rows = sheets_read_values(token, strip(sheet_id), "'$(tab)'!$(range_str)")
        return parse_closed_journal_entries(rows)
    catch
        return Tuple{JournalEntry, Union{Float64, Nothing}}[]
    end
end

# ---------------------------------------------------------------------------
# Read-Only Focus & Watchlist Manual Trade Inputs
# ---------------------------------------------------------------------------

"""
    parse_focus_watchlist_rows(rows) -> Vector{FocusItem}

Header-matched read-only parser for user-curated `Focus & Watchlist` rows.
Preserves manual Chart Gate, Earnings Checked date, Gap Resistance (`Y/N`), Industry,
and Notes so `live.yml` respects real Sheet trade inputs instead of hardcoded defaults.
"""
function parse_focus_watchlist_rows(rows::AbstractVector{<:AbstractVector})::Vector{FocusItem}
    isempty(rows) && return FocusItem[]
    hdr_idx = 0
    col_map = Dict{Symbol, Int}()
    for ridx in 1:min(5, length(rows))
        row = rows[ridx]
        tmp = Dict{Symbol, Int}()
        for (cidx, cell) in enumerate(row)
            h = lowercase(strip(string(cell)))
            isempty(h) && continue
            if !haskey(tmp, :symbol) && (h in ("symbol", "ticker", "stock", "nse ticker") || occursin("ticker", h) || occursin("symbol", h))
                tmp[:symbol] = cidx
            elseif !haskey(tmp, :earnings_checked) && occursin("earning", h)
                tmp[:earnings_checked] = cidx
            elseif !haskey(tmp, :gap_resistance) && occursin("gap", h)
                tmp[:gap_resistance] = cidx
            elseif !haskey(tmp, :chart_gate) && (occursin("chart", h) || occursin("gate", h))
                tmp[:chart_gate] = cidx
            elseif !haskey(tmp, :industry) && (occursin("industry", h) || occursin("sector", h))
                tmp[:industry] = cidx
            elseif !haskey(tmp, :notes) && occursin("note", h)
                tmp[:notes] = cidx
            end
        end
        if haskey(tmp, :symbol)
            hdr_idx = ridx
            col_map = tmp
            break
        end
    end
    hdr_idx == 0 && return FocusItem[]

    get_cell(r, k) = (idx = get(col_map, k, 0); idx > 0 && idx <= length(r) ? r[idx] : nothing)
    items = FocusItem[]
    seen = Set{String}()
    for ridx in (hdr_idx + 1):length(rows)
        r = rows[ridx]
        raw_sym = get_cell(r, :symbol)
        raw_sym === nothing && continue
        sym = uppercase(replace(strip(string(raw_sym)), r"\.(NS|BO)$" => ""))
        (isempty(sym) || startswith(lowercase(sym), "total") || startswith(lowercase(sym), "summary") || startswith(lowercase(sym), "focus")) && continue
        sym in seen && continue
        push!(seen, sym)
        ec_d = _parse_sheet_date(get_cell(r, :earnings_checked))
        gap_raw = get_cell(r, :gap_resistance)
        gap_s = gap_raw === nothing ? "N" : uppercase(strip(string(gap_raw)))
        gap_res = gap_s in ("Y", "YES", "TRUE", "1") ? "Y" : "N"
        cg_raw = get_cell(r, :chart_gate)
        cg_s = cg_raw === nothing ? "A-Rated (VCP+Linear)" : strip(string(cg_raw))
        chart_gate = isempty(cg_s) ? "A-Rated (VCP+Linear)" : cg_s
        ind_raw = get_cell(r, :industry)
        ind = ind_raw === nothing ? "" : strip(string(ind_raw))
        push!(items, FocusItem(sym; industry = ind, earnings_checked = ec_d, gap_resistance = gap_res, chart_gate = chart_gate))
    end
    return items
end

"""Read manual trade inputs from `Focus & Watchlist!A1:P20` (fail-soft, read-only)."""
function read_focus_watchlist_items(
    token::AbstractString,
    sheet_id::AbstractString;
    tab::AbstractString = "Focus & Watchlist",
    range_str::AbstractString = "A1:P20",
)::Vector{FocusItem}
    try
        rows = sheets_read_values(token, strip(sheet_id), "'$(tab)'!$(range_str)")
        return parse_focus_watchlist_rows(rows)
    catch
        return FocusItem[]
    end
end

# ---------------------------------------------------------------------------
# Dedicated Signal_Log Tab (Alert Archive, Dedup & Slippage Feedback)
# ---------------------------------------------------------------------------

const SIGNAL_LOG_TAB = "Signal_Log"
const SIGNAL_LOG_HEADERS = Any[
    "Timestamp_IST", "Date", "Window", "Kind", "Symbol", "Verdict",
    "Qty", "Trigger_ORH", "Max_Entry", "S1", "S2", "S3_LoD",
    "T1_2R", "PVol", "LoD_pct_ATR", "Shadow_v6", "Message",
]

"""Extract `Date|Symbol|Verdict` dedup keys from existing `Signal_Log` rows."""
function parse_signal_log_keys(rows::AbstractVector{<:AbstractVector})::Set{String}
    keys = Set{String}()
    for r in rows
        length(r) >= 6 || continue
        d_s = strip(string(r[2]))
        sym = uppercase(replace(strip(string(r[5])), r"\.(NS|BO)$" => ""))
        verd = strip(string(r[6]))
        (isempty(d_s) || lowercase(d_s) == "date" || isempty(sym)) && continue
        push!(keys, "$(d_s)|$(sym)|$(verd)")
    end
    return keys
end

"""Extract `(Symbol, EntryDate) => Trigger_ORH` map from `Signal_Log` GO rows for slippage feedback."""
function parse_signal_log_triggers(rows::AbstractVector{<:AbstractVector})::Dict{Tuple{String, Date}, Float64}
    out = Dict{Tuple{String, Date}, Float64}()
    for r in rows
        length(r) >= 8 || continue
        kind = uppercase(strip(string(r[4])))
        kind == "GO" || continue
        d = _parse_sheet_date(r[2])
        sym = uppercase(replace(strip(string(r[5])), r"\.(NS|BO)$" => ""))
        trig = _parse_sheet_float(r[8])
        (d !== nothing && !isempty(sym) && trig !== nothing && trig > 0.0) && (out[(sym, d)] = trig)
    end
    return out
end

function read_signal_log_rows(
    token::AbstractString,
    sheet_id::AbstractString;
    tab::AbstractString = SIGNAL_LOG_TAB,
    range_str::AbstractString = "A1:Q2000",
)::Vector{Vector{Any}}
    try
        return sheets_read_values(token, strip(sheet_id), "'$(tab)'!$(range_str)")
    catch
        return Vector{Any}[]
    end
end

"""
    append_signal_log_rows!(token, sheet_id, new_rows; tab = SIGNAL_LOG_TAB) -> Int

Ensure the `Signal_Log` tab exists with header row `A1:Q1`, then append `new_rows` cleanly
via Sheets API v4 `values:append`. Never touches `Trade Journal` or `Focus & Watchlist`.
"""
function append_signal_log_rows!(
    token::AbstractString,
    sheet_id::AbstractString,
    new_rows::AbstractVector{<:AbstractVector};
    tab::AbstractString = SIGNAL_LOG_TAB,
    timeout::Int = 25,
)::Int
    _assert_sheet_write_safe(tab)
    isempty(new_rows) && return 0
    ensure_sheet_tab!(token, sheet_id, tab; rows = 1000, cols = length(SIGNAL_LOG_HEADERS))
    existing = read_signal_log_rows(token, sheet_id; tab = tab, range_str = "A1:Q2")
    if isempty(existing)
        sheets_batch_update_values(token, sheet_id, ["'$(tab)'!A1:Q1" => Vector{Any}[SIGNAL_LOG_HEADERS]]; value_input_option = "RAW")
    end
    enc_range = HTTP.escapeuri("'$(tab)'!A:Q")
    url = "$(SHEETS_API_BASE)/$(sheet_id)/values/$(enc_range):append?valueInputOption=RAW&insertDataOption=INSERT_ROWS"
    payload = JSON.json(Dict("values" => new_rows))
    resp = _http_with_retry(() -> HTTP.post(
        url,
        ["Authorization" => "Bearer $(token)", "Content-Type" => "application/json"],
        payload;
        request_timeout = timeout,
        connect_timeout = timeout,
        status_exception = false,
    ))
    body_str = String(resp.body)
    resp.status >= 300 && throw(SheetsAPIError("values:append:$(tab)", resp.status, body_str))
    return length(new_rows)
end


