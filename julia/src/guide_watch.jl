"""
Weekly Jeff Sun Substack & referenced X-post watcher (pure Julia, public HTTP only).
Never bypasses paywalls, logins, or anti-bot checks. Tracks:
- Public guide `article:modified_time` on https://jfsrev.substack.com/p/my-trading-tools-process-routine
- All public `x.com/jfsrev/status/<id>` links embedded in the guide HTML
- Public Substack RSS feed items on https://jfsrev.substack.com/feed

When a change is detected, writes a concise Markdown report so GitHub Actions can
open an issue labeled `guide-watch` for human review (never alters live trading rules).
"""

const GUIDE_URL = "https://jfsrev.substack.com/p/my-trading-tools-process-routine"
const FEED_URL = "https://jfsrev.substack.com/feed"
const WATCH_HEADERS = ["User-Agent" => "Mozilla/5.0 (compatible; JeffSunNSE-GuideWatch/4.1)"]

struct GuideSnapshot
    guide_url::String
    feed_url::String
    modified_time::String
    content_sha256::String
    x_status_ids::Vector{String}
    rss_links::Vector{String}
    checked_utc::String
end

struct GuideDiff
    has_changes::Bool
    modified_changed::Bool
    old_modified::String
    new_modified::String
    new_x_ids::Vector{String}
    new_rss_links::Vector{String}
    note::String
end

function _sha256_hex(text::AbstractString)::String
    return bytes2hex(SHA.sha256(Vector{UInt8}(codeunits(text))))
end

"""
    parse_guide_html(html) -> NamedTuple

Extract `article:modified_time`, sorted unique public `x.com/jfsrev/status/<id>` IDs,
and a deterministic SHA-256 fingerprint from the public Substack guide HTML.
"""
function parse_guide_html(html::AbstractString)
    m = match(r"article:modified_time\"\s+content=\"([^\"]+)\"", html)
    modified = m === nothing ? "" : String(m.captures[1])

    ids = Set{String}()
    for mm in eachmatch(r"https?://(?:x|twitter)\.com/jfsrev/status/(\d+)", html)
        push!(ids, String(mm.captures[1]))
    end
    sorted_ids = sort!(collect(ids))
    digest = _sha256_hex(modified * "\n" * join(sorted_ids, "\n"))
    return (modified_time = modified, x_status_ids = sorted_ids, content_sha256 = digest)
end

"""
    parse_rss_feed(xml) -> Vector{String}

Extract sorted unique item `<link>` URLs from the public Substack RSS feed XML.
"""
function parse_rss_feed(xml::AbstractString)::Vector{String}
    links = Set{String}()
    for item_m in eachmatch(r"<item\b[^>]*>(.*?)</item>"s, xml)
        block = item_m.captures[1]
        lm = match(r"<link>(?:<!\[CDATA\[)?(https?://[^<\]]+)(?:\]\]>)?</link>", block)
        lm !== nothing && push!(links, strip(String(lm.captures[1])))
    end
    return sort!(collect(links))
end

"""
    diff_guide_snapshots(old, new) -> GuideDiff

Compare a previously saved `GuideSnapshot` against a freshly fetched one.
"""
function diff_guide_snapshots(old::GuideSnapshot, new::GuideSnapshot)::GuideDiff
    mod_changed = !isempty(new.modified_time) && new.modified_time != old.modified_time
    old_x = Set(old.x_status_ids)
    new_x = [id for id in new.x_status_ids if !(id in old_x)]
    old_rss = Set(old.rss_links)
    new_rss = [u for u in new.rss_links if !(u in old_rss)]
    changed = mod_changed || !isempty(new_x) || !isempty(new_rss)
    note = changed ? "New public Jeff Sun guide/RSS/X references detected." : "No new additions detected."
    return GuideDiff(changed, mod_changed, old.modified_time, new.modified_time, new_x, new_rss, note)
end

function load_watch_state(path::AbstractString)::GuideSnapshot
    raw = JSON.parsefile(path)
    return GuideSnapshot(
        String(get(raw, "guide_url", GUIDE_URL)),
        String(get(raw, "feed_url", FEED_URL)),
        String(get(raw, "modified_time", "")),
        String(get(raw, "content_sha256", "")),
        sort!([String(x) for x in get(raw, "x_status_ids", String[])]),
        sort!([String(x) for x in get(raw, "rss_links", String[])]),
        String(get(raw, "checked_utc", "")),
    )
end

function save_watch_state(path::AbstractString, snap::GuideSnapshot)::String
    mkpath(dirname(abspath(path)))
    data = Dict(
        "guide_url" => snap.guide_url,
        "feed_url" => snap.feed_url,
        "modified_time" => snap.modified_time,
        "content_sha256" => snap.content_sha256,
        "x_status_ids" => snap.x_status_ids,
        "rss_links" => snap.rss_links,
        "checked_utc" => snap.checked_utc,
    )
    write(path, JSON.json(data, 2) * "\n")
    return String(path)
end

function write_watch_report_md(path::AbstractString, diff::GuideDiff, snap::GuideSnapshot)::String
    mkpath(dirname(abspath(path)))
    buf = IOBuffer()
    println(buf, "## Weekly Jeff Sun Guide & X-Post Watch Report")
    println(buf)
    println(buf, "- Checked (UTC): `$(snap.checked_utc)`")
    println(buf, "- Guide URL: $(snap.guide_url)")
    println(buf, "- RSS Feed: $(snap.feed_url)")
    println(buf, "- Status: **$(diff.has_changes ? "CHANGES DETECTED" : "UP TO DATE")**")
    println(buf)
    if diff.modified_changed
        println(buf, "### Guide `article:modified_time` updated")
        println(buf, "- Previous: `$(diff.old_modified)`")
        println(buf, "- Current:  `$(diff.new_modified)`")
        println(buf)
    end
    if !isempty(diff.new_rss_links)
        println(buf, "### New Substack RSS posts ($(length(diff.new_rss_links)))")
        for u in diff.new_rss_links
            println(buf, "- $(u)")
        end
        println(buf)
    end
    if !isempty(diff.new_x_ids)
        println(buf, "### New referenced X posts ($(length(diff.new_x_ids)))")
        for id in diff.new_x_ids
            println(buf, "- https://x.com/jfsrev/status/$(id)")
        end
        println(buf)
    end
    println(buf, "> Note: Direct unauthenticated scraping of `x.com/jfsrev` is login/bot-gated; this watcher tracks public Substack RSS posts and newly linked `x.com/jfsrev/status/...` URLs inside the public guide without bypassing access controls.")
    println(buf)
    println(buf, "### Review checklist")
    println(buf, "- [ ] Review new rules/posts against `docs/JEFF_SUN_GUIDE.md`")
    println(buf, "- [ ] Decide whether any rule or threshold should be proposed (never auto-applied)")
    println(buf, "- [ ] Update `docs/guide_watch_state.json` via PR once reviewed")
    write(path, String(take!(buf)))
    return String(path)
end

function fetch_public_text(url::AbstractString; timeout::Int = 25)::String
    resp = HTTP.get(url, WATCH_HEADERS; request_timeout = timeout, connect_timeout = timeout, status_exception = true)
    return String(resp.body)
end

"""
    check_guide_updates(; state_path, report_path, html_fetcher, rss_fetcher, update_state = false) -> (diff, snapshot)

Fetch public guide HTML + Substack RSS feed, compare with `state_path`, and write a Markdown report.
"""
function check_guide_updates(;
    state_path::AbstractString = joinpath(REPO_ROOT, "docs", "guide_watch_state.json"),
    report_path::AbstractString = joinpath(REPO_ROOT, "julia", "out", "guide_watch_report.md"),
    html_fetcher::Function = () -> fetch_public_text(GUIDE_URL),
    rss_fetcher::Function = () -> fetch_public_text(FEED_URL),
    update_state::Bool = false,
)
    html = html_fetcher()
    rss = rss_fetcher()
    parsed = parse_guide_html(html)
    rss_links = parse_rss_feed(rss)
    ts = Dates.format(now(UTC), dateformat"yyyy-mm-ddTHH:MM:SSZ")
    snap = GuideSnapshot(GUIDE_URL, FEED_URL, parsed.modified_time, parsed.content_sha256, parsed.x_status_ids, rss_links, ts)

    diff = if isfile(state_path)
        diff_guide_snapshots(load_watch_state(state_path), snap)
    else
        GuideDiff(false, false, "", snap.modified_time, String[], String[], "Initialized baseline watch state.")
    end

    write_watch_report_md(report_path, diff, snap)
    (update_state || !isfile(state_path)) && save_watch_state(state_path, snap)
    return (diff = diff, snapshot = snap)
end
