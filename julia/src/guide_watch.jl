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
const WATCH_HEADERS = ["User-Agent" => "Mozilla/5.0 (compatible; JeffSunNSE-GuideWatch/5.0.1)"]

struct GuideSnapshot
    guide_url::String
    feed_url::String
    modified_time::String
    content_sha256::String
    x_status_ids::Vector{String}
    curated_x_links::Vector{String}
    guide_images::Vector{String}
    rss_links::Vector{String}
    checked_utc::String
end

struct GuideDiff
    has_changes::Bool
    modified_changed::Bool
    old_modified::String
    new_modified::String
    new_x_ids::Vector{String}
    new_curated_x_links::Vector{String}
    new_guide_images::Vector{String}
    new_rss_links::Vector{String}
    note::String
end

function _sha256_hex(text::AbstractString)::String
    return bytes2hex(SHA.sha256(Vector{UInt8}(codeunits(text))))
end

"""
    parse_guide_html(html) -> NamedTuple

Extract `article:modified_time`, sorted unique `@jfsrev` X status IDs, sorted unique
third-party curated `x.com/<author>/status/<id>` links, embedded Substack image filenames,
and a deterministic SHA-256 fingerprint from the public Substack guide HTML.
"""
function parse_guide_html(html::AbstractString)
    m = match(r"article:modified_time\"\s+content=\"([^\"]+)\"", html)
    modified = m === nothing ? "" : String(m.captures[1])

    jfs_ids = Set{String}()
    curated = Set{String}()
    for mm in eachmatch(r"https?://(?:x|twitter)\.com/([A-Za-z0-9_]+)/status/(\d+)", html)
        author = String(mm.captures[1])
        sid = String(mm.captures[2])
        if lowercase(author) == "jfsrev"
            push!(jfs_ids, sid)
        else
            push!(curated, "https://x.com/$(author)/status/$(sid)")
        end
    end
    imgs = Set{String}()
    for im in eachmatch(r"substack-post-media\.s3\.amazonaws\.com(?:/|%2F)public(?:/|%2F)images(?:/|%2F)([0-9a-f\-]+_\d+x\d+\.[A-Za-z0-9]+)", html)
        push!(imgs, String(im.captures[1]))
    end

    sorted_ids = sort!(collect(jfs_ids))
    sorted_curated = sort!(collect(curated))
    sorted_imgs = sort!(collect(imgs))
    digest = _sha256_hex(modified * "\n" * join(sorted_ids, "\n") * "\n" * join(sorted_curated, "\n") * "\n" * join(sorted_imgs, "\n"))
    return (
        modified_time = modified,
        x_status_ids = sorted_ids,
        curated_x_links = sorted_curated,
        guide_images = sorted_imgs,
        content_sha256 = digest,
    )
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
    old_cx = Set(old.curated_x_links)
    new_cx = [u for u in new.curated_x_links if !(u in old_cx)]
    old_imgs = Set(old.guide_images)
    new_imgs = [f for f in new.guide_images if !(f in old_imgs)]
    old_rss = Set(old.rss_links)
    new_rss = [u for u in new.rss_links if !(u in old_rss)]
    changed = mod_changed || !isempty(new_x) || !isempty(new_cx) || !isempty(new_imgs) || !isempty(new_rss)
    note = changed ? "New public Jeff Sun guide/RSS/X/image references detected." : "No new additions detected."
    return GuideDiff(changed, mod_changed, old.modified_time, new.modified_time, new_x, new_cx, new_imgs, new_rss, note)
end

function load_watch_state(path::AbstractString)::GuideSnapshot
    raw = JSON.parsefile(path)
    return GuideSnapshot(
        String(get(raw, "guide_url", GUIDE_URL)),
        String(get(raw, "feed_url", FEED_URL)),
        String(get(raw, "modified_time", "")),
        String(get(raw, "content_sha256", "")),
        sort!([String(x) for x in get(raw, "x_status_ids", String[])]),
        sort!([String(x) for x in get(raw, "curated_x_links", String[])]),
        sort!([String(x) for x in get(raw, "guide_images", String[])]),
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
        "curated_x_links" => snap.curated_x_links,
        "guide_images" => snap.guide_images,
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
    println(buf, "- Baseline counts: `$(length(snap.x_status_ids))` @jfsrev X links · `$(length(snap.curated_x_links))` curated X studies · `$(length(snap.guide_images))` embedded images · `$(length(snap.rss_links))` RSS posts")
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
        println(buf, "### New referenced `@jfsrev` X posts ($(length(diff.new_x_ids)))")
        for id in diff.new_x_ids
            println(buf, "- https://x.com/jfsrev/status/$(id)")
        end
        println(buf)
    end
    if !isempty(diff.new_curated_x_links)
        println(buf, "### New curated third-party X studies ($(length(diff.new_curated_x_links)))")
        for u in diff.new_curated_x_links
            println(buf, "- $(u)")
        end
        println(buf)
    end
    if !isempty(diff.new_guide_images)
        println(buf, "### New embedded guide images ($(length(diff.new_guide_images)))")
        for f in diff.new_guide_images
            println(buf, "- `$(f)`")
        end
        println(buf)
    end
    println(buf, "> Note: Direct unauthenticated scraping of `x.com/jfsrev` is login/bot-gated; this watcher tracks public Substack RSS posts, newly linked `@jfsrev` and curated third-party `x.com/.../status/...` URLs, and embedded Substack media filenames inside the public guide without bypassing access controls.")
    println(buf)
    println(buf, "### Review checklist")
    println(buf, "- [ ] Review new rules/posts against `docs/guide/JEFF_SUN_GUIDE.md` & `docs/guide/GUIDE_IMAGES_AND_COMMENTARY.md`")
    println(buf, "- [ ] Decide whether any rule or threshold should be proposed (never auto-applied)")
    println(buf, "- [ ] Update `docs/guide/guide_watch_state.json` via PR once reviewed")
    write(path, takestring!(buf))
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
    state_path::AbstractString = joinpath(REPO_ROOT, "docs", "guide", "guide_watch_state.json"),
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
    snap = GuideSnapshot(GUIDE_URL, FEED_URL, parsed.modified_time, parsed.content_sha256, parsed.x_status_ids, parsed.curated_x_links, parsed.guide_images, rss_links, ts)

    diff = if isfile(state_path)
        diff_guide_snapshots(load_watch_state(state_path), snap)
    else
        GuideDiff(false, false, "", snap.modified_time, String[], String[], String[], String[], "Initialized baseline watch state.")
    end

    write_watch_report_md(report_path, diff, snap)
    (update_state || !isfile(state_path)) && save_watch_state(state_path, snap)
    return (diff = diff, snapshot = snap)
end
