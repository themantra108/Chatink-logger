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

struct ExtractedRuleSignal
    key::String
    chapter::String
    spec_summary::String
    mapped_rule_ids::Vector{String}
    discovery_status::String # "MAPPED_IMPLEMENTED" | "UNTESTED_NUANCE"
    source_url::String
end

function _strip_html_plain(s::AbstractString)::String
    t = replace(s, r"<[^>]+>" => " ")
    t = replace(t, "&amp;" => "&", "&#x27;" => "'", "&#39;" => "'", "&quot;" => "\"", "&nbsp;" => " ", "&lt;" => "<", "&gt;" => ">")
    return strip(replace(t, r"\s+" => " "))
end

function _clean_url_token(u::AbstractString)::String
    c = replace(u, "&amp;" => "&")
    c = split(c, "&quot;")[1]
    c = split(c, "\"")[1]
    return String(strip(rstrip(c, [',', '.', ';', ')'])))
end

"""
    extract_public_guide_structure(html, rss = "") -> NamedTuple

Parse ONLY the public Ch. 1–16 section (strictly stopping before any `paywall` marker)
to extract normalized chapter headings, linked public TradingView / X URL metadata, and
paraphrased numeric rule/formula signals (zero verbatim prose or paywalled content).
"""
function extract_public_guide_structure(html::AbstractString, rss::AbstractString = "")
    body_m = match(r"<div[^>]+class=\"[^\"]*available-content[^\"]*\"[^>]*>(.*)"s, html)
    body = body_m === nothing ? html : String(body_m.captures[1])
    pw = findfirst("paywall", lowercase(body))
    pub = pw === nothing ? body : body[1:(first(pw) - 1)]
    pub_plain = _strip_html_plain(pub)
    pub_lower = lowercase(pub_plain)

    chapters = String[]
    for m in eachmatch(r"<h[23]\b[^>]*>(.*?)</h[23]>"s, pub)
        h = _strip_html_plain(String(m.captures[1]))
        if startswith(h, "Chapter ") && !startswith(h, "Chapter 17")
            push!(chapters, h)
        end
    end
    unique!(chapters)

    tv_set = Set{String}()
    for m in eachmatch(r"https?://(?:www\.)?tradingview\.com/(?:script|support/solutions|v)/[^\s\"<>\\)]+", pub)
        u = _clean_url_token(String(m.match))
        startswith(u, "http") && push!(tv_set, u)
    end
    tv_urls = sort!(collect(tv_set))

    meta_m = match(r"article:modified_time\"\s+content=\"([^\"]+)\"", html)
    mod_time = meta_m === nothing ? "" : String(meta_m.captures[1])
    parsed = parse_guide_html(pub)
    x_urls = ["https://x.com/jfsrev/status/$(id)" for id in parsed.x_status_ids]
    rss_links = isempty(rss) ? String[] : parse_rss_feed(rss)

    signals = ExtractedRuleSignal[]
    add_sig!(k, ch, spec, ids, st, url) = push!(signals, ExtractedRuleSignal(k, ch, spec, ids, st, url))

    if occursin(r"4\s*x\s*atr", pub_lower)
        add_sig!("ATR_EXT_STOCK_4X", "Ch. 2 / Ch. 6", "Stock extension hard cap <= 4.0x ATR(14) from 50-DMA for Focus promotion.", ["JS-EXT-PROP"], "MAPPED_IMPLEMENTED", GUIDE_URL)
    end
    if occursin(r"6\s*-\s*7\s*x\s*atr", pub_lower)
        add_sig!("ATR_EXT_INDEX_6_7X", "Ch. 2 / Ch. 5", "Index extension caution band at 6–7x ATR above 50-DMA (active config: 6.0x).", ["JS-INDEX-PROP"], "MAPPED_IMPLEMENTED", GUIDE_URL)
    end
    if occursin(r"10\s*x\s*atr", pub_lower)
        add_sig!("ATR_EXT_10X_EXTREME", "Ch. 2 / Ch. 16", "Extreme 10x ATR% from 50-DMA noted for compression breaks and gap-up pullback risk.", ["JS-SECTEXT-01"], "UNTESTED_NUANCE", "https://www.tradingview.com/script/oimVgV7e-ATR-multiple-from-50-MA/")
    end
    if occursin(r"trim at 7\s*atr|hold for 8\s*weeks", pub_lower)
        add_sig!("TRIM_7ATR_VS_8W", "Ch. 2 / Ch. 7", "Comparison between taking profits near 7x ATR extension vs. multi-week hold (8 weeks).", ["JS-EXIT-04"], "UNTESTED_NUANCE", GUIDE_URL)
    end
    if occursin("swing data", pub_lower) || occursin("adr%", pub_lower)
        add_sig!("SWING_DATA_ADR_FLOAT", "Ch. 2", "ADR%, RVOL, PVol (50% haircut), Float%, and Avg Turnover panel parameters.", ["JS-SCREEN-01", "JS-RVOL-02", "JS-RVOL-PROP"], "MAPPED_IMPLEMENTED", "https://www.tradingview.com/script/WiaFmLGR/")
    end
    if occursin("vars", pub_lower) || any(u -> occursin("nbgyYwu1", u), tv_urls)
        add_sig!("VARS_DAILY_ATR", "Ch. 2", "Volatility-Adjusted Relative Strength (daily-ATR normalized rolling sum vs benchmark).", ["JS-RS-01"], "UNTESTED_NUANCE", "https://www.tradingview.com/script/nbgyYwu1-Volatility-Adjusted-Relative-Strength-VARS-Histogram-Option/")
    end
    if any(u -> occursin("JkB0iCFp", u), tv_urls) || occursin("pocket pivot", pub_lower)
        add_sig!("POCKET_PIVOT_VOL", "Ch. 2", "Simple volume with pocket-pivot detection (up-bar volume > max down-bar volume in 10d).", ["JS-SCREENFLAG-01"], "MAPPED_IMPLEMENTED", "https://www.tradingview.com/script/JkB0iCFp-Simple-Volume-with-Pocket-Pivots/")
    end
    if any(u -> occursin("5NsvcOVp", u), tv_urls)
        add_sig!("INDUSTRY_GROUP_STRENGTH", "Ch. 2 / Ch. 4", "Cluster/industry group relative-strength ranking (>= 5 non-excluded stocks).", ["JS-SECTEXT-01"], "MAPPED_IMPLEMENTED", "https://www.tradingview.com/script/5NsvcOVp-Industry-Group-Strength/")
    end
    if occursin("contraction", pub_lower) || occursin("tighten", pub_lower) || occursin("vcp", pub_lower)
        add_sig!("BASE_TIGHTNESS_VCP", "Ch. 1 / Ch. 4", "Require prior price contraction/tightness before Focus entry (quantified tight-base ratio untested in 10Y).", ["JS-CHART-01", "JS-LIN-01", "JS-ID-01"], "UNTESTED_NUANCE", GUIDE_URL)
    end
    if occursin("peg", pub_lower) || occursin("pead", pub_lower)
        add_sig!("PEG_PEAD_DELAYED", "Ch. 1 / Ch. 3 / Ch. 16", "Post-earnings gap / delayed-reaction drift setup after heavy-volume gap-up and tight coil.", ["JS-PEG-01"], "MAPPED_IMPLEMENTED", GUIDE_URL)
    end
    if occursin("rvol", pub_lower) && occursin("orh", pub_lower)
        add_sig!("RVOL_ORH_ENTRY", "Ch. 3 / Ch. 6", "Opening-range high entry gated by RVOL/PVol surge and LoD <= 60% ATR.", ["JS-ENTRY-01", "JS-LOD-02", "JS-RVOL-01"], "MAPPED_IMPLEMENTED", GUIDE_URL)
    end
    if occursin("day 0", pub_lower) || occursin("intraday reversal", pub_lower)
        add_sig!("DAY0_AND_IREV", "Ch. 16", "Optional Day-0 no-cushion 50% trim and Focus intraday undercut-and-reclaim watch.", ["JS-DAY0-01", "JS-IREV-01"], "MAPPED_IMPLEMENTED", GUIDE_URL)
    end

    # Tracked turnover-surge nuance explicitly requested for discovery audit (not directly stated in public Ch. 1-16 text)
    vol_mcap_in_pub = occursin(r"(?:10%|0\.10).{0,30}(?:market\s*cap|mcap|float)|(?:vol(?:ume)?\s*/\s*(?:mcap|market\s*cap))", pub_lower)
    add_sig!(
        "VOL_MCAP_10PCT_SURGE",
        "External / Linked X (unverified in public Ch. 1–16 text)",
        vol_mcap_in_pub ?
            "Session volume >= 10% of market cap / float turnover-surge event flag detected in public text." :
            "Session volume >= 10% of market cap / float turnover-surge event flag (NOT stated in public Ch. 1–16 prose; queued for 10Y empirical test).",
        String[],
        "UNTESTED_NUANCE",
        GUIDE_URL,
    )

    inaccessible = [
        "Chapter 17 (Substack paid subscriber-only section — not fetched or parsed)",
        "JS-RULE15-01 (Hard Rule 15 — subscriber-only; not present in public Ch. 1–16 HTML)",
        "Linked @jfsrev X threads ($(length(x_urls)) URLs) & curated X studies ($(length(parsed.curated_x_links)) URLs) — login/bot-gated; URL metadata only",
    ]

    return (
        modified_time = isempty(parsed.modified_time) ? mod_time : parsed.modified_time,
        content_sha256 = _sha256_hex((isempty(parsed.modified_time) ? mod_time : parsed.modified_time) * "\n" * join(parsed.x_status_ids, "\n") * "\n" * join(parsed.curated_x_links, "\n") * "\n" * join(parsed.guide_images, "\n")),
        chapters = chapters,
        tradingview_urls = tv_urls,
        x_status_urls = x_urls,
        curated_x_urls = parsed.curated_x_links,
        guide_images_count = length(parsed.guide_images),
        rss_links = rss_links,
        signals = signals,
        inaccessible_items = inaccessible,
    )
end

"""
    write_rule_discovery_diff_md(path, extracted, catalog_ids) -> String

Write a copyright-safe Markdown diff (`docs/guide/RULE_DISCOVERY_DIFF.md`) comparing
extracted public Ch. 1–16 rule signals against `docs/guide/jeff_guide_rules.yaml`.
"""
function write_rule_discovery_diff_md(
    path::AbstractString,
    extracted,
    catalog_ids::AbstractSet{String},
)::String
    mkpath(dirname(abspath(path)))
    buf = IOBuffer()
    mapped = [s for s in extracted.signals if s.discovery_status == "MAPPED_IMPLEMENTED"]
    nuances = [s for s in extracted.signals if s.discovery_status == "UNTESTED_NUANCE"]

    println(buf, "# Public Guide Rule Discovery Diff (`Ch. 1–16` vs `jeff_guide_rules.yaml`)")
    println(buf)
    println(buf, "> Copyright-safe automated extract generated by `JeffSunNSE.generate_rule_discovery_diff`.")
    println(buf, "> Stores ONLY structured, paraphrased rule metadata, numeric thresholds, and public URLs — zero verbatim Substack/X prose or third-party images.")
    println(buf)
    println(buf, "- **Source Guide:** $(GUIDE_URL)")
    println(buf, "- **Public `article:modified_time`:** `$(extracted.modified_time)`")
    println(buf, "- **Public Content Fingerprint (SHA-256):** `$(extracted.content_sha256)`")
    println(buf, "- **Catalogued Rule IDs Checked:** `$(length(catalog_ids))`")
    println(buf, "- **Public Chapters Parsed:** `$(length(extracted.chapters))` (Ch. 1–16 only)")
    println(buf, "- **Public Link Metadata:** `$(length(extracted.x_status_urls))` `@jfsrev` X URLs · `$(length(extracted.curated_x_urls))` curated X URLs · `$(length(extracted.tradingview_urls))` TradingView URLs · `$(length(extracted.rss_links))` RSS posts · `$(extracted.guide_images_count)` embedded image refs (filenames not mirrored)")
    println(buf)

    println(buf, "## Newly Detected / Untested Public Rule Nuances ($(length(nuances)))")
    println(buf)
    println(buf, "_Live `v5.1.0` verdicts remain frozen until a nuance demonstrates strictly higher OOS Net R and Profit Factor in the 10-year NSE+BSE walk-forward (`docs/ROADMAP.md`)._")
    println(buf)
    println(buf, "| Signal Key | Chapter / Source | Paraphrased Spec / Threshold | Mapped IDs | Source URL |")
    println(buf, "|---|---|---|---|---|")
    for s in nuances
        mids = isempty(s.mapped_rule_ids) ? "*(unmapped)*" : join(["`$(id)`" for id in s.mapped_rule_ids], ", ")
        println(buf, "| `$(s.key)` | $(s.chapter) | $(s.spec_summary) | $(mids) | $(s.source_url) |")
    end
    println(buf)

    println(buf, "## Already Mapped & Implemented Signals ($(length(mapped)))")
    println(buf)
    println(buf, "| Signal Key | Chapter | Paraphrased Spec | Catalog Match |")
    println(buf, "|---|---|---|---|")
    for s in mapped
        present = all(id -> id in catalog_ids, s.mapped_rule_ids) ? "YES" : "PARTIAL"
        mids = join(["`$(id)`" for id in s.mapped_rule_ids], ", ")
        println(buf, "| `$(s.key)` | $(s.chapter) | $(s.spec_summary) | $(present) ($(mids)) |")
    end
    println(buf)

    println(buf, "## Public Chapters Scanned (Ch. 1–16)")
    println(buf)
    for ch in extracted.chapters
        println(buf, "- $(ch)")
    end
    println(buf)

    println(buf, "## Public TradingView Indicator / Script References ($(length(extracted.tradingview_urls)))")
    println(buf)
    for u in extracted.tradingview_urls
        println(buf, "- $(u)")
    end
    println(buf)

    println(buf, "## Inaccessible / Paywalled Items (`INACCESSIBLE`)")
    println(buf)
    for item in extracted.inaccessible_items
        println(buf, "- **`INACCESSIBLE`** — $(item)")
    end

    write(path, takestring!(buf))
    return String(path)
end

function generate_rule_discovery_diff(;
    html::Union{AbstractString, Nothing} = nothing,
    rss::Union{AbstractString, Nothing} = nothing,
    rules_path::AbstractString = joinpath(REPO_ROOT, "docs", "guide", "jeff_guide_rules.yaml"),
    out_path::AbstractString = joinpath(REPO_ROOT, "docs", "guide", "RULE_DISCOVERY_DIFF.md"),
)::String
    html_text = html === nothing ? fetch_public_text(GUIDE_URL) : html
    rss_text = rss === nothing ? fetch_public_text(FEED_URL) : rss
    extracted = extract_public_guide_structure(html_text, rss_text)
    ids = Set{String}()
    if isfile(rules_path)
        for m in eachmatch(r"^\s*-\s*id:\s*([A-Z0-9\-]+)\s*$"m, read(rules_path, String))
            push!(ids, String(m.captures[1]))
        end
    end
    return write_rule_discovery_diff_md(out_path, extracted, ids)
end

