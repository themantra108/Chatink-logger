using Documenter
using NseTracker

makedocs(;
    sitename="NseTracker",
    authors="Hemant Kumar Yadav",
    modules=[NseTracker],
    format=Documenter.HTML(; prettyurls=get(ENV, "CI", nothing) == "true"),
    pages=["Home" => "index.md"],
    warnonly=true,
)
