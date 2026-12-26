"""Cuts the inlined first-screen fonts down to the letters the first screen uses.
Run after changing its text: uv run --with fonttools --with brotli scripts/subset-fonts.py"""
import html, io, pathlib, re
from fontTools import subset
from fontTools.ttLib import TTFont
from fontTools.varLib import instancer

root = pathlib.Path(__file__).parent.parent
page = (root / "src/landing/page.html").read_text()
first = page[page.index("<nav"):page.index("{{first.js}}")]
plain = lambda s: html.unescape(re.sub(r"<[^>]*>|{{.*?}}", " ", s))
pick = lambda pattern: plain(" ".join(re.findall(pattern, first, re.S)))
CUTS = {
    "t560": ("imbue", 560, pick(r"<h1>(.*?)</h1>") + pick(r"<b>(.*?)</b>")),
    "t420": ("imbue", 420, pick(r'class="sub">(.*?)</p>')),
    "p600": ("piazzolla", 600, pick(r'class="main"[^>]*>(.*?)</a>')),
    "p400": ("piazzolla", 400, plain(first) + "LightDark"),
}
for name, (source, weight, text) in CUTS.items():
    font = instancer.instantiateVariableFont(TTFont(root / f"public/fonts/{source}.woff2"), {"wght": weight})
    options = subset.Options(flavor="woff2", layout_features=["kern", "liga", "lnum", "ccmp", "locl", "mark"])
    cut = subset.Subsetter(options)
    cut.populate(text=text + " ")
    cut.subset(font)
    font.flavor = "woff2"
    target = root / f"src/landing/fonts/{name}.woff2"
    font.save(target)
    print(name, target.stat().st_size, "bytes")
