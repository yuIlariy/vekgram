import datetime
import os
import sys
import xml.etree.ElementTree as ET
from pathlib import Path

sys.path.insert(0, os.path.abspath("../.."))

with open(os.path.join(os.path.dirname(__file__), "../../pyrogram/__init__.py")) as f:
    for line in f:
        if line.startswith("__version__"):
            version = line.split("=")[1].strip().strip('"')
            break

project = "vekgram"
copyright = "2017-present Dan, rjriajul, yuIlariy"
author = "Dan, rjriajul, yuIlariy"
release = version

extensions = [
    "sphinx.ext.autodoc",
    "sphinx.ext.autosummary",
    "sphinx.ext.viewcode",
    "sphinx.ext.intersphinx",
    "sphinx.ext.napoleon",
    "sphinx_copybutton",
]

autodoc_mock_imports = [
    "warpcrypto",
    "tgcrypto",
    "cryptg",
    "python_socks",
    "uvloop",
]

autosummary_generate = True

napoleon_use_rtype = False
napoleon_use_param = False

templates_path = ["_templates"]
exclude_patterns = ["_build", "_includes", "Thumbs.db", ".DS_Store", "telegram/base", "telegram/functions", "telegram/types"]

html_theme = "furo"
html_title = "vekgram"
html_baseurl = "https://vekgram.com/"
html_logo = "../../assets/svg/vekgram-icon.svg"
html_favicon = "../../assets/favicon.svg"
html_static_path = ["_static"]
# copied to the site root, so https://vekgram.com/robots.txt serves it
html_extra_path = ["robots.txt"]
html_css_files = [
    "css/custom.css",
]
html_js_files = [
    "js/sidebar.js",
]

copybutton_prompt_text = r">>> |\.\.\. |\$ "
copybutton_prompt_is_regexp = True

intersphinx_mapping = {
    "python": ("https://docs.python.org/3", None),
}

autodoc_default_options = {
    "member-order": "bysource",
}

suppress_warnings = ["image.not_readable"]

# --- sitemap.xml ---------------------------------------------------------
# Generated from the built pages on every docs build, so it can never drift
# from the actual site. Served at https://vekgram.com/sitemap.xml and pointed
# to from robots.txt.
SITEMAP_NS = "http://www.sitemaps.org/schemas/sitemap/0.9"


def sitemap_entries(outdir, baseurl):
    """Return sorted ``(loc, lastmod)`` for every built HTML page.

    Private directories (``_static``, ``_sources``, ...) are skipped; a
    directory page ``a/b/index.html`` maps to ``<baseurl>/a/b/``.
    """
    baseurl = baseurl.rstrip("/") + "/"
    outdir = Path(outdir)
    entries = []
    for html in sorted(outdir.rglob("*.html")):
        rel = html.relative_to(outdir).as_posix()
        parts = rel.split("/")
        if any(part.startswith("_") for part in parts[:-1]):
            continue
        if parts[-1] == "index.html":
            loc = baseurl + "/".join(parts[:-1]) + ("/" if len(parts) > 1 else "")
        else:
            loc = baseurl + rel
        lastmod = datetime.datetime.fromtimestamp(
            html.stat().st_mtime, tz=datetime.timezone.utc
        ).strftime("%Y-%m-%d")
        entries.append((loc, lastmod))
    # sort by URL (not file path) so the sitemap is deterministic and diffable
    return sorted(entries, key=lambda entry: entry[0])


def write_sitemap(outdir, baseurl):
    """Write ``sitemap.xml`` into ``outdir``; return the number of URLs."""
    ET.register_namespace("", SITEMAP_NS)
    urlset = ET.Element(f"{{{SITEMAP_NS}}}urlset")
    for loc, lastmod in sitemap_entries(outdir, baseurl):
        url = ET.SubElement(urlset, f"{{{SITEMAP_NS}}}url")
        ET.SubElement(url, f"{{{SITEMAP_NS}}}loc").text = loc
        ET.SubElement(url, f"{{{SITEMAP_NS}}}lastmod").text = lastmod
    tree = ET.ElementTree(urlset)
    ET.indent(tree, space="  ")
    tree.write(Path(outdir) / "sitemap.xml", encoding="utf-8", xml_declaration=True)
    return len(urlset)


def _write_sitemap_on_build_finished(app, exception):
    if exception is not None or app.builder.name not in ("html", "dirhtml"):
        return
    count = write_sitemap(app.outdir, app.config.html_baseurl)
    print(f"sitemap.xml: wrote {count} URLs to {app.outdir}/sitemap.xml")


def setup(app):
    app.connect("build-finished", _write_sitemap_on_build_finished)
