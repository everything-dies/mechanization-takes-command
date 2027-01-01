#!/usr/bin/env python3
"""Render CHANGELOG.md into a standalone HTML page matching docs/site/index.html."""

from __future__ import annotations

import html
import re
import sys
from pathlib import Path

REPO_URL = "https://github.com/everything-dies/mechanization-takes-command"
SITE_URL = "https://mtc.everything-dies.org"

LOCAL_DOC_LINKS = {
    "README.md": "../README.md",
    "COMPATIBILITY.md": "../COMPATIBILITY.md",
    "REFERENCE.md": "../REFERENCE.md",
    "CHANGELOG.md": "../CHANGELOG.md",
    "llms.txt": "../llms.txt",
}


def slugify(version: str) -> str:
    return re.sub(r"[^a-z0-9]+", "", version.lower())


def resolve_href(href: str) -> str:
    if href.startswith(("http://", "https://", "#", "mailto:")):
        return href
    if href in LOCAL_DOC_LINKS:
        return LOCAL_DOC_LINKS[href]
    return f"{REPO_URL}/blob/main/{href.lstrip('./')}"


def render_inline(text: str) -> str:
    """Render inline markdown (`code`, **bold**, *italic*, [label](url)) safely."""
    tokens: list[str] = []

    def stash(fragment: str) -> str:
        idx = len(tokens)
        tokens.append(fragment)
        return f"\x00T{idx}\x00"

    # Extract inline code spans first so inner chars are never parsed as markdown.
    def repl_code(match: re.Match[str]) -> str:
        return stash(f"<code>{html.escape(match.group(1))}</code>")

    work = re.sub(r"`([^`]+)`", repl_code, text)

    # Extract markdown links.
    def repl_link(match: re.Match[str]) -> str:
        label_raw, href_raw = match.group(1), match.group(2)
        href = resolve_href(href_raw)
        ext = href.startswith(("http://", "https://"))
        attrs = ' target="_blank" rel="noopener"' if ext else ""
        label = render_inline_no_links(label_raw, tokens)
        return stash(f'<a href="{html.escape(href, quote=True)}"{attrs}>{label}</a>')

    work = re.sub(r"\[([^\]]+)\]\(([^)]+)\)", repl_link, work)
    out = render_inline_no_links(work, tokens)
    return out


def render_inline_no_links(text: str, tokens: list[str]) -> str:
    escaped = html.escape(text)
    escaped = re.sub(r"\*\*([^*]+)\*\*", r"<strong>\1</strong>", escaped)
    escaped = re.sub(r"\*([^*]+)\*", r"<em>\1</em>", escaped)

    def restore(match: re.Match[str]) -> str:
        return tokens[int(match.group(1))]

    # Restore nested stashed tokens if links contained code spans.
    while "\x00T" in escaped:
        escaped = re.sub(r"\x00T(\d+)\x00", restore, escaped)
    return escaped


def parse_changelog(md: str) -> tuple[list[str], list[dict[str, object]]]:
    intro: list[str] = []
    releases: list[dict[str, object]] = []
    current: dict[str, object] | None = None

    for raw_line in md.splitlines():
        line = raw_line.strip()
        if not line:
            continue
        if line.startswith("# "):
            continue
        if line.startswith("## "):
            version = line[3:].strip()
            current = {
                "version": version,
                "slug": slugify(version),
                "date": "",
                "items": [],
            }
            releases.append(current)
            continue
        if current is None:
            intro.append(line)
            continue
        if not current["date"] and line.startswith("*") and line.endswith("*") and len(line) > 2:
            current["date"] = line.strip("*").strip()
            continue
        if line.startswith("- "):
            items = current["items"]
            assert isinstance(items, list)
            items.append(line[2:].strip())
        else:
            items = current["items"]
            assert isinstance(items, list)
            if items:
                items[-1] = f"{items[-1]} {line}"
            else:
                items.append(line)

    return intro, releases


def build_html(intro: list[str], releases: list[dict[str, object]]) -> str:
    latest = str(releases[0]["version"]) if releases else "v0.x"
    nav_items = []
    articles = []

    for idx, rel in enumerate(releases):
        version = str(rel["version"])
        slug = str(rel["slug"])
        date = str(rel["date"])
        items = rel["items"]
        assert isinstance(items, list)

        current_attr = ' aria-current="location"' if idx == 0 else ""
        date_short = date[5:] if len(date) == 10 else date
        nav_items.append(
            f'      <li><a href="#{slug}"{current_attr}><span>{html.escape(date_short)}</span>{html.escape(version)}</a></li>'
        )

        bullet_html = "\n".join(
            f"            <li>{render_inline(str(item))}</li>" for item in items
        )
        tag_url = f"{REPO_URL}/releases/tag/{html.escape(version, quote=True)}"
        badge = '<span class="badge-latest">Latest</span>' if idx == 0 else ""
        date_html = f'<time datetime="{html.escape(date, quote=True)}">{html.escape(date)}</time>' if date else ""
        articles.append(
            f"""        <article id="{slug}" class="release{' alt' if idx % 2 == 0 else ''}">
          <div class="rel-head">
            <div class="rel-title-row">
              <h2><a class="anchor" href="#{slug}">{html.escape(version)}</a></h2>
              {badge}
            </div>
            <div class="rel-meta">
              {date_html}
              <a class="tag-link" href="{tag_url}" target="_blank" rel="noopener">Git tag ↗</a>
            </div>
          </div>
          <ul class="rel-list">
{bullet_html}
          </ul>
        </article>"""
        )

    intro_html = " ".join(render_inline(line) for line in intro)
    nav_block = "\n".join(nav_items)
    articles_block = "\n".join(articles)

    return f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<meta name="color-scheme" content="light dark">
<script>
try {{
  const saved = localStorage.getItem('mtc-guide-scheme');
  if (saved === 'light' || saved === 'dark') {{
    document.querySelector('meta[name="color-scheme"]').content = saved;
  }}
}} catch {{}}
</script>
<title>Changelog — Mechanization Takes Command (mtc)</title>
<meta name="description" content="Full release history for Mechanization Takes Command (mtc), a contract-first Go backend framework for PostgreSQL 17.">
<link rel="canonical" href="{SITE_URL}/changelog/">
<style>
:root {{
  color-scheme: light dark;
  &:has(> head > meta[name="color-scheme"][content="dark"]) {{
    color-scheme: dark;
  }}
  &:has(> head > meta[name="color-scheme"][content="light"]) {{
    color-scheme: light;
  }}
  --bg: light-dark(#f3f5f7, #0c1217);
  --paper: light-dark(#ffffff, #131c23);
  --surface: light-dark(#eaf0f3, #19252e);
  --ink: light-dark(#0e171e, #e7eff3);
  --muted: light-dark(#4d5e69, #99acb7);
  --line: light-dark(#cbd5dc, #293944);
  --rule: light-dark(#9eb0bc, #3d5260);
  --accent: light-dark(#065f75, #72d2e0);
  --accent-soft: light-dark(#d8eff3, #133742);
  --signal: light-dark(#b3451f, #f09c72);
  --body: ui-sans-serif, -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, Helvetica, Arial, sans-serif;
  --mono: ui-monospace, 'SFMono-Regular', 'JetBrains Mono', Menlo, Monaco, Consolas, monospace;
}}
*, *::before, *::after {{ box-sizing: border-box; }}
html {{ scroll-behavior: smooth; }}
body {{
  margin: 0;
  background: var(--bg);
  color: var(--ink);
  font: 16px/1.64 var(--body);
  -webkit-font-smoothing: antialiased;
}}
a {{ color: var(--accent); text-underline-offset: 3px; }}
button {{ font: inherit; color: inherit; }}
:focus-visible {{ outline: 2.5px solid var(--signal); outline-offset: 2px; }}
.skip {{
  position: fixed;
  top: -4rem;
  left: 1rem;
  z-index: 100;
  background: var(--ink);
  color: var(--bg);
  padding: 0.6rem 0.9rem;
  font: 600 13px var(--mono);
  text-decoration: none;
}}
.skip:focus {{ top: 0.75rem; }}
.topbar {{
  position: sticky;
  top: 0;
  z-index: 40;
  background: var(--paper);
  border-bottom: 1px solid var(--rule);
}}
.topbar-inner {{
  max-width: 1440px;
  margin: 0 auto;
  height: 52px;
  display: flex;
  align-items: stretch;
  justify-content: space-between;
}}
.brand {{
  display: flex;
  align-items: center;
  gap: 10px;
  padding: 0 22px 0 28px;
  border-right: 1px solid var(--rule);
  font: 700 13px var(--mono);
  white-space: nowrap;
  text-decoration: none;
  color: var(--ink);
}}
.brand-mark {{
  display: inline-block;
  width: 10px;
  height: 10px;
  background: var(--accent);
}}
.brand-tag {{
  font-weight: 500;
  font-size: 13px;
  color: var(--muted);
  border-left: 1px solid var(--line);
  padding-left: 14px;
  margin-left: 4px;
}}
.top-actions {{
  display: flex;
  align-items: stretch;
}}
.top-actions > * {{
  display: flex;
  align-items: center;
  padding: 0 18px;
  border-left: 1px solid var(--rule);
}}
.top-link {{
  font: 500 13px var(--mono);
  color: var(--ink);
  text-decoration: underline;
  text-underline-offset: 4px;
  white-space: nowrap;
}}
.top-link:hover {{ color: var(--accent); }}
.top-link[aria-current="page"] {{
  color: var(--accent);
  font-weight: 700;
  text-decoration: none;
}}
.theme-btn {{
  border: 0;
  border-left: 1px solid var(--rule);
  background: transparent;
  font: 600 13px var(--mono);
  letter-spacing: 0.04em;
  text-transform: uppercase;
  padding: 0 20px;
  cursor: pointer;
  white-space: nowrap;
}}
.theme-btn:hover {{ background: var(--ink); color: var(--bg); }}
.theme-btn .label-light {{ display: none; }}
.theme-btn .label-dark {{ display: inline; }}
@media (prefers-color-scheme: dark) {{
  :root:not(:has(> head > meta[name="color-scheme"][content="light"])) .theme-btn .label-dark {{ display: none; }}
  :root:not(:has(> head > meta[name="color-scheme"][content="light"])) .theme-btn .label-light {{ display: inline; }}
}}
:root:has(> head > meta[name="color-scheme"][content="dark"]) .theme-btn .label-dark {{ display: none; }}
:root:has(> head > meta[name="color-scheme"][content="dark"]) .theme-btn .label-light {{ display: inline; }}
:root:has(> head > meta[name="color-scheme"][content="light"]) .theme-btn .label-dark {{ display: inline; }}
:root:has(> head > meta[name="color-scheme"][content="light"]) .theme-btn .label-light {{ display: none; }}
.shell {{
  max-width: 1440px;
  margin: 0 auto;
  border-inline: 1px solid var(--rule);
  display: grid;
  grid-template-columns: 248px minmax(0, 1fr);
  align-items: start;
}}
.rail {{
  position: sticky;
  top: 52px;
  height: calc(100vh - 52px);
  overflow-y: auto;
  border-right: 1px solid var(--rule);
  display: flex;
  flex-direction: column;
}}
.rail-title {{
  margin: 0;
  padding: 14px 20px;
  border-bottom: 1px solid var(--rule);
  font: 600 12px var(--mono);
  letter-spacing: 0.14em;
  text-transform: uppercase;
  color: var(--muted);
}}
.rail ol {{
  list-style: none;
  margin: 0;
  padding: 10px 12px 24px;
  display: flex;
  flex-direction: column;
  gap: 2px;
}}
.rail a {{
  display: grid;
  grid-template-columns: 54px 1fr;
  align-items: baseline;
  padding: 6px 8px;
  font: 500 13px var(--mono);
  color: var(--muted);
  text-decoration: none;
  border-left: 2px solid transparent;
}}
.rail a span {{ font-size: 12px; opacity: 0.72; }}
.rail a:hover {{ color: var(--ink); background: var(--surface); }}
.rail a[aria-current="location"] {{
  color: var(--accent);
  border-left-color: var(--accent);
  background: var(--accent-soft);
}}
.doc {{ min-width: 0; }}
.hero {{
  padding: 48px 48px 40px;
  background: var(--paper);
  border-bottom: 1px solid var(--rule);
}}
.kicker {{
  display: inline-flex;
  align-items: center;
  gap: 9px;
  font: 600 12px var(--mono);
  letter-spacing: 0.13em;
  text-transform: uppercase;
  color: var(--accent);
  margin-bottom: 12px;
}}
.kicker::before {{
  content: '';
  width: 7px;
  height: 7px;
  background: var(--accent);
}}
h1 {{
  margin: 0 0 12px;
  font-size: clamp(30px, 3.6vw, 44px);
  font-weight: 760;
  letter-spacing: -0.025em;
  line-height: 1.1;
}}
.hero p {{
  margin: 0 0 18px;
  max-width: 68ch;
  color: var(--muted);
}}
.hero-links {{
  display: flex;
  flex-wrap: wrap;
  gap: 10px 18px;
  font: 500 13px var(--mono);
}}
.release {{
  padding: 34px 48px;
  border-bottom: 1px solid var(--line);
  scroll-margin-top: 52px;
}}
.release.alt {{ background: var(--paper); }}
.rel-head {{
  display: flex;
  flex-wrap: wrap;
  align-items: baseline;
  justify-content: space-between;
  gap: 12px;
  margin-bottom: 14px;
}}
.rel-title-row {{
  display: flex;
  align-items: center;
  gap: 12px;
}}
.release h2 {{
  margin: 0;
  font: 700 22px/1.2 var(--mono);
  letter-spacing: -0.02em;
}}
.anchor {{
  color: inherit;
  text-decoration: none;
}}
.anchor:hover {{ color: var(--accent); }}
.badge-latest {{
  font: 600 11px var(--mono);
  text-transform: uppercase;
  letter-spacing: 0.08em;
  color: var(--accent);
  background: var(--accent-soft);
  border: 1px solid var(--accent);
  padding: 2px 7px;
}}
.rel-meta {{
  display: flex;
  align-items: center;
  gap: 14px;
  font: 500 13px var(--mono);
  color: var(--muted);
}}
.tag-link {{ color: var(--muted); text-decoration: none; }}
.tag-link:hover {{ color: var(--accent); text-decoration: underline; }}
.rel-list {{
  margin: 0;
  padding-left: 20px;
  max-width: 82ch;
}}
.rel-list li {{
  margin: 8px 0;
}}
.rel-list code, .hero code {{
  font: 500 0.88em var(--mono);
  background: var(--surface);
  padding: 1px 5px;
  border: 1px solid var(--line);
}}
.site-footer {{
  padding: 26px 48px;
  font: 13px/1.6 var(--mono);
  color: var(--muted);
  display: flex;
  flex-wrap: wrap;
  justify-content: space-between;
  gap: 12px;
}}
@media (max-width: 1180px) {{ .brand-tag {{ display: none; }} }}
@media (max-width: 960px) {{
  .shell {{ border-inline: 0; grid-template-columns: 1fr; }}
  .rail {{ display: none; }}
  .hero, .release, .site-footer {{ padding-inline: 22px; }}
}}
@media (max-width: 700px) {{
  .topbar-inner {{ height: auto; flex-wrap: wrap; }}
  .brand {{ flex: 1 1 100%; min-height: 44px; border-right: 0; padding: 0 16px; }}
  .top-actions {{ flex: 1 1 100%; border-top: 1px solid var(--rule); min-height: 40px; }}
  .top-actions > :first-child {{ border-left: 0; }}
  .top-actions > * {{ padding: 0 12px; }}
  .theme-btn {{ margin-left: auto; }}
}}
</style>
</head>
<body>
<a class="skip" href="#main">Skip to main content</a>

<header class="topbar">
  <div class="topbar-inner">
    <a class="brand" href="../">
      <span class="brand-mark" aria-hidden="true"></span>
      MTC / CHANGELOG
      <span class="brand-tag">{html.escape(latest)} · Go 1.27.5 · PG 17</span>
    </a>
    <nav class="top-actions" aria-label="Primary">
      <a class="top-link" href="../">Architecture Guide</a>
      <a class="top-link" href="../articles/hard-harness/">Article 01</a>
      <a class="top-link" href="./" aria-current="page">Changelog</a>
      <a class="top-link" href="https://railway.com/deploy/mtc-starter" target="_blank" rel="noopener">Deploy Starter ↗</a>
      <a class="top-link" href="{REPO_URL}" target="_blank" rel="noopener">mtc Repo ↗</a>
      <a class="top-link" href="https://hotel-twin.everything-dies.org/" target="_blank" rel="noopener">Live X-Ray ↗</a>
      <button type="button" class="theme-btn" id="theme-toggle" aria-label="Toggle color scheme">
        <span class="label-dark">◐ Dark</span>
        <span class="label-light">◑ Light</span>
      </button>
    </nav>
  </div>
</header>

<div class="shell">
  <aside class="rail" aria-label="Release index">
    <p class="rail-title">Releases ({len(releases)})</p>
    <nav aria-label="Jump to release">
      <ol>
{nav_block}
      </ol>
    </nav>
  </aside>

  <main id="main" class="doc">
    <section class="hero">
      <div class="kicker">Release History</div>
      <h1>Changelog</h1>
      <p>{intro_html}</p>
      <div class="hero-links">
        <a href="../">← Back to Architecture Guide</a>
        <a href="../CHANGELOG.md">Raw CHANGELOG.md</a>
        <a href="../COMPATIBILITY.md">Compatibility Policy</a>
        <a href="{REPO_URL}/tags" target="_blank" rel="noopener">GitHub Tags ↗</a>
      </div>
    </section>

{articles_block}

    <footer class="site-footer">
      <span>Mechanization Takes Command (<code>mtc@{html.escape(latest)}</code>) · Apache-2.0</span>
      <span>Rendered from <code>CHANGELOG.md</code></span>
    </footer>
  </main>
</div>

<script>
(() => {{
  const key = 'mtc-guide-scheme';
  const meta = document.querySelector('meta[name="color-scheme"]');
  const btn = document.getElementById('theme-toggle');
  if (!meta || !btn) return;

  const systemScheme = () => matchMedia('(prefers-color-scheme: dark)').matches ? 'dark' : 'light';
  const apply = (val) => {{
    meta.content = (val === 'light' || val === 'dark') ? val : 'light dark';
  }};

  btn.addEventListener('click', () => {{
    let stored = null;
    try {{ stored = localStorage.getItem(key); }} catch {{}}
    const rendered = (stored === 'light' || stored === 'dark') ? stored : systemScheme();
    const target = rendered === 'dark' ? 'light' : 'dark';
    if (target === systemScheme()) {{
      try {{ localStorage.removeItem(key); }} catch {{}}
      apply(null);
    }} else {{
      try {{ localStorage.setItem(key, target); }} catch {{}}
      apply(target);
    }}
  }});

  window.addEventListener('storage', (e) => {{
    if (e.key === key) apply(e.newValue);
  }});
}})();
</script>
</body>
</html>
"""


def main(argv: list[str]) -> int:
    if len(argv) != 3:
        print(f"usage: {argv[0]} <input-CHANGELOG.md> <output-index.html>", file=sys.stderr)
        return 2
    src = Path(argv[1])
    dst = Path(argv[2])
    intro, releases = parse_changelog(src.read_text(encoding="utf-8"))
    if not releases:
        print(f"error: no release headings found in {src}", file=sys.stderr)
        return 1
    dst.parent.mkdir(parents=True, exist_ok=True)
    dst.write_text(build_html(intro, releases), encoding="utf-8")
    print(f"Rendered {len(releases)} releases from {src} -> {dst}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
