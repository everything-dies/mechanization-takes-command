#!/usr/bin/env python3
"""Render docs/PRIOR_ART.md into a standalone HTML page matching docs/site/index.html."""

from __future__ import annotations

import html
import re
import sys
from pathlib import Path

REPO_URL = "https://github.com/everything-dies/mechanization-takes-command"
SITE_URL = "https://mtc.everything-dies.org"
LATEST_VERSION = "v0.20.0"


def slugify(heading: str) -> str:
    text = heading.lower().strip()
    text = re.sub(r"[^\w\s-]", "", text)
    text = re.sub(r"\s+", "-", text)
    return text.strip("-")


def resolve_href(href: str) -> str:
    if href.startswith(("http://", "https://", "#", "mailto:")):
        return href
    if href.startswith("../"):
        return f"{REPO_URL}/blob/main/{href[3:]}"
    return f"{REPO_URL}/blob/main/docs/{href.lstrip('./')}"


def render_inline(text: str) -> str:
    """Render inline markdown (`code`, $math$, **bold**, *italic*, [label](url)) safely."""
    tokens: list[str] = []

    def stash(fragment: str) -> str:
        idx = len(tokens)
        tokens.append(fragment)
        return f"\x00T{idx}\x00"

    # Inline code spans first so inner chars are untouched.
    def repl_code(match: re.Match[str]) -> str:
        return stash(f"<code>{html.escape(match.group(1))}</code>")

    work = re.sub(r"`([^`]+)`", repl_code, text)

    # Inline math spans like $O(N)$ -> <code>O(N)</code> for clean typography without MathJax.
    def repl_math(match: re.Match[str]) -> str:
        return stash(f"<code>{html.escape(match.group(1))}</code>")

    work = re.sub(r"\$([^$\n]+)\$", repl_math, work)

    # Markdown links.
    def repl_link(match: re.Match[str]) -> str:
        label_raw, href_raw = match.group(1), match.group(2)
        href = resolve_href(href_raw)
        ext = href.startswith(("http://", "https://"))
        attrs = ' target="_blank" rel="noopener"' if ext else ""
        label = render_inline_no_links(label_raw, tokens)
        return stash(f'<a href="{html.escape(href, quote=True)}"{attrs}>{label}</a>')

    work = re.sub(r"\[([^\]]+)\]\(([^)]+)\)", repl_link, work)
    return render_inline_no_links(work, tokens)


def render_inline_no_links(text: str, tokens: list[str]) -> str:
    escaped = html.escape(text)
    escaped = re.sub(r"\*\*(.+?)\*\*", r"<strong>\1</strong>", escaped)
    escaped = re.sub(r"\*([^*]+)\*", r"<em>\1</em>", escaped)

    def restore(match: re.Match[str]) -> str:
        return tokens[int(match.group(1))]

    while "\x00T" in escaped:
        escaped = re.sub(r"\x00T(\d+)\x00", restore, escaped)
    return escaped


def parse_prior_art(md: str) -> tuple[list[str], list[dict[str, object]], list[str]]:
    """Parse docs/PRIOR_ART.md into intro paragraphs, numbered sections, and contributing note."""
    intro: list[str] = []
    sections: list[dict[str, object]] = []
    contributing: list[str] = []

    current_section: dict[str, object] | None = None
    current_entry: dict[str, object] | None = None
    current_field: dict[str, object] | None = None
    mode = "intro"  # intro | quick_index | section | contributing

    for raw_line in md.splitlines():
        stripped = raw_line.strip()
        if not stripped or stripped == "---":
            continue
        if stripped.startswith("# "):
            continue
        if stripped.startswith("## "):
            heading = stripped[3:].strip()
            current_entry = None
            current_field = None
            if heading.lower() == "quick index":
                mode = "quick_index"
                continue
            if heading.lower() == "contributing attribution":
                mode = "contributing"
                continue
            mode = "section"
            m = re.match(r"^(\d+)\.\s+(.*)$", heading)
            num = f"{int(m.group(1)):02d}" if m else "·"
            title = m.group(2) if m else heading
            current_section = {
                "num": num,
                "heading": heading,
                "title": title,
                "slug": slugify(heading),
                "entries": [],
            }
            sections.append(current_section)
            continue

        if mode == "intro":
            intro.append(stripped)
        elif mode == "quick_index":
            continue
        elif mode == "contributing":
            contributing.append(stripped)
        elif mode == "section" and current_section is not None:
            indent = len(raw_line) - len(raw_line.lstrip(" "))
            if indent == 0 and stripped.startswith("- "):
                current_entry = {
                    "title": stripped[2:].strip(),
                    "fields": [],
                }
                entries = current_section["entries"]
                assert isinstance(entries, list)
                entries.append(current_entry)
                current_field = None
            elif indent >= 2 and indent < 4 and stripped.startswith("- ") and current_entry is not None:
                body = stripped[2:].strip()
                m_field = re.match(r"^\*\*([^*]+):\*\*\s*(.*)$", body)
                if m_field:
                    current_field = {
                        "label": m_field.group(1).strip(),
                        "text": m_field.group(2).strip(),
                        "subitems": [],
                    }
                else:
                    current_field = {
                        "label": "",
                        "text": body,
                        "subitems": [],
                    }
                fields = current_entry["fields"]
                assert isinstance(fields, list)
                fields.append(current_field)
            elif indent >= 4 and stripped.startswith("- ") and current_field is not None:
                subitems = current_field["subitems"]
                assert isinstance(subitems, list)
                subitems.append(stripped[2:].strip())
            elif current_field is not None:
                subitems = current_field["subitems"]
                assert isinstance(subitems, list)
                if subitems:
                    subitems[-1] = f"{subitems[-1]} {stripped}"
                else:
                    current_field["text"] = f"{current_field['text']} {stripped}".strip()

    return intro, sections, contributing


def build_html(
    intro: list[str],
    sections: list[dict[str, object]],
    contributing: list[str],
) -> str:
    total_entries = sum(len(s["entries"]) for s in sections)  # type: ignore[arg-type]

    nav_items = []
    section_blocks = []

    for idx, sec in enumerate(sections):
        num = str(sec["num"])
        title = str(sec["title"])
        slug = str(sec["slug"])
        entries = sec["entries"]
        assert isinstance(entries, list)

        current_attr = ' aria-current="location"' if idx == 0 else ""
        nav_items.append(
            f'      <li><a href="#{slug}"{current_attr}><span>{html.escape(num)}</span>{html.escape(title)}</a></li>'
        )

        cards = []
        for entry in entries:
            assert isinstance(entry, dict)
            entry_title = render_inline(str(entry["title"]))
            fields = entry["fields"]
            assert isinstance(fields, list)
            dl_rows = []
            for f in fields:
                assert isinstance(f, dict)
                label = str(f["label"])
                text = str(f["text"])
                subitems = f["subitems"]
                assert isinstance(subitems, list)

                dd_parts = []
                if text:
                    dd_parts.append(f"<p>{render_inline(text)}</p>")
                if subitems:
                    li_html = "\n".join(f"                  <li>{render_inline(str(s))}</li>" for s in subitems)
                    dd_parts.append(f"                <ul class=\"sublist\">\n{li_html}\n                </ul>")
                dd_inner = "\n".join(dd_parts)
                dt_html = f"<dt>{html.escape(label)}</dt>" if label else ""
                dl_rows.append(f"              <div class=\"field-row\">\n                {dt_html}\n                <dd>{dd_inner}</dd>\n              </div>")

            fields_html = "\n".join(dl_rows)
            cards.append(
                f"""          <article class="credit-card">
            <h3>{entry_title}</h3>
            <dl class="credit-fields">
{fields_html}
            </dl>
          </article>"""
            )

        cards_html = "\n".join(cards)
        section_blocks.append(
            f"""    <section id="{slug}" class="band{' alt' if idx % 2 == 0 else ''}">
      <div class="sec-head">
        <div class="sec-kicker">{html.escape(num)} / {len(entries)} {'source' if len(entries) == 1 else 'sources'}</div>
        <h2><a class="anchor" href="#{slug}">{html.escape(title)}</a></h2>
      </div>
      <div class="credit-grid">
{cards_html}
      </div>
    </section>"""
        )

    if contributing:
        nav_items.append(
            '      <li><a href="#contributing-attribution"><span>+</span>Contributing</a></li>'
        )
        contrib_ps = "\n".join(f"        <p>{render_inline(p)}</p>" for p in contributing)
        section_blocks.append(
            f"""    <section id="contributing-attribution" class="band{' alt' if len(sections) % 2 == 0 else ''}">
      <div class="sec-head">
        <div class="sec-kicker">Policy</div>
        <h2><a class="anchor" href="#contributing-attribution">Contributing Attribution</a></h2>
      </div>
      <div class="contrib-box">
{contrib_ps}
      </div>
    </section>"""
        )

    intro_html = "\n      ".join(f"<p>{render_inline(p)}</p>" for p in intro)
    nav_block = "\n".join(nav_items)
    sections_html = "\n\n".join(section_blocks)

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
<title>Prior Art, Influences &amp; Credits — Mechanization Takes Command (mtc)</title>
<meta name="description" content="Living attribution ledger for Mechanization Takes Command (mtc): every paper, specification, engineering blog, and open-source system behind the compiler, PG 17 boundary, formal verification, and 12 satellites.">
<link rel="canonical" href="{SITE_URL}/prior-art/">
<meta property="og:type" content="website">
<meta property="og:title" content="Prior Art, Influences &amp; Credits — Mechanization Takes Command (mtc)">
<meta property="og:description" content="Every major mechanism in mtc stands on specific papers, engineering blogs, specifications, and open-source systems. Here is the full ledger of what we borrowed, adapted, and deliberately left out.">
<meta property="og:url" content="{SITE_URL}/prior-art/">
<meta property="og:site_name" content="mtc.everything-dies.org">
<meta property="og:image" content="{SITE_URL}/og.png">
<meta property="og:image:width" content="1200">
<meta property="og:image:height" content="630">
<meta name="twitter:card" content="summary_large_image">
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
@media (prefers-reduced-motion: reduce) {{ html {{ scroll-behavior: auto; }} }}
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
  overflow-x: auto;
}}
.top-actions > * {{
  display: flex;
  align-items: center;
  padding: 0 15px;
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
  padding: 0 18px;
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
  grid-template-columns: 268px minmax(0, 1fr);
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
  grid-template-columns: 28px 1fr;
  align-items: baseline;
  padding: 7px 8px;
  font: 500 13px/1.35 var(--mono);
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
.rail-foot {{
  margin-top: auto;
  padding: 16px 20px;
  border-top: 1px solid var(--line);
  font: 12px/1.6 var(--mono);
  color: var(--muted);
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
  margin: 0 0 14px;
  font-size: clamp(30px, 3.6vw, 44px);
  font-weight: 760;
  letter-spacing: -0.025em;
  line-height: 1.1;
}}
.hero p {{
  margin: 0 0 14px;
  max-width: 72ch;
  color: var(--muted);
}}
.hero-stats {{
  display: flex;
  flex-wrap: wrap;
  gap: 10px 14px;
  margin: 22px 0 20px;
}}
.stat-pill {{
  font: 600 12px var(--mono);
  padding: 5px 10px;
  border: 1px solid var(--line);
  background: var(--surface);
  color: var(--ink);
}}
.hero-links {{
  display: flex;
  flex-wrap: wrap;
  gap: 10px 18px;
  font: 500 13px var(--mono);
}}
.band {{
  padding: 38px 48px;
  border-bottom: 1px solid var(--line);
  scroll-margin-top: 52px;
}}
.band.alt {{ background: var(--paper); }}
.sec-head {{
  margin-bottom: 22px;
}}
.sec-kicker {{
  font: 600 12px var(--mono);
  letter-spacing: 0.12em;
  text-transform: uppercase;
  color: var(--accent);
  margin-bottom: 6px;
}}
.band h2 {{
  margin: 0;
  font-size: clamp(21px, 2.3vw, 28px);
  font-weight: 720;
  letter-spacing: -0.02em;
  line-height: 1.2;
}}
.anchor {{
  color: inherit;
  text-decoration: none;
}}
.anchor:hover {{ color: var(--accent); }}
.credit-grid {{
  display: flex;
  flex-direction: column;
  gap: 18px;
  max-width: 88ch;
}}
.credit-card {{
  border: 1px solid var(--line);
  background: var(--bg);
  padding: 20px 24px;
}}
.band:not(.alt) .credit-card {{
  background: var(--paper);
}}
.credit-card h3 {{
  margin: 0 0 14px;
  font-size: 17px;
  font-weight: 700;
  line-height: 1.35;
  letter-spacing: -0.01em;
}}
.credit-fields {{
  margin: 0;
  display: flex;
  flex-direction: column;
  gap: 10px;
}}
.field-row {{
  display: grid;
  grid-template-columns: 152px minmax(0, 1fr);
  gap: 8px 18px;
  align-items: baseline;
  padding-top: 10px;
  border-top: 1px solid var(--line);
}}
.field-row:first-child {{
  padding-top: 0;
  border-top: 0;
}}
.field-row dt {{
  font: 600 12px var(--mono);
  letter-spacing: 0.04em;
  text-transform: uppercase;
  color: var(--muted);
}}
.field-row dd {{
  margin: 0;
}}
.field-row dd p {{
  margin: 0;
}}
.sublist {{
  margin: 6px 0 0;
  padding-left: 18px;
}}
.sublist li {{
  margin: 4px 0;
}}
.contrib-box {{
  max-width: 78ch;
  border-left: 3px solid var(--accent);
  background: var(--surface);
  padding: 16px 20px;
}}
.contrib-box p {{ margin: 0; }}
.doc code {{
  font: 500 0.87em var(--mono);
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
@media (max-width: 1240px) {{ .brand-tag {{ display: none; }} }}
@media (max-width: 960px) {{
  .shell {{ border-inline: 0; grid-template-columns: 1fr; }}
  .rail {{ display: none; }}
  .hero, .band, .site-footer {{ padding-inline: 22px; }}
}}
@media (max-width: 700px) {{
  .topbar-inner {{ height: auto; flex-wrap: wrap; }}
  .brand {{ flex: 1 1 100%; min-height: 44px; border-right: 0; padding: 0 16px; }}
  .top-actions {{ flex: 1 1 100%; border-top: 1px solid var(--rule); min-height: 40px; }}
  .top-actions > :first-child {{ border-left: 0; }}
  .top-actions > * {{ padding: 0 12px; }}
  .theme-btn {{ margin-left: auto; }}
  .field-row {{ grid-template-columns: 1fr; gap: 4px; }}
  .credit-card {{ padding: 16px 18px; }}
}}
</style>
</head>
<body>
<a class="skip" href="#main">Skip to main content</a>

<header class="topbar">
  <div class="topbar-inner">
    <a class="brand" href="../">
      <span class="brand-mark" aria-hidden="true"></span>
      MTC / PRIOR ART
      <span class="brand-tag">{LATEST_VERSION} · Living Attribution Ledger</span>
    </a>
    <nav class="top-actions" aria-label="Primary">
      <a class="top-link" href="../">Architecture Guide</a>
      <a class="top-link" href="../articles/hard-harness/">Article 01</a>
      <a class="top-link" href="../articles/whiteboard-theater/">Article 02</a>
      <a class="top-link" href="../articles/formal-assurance/">Article 03</a>
      <a class="top-link" href="./" aria-current="page">Prior Art</a>
      <a class="top-link" href="../changelog/">Changelog</a>
      <a class="top-link" href="{REPO_URL}" target="_blank" rel="noopener">mtc Repo ↗</a>
      <button type="button" class="theme-btn" id="theme-toggle" aria-label="Toggle color scheme">
        <span class="label-dark">◐ Dark</span>
        <span class="label-light">◑ Light</span>
      </button>
    </nav>
  </div>
</header>

<div class="shell">
  <aside class="rail" aria-label="Prior art categories">
    <p class="rail-title">Living Ledger ({len(sections)} Areas)</p>
    <nav aria-label="Jump to category">
      <ol>
{nav_block}
      </ol>
    </nav>
    <div class="rail-foot">
      Maintained outside the numbered essay series as a permanent, commit-updated ledger.<br>
      <a href="../PRIOR_ART.md">Raw PRIOR_ART.md</a>
    </div>
  </aside>

  <main id="main" class="doc">
    <section class="hero">
      <div class="kicker">Living Attribution Ledger</div>
      <h1>Prior Art, Influences &amp; Credits</h1>
      {intro_html}
      <div class="hero-stats">
        <span class="stat-pill">{len(sections)} technical domains</span>
        <span class="stat-pill">{total_entries} credited sources</span>
        <span class="stat-pill">Single source: docs/PRIOR_ART.md</span>
      </div>
      <div class="hero-links">
        <a href="../">← Back to Architecture Guide</a>
        <a href="../PRIOR_ART.md">Raw PRIOR_ART.md</a>
        <a href="{REPO_URL}/blob/main/docs/PRIOR_ART.md" target="_blank" rel="noopener">Edit on GitHub ↗</a>
        <a href="../articles/formal-assurance/">Article 03: Formal Assurance →</a>
      </div>
    </section>

{sections_html}

    <footer class="site-footer">
      <span>Mechanization Takes Command (<code>mtc@{LATEST_VERSION}</code>) · Apache-2.0</span>
      <span>Rendered from <code>docs/PRIOR_ART.md</code></span>
    </footer>
  </main>
</div>

<script>
(() => {{
  const key = 'mtc-guide-scheme';
  const meta = document.querySelector('meta[name="color-scheme"]');
  const btn = document.getElementById('theme-toggle');
  if (meta && btn) {{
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
  }}

  const links = [...document.querySelectorAll('.rail a[href^="#"]')];
  const targets = links
    .map((a) => document.getElementById(a.getAttribute('href').slice(1)))
    .filter(Boolean);
  if ('IntersectionObserver' in window && targets.length) {{
    const obs = new IntersectionObserver(
      (entries) => {{
        const vis = entries.find((e) => e.isIntersecting);
        if (!vis) return;
        for (const a of links) {{
          if (a.getAttribute('href') === '#' + vis.target.id) {{
            a.setAttribute('aria-current', 'location');
          }} else {{
            a.removeAttribute('aria-current');
          }}
        }}
      }},
      {{ rootMargin: '-15% 0px -70% 0px' }}
    );
    targets.forEach((t) => obs.observe(t));
  }}
}})();
</script>
</body>
</html>
"""


def main(argv: list[str]) -> int:
    if len(argv) != 3:
        print(f"usage: {argv[0]} <input-PRIOR_ART.md> <output-index.html>", file=sys.stderr)
        return 2
    src = Path(argv[1])
    dst = Path(argv[2])
    intro, sections, contributing = parse_prior_art(src.read_text(encoding="utf-8"))
    if not sections:
        print(f"error: no prior-art sections found in {src}", file=sys.stderr)
        return 1
    dst.parent.mkdir(parents=True, exist_ok=True)
    dst.write_text(build_html(intro, sections, contributing), encoding="utf-8")
    total = sum(len(s["entries"]) for s in sections)  # type: ignore[arg-type]
    print(f"Rendered {len(sections)} sections ({total} sources) from {src} -> {dst}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
