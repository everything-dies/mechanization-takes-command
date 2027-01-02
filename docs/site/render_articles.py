#!/usr/bin/env python3
"""Render docs/site/articles.json into a standalone HTML index matching docs/site/index.html."""

from __future__ import annotations

import json
import sys
import html
from pathlib import Path

REPO_URL = "https://github.com/everything-dies/mechanization-takes-command"
SITE_URL = "https://mtc.everything-dies.org"
LATEST_VERSION = "v0.20.0"

def build_html(articles: list[dict[str, str]]) -> str:
    if not articles:
        return ""
    
    # Extract topics
    topics = []
    for a in articles:
        if a["topic"] not in topics:
            topics.append(a["topic"])
    
    filter_html = '      <li><a href="#" class="filter-btn" data-topic="all" aria-current="location"><span>*</span>All</a></li>\n'
    for idx, t in enumerate(topics):
        filter_html += f'      <li><a href="#" class="filter-btn" data-topic="{html.escape(t)}"><span>0{idx+1}</span>{html.escape(t)}</a></li>\n'
    
    latest = articles[0]
    archive = articles[1:]
    
    latest_html = f"""
    <section class="band featured-article" data-topic="{html.escape(latest['topic'])}">
      <div class="sec-head">
        <div class="sec-kicker">Latest Essay / {html.escape(latest['date'])}</div>
        <h2><a href="./{latest['slug']}/">{html.escape(latest['title'])}</a></h2>
      </div>
      <div class="featured-body">
        <p class="lede">{html.escape(latest['hook'])}</p>
        <div class="kpi-strip" aria-label="Key empirical findings">
          <div class="kpi accent">
            <strong>{html.escape(latest['receipt'])}</strong>
            <span>{html.escape(latest['topic'])}</span>
          </div>
        </div>
        <a class="btn primary" href="./{latest['slug']}/">Read Essay →</a>
      </div>
    </section>
"""

    archive_blocks = []
    for a in archive:
        archive_blocks.append(f"""
        <article class="archive-card" data-topic="{html.escape(a['topic'])}">
          <div class="card-num">{a['number']}</div>
          <div class="card-content">
            <div class="card-meta">
              <span class="tag">{html.escape(a['topic'])}</span> &middot; {html.escape(a['date'])} &middot; {a['read_time']} read
            </div>
            <h3><a href="./{a['slug']}/">{html.escape(a['title'])}</a></h3>
            <p>{html.escape(a['hook'])}</p>
            <div class="kpi-small">{html.escape(a['receipt'])}</div>
          </div>
        </article>
""")
        
    archive_html = "\n".join(archive_blocks)
    
    if archive_blocks:
        archive_section = f"""
    <section class="band alt" id="archive">
      <div class="sec-head">
        <div class="sec-kicker">Archive</div>
        <h2>Previous Essays</h2>
      </div>
      <div class="archive-list">
{archive_html}
      </div>
    </section>
"""
    else:
        archive_section = ""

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
<title>Field Notes &amp; Technical Essays — Mechanization Takes Command (mtc)</title>
<meta name="description" content="Technical essays on backend scaling, formal verification, and LLM harness architecture for Mechanization Takes Command (mtc).">
<link rel="canonical" href="{SITE_URL}/articles/">
<meta property="og:type" content="website">
<meta property="og:title" content="Field Notes &amp; Technical Essays — Mechanization Takes Command (mtc)">
<meta property="og:description" content="Technical essays on backend scaling, formal verification, and LLM harness architecture.">
<meta property="og:url" content="{SITE_URL}/articles/">
<meta property="og:site_name" content="mtc.everything-dies.org">
<meta property="og:image" content="{SITE_URL}/og.png">
<meta property="og:image:width" content="1200">
<meta property="og:image:height" content="630">
<meta name="twitter:card" content="summary_large_image">
<style>
:root {{
  color-scheme: light dark;
  &:has(> head > meta[name="color-scheme"][content="dark"]) {{ color-scheme: dark; }}
  &:has(> head > meta[name="color-scheme"][content="light"]) {{ color-scheme: light; }}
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
button {{ font: inherit; color: inherit; border: none; background: transparent; cursor: pointer; }}
:focus-visible {{ outline: 2.5px solid var(--signal); outline-offset: 2px; }}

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
.brand-mark {{ display: inline-block; width: 10px; height: 10px; background: var(--accent); }}
.brand-tag {{ font-weight: 500; font-size: 13px; color: var(--muted); border-left: 1px solid var(--line); padding-left: 14px; margin-left: 4px; }}
.top-actions {{ display: flex; align-items: stretch; overflow-x: auto; }}
.top-actions > * {{ display: flex; align-items: center; padding: 0 15px; border-left: 1px solid var(--rule); }}
.top-link {{ font: 500 13px var(--mono); color: var(--ink); text-decoration: none; white-space: nowrap; }}
.top-link:hover, .top-link[aria-current="page"] {{ color: var(--accent); background: var(--surface); }}
.theme-btn {{ font: 600 12px var(--mono); text-transform: uppercase; letter-spacing: 0.05em; padding: 0 20px; }}
.theme-btn:hover {{ background: var(--surface); }}
.label-dark, .label-light {{ display: none; align-items: center; gap: 6px; }}
:root[color-scheme="light"] .label-dark {{ display: flex; }}
:root[color-scheme="dark"] .label-light {{ display: flex; }}

.shell {{
  max-width: 1440px;
  margin: 0 auto;
  display: flex;
  align-items: flex-start;
}}
.rail {{
  position: sticky;
  top: 52px;
  flex: 0 0 240px;
  height: calc(100vh - 52px);
  overflow-y: auto;
  padding: 40px 20px 40px 28px;
  border-right: 1px solid var(--rule);
  display: flex;
  flex-direction: column;
}}
.rail-title {{ font: 600 12px var(--mono); color: var(--muted); text-transform: uppercase; letter-spacing: 0.05em; margin: 0 0 16px 0; }}
.rail ol {{ list-style: none; margin: 0 0 40px 0; padding: 0; display: flex; flex-direction: column; gap: 4px; }}
.rail a {{
  display: flex;
  align-items: center;
  gap: 12px;
  padding: 6px 10px;
  margin: 0 -10px;
  border-radius: 6px;
  color: var(--muted);
  text-decoration: none;
  font: 500 14px var(--body);
  transition: all 0.15s ease;
}}
.rail a span {{ font-size: 11.5px; opacity: 0.72; font-family: var(--mono); }}
.rail a:hover {{ color: var(--ink); background: var(--surface); }}
.rail a[aria-current="location"] {{ color: var(--accent); background: var(--accent-soft); font-weight: 600; }}

.doc {{
  flex: 1;
  min-width: 0;
  padding: 50px 60px 100px;
  max-width: 900px;
}}
.hero {{ margin-bottom: 60px; }}
.kicker {{ font: 600 12px var(--mono); color: var(--accent); text-transform: uppercase; letter-spacing: 0.05em; margin-bottom: 12px; }}
h1 {{ font-size: 42px; line-height: 1.1; margin: 0 0 20px 0; letter-spacing: -0.02em; color: var(--ink); }}
.hero-intro {{ font-size: 20px; line-height: 1.5; color: var(--muted); margin: 0; max-width: 700px; }}

.band {{ margin-bottom: 60px; padding-top: 40px; border-top: 1px solid var(--rule); }}
.band.alt {{ background: var(--surface); padding: 40px; border-radius: 8px; border: 1px solid var(--line); }}

.sec-head {{ margin-bottom: 30px; }}
.sec-kicker {{ font: 600 12px var(--mono); color: var(--muted); text-transform: uppercase; letter-spacing: 0.05em; margin-bottom: 8px; }}
.sec-head h2 {{ font-size: 28px; line-height: 1.2; margin: 0; letter-spacing: -0.01em; }}
.sec-head h2 a {{ color: inherit; text-decoration: none; }}
.sec-head h2 a:hover {{ color: var(--accent); }}

.lede {{ font-size: 18px; line-height: 1.6; color: var(--ink); margin: 0 0 24px 0; }}
.kpi-strip {{ display: flex; gap: 1px; background: var(--line); border: 1px solid var(--line); border-radius: 6px; overflow: hidden; margin-bottom: 24px; }}
.kpi {{ flex: 1; background: var(--paper); padding: 16px 20px; display: flex; flex-direction: column; }}
.kpi.accent {{ background: var(--accent-soft); }}
.kpi strong {{ font-size: 24px; font-weight: 700; line-height: 1.1; margin-bottom: 4px; display: block; }}
.kpi span {{ font-size: 13px; color: var(--muted); font-weight: 500; }}

.btn {{ display: inline-flex; align-items: center; justify-content: center; gap: 8px; min-block-size: 40px; padding: 9px 16px; font: 600 13px var(--mono); text-decoration: none; border: 1px solid var(--rule); background: var(--paper); color: var(--ink); border-radius: 4px; }}
.btn.primary {{ background: var(--accent); border-color: var(--accent); color: light-dark(#ffffff, #081217); }}
.btn:hover {{ border-color: var(--accent); color: var(--accent); }}
.btn.primary:hover {{ filter: brightness(1.08); color: light-dark(#ffffff, #081217); }}

.archive-list {{ display: flex; flex-direction: column; gap: 20px; }}
.archive-card {{ display: flex; gap: 24px; background: var(--paper); padding: 24px; border: 1px solid var(--line); border-radius: 6px; }}
.card-num {{ font: 600 24px var(--mono); color: var(--muted); opacity: 0.5; padding-top: 4px; }}
.card-content {{ flex: 1; }}
.card-meta {{ font: 500 12px var(--mono); color: var(--muted); margin-bottom: 8px; text-transform: uppercase; letter-spacing: 0.05em; }}
.card-meta .tag {{ color: var(--accent); }}
.archive-card h3 {{ margin: 0 0 12px 0; font-size: 20px; line-height: 1.3; }}
.archive-card h3 a {{ color: var(--ink); text-decoration: none; }}
.archive-card h3 a:hover {{ color: var(--accent); }}
.archive-card p {{ margin: 0 0 16px 0; font-size: 15px; color: var(--muted); line-height: 1.5; }}
.kpi-small {{ display: inline-block; padding: 4px 8px; background: var(--surface); border: 1px solid var(--line); border-radius: 4px; font: 600 12px var(--mono); color: var(--ink); }}

@media (max-width: 900px) {{
  .shell {{ flex-direction: column; }}
  .rail {{ position: static; width: 100%; height: auto; border-right: none; border-bottom: 1px solid var(--rule); padding: 30px 20px; }}
  .doc {{ padding: 40px 20px; }}
  .archive-card {{ flex-direction: column; gap: 12px; }}
}}

.hidden {{ display: none !important; }}
</style>
</head>
<body>

<header class="topbar">
  <div class="topbar-inner">
    <a class="brand" href="../">
      <span class="brand-mark" aria-hidden="true"></span>
      MTC / ARTICLES
      <span class="brand-tag">Technical Essays</span>
    </a>
    <nav class="top-actions" aria-label="Primary">
      <a class="top-link" href="../">Architecture Guide</a>
      <a class="top-link" href="./" aria-current="page">Articles</a>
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
  <aside class="rail" aria-label="Topics">
    <p class="rail-title">Filter by Topic</p>
    <nav aria-label="Jump to topic">
      <ol id="topic-filters">
{filter_html}
      </ol>
    </nav>

    <p class="rail-title" style="margin-top: 20px;">Living Ledgers</p>
    <nav aria-label="Ledgers">
      <ol>
        <li><a href="../prior-art/"><span>&rarr;</span>Prior Art &amp; Credits</a></li>
        <li><a href="../changelog/"><span>&rarr;</span>Changelog</a></li>
      </ol>
    </nav>
  </aside>

  <main id="main" class="doc">
    <section class="hero">
      <div class="kicker">Field Notes &amp; Essays</div>
      <h1>Technical essays on mechanics &amp; scaling.</h1>
      <p class="hero-intro">Zero-fluff technical deep dives exploring the rationale, formal verification, and empirical telemetry behind the Mechanization Takes Command architecture.</p>
    </section>

    <div id="articles-container">
{latest_html}
{archive_section}
    </div>

    <footer class="site-footer" style="margin-top: 80px; padding-top: 30px; border-top: 1px solid var(--rule); display: flex; justify-content: space-between; font: 13px var(--mono); color: var(--muted);">
      <span>Mechanization Takes Command (<code>mtc@{LATEST_VERSION}</code>)</span>
      <span>Apache-2.0</span>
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
    const apply = (val) => {{ meta.content = (val === 'light' || val === 'dark') ? val : 'light dark'; }};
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
    window.addEventListener('storage', (e) => {{ if (e.key === key) apply(e.newValue); }});
  }}

  // Topic filtering
  const filters = document.querySelectorAll('.filter-btn');
  const items = document.querySelectorAll('[data-topic]');
  
  filters.forEach(btn => {{
    btn.addEventListener('click', (e) => {{
      e.preventDefault();
      const topic = btn.getAttribute('data-topic');
      
      filters.forEach(f => f.removeAttribute('aria-current'));
      btn.setAttribute('aria-current', 'location');
      
      items.forEach(item => {{
        if (topic === 'all' || item.getAttribute('data-topic') === topic) {{
          item.classList.remove('hidden');
        }} else {{
          item.classList.add('hidden');
        }}
      }});
    }});
  }});
}})();
</script>
</body>
</html>
"""

def main(argv: list[str]) -> int:
    if len(argv) != 3:
        print(f"usage: {argv[0]} <input-articles.json> <output-index.html>", file=sys.stderr)
        return 2
    src = Path(argv[1])
    dst = Path(argv[2])
    
    with src.open("r", encoding="utf-8") as f:
        articles = json.load(f)
        
    dst.parent.mkdir(parents=True, exist_ok=True)
    dst.write_text(build_html(articles), encoding="utf-8")
    print(f"Rendered {len(articles)} articles from {src} -> {dst}")
    return 0

if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
