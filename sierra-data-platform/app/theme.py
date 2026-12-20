"""Look and feel of the app: colours, typography, motion and the page header.

Presentation only. Nothing in this file reads, computes or changes a figure: it injects CSS and
draws decorative HTML (page header, pipeline strip, icons). The numbers on every page come from
the same queries as before.
"""
from html import escape

import streamlit as st

# ---- palette (same family as the defence slides) -------------------------------------------------
BG, PAPER = "#121110", "#f3efe7"
INK, MUTED = "#f1ece4", "#a8a196"
RED, GREEN, AMBER, BLUE, VIOLET, TEAL = "#ef4a36", "#9ccc65", "#f2a93b", "#5d9cf5", "#c77dff", "#3cc8b4"

# chart colours used by the pages (kept as the four names the code already used)
CHART_BLUE, CHART_ORANGE, CHART_GREY, CHART_INK2 = BLUE, RED, "#6f6a63", "#c9c2b6"
CHART_GOOD, CHART_CRIT, CHART_WARN, CHART_EMPTY = GREEN, RED, AMBER, "#2b2825"

# ---- pages ----------------------------------------------------------------------------------------
# icon, accent, the pipeline stages the page is about, and one line on the question it answers
STAGES = [("sources", "Sources", "POS · invoices · waste"), ("contract", "Contract", "check at the door"),
          ("spark", "Spark", "raw → clean → curated"), ("delta", "Delta Lake", "every load a commit"),
          ("duckdb", "DuckDB", "star schema"), ("report", "07:00 report", "what managers read")]

PAGE_INFO = {
    "Daily report (venue manager)": ("today", AMBER, ["duckdb", "report"],
        "What a venue manager reads at 07:00: yesterday's figures, what looks wrong, and which ingredients are behind it."),
    "Data quality (controlling)": ("fact_check", AMBER, ["contract", "duckdb"],
        "Which files arrived on time, which were held back, and whether the waste records can be trusted."),
    "Evaluation: daily vs monthly": ("compare_arrows", AMBER, ["duckdb", "report"],
        "The same incidents seen by two systems: how long until a manager is told."),
    "Time machine (Delta Lake)": ("history", BLUE, ["delta"],
        "Every hourly load is a commit. Move the slider to see the table exactly as the 07:00 report saw it."),
    "Where does this number come from?": ("account_tree", BLUE, ["sources", "contract", "spark", "delta", "duckdb", "report"],
        "Pick a figure and follow it back to the files, versions and invoices it was built from."),
    "Data contracts": ("verified_user", VIOLET, ["sources", "contract"],
        "A file that does not match the agreed format is held at the door instead of being loaded wrong."),
    "Live stream (Kappa)": ("stream", TEAL, ["sources", "spark"],
        "One Friday replayed as a stream: what a short watermark drops, and how replaying the log gets it back."),
    "Chaos test (Spark)": ("bolt", RED, ["spark"],
        "We kill Spark tasks on purpose, before and after the shuffle, and check that the totals do not move."),
    "Distributed lab (shards, replicas, CAP)": ("hub", TEAL, ["delta", "duckdb"],
        "Where the data lives, how copies fall behind, and what to answer when the network splits."),
    "Fraud graph": ("share", RED, ["duckdb"],
        "Waste records as a graph: who records what, and whose pattern does not fit."),
    "Scale test": ("speed", BLUE, ["spark", "duckdb"],
        "The same job on pandas, DuckDB and Spark as the data grows: why this is a Big Data problem."),
    "Governance & security": ("shield_lock", VIOLET, ["duckdb", "report"],
        "One table, different roles: what each person may see, and a log of who looked."),
    "Search index": ("search", TEAL, ["duckdb"],
        "Search helps people find invoices and incidents; the report still reads the warehouse."),
    "Prep plan (forecast)": ("restaurant", GREEN, ["duckdb", "report"],
        "From the report to a decision: tomorrow's prep list, tested on a month the model never saw."),
    "Cost & retention": ("savings", GREEN, ["delta", "duckdb"],
        "What it costs to keep the data for the legal retention period, and where the money really goes."),
}


def nav_label(page, number):
    icon = PAGE_INFO[page][0]
    return f":material/{icon}: {page}"


def page_key(page):
    return "pg_" + "".join(c if c.isalnum() else "_" for c in page.lower()).strip("_")


# ---- page header ----------------------------------------------------------------------------------
def _pipeline(active, accent, reverse=False):
    cells = []
    for i, (sid, name, sub) in enumerate(STAGES):
        on = sid in active
        if i:
            lit = STAGES[i - 1][0] in active and on
            cells.append(f'<div class="sx-link{" lit" if lit else ""}{" rev" if reverse else ""}"><i></i><i></i><i></i></div>')
        cells.append(f'<div class="sx-stage{" on" if on else ""}" style="--d:{i * 90}ms">'
                     f'<b>{escape(name)}</b><small>{escape(sub)}</small></div>')
    return f'<div class="sx-pipe" style="--acc:{accent}">{"".join(cells)}</div>'


def hero(page, section, number, total, title=None, course=None):
    """Big page header: section and step, title, the question the page answers, and the pipeline strip."""
    icon, accent, active, line = PAGE_INFO[page]
    title = title or page
    course_html = f'<div class="sx-course"><span>Course link</span>{escape(course)}</div>' if course else ""
    st.markdown(f"""
<div class="sx-hero" style="--acc:{accent}">
  <div class="sx-glow"></div>
  <div class="sx-hero-top"><div>
  <div class="sx-eyebrow"><span class="sx-pulse"></span>{escape(section)}<em>{number:02d} / {total:02d}</em></div>
  <h1 class="sx-title"><span class="material-symbols-rounded sx-icon">{icon}</span>{escape(title)}</h1>
  <p class="sx-line">{escape(line)}</p>
  {course_html}
  </div>{ART.get(page, "")}</div>
  {_pipeline(active, accent, reverse=page == "Where does this number come from?")}
</div>""", unsafe_allow_html=True)


def section_title(text, icon=None):
    """Replacement for st.markdown('#### ...'): same words, with a small animated marker."""
    ic = f'<span class="material-symbols-rounded">{icon}</span>' if icon else '<span class="sx-tick"></span>'
    st.markdown(f'<div class="sx-h4">{ic}<span>{escape(text)}</span></div>', unsafe_allow_html=True)


def brand():
    st.sidebar.markdown("""
<div class="sx-brand">
  <svg viewBox="0 0 48 48" class="sx-sun" aria-hidden="true">
    <circle cx="24" cy="24" r="21" class="sx-ring"/>
    <line x1="24" y1="24" x2="24" y2="11" class="sx-hand-m"/>
    <line x1="24" y1="24" x2="24" y2="16" class="sx-hand-h"/>
    <circle cx="24" cy="24" r="2.6" fill="#ef4a36"/>
  </svg>
  <div><b>Grupo Hostelero Sierra</b><span>The 07:00 report · data platform</span></div>
</div>""", unsafe_allow_html=True)


def sidebar_heading(text):
    st.sidebar.markdown(f'<div class="sx-side-h">{escape(text)}</div>', unsafe_allow_html=True)


# ---- CSS -----------------------------------------------------------------------------------------
CSS = """
<style>
@font-face { font-family: 'Libre Franklin'; font-style: normal; font-weight: 300 900; font-display: swap;
  src: url('app/static/LibreFranklin.woff2') format('woff2'); }
@font-face { font-family: 'Libre Franklin'; font-style: italic; font-weight: 300 900; font-display: swap;
  src: url('app/static/LibreFranklin-Italic.woff2') format('woff2'); }

:root { --bg:#121110; --bg2:#191715; --card:#1d1b18; --card2:#24211e; --line:rgba(241,236,228,.09);
  --ink:#f1ece4; --muted:#a8a196; --red:#ef4a36; --green:#9ccc65; --amber:#f2a93b; --blue:#5d9cf5;
  --violet:#c77dff; --teal:#3cc8b4; --ease:cubic-bezier(.2,.8,.2,1); }

html, body, .stApp, [data-testid="stSidebar"], [data-testid="stMarkdownContainer"], .stApp button, .stApp input,
[data-testid="stMetric"], [data-baseweb] { font-family: 'Libre Franklin', system-ui, -apple-system, sans-serif; }
.stApp { background:
  radial-gradient(1200px 600px at 85% -10%, rgba(239,74,54,.07), transparent 60%),
  radial-gradient(900px 500px at -10% 110%, rgba(93,156,245,.06), transparent 60%), var(--bg); }
.stApp::before { content:""; position:fixed; inset:0; pointer-events:none; z-index:0; opacity:.5;
  background-image: linear-gradient(var(--line) 1px, transparent 1px), linear-gradient(90deg, var(--line) 1px, transparent 1px);
  background-size: 56px 56px; mask-image: radial-gradient(ellipse at 50% 0%, #000 10%, transparent 70%);
  -webkit-mask-image: radial-gradient(ellipse at 50% 0%, #000 10%, transparent 70%); }
[data-testid="stHeader"] { background: transparent; }
[data-testid="stMainBlockContainer"], .block-container { padding-top: 2.2rem; max-width: 1320px; }
.stApp [data-testid="stCaptionContainer"] { color: var(--muted); }
h1, h2, h3, h4 { letter-spacing: -.01em; }
.material-symbols-rounded { font-family: 'Material Symbols Rounded'; font-weight: normal; font-style: normal;
  line-height: 1; letter-spacing: normal; text-transform: none; white-space: nowrap; direction: ltr;
  -webkit-font-feature-settings: 'liga'; font-feature-settings: 'liga'; -webkit-font-smoothing: antialiased; }

/* ---------- motion: everything on a page arrives in order ---------- */
@keyframes sx-rise { from { opacity: 0; transform: translateY(14px); filter: blur(4px); } to { opacity: 1; transform: none; filter: none; } }
@keyframes sx-wipe { from { clip-path: inset(0 100% 0 0); } to { clip-path: inset(0 0 0 0); } }
@keyframes sx-fade { from { opacity: 0; } to { opacity: 1; } }
@keyframes sx-flow { from { left: -12%; } to { left: 112%; } }
@keyframes sx-flow-rev { from { left: 112%; } to { left: -12%; } }
@keyframes sx-pulse { 0% { box-shadow: 0 0 0 0 color-mix(in srgb, var(--acc) 70%, transparent); }
  70% { box-shadow: 0 0 0 10px transparent; } 100% { box-shadow: 0 0 0 0 transparent; } }
@keyframes sx-breathe { 0%,100% { opacity: .55; } 50% { opacity: 1; } }
@keyframes sx-spin { to { transform: rotate(360deg); } }
@keyframes sx-glow { 0%,100% { transform: translate(0,0) scale(1); } 50% { transform: translate(40px,-10px) scale(1.15); } }
@keyframes sx-slide { from { opacity: 0; transform: translateX(-18px); } to { opacity: 1; transform: none; } }
@keyframes sx-ring { from { stroke-dashoffset: 132; } to { stroke-dashoffset: 0; } }

[data-testid="stMain"] [data-testid="stVerticalBlock"] > [data-testid="stElementContainer"],
[data-testid="stMain"] [data-testid="stVerticalBlock"] > [data-testid="stHorizontalBlock"],
[data-testid="stMain"] [data-testid="stVerticalBlock"] > [data-testid="stExpander"],
[data-testid="stMain"] [data-testid="stVerticalBlock"] > [data-testid="stLayoutWrapper"] {
  animation: sx-rise .7s var(--ease) both; }
[data-testid="stMain"] [data-testid="stVerticalBlock"] > :nth-child(2) { animation-delay: .06s; }
[data-testid="stMain"] [data-testid="stVerticalBlock"] > :nth-child(3) { animation-delay: .12s; }
[data-testid="stMain"] [data-testid="stVerticalBlock"] > :nth-child(4) { animation-delay: .18s; }
[data-testid="stMain"] [data-testid="stVerticalBlock"] > :nth-child(5) { animation-delay: .24s; }
[data-testid="stMain"] [data-testid="stVerticalBlock"] > :nth-child(6) { animation-delay: .30s; }
[data-testid="stMain"] [data-testid="stVerticalBlock"] > :nth-child(7) { animation-delay: .36s; }
[data-testid="stMain"] [data-testid="stVerticalBlock"] > :nth-child(8) { animation-delay: .42s; }
[data-testid="stMain"] [data-testid="stVerticalBlock"] > :nth-child(n+9) { animation-delay: .48s; }

/* ---------- page header ---------- */
.sx-hero { position: relative; overflow: hidden; border: 1px solid var(--line); border-radius: 22px;
  padding: 26px 30px 22px; margin: 0 0 6px; isolation: isolate;
  background: linear-gradient(135deg, color-mix(in srgb, var(--acc) 13%, #1a1816) 0%, #171513 55%, #141210 100%); }
.sx-hero::after { content:""; position:absolute; left:0; top:0; bottom:0; width:4px; background: var(--acc);
  transform-origin: top; animation: sx-grow 1s var(--ease) both; }
@keyframes sx-grow { from { transform: scaleY(0); } to { transform: scaleY(1); } }
.sx-glow { position:absolute; right:-80px; top:-120px; width:420px; height:320px; border-radius:50%; z-index:-1;
  background: radial-gradient(closest-side, color-mix(in srgb, var(--acc) 30%, transparent), transparent);
  filter: blur(10px); animation: sx-glow 9s ease-in-out infinite; }
.sx-eyebrow { display:flex; align-items:center; gap:10px; font-size:.74rem; letter-spacing:.16em; text-transform:uppercase;
  color: var(--muted); font-weight:600; animation: sx-slide .6s var(--ease) both; }
.sx-eyebrow em { font-style: normal; color: var(--acc); letter-spacing:.08em; }
.sx-pulse { width:8px; height:8px; border-radius:50%; background: var(--acc); animation: sx-pulse 2.2s infinite; }
.stApp .sx-title { font-size: 2.35rem !important; line-height: 1.08 !important; font-weight: 800 !important; margin: 10px 0 6px !important;
  padding: 0 !important; color: var(--ink) !important; display:flex; align-items:center; gap:14px;
  animation: sx-rise .8s .05s var(--ease) both; }
.sx-icon { font-size: 2rem; line-height: 1; display: inline-flex; align-items: center; justify-content: center; color: var(--acc); background: color-mix(in srgb, var(--acc) 14%, transparent);
  border-radius: 14px; padding: 8px; }
.sx-line { color: #d2cbc0; font-size: 1.05rem; max-width: 980px; text-wrap: pretty; margin: 0 0 14px !important;
  animation: sx-rise .8s .15s var(--ease) both; }
.sx-course { display:inline-flex; gap:10px; align-items:center; font-size:.8rem; color: var(--muted);
  border:1px solid var(--line); border-radius: 999px; padding: 4px 12px 4px 4px; margin-bottom: 16px;
  animation: sx-fade 1s .3s both; }
.sx-course span { background: color-mix(in srgb, var(--acc) 18%, transparent); color: var(--acc); border-radius:999px;
  padding: 2px 9px; font-weight:700; letter-spacing:.04em; white-space: nowrap; flex: 0 0 auto; }

/* pipeline strip: the data journey, with this page's stages lit */
.sx-pipe { display:flex; align-items:stretch; gap:0; margin-top: 4px; }
.sx-stage { flex: 1 1 0; min-width: 0; border:1px solid var(--line); border-radius: 12px; padding: 8px 11px;
  background: rgba(255,255,255,.02); color: #8f887e; transition: all .3s; animation: sx-rise .6s var(--ease) both;
  animation-delay: calc(var(--d) + .25s); }
.sx-stage b { display:block; font-size:.82rem; font-weight:700; white-space:nowrap; overflow:hidden; text-overflow:ellipsis; }
.sx-stage small { display:block; font-size:.68rem; opacity:.8; line-height: 1.25; }
.sx-stage.on { color: var(--ink); border-color: color-mix(in srgb, var(--acc) 65%, transparent);
  background: color-mix(in srgb, var(--acc) 14%, transparent);
  box-shadow: 0 0 0 1px color-mix(in srgb, var(--acc) 25%, transparent), 0 8px 28px -10px var(--acc); }
.sx-stage.on b { color: var(--acc); }
.sx-link { position: relative; flex: 0 0 22px; align-self: center; height: 2px; background: rgba(241,236,228,.12); overflow: hidden; }
.sx-link i { position:absolute; top:-2px; width:6px; height:6px; border-radius:50%; background: #8f887e;
  animation: sx-flow 1.8s linear infinite; }
.sx-link i:nth-child(2) { animation-delay: .6s; } .sx-link i:nth-child(3) { animation-delay: 1.2s; }
.sx-link.lit { background: color-mix(in srgb, var(--acc) 45%, transparent); }
.sx-link.lit i { background: var(--acc); box-shadow: 0 0 8px var(--acc); }
.sx-link.rev i { animation-name: sx-flow-rev; }

/* section titles inside a page */
.sx-h4 { display:flex; align-items:center; gap:10px; font-size:1.18rem; font-weight:700; color: var(--ink);
  margin: 18px 0 2px; }
.sx-h4 .material-symbols-rounded { color: var(--amber); font-size: 1.3rem; }
.sx-tick { width: 18px; height: 3px; border-radius: 3px; background: linear-gradient(90deg, var(--red), var(--amber));
  animation: sx-grow-x .8s var(--ease) both; transform-origin: left; }
@keyframes sx-grow-x { from { transform: scaleX(0); } to { transform: scaleX(1); } }
[data-testid="stMain"] h2, [data-testid="stMain"] h3 { font-weight: 750; }
[data-testid="stMain"] h3::before { content:""; display:inline-block; width:16px; height:3px; border-radius:3px; margin-right:10px;
  vertical-align: middle; background: linear-gradient(90deg, var(--red), var(--amber)); }

/* ---------- metric cards ---------- */
[data-testid="stMetric"] { position: relative; overflow: hidden; border: 1px solid var(--line); border-radius: 18px;
  padding: 16px 18px 14px; background: linear-gradient(160deg, #211e1b, #181614);
  transition: transform .35s var(--ease), border-color .35s, box-shadow .35s; }
[data-testid="stMetric"]::before { content:""; position:absolute; left:0; right:0; top:0; height:3px;
  background: linear-gradient(90deg, var(--red), var(--amber), var(--green)); background-size: 200% 100%;
  animation: sx-grow-x 1s var(--ease) both, sx-shift 6s linear infinite; transform-origin: left; }
@keyframes sx-shift { from { background-position: 0 0; } to { background-position: 200% 0; } }
[data-testid="stMetric"]:hover { transform: translateY(-3px); border-color: rgba(241,236,228,.22);
  box-shadow: 0 18px 40px -22px rgba(0,0,0,.9); }
[data-testid="stMetricLabel"] { color: var(--muted) !important; font-size: .8rem; letter-spacing: .02em; }
[data-testid="stMetricLabel"] p { font-size: .84rem !important; }
[data-testid="stMetric"] { container-type: inline-size; }
[data-testid="stMetricValue"] p { font-size: inherit !important; font-weight: inherit; }
[data-testid="stMetricValue"] { font-weight: 800; font-size: clamp(1.45rem, 13.5cqw, 2.3rem) !important; line-height: 1.15; letter-spacing: -.02em;
  font-variant-numeric: tabular-nums; color: var(--ink);
  animation: sx-count .9s var(--ease) both; }
[data-testid="stMetric"] [data-testid="stMarkdownContainer"], [data-testid="stMetric"] p, [data-testid="stMetricDelta"] div {
  white-space: normal !important; overflow: visible !important; text-overflow: clip !important; overflow-wrap: anywhere; }
@keyframes sx-count { 0% { opacity: 0; transform: translateY(60%); filter: blur(6px); } 100% { opacity: 1; transform: none; filter: none; } }
[data-testid="stHorizontalBlock"] > [data-testid="stColumn"]:nth-child(2) [data-testid="stMetricValue"] { animation-delay: .12s; }
[data-testid="stHorizontalBlock"] > [data-testid="stColumn"]:nth-child(3) [data-testid="stMetricValue"] { animation-delay: .24s; }
[data-testid="stHorizontalBlock"] > [data-testid="stColumn"]:nth-child(4) [data-testid="stMetricValue"] { animation-delay: .36s; }
[data-testid="stMetricDelta"] { font-weight: 600; border-radius: 999px; padding: 2px 10px 2px 6px; width: fit-content;
  background: rgba(255,255,255,.05); animation: sx-fade .8s .5s both; }

/* ---------- alerts ---------- */
[data-testid="stAlert"] { animation: sx-slide .6s var(--ease) both; }
[data-testid="stAlertContainer"] { border-radius: 14px; border: 1px solid var(--line); backdrop-filter: blur(4px); }

/* ---------- charts, tables, diagrams ---------- */
[data-testid="stVegaLiteChart"], [data-testid="stArrowVegaLiteChart"] {
  border: 1px solid var(--line); border-radius: 18px; padding: 14px 0 4px; background: rgba(255,255,255,.015); box-sizing: border-box; }
[data-testid="stVegaLiteChart"] canvas, [data-testid="stVegaLiteChart"] svg,
[data-testid="stArrowVegaLiteChart"] canvas, [data-testid="stArrowVegaLiteChart"] svg { animation: sx-wipe 1.3s .2s var(--ease) both; }
[data-testid="stDataFrame"] { border: 1px solid var(--line); border-radius: 14px; overflow: hidden; }
[data-testid="stGraphVizChart"] { background: #f3efe7; border-radius: 18px; padding: 18px; position: relative;
  box-shadow: 0 30px 60px -40px rgba(0,0,0,.9); }
[data-testid="stGraphVizChart"] svg { animation: sx-wipe 1.4s .2s var(--ease) both; }
[data-testid="stExpander"] details { border-radius: 14px; border-color: var(--line); background: rgba(255,255,255,.015); }
[data-testid="stCode"] pre, .stCode pre { border-radius: 12px; border: 1px solid var(--line); }
[data-testid="stLatex"] { color: var(--ink); }

/* ---------- sidebar ---------- */
[data-testid="stSidebar"] { background: linear-gradient(180deg, #171513, #121110); border-right: 1px solid var(--line); }
section[data-testid="stSidebar"][data-collapsed="false"], section[data-testid="stSidebar"][aria-expanded="true"] {
  min-width: 340px !important; width: 340px !important; }
[data-testid="stSidebar"] [role="radiogroup"] p { display: flex; align-items: center; gap: 2px; }
[data-testid="stSidebar"] [role="radiogroup"][aria-orientation="horizontal"] p { white-space: nowrap; font-size: .86rem; }
[data-testid="stSidebar"] [data-testid="stSidebarUserContent"] { padding-top: 1rem; }
.sx-brand { display:flex; align-items:center; gap:12px; padding: 4px 2px 14px; margin-bottom: 8px; border-bottom: 1px solid var(--line); }
.sx-brand b { display:block; font-size: 1.02rem; color: var(--ink); line-height: 1.15; }
.sx-brand span { font-size: .74rem; color: var(--muted); letter-spacing: .04em; }
.sx-sun { width: 44px; height: 44px; flex: 0 0 44px; }
.sx-ring { fill: rgba(239,74,54,.08); stroke: #ef4a36; stroke-width: 2; stroke-dasharray: 132; animation: sx-ring 1.6s var(--ease) both; }
.sx-hand-m, .sx-hand-h { stroke: #f1ece4; stroke-width: 2.4; stroke-linecap: round; transform-origin: 24px 24px; }
.sx-hand-m { animation: sx-spin 1.4s var(--ease) both; }
.sx-hand-h { transform: rotate(210deg); animation: sx-hour 1.4s var(--ease) both; }
@keyframes sx-hour { from { transform: rotate(-150deg); } to { transform: rotate(210deg); } }
.sx-side-h { font-size: .68rem; letter-spacing: .18em; text-transform: uppercase; color: var(--muted); margin: 10px 0 4px; font-weight: 700; }

/* radio options become rows (works with the old and the new Streamlit radio markup) */
[data-testid="stSidebar"] [role="radiogroup"] { gap: 2px; }
[data-testid="stSidebar"] [role="radiogroup"] > div { width: 100%; }
[data-testid="stSidebar"] [role="radiogroup"][aria-orientation="horizontal"] > div { width: auto; flex: 1 1 0; }
[data-testid="stSidebar"] [data-testid="stRadioOption"],
[data-testid="stSidebar"] [role="radiogroup"] > label {
  position: relative; display: flex; border-radius: 10px; padding: 7px 10px !important; margin: 0; width: 100%;
  color: #c9c2b6; cursor: pointer; transition: background .25s, color .25s, transform .25s; }
[data-testid="stSidebar"] [data-testid="stRadioOption"] > div > div:first-child:not([data-testid]),
[data-testid="stSidebar"] [role="radiogroup"] > label > div:first-child:not([data-testid]):not(:has([data-testid])) { display: none; }
[data-testid="stSidebar"] [data-testid="stRadioOption"]:hover,
[data-testid="stSidebar"] [role="radiogroup"] > label:hover { background: rgba(241,236,228,.06); transform: translateX(2px); }
[data-testid="stSidebar"] [data-testid="stRadioOption"]:has(input:checked),
[data-testid="stSidebar"] [role="radiogroup"] > label:has(input:checked) {
  background: linear-gradient(90deg, rgba(239,74,54,.22), rgba(239,74,54,.04)); color: var(--ink); }
[data-testid="stSidebar"] [role="radiogroup"][aria-orientation="vertical"] [data-testid="stRadioOption"]:has(input:checked)::before,
[data-testid="stSidebar"] [role="radiogroup"]:not([aria-orientation="horizontal"]) > label:has(input:checked)::before {
  content:""; position:absolute; left:0; top:8px; bottom:8px; width:3px; border-radius:3px; background: var(--red);
  animation: sx-grow .4s var(--ease) both; }
[data-testid="stSidebar"] [role="radiogroup"] p { font-size: .9rem; line-height: 1.3; }
[data-testid="stSidebar"] [role="radiogroup"] label:has(input:checked) p { font-weight: 700; }
[data-testid="stSidebar"] [role="radiogroup"] p > span[role="img"] { color: #8f887e; margin-right: 6px; font-size: 1.1rem; }
[data-testid="stSidebar"] [role="radiogroup"] label:has(input:checked) p > span[role="img"] { color: var(--red); }

/* section switch as a segmented control */
[data-testid="stSidebar"] [role="radiogroup"][aria-orientation="horizontal"] {
  width: 100%; box-sizing: border-box; display: flex; flex-wrap: nowrap; gap: 4px; background: #0d0c0b; border: 1px solid var(--line); border-radius: 13px; padding: 4px; }
[data-testid="stSidebar"] [role="radiogroup"][aria-orientation="horizontal"] label { justify-content: center; }
[data-testid="stSidebar"] [role="radiogroup"][aria-orientation="horizontal"] label:has(input:checked) {
  background: linear-gradient(180deg, #ef4a36, #c9321f); color: #fff; box-shadow: 0 6px 18px -8px #ef4a36; transform: none; }
[data-testid="stSidebar"] [role="radiogroup"][aria-orientation="horizontal"] label:has(input:checked) p > span[role="img"] { color: #fff; }
[data-testid="stSidebar"] [data-testid="stCaptionContainer"] { margin-top: 10px; padding-top: 10px; border-top: 1px solid var(--line); }

/* top caption line */
.sx-top { display:flex; justify-content: space-between; align-items:center; gap: 12px; font-size: .78rem; color: var(--muted);
  letter-spacing: .04em; margin-bottom: 10px; animation: sx-fade 1s both; }
.sx-top .sx-live { display:inline-flex; align-items:center; gap:8px; }
.sx-top .sx-live i { width:7px; height:7px; border-radius:50%; background: var(--green); animation: sx-breathe 2s infinite; }

/* widgets */
[data-baseweb="select"] > div, [data-testid="stDateInput"] input, .stTextInput input { border-radius: 10px !important; }
[data-testid="stSlider"] [role="slider"] { box-shadow: 0 0 0 6px rgba(239,74,54,.18); transition: box-shadow .2s; }
[data-testid="stSlider"] [role="slider"]:hover { box-shadow: 0 0 0 10px rgba(239,74,54,.22); }

@media (prefers-reduced-motion: reduce) { *, *::before, *::after { animation: none !important; transition: none !important; } }
</style>
"""



# ---- one small animated drawing per page (decoration only, no data) -------------------------------
_A = 'class="sx-art" viewBox="0 0 240 150" aria-hidden="true"'
_G = [
    ''.join(f'<circle cx="{30 + i * 32}" cy="100" r="6" class="a-commit" style="--i:{i}"/>' for i in range(7)),
    ''.join(f'<circle cx="0" cy="{30 + (i * 23) % 90}" r="{4 + i % 3}" class="a-event" style="--i:{i}"/>' for i in range(9)),
    ''.join(f'<rect x="{18 + (i % 6) * 36}" y="{22 + (i // 6) * 36}" width="28" height="28" rx="6" class="a-task" style="--i:{i}"/>' for i in range(18)),
    ''.join(f'<line x1="60" y1="{25 + i * 25}" x2="180" y2="{25 + ((i * 2) % 5) * 25}" class="a-line"/>' for i in range(5)),
    ''.join(f'<circle cx="60" cy="{25 + i * 25}" r="8" class="a-node"/>' for i in range(5)),
    ''.join(f'<rect x="174" y="{19 + i * 25}" width="12" height="12" rx="3" class="a-card"/>' for i in range(5)),
    ''.join(f'<circle cx="{40 + i * 40}" cy="140" r="5" class="a-event2" style="--i:{i}"/>' for i in range(5)),
    ''.join(f'<rect x="20" y="{22 + i * 22}" width="{120 - (i * 17) % 50}" height="10" rx="5" class="a-dim"/>' for i in range(5)),
    ''.join(f'<rect x="{160 + i * 22}" y="40" width="16" height="70" rx="4" class="a-card a-shard" style="--i:{i}"/>' for i in range(3)),
    ''.join(f'<ellipse cx="{60 + (i // 4) * 60}" cy="{120 - (i % 4) * 12}" rx="22" ry="7" class="a-coin" style="--i:{i}"/>' for i in range(12)),
]
ART = {
    "Daily report (venue manager)": f"""<svg {_A}>
  <circle cx="70" cy="75" r="46" class="a-line"/><circle cx="70" cy="75" r="46" class="a-acc a-draw" style="--len:290"/>
  <line x1="70" y1="75" x2="70" y2="40" class="a-hand a-spin-m"/><line x1="70" y1="75" x2="70" y2="52" class="a-hand a-spin-h"/>
  <circle cx="70" cy="75" r="4" class="a-fill"/>
  <g class="a-paper"><rect x="140" y="30" width="78" height="96" rx="8" class="a-card"/>
  <rect x="152" y="44" width="40" height="6" rx="3" class="a-fill"/><rect x="152" y="60" width="54" height="4" rx="2" class="a-dim"/>
  <rect x="152" y="70" width="46" height="4" rx="2" class="a-dim"/><rect x="152" y="86" width="54" height="22" rx="5" class="a-alert"/></g></svg>""",
    "Data quality (controlling)": f"""<svg {_A}>
  <rect x="112" y="22" width="16" height="106" rx="5" class="a-gate"/>
  <g class="a-doc a-move1"><rect x="0" y="40" width="26" height="32" rx="4" class="a-card"/></g>
  <g class="a-doc a-move2"><rect x="0" y="82" width="26" height="32" rx="4" class="a-card a-bad"/></g>
  <g class="a-doc a-move3"><rect x="0" y="40" width="26" height="32" rx="4" class="a-card"/></g>
  <path d="M150 128 h70" class="a-line"/><path d="M150 128 h70" class="a-acc a-draw" style="--len:70"/></svg>""",
    "Evaluation: daily vs monthly": f"""<svg {_A}>
  <text x="10" y="48" class="a-t">daily</text><text x="10" y="102" class="a-t">monthly</text>
  <rect x="70" y="36" width="160" height="16" rx="8" class="a-dim"/><rect x="70" y="90" width="160" height="16" rx="8" class="a-dim"/>
  <rect x="70" y="36" width="26" height="16" rx="8" class="a-good a-grow"/>
  <rect x="70" y="90" width="160" height="16" rx="8" class="a-badf a-grow a-slow"/>
  <circle cx="96" cy="44" r="10" class="a-ping"/></svg>""",
    "Time machine (Delta Lake)": f"""<svg {_A}>
  <path d="M20 100 H220" class="a-line"/>
  {_G[0]}
  <g class="a-rewind"><path d="M120 30 a28 28 0 1 1 -24 14" class="a-acc" style="fill:none;stroke-width:4"/>
  <path d="M90 36 l6 10 l10 -6" class="a-acc" style="fill:none;stroke-width:4"/></g></svg>""",
    "Where does this number come from?": f"""<svg {_A}>
  <path d="M40 75 C90 75 90 30 140 30 M40 75 C90 75 90 75 140 75 M40 75 C90 75 90 120 140 120 M140 30 H200 M140 120 H200" class="a-line"/>
  <path d="M200 30 H140 C90 30 90 75 40 75" class="a-acc a-draw a-rev" style="--len:200"/>
  <circle cx="40" cy="75" r="10" class="a-fill a-pulse"/>
  <rect x="200" y="20" width="22" height="20" rx="4" class="a-card"/><rect x="200" y="110" width="22" height="20" rx="4" class="a-card"/>
  <rect x="130" y="66" width="20" height="18" rx="4" class="a-card"/></svg>""",
    "Data contracts": f"""<svg {_A}>
  <path d="M150 22 l38 14 v30 c0 26 -18 44 -38 52 c-20 -8 -38 -26 -38 -52 v-30z" class="a-shield"/>
  <path d="M134 70 l12 12 l22 -26" class="a-acc a-draw" style="--len:60;fill:none;stroke-width:5"/>
  <g class="a-bounce"><rect x="20" y="56" width="30" height="38" rx="5" class="a-card a-bad"/>
  <text x="26" y="80" class="a-t" style="font-size:11px">CSV</text></g></svg>""",
    "Live stream (Kappa)": f"""<svg {_A}>
  {_G[1]}
  <line x1="168" y1="18" x2="168" y2="132" class="a-wm"/><text x="174" y="28" class="a-t" style="font-size:10px">watermark</text></svg>""",
    "Chaos test (Spark)": f"""<svg {_A}>
  {_G[2]}</svg>""",
    "Distributed lab (shards, replicas, CAP)": f"""<svg {_A}>
  <line x1="60" y1="40" x2="180" y2="40" class="a-line a-acc"/><line x1="60" y1="40" x2="120" y2="118" class="a-line a-acc"/>
  <line x1="180" y1="40" x2="120" y2="118" class="a-cut"/>
  <circle cx="60" cy="40" r="18" class="a-node"/><circle cx="180" cy="40" r="18" class="a-node"/><circle cx="120" cy="118" r="18" class="a-node a-iso"/>
  <text x="52" y="45" class="a-t">N1</text><text x="172" y="45" class="a-t">N2</text><text x="112" y="123" class="a-t">N3</text></svg>""",
    "Fraud graph": f"""<svg {_A}>
  {_G[3]}
  <line x1="60" y1="75" x2="180" y2="25" class="a-redl"/><line x1="60" y1="75" x2="180" y2="125" class="a-redl"/>
  {_G[4]}
  {_G[5]}
  <circle cx="60" cy="75" r="9" class="a-red a-pulse"/></svg>""",
    "Scale test": f"""<svg {_A}>
  <path d="M20 130 H225" class="a-line"/>
  <rect x="40" y="40" width="40" height="90" rx="6" class="a-badf a-up a-stop"/>
  <rect x="100" y="98" width="40" height="32" rx="6" class="a-good a-up"/>
  <rect x="160" y="80" width="40" height="50" rx="6" class="a-fill a-up"/>
  <text x="34" y="30" class="a-t a-boom">out of memory</text></svg>""",
    "Governance & security": f"""<svg {_A}>
  <rect x="80" y="62" width="80" height="62" rx="12" class="a-card"/>
  <path d="M96 62 v-14 a24 24 0 0 1 48 0 v14" class="a-shackle"/>
  <circle cx="120" cy="90" r="7" class="a-fill"/><rect x="117" y="94" width="6" height="16" rx="3" class="a-fill"/>
  {_G[6]}</svg>""",
    "Search index": f"""<svg {_A}>
  {_G[7]}
  <g class="a-scan"><circle cx="70" cy="60" r="24" class="a-lens"/><line x1="88" y1="78" x2="106" y2="96" class="a-hand"/></g>
  {_G[8]}</svg>""",
    "Prep plan (forecast)": f"""<svg {_A}>
  <path d="M20 120 C60 110 80 60 120 70 S180 40 220 30" class="a-line"/>
  <path d="M20 120 C60 110 80 60 120 70 S180 40 220 30" class="a-acc a-draw" style="--len:240;fill:none;stroke-width:3"/>
  <path d="M20 120 C60 104 80 50 120 58 S180 26 220 16 L220 44 C180 54 160 82 120 82 S60 116 20 128 Z" class="a-band"/>
  <circle cx="220" cy="30" r="6" class="a-fill a-pulse"/></svg>""",
    "Cost & retention": f"""<svg {_A}>
  {_G[9]}
  <path d="M30 136 H215" class="a-line"/></svg>""",
}

ART_CSS = """
<style>
.sx-hero-top { display: grid; grid-template-columns: 1fr 250px; gap: 18px; align-items: center; }
.sx-art { width: 240px; height: 150px; overflow: visible; animation: sx-fade 1s .3s both; }
@media (max-width: 1100px) { .sx-hero-top { grid-template-columns: 1fr; } .sx-art { display: none; } }
.sx-art .a-line { fill: none; stroke: rgba(241,236,228,.18); stroke-width: 2; }
.sx-art .a-acc { fill: none; stroke: var(--acc); stroke-width: 3; stroke-linecap: round; }
.sx-art .a-draw { stroke-dasharray: var(--len); stroke-dashoffset: var(--len); animation: a-draw 2.4s .4s var(--ease) forwards; }
.sx-art .a-draw.a-rev { animation: a-draw 2.4s .4s var(--ease) infinite alternate; }
@keyframes a-draw { to { stroke-dashoffset: 0; } }
.sx-art .a-fill { fill: var(--acc); } .sx-art .a-dim { fill: rgba(241,236,228,.12); }
.sx-art .a-card { fill: #26221f; stroke: rgba(241,236,228,.25); stroke-width: 1.5; }
.sx-art .a-card.a-bad { stroke: #ef4a36; }
.sx-art .a-alert { fill: rgba(239,74,54,.25); stroke: #ef4a36; animation: sx-breathe 1.6s infinite; }
.sx-art .a-t { fill: #a8a196; font: 600 12px 'Libre Franklin', sans-serif; }
.sx-art .a-hand { stroke: #f1ece4; stroke-width: 4; stroke-linecap: round; fill: none; }
.sx-art .a-spin-m { transform-origin: 70px 75px; animation: sx-spin 2.2s var(--ease) both; }
.sx-art .a-spin-h { transform-origin: 70px 75px; transform: rotate(210deg); animation: sx-hour 2.2s var(--ease) both; }
.sx-art .a-paper { animation: a-paper 1.2s 1.6s var(--ease) both; }
@keyframes a-paper { from { opacity: 0; transform: translateX(-30px) rotate(-6deg); } to { opacity: 1; transform: none; } }
.sx-art .a-gate { fill: color-mix(in srgb, var(--acc) 40%, transparent); stroke: var(--acc); }
.sx-art .a-doc { animation: a-pass 3.6s linear infinite; }
.sx-art .a-move2 { animation-name: a-stop; animation-delay: 1.2s; } .sx-art .a-move3 { animation-delay: 2.4s; }
@keyframes a-pass { 0% { transform: translateX(-10px); opacity: 0; } 10% { opacity: 1; } 90% { opacity: 1; } 100% { transform: translateX(230px); opacity: 0; } }
@keyframes a-stop { 0% { transform: translateX(-10px); opacity: 0; } 10% { opacity: 1; } 40%, 85% { transform: translateX(78px); opacity: 1; } 100% { transform: translateX(78px); opacity: 0; } }
.sx-art .a-good { fill: #9ccc65; } .sx-art .a-badf { fill: #ef4a36; }
.sx-art .a-grow { transform-box: fill-box; transform-origin: left; animation: a-grow 1.2s .5s var(--ease) both; }
.sx-art .a-grow.a-slow { animation-duration: 3.4s; }
@keyframes a-grow { from { transform: scaleX(0); } to { transform: scaleX(1); } }
.sx-art .a-ping { fill: none; stroke: #9ccc65; stroke-width: 2; transform-box: fill-box; transform-origin: center; animation: a-ping 1.8s 1.7s infinite; opacity: 0; }
@keyframes a-ping { 0% { transform: scale(.6); opacity: .9; } 100% { transform: scale(2.2); opacity: 0; } }
.sx-art .a-commit { fill: #26221f; stroke: var(--acc); stroke-width: 2; animation: a-commit 4.2s infinite; animation-delay: calc(var(--i) * .3s); }
@keyframes a-commit { 0%, 100% { fill: #26221f; } 20%, 50% { fill: var(--acc); } }
.sx-art .a-rewind { transform-origin: 120px 58px; animation: a-rew 4s var(--ease) infinite; }
@keyframes a-rew { 0% { transform: rotate(0); } 60%, 100% { transform: rotate(-360deg); } }
.sx-art .a-pulse { transform-box: fill-box; transform-origin: center; animation: a-pulse 1.8s infinite; }
@keyframes a-pulse { 0%, 100% { transform: scale(1); } 50% { transform: scale(1.25); } }
.sx-art .a-shield { fill: color-mix(in srgb, var(--acc) 18%, transparent); stroke: var(--acc); stroke-width: 2.5; }
.sx-art .a-bounce { animation: a-bounce 2.6s var(--ease) infinite; }
@keyframes a-bounce { 0% { transform: translateX(-20px); opacity: 0; } 15% { opacity: 1; } 45% { transform: translateX(60px); } 60% { transform: translateX(30px); } 85% { transform: translateX(30px); opacity: 1; } 100% { transform: translateX(30px); opacity: 0; } }
.sx-art .a-event { fill: var(--acc); animation: a-ev 3s linear infinite; animation-delay: calc(var(--i) * -0.37s); }
.sx-art .a-event:nth-child(3n) { fill: #f2a93b; animation-duration: 4.4s; }
@keyframes a-ev { from { transform: translateX(-10px); } to { transform: translateX(250px); } }
.sx-art .a-wm { stroke: #f1ece4; stroke-width: 2; stroke-dasharray: 5 5; animation: sx-breathe 2s infinite; }
.sx-art .a-task { fill: #2b2825; animation: a-task 5s infinite; animation-delay: calc(var(--i) * .17s); }
.sx-art .a-task:nth-child(5n+2) { animation-name: a-task-kill; }
@keyframes a-task { 0%, 100% { fill: #2b2825; } 30%, 70% { fill: #3a3531; } }
@keyframes a-task-kill { 0%, 15% { fill: #2b2825; } 30% { fill: #ef4a36; } 55%, 85% { fill: #9ccc65; } 100% { fill: #2b2825; } }
.sx-art .a-node { fill: #26221f; stroke: var(--acc); stroke-width: 2.5; }
.sx-art .a-iso { animation: a-iso 3s infinite; }
@keyframes a-iso { 0%, 30% { stroke: var(--acc); } 50%, 90% { stroke: #ef4a36; } }
.sx-art .a-cut { stroke: #ef4a36; stroke-width: 3; stroke-dasharray: 8 6; animation: a-cut 3s infinite; }
@keyframes a-cut { 0%, 30% { opacity: 1; stroke: var(--acc); stroke-dasharray: 0; } 50%, 90% { opacity: .9; stroke: #ef4a36; stroke-dasharray: 8 6; } }
.sx-art .a-redl { stroke: #ef4a36; stroke-width: 3; stroke-dasharray: 160; stroke-dashoffset: 160; animation: a-draw 1.6s .8s var(--ease) forwards; }
.sx-art .a-red { fill: #ef4a36; }
.sx-art .a-up { transform-box: fill-box; transform-origin: bottom; animation: a-up 1.4s .4s var(--ease) both; }
@keyframes a-up { from { transform: scaleY(0); } to { transform: scaleY(1); } }
.sx-art .a-stop { animation: a-up 1.6s .4s var(--ease) both, a-shake .5s 2.1s 2; }
@keyframes a-shake { 0%, 100% { transform: translateX(0); } 25% { transform: translateX(-3px); } 75% { transform: translateX(3px); } }
.sx-art .a-boom { fill: #ef4a36; animation: sx-fade .6s 2s both; }
.sx-art .a-shackle { fill: none; stroke: var(--acc); stroke-width: 6; stroke-linecap: round; animation: a-lock 3s var(--ease) infinite; }
@keyframes a-lock { 0%, 20% { transform: translateY(-8px); } 40%, 100% { transform: none; } }
.sx-art .a-event2 { fill: rgba(241,236,228,.25); animation: a-e2 2.5s infinite; animation-delay: calc(var(--i) * .3s); }
@keyframes a-e2 { 0%, 100% { fill: rgba(241,236,228,.25); } 50% { fill: var(--acc); } }
.sx-art .a-lens { fill: color-mix(in srgb, var(--acc) 15%, transparent); stroke: #f1ece4; stroke-width: 4; }
.sx-art .a-scan { animation: a-scan 3.2s ease-in-out infinite alternate; }
@keyframes a-scan { from { transform: translate(-30px, -16px); } to { transform: translate(40px, 40px); } }
.sx-art .a-shard { animation: a-e2 2.4s infinite; animation-delay: calc(var(--i) * .4s); }
.sx-art .a-band { fill: color-mix(in srgb, var(--acc) 16%, transparent); animation: sx-fade 1.5s 1s both; }
.sx-art .a-coin { fill: #f2a93b; stroke: #8a5a14; stroke-width: 1.5; animation: a-coin .6s var(--ease) both; animation-delay: calc(var(--i) * .12s + .3s); }
@keyframes a-coin { from { transform: translateY(-60px); opacity: 0; } to { transform: none; opacity: 1; } }
</style>
"""


def inject():
    st.markdown(CSS + ART_CSS, unsafe_allow_html=True)
