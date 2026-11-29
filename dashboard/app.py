"""WaterWise dashboard (Streamlit + Plotly), fed by the data warehouse.

Run from the repository root:
    python -m pip install -r dashboard/requirements.txt
    python -m streamlit run dashboard/app.py

Reads the warehouse read-only (see dashboard/data.py). The look follows the
WaterWise web app (blue accents, white rounded cards, Inter font). Layout is
a bento grid read top-down: status (hero KPI), then trends, then detail.
"""

from __future__ import annotations

import calendar
import html
import math
import sys
from pathlib import Path
from urllib.parse import quote

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

sys.path.insert(0, str(Path(__file__).resolve().parent))
from data import WarehouseData, load_warehouse  # noqa: E402

# ---------------------------------------------------------------------------
# Design tokens
# ---------------------------------------------------------------------------
BLUE = "#0B84D8"
BLUE_DARK = "#075985"
BLUE_LIGHT = "#BAE6FD"
INK = "#0F172A"
MUTED = "#64748B"
GRID = "#EEF2F7"
STATUS_COLORS = {"PAID": "#22C55E", "UNPAID": "#F87171", "PARTIAL": "#FBBF24"}
STATUS_LABELS = {"PAID": "Paid", "UNPAID": "Unpaid", "PARTIAL": "Partially Paid"}
AGING = [("D1_30", "1–30 days", "#FCD34D"), ("D31_60", "31–60 days", "#F59E0B"),
         ("D61_90", "61–90 days", "#EA580C"), ("D90_PLUS", "90+ days", "#9A3412")]
METHOD_COLORS = ["#0B84D8", "#7DD3FC", "#CBD5E1", "#0E7490"]
PLOTLY_CONFIG = {"displayModeBar": False, "scrollZoom": False, "doubleClick": False}
ROW1_H, ROW2_H = 290, 260

# 24px stroke icons (lucide-style). st.html strips inline <svg>, so icons are
# drawn as CSS background images instead.
ICON_PATHS = {
    "wallet": '<path d="M19 7V5a2 2 0 0 0-2-2H5a2 2 0 0 0 0 4h14a2 2 0 0 1 2 2v3"/><path d="M3 5v14a2 2 0 0 0 2 2h14a2 2 0 0 0 2-2v-3"/><path d="M17 12h4v4h-4a2 2 0 0 1 0-4z"/>',
    "cash": '<rect x="2" y="6" width="20" height="12" rx="2"/><circle cx="12" cy="12" r="2.5"/><path d="M6 10v4M18 10v4"/>',
    "drop": '<path d="M12 2.7S5.5 9.6 5.5 14a6.5 6.5 0 0 0 13 0C18.5 9.6 12 2.7 12 2.7z"/>',
    "flag": '<path d="M4 22V4"/><path d="M4 4h13l-2 4 2 4H4"/>',
    "percent": '<path d="M19 5 5 19"/><circle cx="6.5" cy="6.5" r="2.5"/><circle cx="17.5" cy="17.5" r="2.5"/>',
}


def icon_url(name: str, color: str) -> str:
    svg = (f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 24 24" fill="none" '
           f'stroke="{color}" stroke-width="2" stroke-linecap="round" stroke-linejoin="round">'
           f'{ICON_PATHS[name]}</svg>')
    return f'url("data:image/svg+xml,{quote(svg)}")'


ICON_CSS = (
    "".join(f".ww-icon.{n} {{ background-image: {icon_url(n, BLUE)}; }}" for n in ICON_PATHS)
    + f".ww-logo {{ background-image: {icon_url('drop', '#FFFFFF')}; }}"
)

CSS = f"""
<style>
@import url('https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700;800&display=swap');
html, body, .stApp, .stApp input, .stApp button {{ font-family: 'Inter', system-ui, sans-serif; }}
#MainMenu, footer, [data-testid="stDecoration"], [data-testid="stSidebarCollapsedControl"] {{ display: none; }}
[data-testid="stHeader"] {{ background: transparent; height: 0; }}
.block-container, [data-testid="stMainBlockContainer"] {{ padding: 1.5rem 2.5rem 3rem; max-width: 1440px; }}
{ICON_CSS}

/* one 16px gutter everywhere, so card edges line up with the KPI grid */
[data-testid="stHorizontalBlock"] {{ gap: 16px !important; align-items: stretch !important; }}
/* equal-height cards in a row: the column and every Streamlit wrapper between the column
   and its card become flex columns that grow, so each card fills the full row height */
[data-testid="stColumn"]:has([class*="st-key-card"]) {{ display: flex !important; flex-direction: column; }}
[data-testid="stColumn"] div:has([class*="st-key-card"]) {{
  display: flex !important; flex-direction: column; flex: 1 1 auto; height: auto !important;
}}
[data-testid="stColumn"] [class*="st-key-card"] {{ flex: 1 1 auto; }}

/* cards: every st.container(key="card-...") fills its column's height; no outline, soft shadow */
[class*="st-key-card"] {{
  background: #FFFFFF; border: none !important; border-radius: 16px !important;
  box-shadow: 0 1px 3px rgba(15,23,42,.05), 0 8px 24px rgba(15,23,42,.06);
  padding: 12px 16px 8px; box-sizing: border-box;
}}

/* table search: the outer widget draws the pill, inner BaseWeb layers are transparent */
.st-key-tablesearch [data-testid="stTextInput"] {{
  background:#FFFFFF; border:1px solid #E2E8F0; border-radius:999px; overflow:hidden;
  box-shadow:0 1px 2px rgba(15,23,42,.05); transition:border-color .15s;
}}
.st-key-tablesearch [data-testid="stTextInput"] div {{
  background-color:transparent !important; border-color:transparent !important;
  box-shadow:none !important; border-radius:999px !important;
}}
.st-key-tablesearch [data-testid="stTextInput"]:focus-within {{ border-color:{BLUE}; }}
.st-key-tablesearch input {{ font-size:14px; padding-left:14px; }}

/* filter dropdown lists: plain text rows, light-blue hover, chosen row highlighted */
[data-testid="stPopoverBody"] {{ border-radius:14px; padding:6px !important; min-width:190px;
  border:none !important; box-shadow:0 10px 30px rgba(15,23,42,.12) !important; }}
[data-testid="stPopoverBody"] [data-testid="stVerticalBlock"] {{ gap:2px !important; }}
[data-testid="stPopoverBody"] button {{
  justify-content:flex-start !important; text-align:left; width:100%;
  border:none !important; background:transparent !important; box-shadow:none !important;
  border-radius:8px !important; padding:8px 12px !important; min-height:36px;
  font-size:14px !important; font-weight:500; color:{INK} !important;
}}
[data-testid="stPopoverBody"] button > div {{ justify-content:flex-start !important; width:100%; }}
[data-testid="stPopoverBody"] button p {{ font-size:14px !important; }}
[data-testid="stPopoverBody"] button:hover {{ background:#F1F7FD !important; color:{BLUE} !important; }}
[data-testid="stPopoverBody"] [data-testid="stBaseButton-secondary"] {{
  background:#EAF4FD !important; color:{BLUE_DARK} !important; font-weight:600;
}}

/* chart tooltips: rounded corners + soft shadow.
   Single tooltips are an SVG path (no border-radius), so a thick white stroke with round
   joins rounds the corners and adds inner space (half the stroke width on each side).
   The shared month tooltip is an SVG rect and gets the same treatment.
   NOTE: never write tag-like text (angle brackets) in this CSS: Streamlit's sanitizer
   then drops the whole style block. */
.js-plotly-plot .hoverlayer .hovertext path {{
  stroke:#FFFFFF !important; stroke-width:20px !important; stroke-linejoin:round;
  paint-order: stroke fill; filter: drop-shadow(0 6px 18px rgba(15,23,42,.14));
}}
.js-plotly-plot .hoverlayer .legend rect.bg {{
  stroke:#FFFFFF !important; stroke-width:24px !important; stroke-linejoin:round;
  paint-order: stroke fill; filter: drop-shadow(0 6px 18px rgba(15,23,42,.14));
}}
.js-plotly-plot .hoverlayer .spikeline {{ stroke-dasharray: 3,3; }}
.st-key-filters button, .st-key-pager button {{ min-height:40px; border-radius:999px !important;
  background:#FFFFFF !important; border:1px solid #E2E8F0 !important;
  box-shadow:0 1px 2px rgba(15,23,42,.05); font-size:14px; font-weight:500; color:{INK}; }}
.st-key-filters button:hover, .st-key-pager button:hover:enabled {{ border-color:{BLUE} !important; color:{BLUE}; }}
.st-key-refresh button {{ width:40px; padding:0; }}
.st-key-pager button:disabled {{ opacity:.45; }}

/* header */
.ww-brand {{ display:flex; align-items:center; gap:10px; margin-bottom:18px; }}
.ww-logo {{ width:34px; height:34px; border-radius:10px; background-color:{BLUE};
  background-repeat:no-repeat; background-position:center; background-size:18px; flex:none; }}
.ww-brand b {{ font-size:17px; color:{INK}; letter-spacing:-.01em; }}
.ww-brand b span {{ color:{BLUE}; }}
.ww-brand small {{ font-size:13px; color:{MUTED}; margin-left:6px; }}
.ww-title {{ font-size:30px; font-weight:800; color:{INK}; margin:0; letter-spacing:-.02em; line-height:1.15; }}
.ww-sub {{ display:flex; flex-wrap:wrap; align-items:center; gap:6px 10px; font-size:14px;
  font-weight:500; color:#475569; margin:6px 0 4px; }}
.ww-dot {{ display:inline-block; width:8px; height:8px; border-radius:50%; background:#16A34A; margin-right:6px; }}

/* bento KPI grid: hero tile spans two rows, four small tiles beside it */
.ww-bento {{ display:grid; grid-template-columns: 2fr 1fr 1fr; gap:16px; }}
.ww-hero {{ grid-row: span 2; }}
@media (max-width: 1000px) {{
  .ww-bento {{ grid-template-columns: 1fr 1fr; }}
  .ww-hero {{ grid-column: span 2; grid-row: auto; }}
}}
@media (max-width: 560px) {{
  .ww-bento {{ grid-template-columns: 1fr; }}
  .ww-hero {{ grid-column: auto; }}
}}
.ww-kpi {{ background:#FFFFFF; border:none; border-radius:16px; padding:18px 20px;
  box-shadow: 0 1px 3px rgba(15,23,42,.05), 0 8px 24px rgba(15,23,42,.06);
  display:flex; flex-direction:column; gap:10px; min-width:0; }}
.ww-kpi-head {{ display:flex; align-items:center; gap:10px; font-size:13px; font-weight:600; color:#334155; }}
.ww-icon {{ width:32px; height:32px; border-radius:9px; background-color:#EAF4FD;
  background-repeat:no-repeat; background-position:center; background-size:17px; flex:none; }}
.ww-kpi-value {{ font-size:24px; font-weight:800; color:{INK}; letter-spacing:-.01em;
  white-space:nowrap; overflow:hidden; text-overflow:ellipsis; }}
.ww-kpi-foot {{ display:flex; flex-wrap:wrap; align-items:center; gap:6px 8px; font-size:12px;
  color:{MUTED}; margin-top:auto; }}

/* hero: white card, blue only as an accent (icon, progress bar) */
.ww-hero {{ padding:22px 24px; gap:12px; }}
.ww-hero .ww-kpi-head {{ font-size:14px; }}
.ww-hero .ww-kpi-head .ww-chip {{ margin-left:auto; }}
.ww-hero .ww-icon {{ width:40px; height:40px; background-size:21px; }}
.ww-hero .ww-kpi-value {{ font-size:40px; margin-top:2px; line-height:1.1; }}
.ww-hero .ww-kpi-foot {{ font-size:13px; margin-top:0; }}
.ww-progress {{ display:flex; justify-content:space-between; font-size:12px; font-weight:500;
  color:#475569; margin-top:4px; }}
.ww-progress b {{ color:{INK}; }}
.ww-bar {{ height:8px; border-radius:999px; background:#EAF4FD; overflow:hidden; }}
.ww-bar i {{ display:block; height:100%; border-radius:999px; background:{BLUE}; }}
.ww-hero-stats {{ display:grid; grid-template-columns:repeat(3, minmax(0,1fr)); margin-top:auto;
  background:#F6F9FC; border:none; border-radius:12px; padding:14px 0; }}
.ww-hero-stats div {{ padding:0 16px; min-width:0; }}
.ww-hero-stats div + div {{ border-left:1px solid #E2E8F0; }}
.ww-hero-stats b {{ display:block; font-size:17px; font-weight:700; color:{INK};
  white-space:nowrap; overflow:hidden; text-overflow:ellipsis; }}
.ww-hero-stats span {{ font-size:12px; color:{MUTED}; }}

.ww-pill {{ display:inline-flex; align-items:center; gap:4px; border-radius:999px; white-space:nowrap;
  padding:3px 10px; font-size:12px; font-weight:700; border:1px solid transparent; }}
.ww-pill.amber {{ background:#FFF7E6; color:#9A3412; border-color:#FCD9A8; }}
.ww-pill.green {{ background:#ECFDF3; color:#15803D; border-color:#BBF7D0; }}
.ww-pill.red {{ background:#FEF2F2; color:#B91C1C; border-color:#FECACA; }}
.ww-pill.blue {{ background:#EAF4FD; color:{BLUE_DARK}; border-color:#BAE0FB; }}
.ww-pill.grey {{ background:#F1F5F9; color:#334155; border-color:#E2E8F0; }}

/* card header + legends */
.ww-card-title {{ display:flex; align-items:center; flex-wrap:wrap; gap:8px 10px; font-size:15px;
  font-weight:700; color:{INK}; padding:10px 6px 0; }}
.ww-chip {{ font-size:11px; font-weight:700; color:{BLUE_DARK}; background:#EAF4FD;
  border-radius:999px; padding:3px 10px; }}
.ww-legend {{ display:flex; flex-wrap:wrap; gap:6px 14px; margin-left:auto; font-size:12px;
  font-weight:500; color:{MUTED}; }}
.ww-legend i, .ww-key i {{ display:inline-block; width:10px; height:10px; border-radius:3px;
  margin-right:8px; vertical-align:-1px; }}
.ww-keys {{ display:flex; flex-direction:column; gap:10px; padding:0 8px 14px; }}
.ww-key {{ display:flex; align-items:center; font-size:13px; font-weight:500; color:#334155; }}
.ww-key span {{ margin-left:auto; padding-left:12px; font-weight:700; color:{INK};
  font-variant-numeric:tabular-nums; white-space:nowrap; }}

/* flagged accounts table */
.ww-scroll {{ overflow-x:auto; padding:0 6px; }}
.ww-table {{ width:100%; min-width:720px; border-collapse:separate; border-spacing:0; font-size:14px; }}
.ww-table th {{ text-align:left; font-size:11px; font-weight:600; color:{MUTED}; background:#F8FAFC;
  text-transform:uppercase; letter-spacing:.05em; padding:11px 14px; border-bottom:1px solid #E5EAF2;
  white-space:nowrap; }}
.ww-table th:first-child {{ border-radius:10px 0 0 10px; }}
.ww-table th:last-child {{ border-radius:0 10px 10px 0; }}
.ww-table td {{ padding:12px 14px; border-bottom:1px solid #F1F5F9; color:{INK}; vertical-align:middle; }}
.ww-table tbody tr:hover td {{ background:#F8FBFE; }}
.ww-table tr:last-child td {{ border-bottom:none; }}
.ww-table .num {{ text-align:right; font-variant-numeric: tabular-nums; white-space:nowrap; }}
.ww-table .rank {{ color:#94A3B8; font-weight:600; width:36px; font-variant-numeric: tabular-nums; }}
.ww-table small {{ display:block; color:{MUTED}; font-size:12px; margin-top:2px; }}
.ww-person {{ display:flex; align-items:center; gap:12px; }}
.ww-avatar {{ width:36px; height:36px; border-radius:50%; background:#EAF4FD; color:{BLUE_DARK};
  display:flex; align-items:center; justify-content:center; font-size:13px; font-weight:700; flex:none; }}
.ww-tag {{ display:inline-block; font-size:12px; font-weight:600; color:#334155; background:#F1F5F9;
  border-radius:6px; padding:3px 8px; white-space:nowrap; }}
.ww-late-red {{ color:#B91C1C !important; font-weight:600; }}
.ww-late-amber {{ color:#B45309 !important; font-weight:600; }}
.ww-meter {{ height:4px; border-radius:999px; background:#F1F5F9; margin-top:6px; width:110px; margin-left:auto; }}
.ww-meter i {{ display:block; height:100%; border-radius:999px; background:#F87171; }}
.ww-count {{ font-size:13px; color:{MUTED}; }}
.ww-count b {{ color:{INK}; }}
.ww-empty {{ padding:8px 6px 14px; color:{MUTED}; font-size:14px; }}
</style>
"""


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def peso(value: float) -> str:
    return f"₱{value:,.2f}"


def pill(text: str, tone: str) -> str:
    return f'<span class="ww-pill {tone}">{html.escape(text)}</span>'


def delta_pill(now: float, before: float | None, label: str, unit: str = "%") -> str:
    if not before:
        return pill("No prior data", "grey")
    if unit == "pts":
        change = now - before
        text = f"{abs(change):.1f} pts vs {label}"
    else:
        change = (now - before) / before * 100
        text = f"{abs(change):.1f}% vs {label}"
    arrow, tone = ("▲", "green") if change >= 0 else ("▼", "red")
    return pill(f"{arrow} {text}", tone)


def kpi_card(icon_name: str, title: str, value: str, foot: str) -> str:
    return (f'<div class="ww-kpi"><div class="ww-kpi-head"><div class="ww-icon {icon_name}"></div>'
            f'{html.escape(title)}</div><div class="ww-kpi-value" title="{html.escape(value)}">{value}</div>'
            f'<div class="ww-kpi-foot">{foot}</div></div>')


def card_title(title: str, chip: str | None = None, extra: str = "") -> None:
    chip_html = f'<span class="ww-chip">{html.escape(chip)}</span>' if chip else ""
    st.html(f'<div class="ww-card-title">{html.escape(title)}{chip_html}{extra}</div>')


def keys(items: list[tuple[str, str, str]]) -> None:
    """Legend list under a donut: (color, label, value)."""
    st.html('<div class="ww-keys">' + "".join(
        f'<div class="ww-key"><i style="background:{c}"></i>{html.escape(label)}<span>{value}</span></div>'
        for c, label, value in items) + "</div>")


def style(fig: go.Figure, height: int) -> go.Figure:
    fig.update_layout(
        height=height, margin=dict(l=8, r=16, t=20, b=8), showlegend=False,
        paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)",
        font=dict(family="Inter, sans-serif", size=12, color=MUTED),
        hoverlabel=dict(bgcolor="white", bordercolor="#E2E8F0", align="left", namelength=-1,
                        font=dict(family="Inter, sans-serif", size=13, color=INK)),
        barcornerradius=6, dragmode=False,
    )
    # fixedrange: no zooming or panning; hover tooltips still work
    fig.update_xaxes(showgrid=False, zeroline=False, showline=False, ticks="", automargin=True,
                     fixedrange=True)
    fig.update_yaxes(gridcolor=GRID, zeroline=False, showline=False, ticks="", automargin=True,
                     fixedrange=True)
    return fig


def _ring_point(theta: float, radius: float) -> tuple[float, float]:
    """Polar to x/y, angle measured clockwise from 12 o'clock."""
    return radius * math.sin(theta), radius * math.cos(theta)


def _segment(start: float, end: float, outer: float, inner: float) -> tuple[list[float], list[float]]:
    """Outline of one donut segment with round caps (outer arc, end cap, inner arc, start cap)."""
    mid, cap = (outer + inner) / 2, (outer - inner) / 2
    pts: list[tuple[float, float]] = []
    arc = [start + (end - start) * i / 48 for i in range(49)]
    pts += [_ring_point(t, outer) for t in arc]
    for t, sign in ((end, 1), (start, -1)):        # end cap goes forward, start cap backward
        cx, cy = _ring_point(t, mid)
        ux, uy = math.sin(t), math.cos(t)          # radial direction
        vx, vy = math.cos(t), -math.sin(t)         # clockwise tangent
        phis = [math.pi * i / 16 for i in range(17)]
        if sign < 0:
            phis = phis[::-1]
        cap_pts = [(cx + cap * (math.cos(p) * ux + sign * math.sin(p) * vx),
                    cy + cap * (math.cos(p) * uy + sign * math.sin(p) * vy)) for p in phis]
        pts += cap_pts
        if sign > 0:
            pts += [_ring_point(t, inner) for t in arc[::-1]]
    xs, ys = zip(*pts)
    return list(xs), list(ys)


def donut(labels: list[str], values: list[float], colors: list[str], center: str, unit: str,
          height: int, hover: list[str]) -> go.Figure:
    """Donut with rounded segment ends and small gaps (Plotly's pie has square ends)."""
    outer, inner = 1.0, 0.76
    fig = go.Figure()
    total = float(sum(values)) or 1.0
    shares = [v / total for v in values if v > 0]
    if len(shares) <= 1:                           # one category: plain full ring
        t = [2 * math.pi * i / 120 for i in range(121)]
        xs = [outer * math.sin(a) for a in t] + [inner * math.sin(a) for a in t[::-1]]
        ys = [outer * math.cos(a) for a in t] + [inner * math.cos(a) for a in t[::-1]]
        fig.add_scatter(x=xs, y=ys, fill="toself", mode="lines", fillcolor=colors[0],
                        line=dict(width=0, color=colors[0]), hoveron="fills",
                        text=hover[0] if hover else "", hoverinfo="text")
    else:
        cap_angle = ((outer - inner) / 2) / ((outer + inner) / 2)
        gap = 0.05
        angle = 0.0
        for value, color, text in zip(values, colors, hover):
            if value <= 0:
                continue
            sweep = 2 * math.pi * value / total
            start = angle + gap / 2 + cap_angle
            end = max(start, angle + sweep - gap / 2 - cap_angle)
            xs, ys = _segment(start, end, outer, inner)
            fig.add_scatter(x=xs, y=ys, fill="toself", mode="lines", fillcolor=color,
                            line=dict(width=0, color=color), hoveron="fills",
                            text=text, hoverinfo="text")
            angle += sweep
    fig.add_annotation(text=f"<b>{center}</b><br><span style='font-size:12px;color:{MUTED}'>{unit}</span>",
                       x=0, y=0, showarrow=False, font=dict(size=20, color=INK, family="Inter, sans-serif"))
    fig = style(fig, height)
    fig.update_xaxes(visible=False, range=[-1.12, 1.12])
    fig.update_yaxes(visible=False, range=[-1.12, 1.12], scaleanchor="x", scaleratio=1)
    fig.update_layout(margin=dict(l=4, r=4, t=8, b=4), hovermode="closest")
    return fig


def chart(fig: go.Figure) -> None:
    st.plotly_chart(fig, config=PLOTLY_CONFIG, width="stretch")


def month_abbr(m: int) -> str:
    return calendar.month_abbr[int(m)]


@st.cache_data(ttl=600, show_spinner="Loading warehouse data…")
def get_data() -> WarehouseData:
    return load_warehouse()


# ---------------------------------------------------------------------------
# Page
# ---------------------------------------------------------------------------
st.set_page_config(page_title="WaterWise Dashboard", page_icon=":material/water_drop:",
                   layout="wide", initial_sidebar_state="collapsed")
st.html(CSS)

try:
    data = get_data()
except Exception as exc:  # noqa: BLE001 - show a friendly message, never the DSN
    st.error("Can't read the WaterWise warehouse. Check DASHBOARD_DB_URL in pipeline/.env "
             f"and your connection. ({type(exc).__name__})")
    st.stop()

years = sorted(set(data.billing["billing_year"]) | set(data.payments["payment_year"]), reverse=True)
puroks = sorted(data.consumers["purok_label"].unique(), key=lambda p: (p.startswith("Unknown"), p))

# --- Header: brand, title on the left, compact filters on the right ---------------
st.html('<div class="ww-brand"><div class="ww-logo"></div><b>Water<span>Wise</span></b>'
        '<small>Sucol Water System</small></div>')
head, filt = st.columns([1, 1], vertical_alignment="bottom")

def option(label: str, selected: bool, key: str, on_click, args: tuple) -> None:
    """One plain-text row in a filter dropdown; the chosen row is highlighted (see CSS)."""
    st.button(label, key=key, type="secondary" if selected else "tertiary", width="stretch",
              icon=":material/check:" if selected else None, on_click=on_click, args=args)


def set_state(name: str, value) -> None:
    st.session_state[name] = value


def toggle_purok(name: str) -> None:
    st.session_state[f"purok:{name}"] = not st.session_state.get(f"purok:{name}", False)


def clear_puroks() -> None:
    for p in puroks:
        st.session_state[f"purok:{p}"] = False


with filt, st.container(key="filters", horizontal=True, horizontal_alignment="right", gap="small"):
    # Year, month, purok: white pill buttons that open a plain-text list
    if st.session_state.get("f_year") not in years:
        st.session_state["f_year"] = years[0]
    with st.popover(str(st.session_state["f_year"]), icon=":material/calendar_today:", width="content"):
        for y in years:
            option(str(y), y == st.session_state["f_year"], f"opt-year-{y}", set_state, ("f_year", y))
    year = st.session_state["f_year"]

    months_in_year = sorted(set(data.billing.loc[data.billing["billing_year"] == year, "billing_month"]))
    month_options = ["All months"] + [calendar.month_name[m] for m in months_in_year]
    if st.session_state.get("f_month") not in month_options:
        st.session_state["f_month"] = "All months"
    with st.popover(st.session_state["f_month"], icon=":material/date_range:", width="content"):
        for m in month_options:
            option(m, m == st.session_state["f_month"], f"opt-month-{m}", set_state, ("f_month", m))
    month_choice = st.session_state["f_month"]

    picked = [p for p in puroks if st.session_state.get(f"purok:{p}")]
    purok_label = "All puroks" if not picked else (picked[0] if len(picked) == 1 else f"{len(picked)} puroks")
    with st.popover(purok_label, icon=":material/location_on:", width="content"):
        option("All puroks", not picked, "opt-purok-all", clear_puroks, ())
        for p in puroks:                       # several puroks can be chosen
            option(p, p in picked, f"opt-purok-{p}", toggle_purok, (p,))
    with st.container(key="refresh", width="content"):
        if st.button("", icon=":material/refresh:", help="Reload data from the warehouse"):
            get_data.clear()
            st.rerun()

chosen_puroks = [p for p in puroks if st.session_state.get(f"purok:{p}")]

# --- Filtering --------------------------------------------------------------------
def in_scope(df: pd.DataFrame, year_col: str) -> pd.DataFrame:
    out = df[df[year_col] == year]
    return out[out["purok_label"].isin(chosen_puroks)] if chosen_puroks else out


billing = in_scope(data.billing, "billing_year")
payments = in_scope(data.payments, "payment_year")
consumption = in_scope(data.consumption, "reading_year")

latest_month = int(max(months_in_year)) if months_in_year else 1
month_filter = None if month_choice == "All months" else list(calendar.month_name).index(month_choice)
month = month_filter or latest_month          # the month the small KPI tiles describe
prev_month = month - 1 if month > 1 else None
period_label = calendar.month_name[month_filter] if month_filter else str(year)
scope = ", ".join(chosen_puroks) if chosen_puroks else "All puroks"

with head:
    loaded = (f'<span><span class="ww-dot"></span>Updated {data.loaded_at:%b %d, %Y, %I:%M %p}</span>'
              if data.loaded_at is not None else "<span>No successful load yet</span>")
    st.html(f'<h1 class="ww-title">Dashboard</h1><div class="ww-sub">{loaded}<span>·</span>'
            f'<span>{html.escape(period_label)} · {html.escape(scope)}</span></div>')

# --- Bento KPI grid ---------------------------------------------------------------------
unpaid = billing[billing["remaining_balance"] > 0]
outstanding = unpaid["remaining_balance"].sum()
billed_total = billing["total_bill"].sum()
unpaid_share = outstanding / billed_total * 100 if billed_total else 0.0
debtors = unpaid["consumer_key"].nunique()
collected = payments.groupby("payment_month")["total_paid"].sum()
billed = billing.groupby("billing_month")["total_bill"].sum()
used = consumption.groupby("reading_month")["consumption_cbm"].sum()
rate = (collected / billed * 100).fillna(0)
flagged = unpaid[unpaid["is_flagged_account"]]
very_late = int((unpaid["overdue_bucket"] == "D90_PLUS").sum())
prev_label = month_abbr(prev_month) if prev_month else ""


def prev(series: pd.Series) -> float | None:
    return series.get(prev_month) if prev_month else None


month_name = calendar.month_name[month]
hero = (
    '<div class="ww-kpi ww-hero"><div class="ww-kpi-head"><div class="ww-icon wallet"></div>'
    'Outstanding Balance</div>'
    f'<div class="ww-kpi-value">{peso(outstanding)}</div>'
    f'<div class="ww-kpi-foot">{pill(f"{debtors} Debtors", "amber")}'
    f'owe across {len(unpaid):,} unpaid bills</div>'
    f'<div class="ww-progress"><span>Share of amount billed still unpaid</span>'
    f'<b>{unpaid_share:.1f}%</b></div>'
    f'<div class="ww-bar"><i style="width:{min(unpaid_share, 100):.1f}%"></i></div>'
    '<div class="ww-hero-stats">'
    f'<div><b>{peso(billed_total)}</b><span>Total billed</span></div>'
    f'<div><b>{peso(billed_total - outstanding)}</b><span>Settled</span></div>'
    f'<div><b>{very_late:,}</b><span>Bills 90+ days late</span></div>'
    '</div></div>'
)
st.html('<div class="ww-bento">' + hero + "".join([
    kpi_card("cash", f"Collected · {month_name}", peso(collected.get(month, 0.0)),
             delta_pill(collected.get(month, 0.0), prev(collected), prev_label)),
    kpi_card("percent", f"Collection Rate · {month_name}", f"{rate.get(month, 0.0):.1f}%",
             delta_pill(rate.get(month, 0.0), prev(rate), prev_label, unit="pts")),
    kpi_card("drop", f"Consumption · {month_name}", f"{used.get(month, 0.0):,.0f} m³",
             delta_pill(used.get(month, 0.0), prev(used), prev_label)),
    kpi_card("flag", "Flagged Accounts", f'{flagged["consumer_key"].nunique()}',
             pill("Needs Review", "amber") + "consumers with repeated unpaid bills"),
]) + "</div>")

months = list(range(1, latest_month + 1))
labels = [month_abbr(m) for m in months]
full_labels = [f"{calendar.month_name[m]} {year}" for m in months]   # tooltip titles
month_chip = calendar.month_name[month_filter] if month_filter else None  # card chip, no year


def month_axis(fig: go.Figure) -> go.Figure:
    """Short month ticks, full month in a shared (unified) tooltip with a soft guide line."""
    fig.update_xaxes(tickmode="array", tickvals=full_labels, ticktext=labels,
                     showspikes=True, spikemode="across", spikesnap="cursor",
                     spikecolor="#CBD5E1", spikethickness=1)
    fig.update_layout(hovermode="x unified")
    return fig

# --- Charts: a 4-column grid that lines up with the KPI tiles above ------------------
# Row 1: Collections vs billed (2) | Billing status (1) | Days past due (1)
r1a, r1b, r1c = st.columns([2, 1, 1])
with r1a, st.container(key="card-collections"):
    card_title("Collections vs. Billed", None,
               f'<span class="ww-legend"><span><i style="background:{BLUE_LIGHT}"></i>Collected</span>'
               f'<span><i style="background:{BLUE}"></i>Billed</span></span>')
    fig = go.Figure()
    fig.add_bar(x=full_labels, y=[collected.get(m, 0) for m in months],
                marker_color=[BLUE if m == month_filter else BLUE_LIGHT for m in months],
                customdata=[rate.get(m, 0.0) for m in months],
                hovertemplate="Collected  <b>₱%{y:,.2f}</b>  ·  %{customdata:.1f}% of billed<extra></extra>")
    fig.add_scatter(x=full_labels, y=[billed.get(m, 0) for m in months], mode="lines+markers",
                    line=dict(color=BLUE, width=2, dash="dot"), marker=dict(size=6),
                    hovertemplate="Billed  <b>₱%{y:,.2f}</b><extra></extra>")
    fig.update_yaxes(tickprefix="₱", tickformat="~s")
    fig.update_layout(bargap=0.4)
    chart(month_axis(style(fig, ROW1_H)))

with r1b, st.container(key="card-status"):
    card_title("Billing Status", month_chip)
    period_bills = billing[billing["billing_month"] == month_filter] if month_filter else billing
    by_status = period_bills.groupby("status").agg(bills=("billing_key", "count"),
                                                  amount=("total_bill", "sum"))
    order = [s for s in ("PAID", "UNPAID", "PARTIAL") if s in by_status.index]
    n_bills = len(period_bills) or 1
    chart(donut([STATUS_LABELS[s] for s in order], [int(by_status.at[s, "bills"]) for s in order],
                [STATUS_COLORS[s] for s in order], f"{len(period_bills):,}", "bills", ROW1_H - 100,
                hover=[f"<b>{STATUS_LABELS[s]}</b><br>{by_status.at[s, 'bills']:,} bills · "
                       f"{by_status.at[s, 'bills'] / n_bills:.0%}<br>{peso(by_status.at[s, 'amount'])} billed"
                       for s in order]))
    keys([(STATUS_COLORS[s], f"{STATUS_LABELS[s]} ({by_status.at[s, 'bills']:,})",
           peso(by_status.at[s, "amount"])) for s in order])

with r1c, st.container(key="card-aging"):
    card_title("Days Past Due", "unpaid bills")
    aging = unpaid.groupby("overdue_bucket").agg(bills=("billing_key", "count"),
                                                amount=("remaining_balance", "sum"))
    counts = [int(aging["bills"].get(code, 0)) for code, _, _ in AGING]
    fig = go.Figure(go.Bar(
        x=counts[::-1], y=[label for _, label, _ in AGING][::-1], orientation="h",
        marker_color=[color for _, _, color in AGING][::-1],
        customdata=[aging["amount"].get(code, 0.0) for code, _, _ in AGING][::-1],
        text=counts[::-1], textposition="outside", cliponaxis=False,
        hovertemplate="<b>%{y} overdue</b><br>%{x:,} unpaid bills<br>"
                      "₱%{customdata:,.2f} outstanding<extra></extra>"))
    fig.update_xaxes(range=[0, max(counts + [1]) * 1.25], showticklabels=False)
    fig.update_layout(bargap=0.4)
    chart(style(fig, ROW1_H))

# Row 2: Consumption trend (2) | By purok (1) | Payment methods (1)
r2a, r2b, r2c = st.columns([2, 1, 1])
with r2a, st.container(key="card-consumption"):
    card_title("Consumption Trend", "m³")
    per_consumer = consumption.groupby("reading_month")["consumer_key"].nunique()
    fig = go.Figure(go.Scatter(
        x=full_labels, y=[used.get(m, 0) for m in months], mode="lines+markers",
        line=dict(color=BLUE, width=3, shape="spline"),
        marker=dict(size=7, color="white", line=dict(color=BLUE, width=2)),
        fill="tozeroy",
        fillgradient=dict(type="vertical", colorscale=[[0, "rgba(11,132,216,0.0)"],
                                                       [1, "rgba(11,132,216,0.22)"]]),
        customdata=[used.get(m, 0) / (per_consumer.get(m) or 1) for m in months],
        hovertemplate="Consumption  <b>%{y:,.0f} m³</b>  ·  avg %{customdata:,.1f} m³ per consumer"
                      "<extra></extra>"))
    fig.update_yaxes(tickformat="~s", rangemode="tozero")
    chart(month_axis(style(fig, ROW2_H)))

with r2b, st.container(key="card-purok"):
    card_title("By Purok", f"m³ · {month_chip}" if month_chip else "m³")
    period_use = consumption[consumption["reading_month"] == month_filter] if month_filter else consumption
    by_purok = (period_use.groupby("purok_label")["consumption_cbm"].sum()
                .reindex(chosen_puroks or puroks).fillna(0)[::-1])
    fig = go.Figure(go.Bar(
        x=by_purok.values, y=by_purok.index, orientation="h", marker_color=BLUE,
        text=[f"{v:,.0f}" for v in by_purok.values], textposition="inside",
        insidetextanchor="end", textfont=dict(color="white", size=11),
        customdata=by_purok.values / (by_purok.sum() or 1) * 100,
        hovertemplate="<b>%{y}</b><br>%{x:,.0f} m³ · %{customdata:.1f}% of total<extra></extra>"))
    fig.update_xaxes(showgrid=False, showticklabels=False)
    fig.update_layout(bargap=0.3, uniformtext=dict(minsize=9, mode="hide"))
    chart(style(fig, ROW2_H))

with r2c, st.container(key="card-methods"):
    card_title("Payment Methods", month_chip)
    period_pay = payments[payments["payment_month"] == month_filter] if month_filter else payments
    by_method = period_pay.groupby("payment_method").agg(
        count=("payment_key", "count"), amount=("total_paid", "sum")).sort_values("count", ascending=False)
    names = ["GCash" if m == "GCASH" else m.title() for m in by_method.index]
    colors = METHOD_COLORS[: len(by_method)]
    total = int(by_method["count"].sum())
    chart(donut(names, by_method["count"].tolist(), colors, f"{total:,}", "payments", ROW2_H - 70,
                hover=[f"<b>{n}</b><br>{cnt:,} payments · {cnt / (total or 1):.0%}<br>{peso(amt)} collected"
                       for n, cnt, amt in zip(names, by_method["count"], by_method["amount"])]))
    keys([(c, f"{n} · {cnt / (total or 1):.0%}", peso(amt))
          for n, c, cnt, amt in zip(names, colors, by_method["count"], by_method["amount"])])

# Row 3: Flagged accounts (full width)
PAGE_SIZE = 10


def initials(name: str) -> str:
    parts = [p for p in str(name).split() if p[:1].isalpha()]
    return html.escape((parts[0][0] + (parts[-1][0] if len(parts) > 1 else "")).upper()) if parts else "?"


with st.container(key="card-flagged"):
    accounts = (flagged.groupby(["consumer_id", "full_name", "purok_label"])
                .agg(bills=("billing_key", "count"), balance=("remaining_balance", "sum"),
                     oldest=("due_date", "min"), days=("days_overdue", "max"))
                .reset_index().sort_values("balance", ascending=False).reset_index(drop=True))
    accounts["rank"] = accounts.index + 1          # rank by balance, kept when searching

    t_head, t_search = st.columns([3, 1.3], vertical_alignment="center")
    with t_head:
        card_title("Flagged Accounts", f"{len(accounts):,} consumers")
    with t_search, st.container(key="tablesearch"):
        query = st.text_input("Search", placeholder="Search name or ID",
                              label_visibility="collapsed", icon=":material/search:").strip().lower()
    if query:
        accounts = accounts[accounts["full_name"].str.lower().str.contains(query, regex=False)
                            | accounts["consumer_id"].astype(str).str.startswith(query)]

    # back to page 1 whenever the filters or the search change
    signature = (year, month_choice, tuple(chosen_puroks), query)
    if st.session_state.get("flag_sig") != signature:
        st.session_state["flag_sig"], st.session_state["flag_page"] = signature, 0
    pages = max(1, -(-len(accounts) // PAGE_SIZE))
    page = min(st.session_state.get("flag_page", 0), pages - 1)
    shown = accounts.iloc[page * PAGE_SIZE:(page + 1) * PAGE_SIZE]

    if shown.empty:
        st.html('<p class="ww-empty">No flagged accounts match this selection.</p>')
    else:
        top_balance = accounts["balance"].max() or 1
        rows = "".join(
            f'<tr><td class="rank">{r.rank}</td>'
            f'<td><div class="ww-person"><div class="ww-avatar">{initials(r.full_name)}</div>'
            f'<div><b>{html.escape(str(r.full_name))}</b><small>ID {r.consumer_id}</small></div></div></td>'
            f'<td><span class="ww-tag">{html.escape(r.purok_label)}</span></td>'
            f'<td class="num">{pill(f"{r.bills} bills", "red" if r.bills >= 4 else "amber")}</td>'
            f'<td class="num">{r.oldest:%b %d, %Y}'
            f'<small class="{"ww-late-red" if (r.days or 0) >= 90 else "ww-late-amber" if (r.days or 0) >= 30 else ""}">'
            f'{int(r.days or 0)} days overdue</small></td>'
            f'<td class="num"><b>{peso(r.balance)}</b>'
            f'<div class="ww-meter"><i style="width:{r.balance / top_balance * 100:.0f}%"></i></div></td></tr>'
            for r in shown.itertuples())
        st.html('<div class="ww-scroll"><table class="ww-table"><thead><tr><th>#</th><th>Consumer</th>'
                '<th>Purok</th><th class="num">Unpaid</th><th class="num">Oldest due</th>'
                f'<th class="num">Balance</th></tr></thead><tbody>{rows}</tbody></table></div>')

    # pager: "Showing 1–10 of 73"  ‹ Page 1 of 8 ›
    p_info, p_nav = st.columns([2, 1], vertical_alignment="center")
    first = page * PAGE_SIZE + 1 if len(accounts) else 0
    p_info.html(f'<div class="ww-count" style="padding:4px 8px 10px">Showing <b>{first}–'
                f'{page * PAGE_SIZE + len(shown)}</b> of <b>{len(accounts):,}</b> accounts</div>')
    with p_nav, st.container(key="pager", horizontal=True, horizontal_alignment="right",
                             vertical_alignment="center", gap="small"):
        if st.button("", icon=":material/chevron_left:", key="pg_prev", disabled=page == 0,
                     help="Previous page"):
            st.session_state["flag_page"] = page - 1
            st.rerun()
        st.html(f'<div class="ww-count">Page <b>{page + 1}</b> of <b>{pages}</b></div>', width="content")
        if st.button("", icon=":material/chevron_right:", key="pg_next", disabled=page >= pages - 1,
                     help="Next page"):
            st.session_state["flag_page"] = page + 1
            st.rerun()
