"""BankLake design system: one stylesheet. Charcoal header, light neutral workspace, white surfaces, sans-serif type; green only for success and highlights."""
import streamlit as st

NAVY, NAVY_2, ACCENT, INK, MUTED, LINE = "#0D0D0D", "#262626", "#0D0D0D", "#1A1A1A", "#4B5563", "#E4E7E6"
GOLD, GREEN, RED, PANEL, BG = "#8A5A12", "#1F7A55", "#A62626", "#F3F4F4", "#F5F6F6"
LIME = "#86BC25"
STATUS = {  # status -> (text colour, background)
    "SUCCESS": ("#1E6B4B", "#E3F1EA"), "OK": ("#1E6B4B", "#E3F1EA"), "AVAILABLE": ("#1E6B4B", "#E3F1EA"), "PASS": ("#1E6B4B", "#E3F1EA"),
    "FAILED": ("#A62626", "#F8E4E2"), "FAIL": ("#A62626", "#F8E4E2"), "HIGH": ("#A62626", "#F8E4E2"),
    "RUNNING": ("#2F5D8A", "#E3ECF5"), "BLOCKED": ("#8A5A12", "#FBF0DC"), "MEDIUM": ("#8A5A12", "#FBF0DC"), "WARNING": ("#8A5A12", "#FBF0DC"),
    "SKIPPED": ("#5E6B7D", "#ECEFF3"), "NOT RUN": ("#5E6B7D", "#ECEFF3"), "LOW": ("#5E6B7D", "#ECEFF3"), "INFO": ("#2F5D8A", "#E3ECF5"),
    "COMPLETED": ("#1E6B4B", "#E3F1EA"), "READY": ("#1E6B4B", "#E3F1EA"), "NOT READY": ("#5E6B7D", "#ECEFF3"), "WARNINGS": ("#8A5A12", "#FBF0DC"), "NOT STARTED": ("#5E6B7D", "#ECEFF3"),
    "PARTIAL": ("#8A5A12", "#FBF0DC"), "NOT CONFIGURED": ("#5E6B7D", "#ECEFF3"), "PLANNED": ("#5E6B7D", "#ECEFF3"), "UNAVAILABLE": ("#5E6B7D", "#ECEFF3"),
    "NOT ENABLED": ("#5E6B7D", "#ECEFF3"), "NO DATA": ("#5E6B7D", "#ECEFF3"),
}

CSS = f"""
<style>
:root {{ --bl-font: Inter, -apple-system, "Segoe UI", Roboto, "Helvetica Neue", Arial, sans-serif; }}
html, body, [class*="css"] {{ font-size: 14px; font-family: var(--bl-font); }}
.stApp, .stApp *:not([data-testid="stIconMaterial"]):not([class*="material"]):not(svg):not(path) {{ font-family: var(--bl-font) !important; }}
.stApp {{ background:{BG}; color:{INK}; -webkit-font-smoothing:antialiased; }}
.block-container {{ padding: 3rem 2rem 2rem 2rem; max-width: 1480px; margin: 0 auto; }}
header[data-testid="stHeader"] {{ background: transparent; height: 2rem; }}
[data-testid="stToolbar"], [data-testid="stDecoration"], footer {{ display: none !important; }}
[data-testid="stSidebar"], [data-testid="stSidebarCollapsedControl"], [data-testid="collapsedControl"] {{ display: none !important; }}

/* type scale: 22 / 15 / 13 / 12 / 11 */
h1 {{ font-size: 1.5rem !important; font-weight: 650 !important; letter-spacing: -0.02em; color:{INK}; padding: 0.1rem 0 0.2rem 0 !important; }}
h2, h3 {{ font-size: 1.05rem !important; font-weight: 600 !important; letter-spacing:-0.005em; color: {INK}; margin-top: 0.8rem !important; }}
h4 {{ font-size: 0.93rem !important; font-weight: 600 !important; }}
p, li, label, .stMarkdown {{ font-size: 0.88rem; }}
[data-testid="stCaptionContainer"] {{ color: {MUTED}; font-size: .8rem; }}
hr {{ margin: .6rem 0; border-color:{LINE}; }}

/* top bar: charcoal, brand left, tabs, refresh right */
.st-key-bl_head {{ background:#111312; border-radius:6px; padding:.55rem .9rem; margin-bottom:1rem; }}
.st-key-bl_head [data-testid="stHorizontalBlock"] {{ align-items:center; }}
.st-key-bl_head [data-testid="stMarkdownContainer"], .st-key-bl_head [data-testid="stMarkdownContainer"] p {{ margin:0 !important; }}
.bl-brand2 svg {{ display:block; margin:0; flex:none; }}
.bl-brand2 p {{ margin:0; }}
.bl-brand2 {{ color:#fff; white-space:nowrap; display:flex; align-items:center; gap:.55rem; transform:translateY(5px); }}
.bl-brand2 .wm {{ color:#fff; font-size:1.15rem; font-weight:650; letter-spacing:-.01em; line-height:1; }}
.bl-brand2 .wm b {{ color:{LIME}; font-weight:650; }}
.st-key-bl_head [class*="st-key-step_"] {{ margin:0; }}
.st-key-bl_head [class*="st-key-step_"] button {{ background:transparent; border:none; border-bottom:2px solid transparent; border-radius:0; color:#9BA3A0; font-size:.8rem; font-weight:500; min-height:2rem; padding:.15rem .25rem; box-shadow:none; }}
.st-key-bl_head [class*="st-key-step_"] button:hover {{ color:#fff; background:transparent; }}
.st-key-bl_head [class*="st-key-step_"] button p {{ white-space:nowrap; font-size:.8rem; }}
.st-key-bl_head [class*="st-key-step_current_"] button {{ color:#fff; font-weight:600; border-bottom:2px solid {LIME}; cursor:default; }}
.st-key-bl_head .st-key-bl_refresh button {{ background:transparent; border:1px solid #3A3F3D; color:#D5DAD8; font-size:.76rem; min-height:1.9rem; padding:.05rem .5rem; border-radius:5px; }}
.st-key-bl_head .st-key-bl_refresh button:hover {{ border-color:#6B726F; color:#fff; }}

/* page header (Home) */
.bl-ph {{ display:flex; align-items:flex-end; justify-content:space-between; gap:2rem; margin:.1rem 0 1rem 0; }}
.bl-ph h1 {{ margin:0 !important; padding:0 !important; }}
.bl-ph .sub {{ color:{MUTED}; font-size:.86rem; margin-top:.15rem; max-width:46rem; }}
.bl-ph .meta {{ display:flex; gap:2rem; }}
.bl-ph .meta .k {{ font-size:.66rem; text-transform:uppercase; letter-spacing:.08em; color:{MUTED}; }}
.bl-ph .meta .v {{ font-size:.86rem; font-weight:550; color:{INK}; font-variant-numeric:tabular-nums; }}
.bl-ph .dot {{ display:inline-block; width:.45rem; height:.45rem; border-radius:50%; background:{GREEN}; margin-right:.35rem; vertical-align:middle; }}
.bl-ph .dot.off {{ background:#9AA3A0; }}

/* surfaces: white, one hairline border, no shadow */
.bl-card, .bl-kpi, .bl-panel, .bl-strip, .bl-node, .st-key-home_runner, .st-key-tr_card, .st-key-rp_head {{ background:#fff; border:1px solid {LINE}; border-radius:6px; }}
.bl-panel {{ padding:.85rem 1rem; }}
.bl-panel .ph {{ font-size:.7rem; text-transform:uppercase; letter-spacing:.08em; color:{MUTED}; margin-bottom:.4rem; }}
[data-testid="stVerticalBlockBorderWrapper"] {{ padding-bottom:.25rem; border-color:{LINE}; border-radius:6px; }}
[data-testid="stVerticalBlockBorderWrapper"] [data-testid="stMarkdownContainer"] {{ overflow:visible; }}
.st-key-tr_card, .st-key-rp_head {{ padding-bottom:.9rem !important; }}
div[data-testid="stDataFrame"] {{ border:1px solid {LINE}; border-radius:6px; }}
[data-testid="stExpander"] {{ border:1px solid {LINE}; border-radius:6px; background:#fff; }}
[data-testid="stExpander"] summary {{ font-size:.82rem; }}

/* controls */
button[kind="secondary"], button[kind="primary"] {{ border-radius:5px; font-size:.8rem; font-weight:500; padding:.15rem .7rem; min-height:2.1rem; }}
button[kind="secondary"] {{ border-color:{LINE}; background:#fff; color:{INK}; }}
button[kind="secondary"]:hover {{ border-color:#B9BFBD; color:{INK}; background:#FAFBFA; }}
button[kind="primary"] {{ background:#161817; border-color:#161817; color:#fff; }}
button[kind="primary"]:hover {{ background:#2A2D2C; border-color:#2A2D2C; color:#fff; }}
[data-testid="stTabs"] button {{ font-size:.82rem; }}
[data-testid="stImage"] button, [data-testid="stImage"] [data-testid="StyledFullScreenButton"] {{ display:none !important; }}

/* badges */
.bl-badge {{ display:inline-block; font-size:.64rem; font-weight:600; letter-spacing:.05em; padding:.1rem .45rem; border-radius:4px; white-space:nowrap; }}

/* strip / nodes / chips (Ingestion, Validation, Overview) */
.bl-strip {{ display:flex; margin:.2rem 0 .8rem 0; overflow:hidden; }}
.bl-strip > div {{ flex:1; padding:.6rem .85rem; border-right:1px solid {LINE}; }}
.bl-strip > div:last-child {{ border-right:none; }}
.bl-strip .k {{ font-size:.68rem; text-transform:uppercase; letter-spacing:.07em; color:{MUTED}; }}
.bl-strip .v {{ font-size:1.15rem; font-weight:600; color:{INK}; line-height:1.3; letter-spacing:-.01em; }}
.bl-strip .s {{ font-size:.76rem; color:{MUTED}; }}
.bl-node {{ border-top:2px solid #C5CBC9; padding:.55rem .65rem; min-height:11.5rem; }}
.bl-node.SUCCESS, .bl-node.AVAILABLE {{ border-top-color:{GREEN}; }}
.bl-node.FAILED {{ border-top-color:#B3392F; }}
.bl-node.RUNNING {{ border-top-color:#4A5551; }}
.bl-node.BLOCKED {{ border-top-color:#B98A2E; }}
.bl-node.sel {{ box-shadow: 0 0 0 2px #1F7A5533; }}
.bl-node .h {{ font-size:.7rem; font-weight:650; letter-spacing:.06em; color:{INK}; text-transform:uppercase; }}
.bl-node .sub {{ font-size:.66rem; color:{MUTED}; margin-bottom:.35rem; }}
.bl-node table {{ width:100%; border-collapse:collapse; margin-top:.3rem; }}
.bl-node td {{ font-size:.72rem; padding:.07rem 0; color:{INK}; }}
.bl-node td:first-child {{ color:{MUTED}; }}
.bl-node td:last-child {{ text-align:right; font-variant-numeric: tabular-nums; }}
.bl-warn {{ font-size:.66rem; color:#7A5410; background:#F8EFD9; border-radius:4px; padding:.06rem .35rem; white-space:nowrap; }}
.bl-arrow {{ display:flex; align-items:center; justify-content:center; height:11.5rem; color:#9AA3A0; font-size:1.1rem; }}
.bl-chips {{ display:flex; gap:.5rem; flex-wrap:wrap; margin-top:.2rem; }}
.bl-chip {{ flex:1; min-width:9rem; border:1px solid {LINE}; border-radius:6px; padding:.4rem .65rem; background:{PANEL}; }}
.bl-chip .h {{ font-size:.7rem; font-weight:600; color:{INK}; }}
.bl-chip .s {{ font-size:.68rem; color:{MUTED}; }}
.bl-note {{ border-left:2px solid #B98A2E; background:#FAF6EC; padding:.45rem .75rem; font-size:.8rem; color:#5A4513; margin:.3rem 0; border-radius:0 4px 4px 0; }}
.bl-k {{ font-size:.64rem; text-transform:uppercase; letter-spacing:.07em; color:{MUTED}; }}
.bl-v {{ font-size:.86rem; color:{INK}; overflow-wrap:anywhere; }}
.bl-v.b {{ font-weight:650; font-size:.93rem; }}
.bl-v.num {{ font-variant-numeric:tabular-nums; text-align:right; }}
.bl-err {{ color:{RED}; font-size:.78rem; padding-top:.3rem; border-top:1px solid {PANEL}; }}

/* run chain */
.bl-chain {{ display:flex; align-items:center; gap:.55rem; margin:.3rem 0 .4rem 0; font-size:.84rem; flex-wrap:wrap; }}
.bl-st {{ padding:.12rem .55rem; border-radius:999px; background:{PANEL}; color:#8A918F; }}
.bl-st.done {{ color:{GREEN}; background:#E8F3ED; font-weight:550; }}
.bl-st.now {{ color:#fff; background:#161817; font-weight:600; }}
.bl-st.next {{ color:#8A918F; }}
.bl-sep {{ color:#B5BBB9; font-size:.8rem; }}

/* home */
.st-key-home_runner {{ padding:.85rem 1rem .6rem !important; margin-bottom:.8rem; }}
.bl-next {{ font-size:.86rem; color:{INK}; }}
.bl-next small {{ display:block; color:{MUTED}; font-size:.78rem; margin-top:.1rem; }}
.bl-done {{ color:{GREEN}; font-weight:600; font-size:.86rem; padding:.2rem 0; }}
.bl-done.warn {{ color:{GOLD}; }}
.bl-card {{ padding:.8rem .95rem .5rem; margin-bottom:.5rem; }}
.bl-card .h {{ display:flex; align-items:center; gap:.55rem; margin-bottom:.4rem; }}
.bl-card .n {{ width:1.35rem; height:1.35rem; border-radius:5px; background:#161817; color:#fff; font-size:.7rem; font-weight:600; display:flex; align-items:center; justify-content:center; }}
.bl-card .t {{ font-weight:600; color:{INK}; flex:1; font-size:.9rem; }}
.bl-card .f {{ display:flex; justify-content:space-between; font-size:.82rem; color:{MUTED}; padding:.3rem 0; border-top:1px solid #EFF1F0; }}
.bl-card .f b {{ color:{INK}; font-weight:550; font-variant-numeric:tabular-nums; }}
.bl-kpi {{ padding:.8rem 1rem .7rem; margin-bottom:.6rem; min-height:6.4rem; }}
.bl-kpi .k {{ font-size:.68rem; text-transform:uppercase; letter-spacing:.07em; color:{MUTED}; }}
.bl-kpi .v {{ font-size:1.65rem; font-weight:600; color:{INK}; line-height:1.3; letter-spacing:-.02em; font-variant-numeric:tabular-nums; }}
.bl-kpi .s {{ font-size:.76rem; color:{MUTED}; }}
.bl-kpi.ok .v {{ color:{GREEN}; }}
.bl-feed {{ width:100%; border-collapse:collapse; }}
.bl-feed td {{ border:none; border-top:1px solid #EFF1F0; font-size:.78rem; padding:.4rem 0; color:{INK}; vertical-align:middle; }}
.bl-feed tr:first-child td {{ border-top:none; }}
.bl-feed, .bl-feed tr, .bl-feed th {{ border:none; }}
.bl-feed td.t {{ color:{MUTED}; white-space:nowrap; padding-right:.7rem; font-variant-numeric:tabular-nums; }}
.bl-feed td.r {{ text-align:right; font-variant-numeric:tabular-nums; color:{MUTED}; }}
.bl-sec {{ font-size:.7rem; text-transform:uppercase; letter-spacing:.08em; color:{MUTED}; margin:.4rem 0 .5rem 0; }}
.bl-stage {{ background:#fff; border:1px solid {LINE}; border-top:2px solid #C5CBC9; border-radius:6px; padding:.8rem .8rem .6rem; min-height:12.5rem; margin-bottom:.4rem; }}
.bl-stage.done {{ border-top-color:{GREEN}; }}
.bl-stage.live {{ border-top-color:#161817; box-shadow:0 0 0 2px #16181714; }}
.bl-stage .n {{ font-size:.66rem; color:{MUTED}; margin-bottom:.15rem; letter-spacing:.06em; }}
.bl-stage .t {{ font-weight:600; font-size:.92rem; color:{INK}; margin-bottom:.4rem; min-height:2.4em; }}
.bl-stage .rows {{ margin-top:.6rem; }}
.bl-stage .f {{ display:flex; justify-content:space-between; font-size:.8rem; color:{MUTED}; padding:.3rem 0; border-top:1px solid #EFF1F0; }}
.bl-stage .f b {{ color:{INK}; font-weight:550; font-variant-numeric:tabular-nums; }}
.bl-link {{ margin-top:5.2rem; text-align:center; color:#9AA3A0; font-size:1rem; }}
.bl-empty {{ color:{MUTED}; font-size:.82rem; padding:.4rem 0; }}
</style>
"""


def apply():
    st.markdown(CSS, unsafe_allow_html=True)
