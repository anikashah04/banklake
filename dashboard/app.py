"""BankLake: enterprise data platform console.   Run:  streamlit run dashboard/app.py

The console never runs Spark itself. Buttons launch `python main.py ...` as a subprocess; every view reads the
metadata database (SQLite) or the Parquet lake (DuckDB). Nothing shown here is hardcoded: statuses, counts and
timestamps all come from the execution logs and the lake. Features that are not built say so.
"""
import sys
from pathlib import Path

import streamlit as st

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

st.set_page_config(page_title="BankLake", page_icon=":material/database:", layout="wide", initial_sidebar_state="collapsed")

from bankui import helpers, nav, theme  # noqa: E402
from bankui.views import etl, home  # noqa: E402
from banklake import meta  # noqa: E402

meta.init_db()


@st.cache_resource
def _bootstrap() -> bool:
    """Cold start (Streamlit Cloud wipes the container when an app sleeps): if nothing was ever loaded, build the lake once in the background."""
    from banklake import pipeline_run, sources  # noqa: PLC0415
    if meta.query("SELECT 1 FROM ingestion_runs WHERE tables_ok > 0 LIMIT 1"):
        return False
    try:
        pipeline_run.start(sources.latest_business_date())
        return True
    except Exception:  # noqa: BLE001 - never block the page
        return False


_BOOTING = _bootstrap()
theme.apply()
st.logo(str(HERE / "assets" / "banklake_logo.svg"), size="large")

P = st.Page
pages = {
    "home": P(home.page, title="Home", icon=":material/home:", url_path="", default=True),
    "ingestion": P(etl.ingestion, title="Step 1: Ingestion", icon=":material/upload_file:", url_path="ingestion"),
    "transformation": P(etl.transformation, title="Step 2: Transformation", icon=":material/transform:", url_path="transformation"),
    "reporting": P(etl.reporting, title="Step 3: Reporting and BI", icon=":material/bar_chart:", url_path="reporting"),
    "validation": P(etl.validation, title="Step 4: Validation", icon=":material/fact_check:", url_path="validation"),
}
nav.PAGES.update(pages)
current = st.navigation(list(pages.values()), position="hidden")   # one navigation bar only: the step bar under the title

# ------------------------------------------------------------------ header: one navy bar, one row of tabs, compact Refresh
key = next((k for k, p in pages.items() if p is current), "home")
legacy_page = key == "validation"   # these two still show the run strip and Actions
FLOW = ["home", "ingestion", "transformation", "reporting", "validation"]
STEP_LABEL = {"home": "Home", "ingestion": "Step 1: Ingestion", "transformation": "Step 2: Transformation", "reporting": "Step 3: Reporting and BI", "validation": "Step 4: Validation"}
BRAND = ('<div class="bl-brand2"><svg width="34" height="34" viewBox="0 0 135 135" xmlns="http://www.w3.org/2000/svg">'
         '<rect x="2" y="2" width="131" height="131" rx="32" fill="#000" stroke="#86BC25" stroke-width="4"/><path d="M22 32H67H110V66" fill="none" stroke="#fff" stroke-width="3.5" stroke-linecap="round" stroke-linejoin="round"/><path d="M104 60L110 68L116 60" fill="none" stroke="#fff" stroke-width="3.5" stroke-linecap="round" stroke-linejoin="round"/><circle cx="22" cy="32" r="9" fill="#F58220"/><circle cx="67" cy="32" r="9" fill="#fff"/><circle cx="110" cy="32" r="9" fill="#86BC25"/><path d="M14 90q6.5-8 13 0t13 0t13 0t13 0t13 0t13 0t13 0t13 0" fill="none" stroke="#86BC25" stroke-width="6" stroke-linecap="round"/><path d="M14 110q6.5-8 13 0t13 0t13 0t13 0t13 0t13 0t13 0t13 0" fill="none" stroke="#fff" stroke-width="6" stroke-linecap="round"/></svg>'
         '<span class="wm">Bank<b>Lake</b></span></div>')
with st.container(key="bl_head"):
    cols = st.columns([1.7, 0.8, 1.3, 1.6, 1.7, 1.4, 0.9], gap="small", vertical_alignment="center")
    cols[0].markdown(BRAND, unsafe_allow_html=True)
    for col, (pk, label) in zip(cols[1:6], STEP_LABEL.items()):
        cls = "step_current" if pk == key else "step_other"
        if col.button(label, key=f"{cls}_{pk}", width="stretch") and pk != key:
            nav.open_page(pk)
    with cols[6]:
        if st.button("Refresh", key="bl_refresh", icon=":material/refresh:", width="stretch", help="Reload the logs and tables"):
            st.cache_data.clear()
            st.rerun()

if legacy_page:
    _, actions_col = st.columns([9, 1.2], vertical_alignment="center", gap="small")
    with actions_col.popover("Actions", width="stretch"):
        scale = st.radio("Sample data size", ["small", "full"], horizontal=True, key="act_scale", format_func=lambda x: "Small (~1,000 customers)" if x == "small" else "Full (10,000 customers)")
        if st.button("Generate sample data (resets the lake)", key="act_gen", width="stretch"):
            helpers.cli_seq(("reset",), ("generate", "--scale", scale))
        if st.button("Run all pipelines", key="act_run", width="stretch", type="primary"):
            helpers.cli_seq(("run",))
        if st.button("Add incremental batch", key="act_inc", width="stretch"):
            helpers.cli_seq(("generate", "--incremental"))
        if st.button("Add incremental batch with deletes", key="act_incd", width="stretch"):
            helpers.cli_seq(("generate", "--incremental", "--deletes"))
        if st.button("Run reconciliation", key="act_rec", width="stretch"):
            helpers.cli_seq(("reconcile",))

if "_last_action" in st.session_state:
    rc, cmd, out = st.session_state.pop("_last_action")
    (st.success if rc == 0 else st.error)(f"Finished: {cmd}" if rc == 0 else f"Finished with problems: {cmd}")
    with st.expander("Command output", expanded=(rc != 0)):
        st.code(out)

current.run()

