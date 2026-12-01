"""Home: the four steps of BankLake as cards with their live status, and one button that continues where the person left off.
Every number is read from the logs and the lake; nothing here is typed in."""
import html
from datetime import date

import streamlit as st

from banklake import ingest, meta, pipeline_run
from banklake.transform import catalog, engine

from .. import flow, nav, state
from ..components import badge
from . import etl, report


def _facts(light=False, rd=None):
    """What has been done so far, as plain numbers."""
    run = meta.query("SELECT business_date, status, tables_ok, tables_failed, tables_total FROM ingestion_runs ORDER BY rowid DESC LIMIT 1")
    through = flow.ingested_through()
    rd = rd or (st.session_state.get(flow.KEY) or through)
    rd_s = rd.isoformat() if rd else None
    done = {"silver_merge": 0, "silver_transform": 0, "gold": 0}
    if rd_s:
        for r in meta.query("SELECT layer, count(DISTINCT target_table_name) n FROM layer_audit_log WHERE report_date=? AND status='SUCCESS' GROUP BY layer", (rd_s,)):
            if r["layer"] in done:
                done[r["layer"]] = r["n"]
    ready = 0
    if rd_s and not light:
        for info in report.reports().values():
            ready += all((lambda st_: st_[0] == "done" and st_[1])(report.table_state(t, rd_s)) for t in info["tables"])   # loaded and not empty
    val = meta.query("SELECT run_id FROM reconciliation_results ORDER BY id DESC LIMIT 1")
    return dict(run=run[0] if run else None, through=through, rd=rd, done=done, ready=ready, validated=bool(val),
                total={k: sum(1 for p in catalog.PROCS if p["layer"] == k) for k in done}, n_reports=len(report.reports()))


def _last_run():
    """Timestamp of the latest ingestion or layer run, from the logs (None when nothing has run)."""
    cands = []
    for q in ("SELECT max(end_ts) t FROM ingestion_runs", "SELECT max(timestamp) t FROM layer_audit_log"):
        try:
            t = meta.query(q)[0]["t"]
        except Exception:
            t = None
        if t:
            cands.append(str(t)[:19].replace("T", " "))
    return max(cands) if cands else None


def _header():
    env = "Development" if state.environment() == "LOCAL" else "AWS"
    last = _last_run()
    working = pipeline_run.busy()
    dot = "<span class='dot'></span>" if working or last else "<span class='dot off'></span>"
    st.markdown(
        "<div class='bl-ph'><div><h1>Data Lakehouse Overview</h1>"
        "<div class='sub'>An overview of ingestion, transformation, reporting and validation across the BankLake medallion layers.</div></div>"
        f"<div class='meta'><div><div class='k'>Environment</div><div class='v'>{dot}{env}</div></div>"
        f"<div><div class='k'>Last pipeline execution</div><div class='v'>{html.escape(last or 'No run yet')}</div></div></div></div>",
        unsafe_allow_html=True)


_SUB = {"silver_merge": "Silver Merge", "silver_transform": "Silver Transform", "gold": "Gold"}


def _layer_state(done, total, running):
    if running:
        return "RUNNING"
    return "COMPLETED" if total and done == total else "PARTIAL" if done else "NOT STARTED"


def _stages(f, run):
    """The seven boxes of the flow: (title, state, metrics, page to open, button label). All values come from the logs and the lake."""
    live = run if run and pipeline_run.running() else None
    stage = live["stage"] if live else None
    d, t = f["done"], f["total"]
    ing = f["run"]
    extracting = bool(live) and _extracting(live)
    src_n = meta.query("SELECT count(*) n FROM source_tables WHERE is_active='Y'")[0]["n"]
    out = []
    out.append(("Source", "RUNNING" if extracting else "COMPLETED" if f["through"] else "NOT STARTED",
                [("Source tables", f"{src_n}" if src_n else "-")], None, None))
    snap = ingest.current() if stage == "ingest" else None
    tabs = snap["tables"] if snap else []
    fin = sum(x["status"] in ("SUCCESS", "SKIPPED", "FAILED") for x in tabs)
    ing_state = ("NOT STARTED" if extracting else "RUNNING") if stage == "ingest" else "NOT STARTED" if not ing else ("RUNNING" if ingest.running() else ing["status"])
    if stage in ("silver", "gold") and f["through"]:
        ing_state = "COMPLETED"
    out.append(("Bronze Ingestion", ing_state,
                [("Loaded through", f"{f['through']:%d %b %Y}" if f["through"] else "-"),
                 ("Tables", f"{fin} / {len(tabs)}" if stage == "ingest" and tabs else f"{ing['tables_ok']} / {ing['tables_total']}" if ing else "-")],
                "ingestion", "Open Ingestion"))
    merge_run = stage == "silver" and d["silver_merge"] < t["silver_merge"]
    trans_run = stage == "silver" and not merge_run
    for key, running, label in (("silver_merge", merge_run, "Open Transformation"), ("silver_transform", trans_run, "Open Transformation"), ("gold", stage == "gold", "Open Transformation")):
        st_ = _layer_state(d[key], t[key], running)
        if live and not running and d[key] < t[key] and (stage == "ingest" or (key == "gold" and stage == "silver") or (key == "silver_transform" and stage == "ingest")):
            st_ = "NOT STARTED"
        out.append((_SUB[key], st_, [("Tables", f"{d[key]} / {t[key]}")], "transformation", label))
    out.append(("BI Reports", "NOT READY" if f["ready"] == 0 else "READY",
                [("Reports ready", f"{f['ready']} / {f['n_reports']}")], "reporting", "Open Reporting"))
    v = etl._validation_summary()
    out.append(("Validation", "NOT STARTED" if not v else v["status"],
                [("Checks passed", f"{v['passed']} / {v['total']}" if v else "-")], "validation", "Open Validation"))
    return out


def _boxes(light=False):
    run = pipeline_run.current()
    f = _facts(light=light, rd=date.fromisoformat(run["report_date"]) if run and pipeline_run.running() else None)
    stages = _stages(f, run)
    widths = []
    for i in range(len(stages)):
        widths += [1, 0.12] if i < len(stages) - 1 else [1]
    cols = st.columns(widths, gap="small", vertical_alignment="top")
    for i, (title, state, metrics, target, btn) in enumerate(stages):
        with cols[i * 2]:
            rows = "".join(f"<div class='f'><span>{html.escape(k)}</span><b>{html.escape(v)}</b></div>" for k, v in metrics)
            cls = " live" if state == "RUNNING" else " done" if state in ("COMPLETED", "READY") else ""
            st.markdown(f"<div class='bl-stage{cls}'><div class='n'>{i + 1}</div><div class='t'>{html.escape(title)}</div>{badge(state)}<div class='rows'>{rows}</div></div>", unsafe_allow_html=True)
            if target:
                if st.button(btn, key=f"home_{target}_{i}", width="stretch"):
                    nav.open_page(target)
        if i < len(stages) - 1:
            cols[i * 2 + 1].markdown("<div class='bl-link'>&rarr;</div>", unsafe_allow_html=True)


@st.fragment(run_every=0.5)
def _boxes_live():
    if not pipeline_run.running():
        st.rerun()
        return
    _boxes(light=True)


def page():
    meta.init_db()
    _header()
    _run_panel()
    st.markdown("<div class='bl-sec'>Pipeline</div>", unsafe_allow_html=True)
    if pipeline_run.running():
        _boxes_live()
    else:
        _boxes()


def _steps(run):
    """(label, state, done, total, note) for Ingestion, Silver and Gold, while or after a full run."""
    out = []
    if run["ingest_skipped"]:
        out.append(("Ingestion", "SKIPPED", 0, 0, "Bronze already holds this date"))
    else:
        snap = ingest.current()
        t = snap["tables"] if snap else []
        fin = sum(x["status"] in ("SUCCESS", "SKIPPED", "FAILED") for x in t)
        st_ = "RUNNING" if run["stage"] == "ingest" else "FAILED" if snap and snap["status"] == "FAILED" else "COMPLETED" if snap and snap["status"] == "SUCCESS" else "PARTIAL"
        out.append(("Ingestion", st_, fin, len(t), f"{fin} of {len(t)} tables"))
    en = engine.current()
    live = en["items"] if en and en["report_date"] == run["report_date"] else []
    groups = {"Silver": run["silver_items"] or (live if run["stage"] == "silver" else []),
              "Gold": [i for i in live if i["layer"] == "gold"] if run["stage"] in ("gold", "done") else []}
    for label, its in groups.items():
        fin = sum(i["status"] in ("SUCCESS", "FAILED", "BLOCKED") for i in its)
        if not its or fin == 0 and not (run["stage"] == label.lower()):
            out.append((label, "NOT STARTED", 0, len(its), "waiting"))
            continue
        bad = any(i["status"] in ("FAILED", "BLOCKED") for i in its)
        st_ = "RUNNING" if fin < len(its) else "PARTIAL" if bad else "COMPLETED"
        out.append((label, st_, fin, len(its), f"{fin} of {len(its)} tables"))
    return out


def _step_rows(run):
    """Overall fraction done across ingestion, Silver and Gold."""
    rows = _steps(run)
    done = sum(r[2] for r in rows)
    total = sum(r[3] for r in rows) or 1
    return done / total


def _extracting(run):
    """True from the start of a run until the first source table has landed in Bronze."""
    if run["stage"] != "ingest" or run["ingest_skipped"]:
        return False
    snap = ingest.current()
    t = snap["tables"] if snap else []
    return not any(x["status"] in ("SUCCESS", "SKIPPED", "FAILED") for x in t)


def _chain(run):
    """The path every run takes, with where it is now: Source Extraction, Bronze Ingestion, Silver, Gold."""
    names = ["Source Extraction", "Bronze Ingestion", "Silver", "Gold"]
    at = {"ingest": 1, "silver": 2, "gold": 3, "idle": -1}.get(run["stage"], 4)
    if _extracting(run):
        at = 0
    if run["ingest_skipped"]:
        at = max(at, 2)
    parts = []
    for i, n in enumerate(names):
        cls = "done" if i < at else "now" if i == at else "next"
        parts.append(f"<span class='bl-st {cls}'>{n}</span>")
    return "<div class='bl-chain'>" + "<span class='bl-sep'>&rarr;</span>".join(parts) + "</div>"


@st.fragment(run_every=0.5)
def _live():
    run = pipeline_run.current()
    if not run or not pipeline_run.running():
        st.rerun()
        return
    frac = _step_rows(run)
    st.markdown(_chain(run), unsafe_allow_html=True)
    st.progress(min(frac, 1.0), text={"ingest": "Extracting source records" if _extracting(run) else "Loading source records into Bronze", "silver": "Building Silver", "gold": "Building Gold"}.get(run["stage"], "Working"))


def _result(run, f):
    secs = (run["ended"] - run["started"]) if run.get("ended") else 0
    if run["status"] == "FAILED":
        st.error(run["error"] or "The run failed. Open Transformation to see which table stopped.")
        return
    rd = run["report_date"]
    ready = sum(all((lambda s_: s_[0] == "done" and s_[1])(report.table_state(t, rd)) for t in info["tables"]) for info in report.reports().values())
    line = f"Completed in {secs:,.0f}s · {ready}/{len(report.reports())} reports ready"
    if run["status"] == "SUCCESS":
        st.markdown(f"<div class='bl-done'>{line}</div>", unsafe_allow_html=True)
    else:
        gaps = len(run["failed"]) + len(run["skipped"])
        st.markdown(f"<div class='bl-done warn'>{line} · {gaps} table(s) need attention, see Transformation</div>", unsafe_allow_html=True)


def _run_panel():
    busy = pipeline_run.busy()
    with st.container(border=True, key="home_runner"):
        a, _mid, b = st.columns([1.2, 3.2, 1.4], vertical_alignment="bottom")
        with a:
            fresh = flow.ingested_through() is None
            rd = flow.pick_date("Run date", "home_date", default=flow.next_day_to_ingest() if fresh else None)
        go_ = b.button("Run Entire Pipeline", type="primary", key="home_run_all", disabled=busy, width="stretch")
        if go_:
            try:
                pipeline_run.start(rd)
            except ValueError as e:
                st.error(str(e))
                return
            st.rerun()
        run = pipeline_run.current()
        if run and pipeline_run.running():
            _live()
        elif run and run["stage"] == "done":
            _result(run, None)
        elif busy:
            st.info("Another run is in progress on the Ingestion or Transformation page.")
        else:
            st.markdown(_chain(dict(stage="idle", ingest_skipped=False)), unsafe_allow_html=True)
