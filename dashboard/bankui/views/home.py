"""Home: the four steps of BankLake as cards with their live status, and one button that continues where the person left off.
Every number is read from the logs and the lake; nothing here is typed in."""
import html

import streamlit as st

from banklake import ingest, meta, pipeline_run
from banklake.transform import catalog, engine

from .. import flow, nav, state
from ..components import badge
from . import etl, report


def _facts():
    """What has been done so far, as plain numbers."""
    run = meta.query("SELECT business_date, status, tables_ok, tables_failed, tables_total FROM ingestion_runs ORDER BY rowid DESC LIMIT 1")
    through = flow.ingested_through()
    rd = (st.session_state.get(flow.KEY) or through)
    rd_s = rd.isoformat() if rd else None
    done = {"silver_merge": 0, "silver_transform": 0, "gold": 0}
    if rd_s:
        for r in meta.query("SELECT layer, count(DISTINCT target_table_name) n FROM layer_audit_log WHERE report_date=? AND status='SUCCESS' GROUP BY layer", (rd_s,)):
            if r["layer"] in done:
                done[r["layer"]] = r["n"]
    ready = 0
    if rd_s:
        for info in report.reports().values():
            ready += all((lambda st_: st_[0] == "done" and st_[1])(report.table_state(t, rd_s)) for t in info["tables"])   # loaded and not empty
    val = meta.query("SELECT run_id FROM reconciliation_results ORDER BY id DESC LIMIT 1")
    return dict(run=run[0] if run else None, through=through, rd=rd, done=done, ready=ready, validated=bool(val),
                total={k: sum(1 for p in catalog.PROCS if p["layer"] == k) for k in done}, n_reports=len(report.reports()))


def _card(n, title, state, metrics):
    body = "".join(f"<div class='f'><span>{html.escape(k)}</span><b>{html.escape(v)}</b></div>" for k, v in metrics)
    st.markdown(f"<div class='bl-card'><div class='h'><span class='n'>{n}</span><span class='t'>{html.escape(title)}</span>{badge(state)}</div>{body}</div>",
                unsafe_allow_html=True)


def _next_step(f):
    """The one thing to do next, from what has really happened."""
    if f["through"] is None:
        return "Start with Ingestion", "ingestion", "Nothing is loaded yet. Ingestion brings the source records into Bronze."
    t = f["done"]
    if t["gold"] == 0:
        return "Continue to Transformation", "transformation", f"Bronze holds data up to {f['through']:%d %b %Y}. Next, build Silver and Gold."
    if f["ready"] == 0:
        return "Continue to Transformation", "transformation", "Gold is only partly built. Finish the Gold layer to open the reports."
    return "Open Reporting", "reporting", f"{f['ready']} of {f['n_reports']} reports are ready for {f['rd']:%d %b %Y}."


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


def _kpis(f):
    d, t, v = f["done"], f["total"], etl._validation_summary()
    silver_done, silver_all = d["silver_merge"] + d["silver_transform"], t["silver_merge"] + t["silver_transform"]
    tiles = [("Loaded through", f"{f['through']:%d %b %Y}" if f["through"] else "-", "Bronze ingestion", False),
             ("Silver tables", f"{silver_done} / {silver_all}", "merge and transform", silver_done == silver_all and silver_all > 0),
             ("Gold tables", f"{d['gold']} / {t['gold']}", "reporting layer", d["gold"] == t["gold"] and t["gold"] > 0),
             ("Reports ready", f"{f['ready']} / {f['n_reports']}", f"report date {f['rd']:%d %b %Y}" if f["rd"] else "no report date", f["ready"] == f["n_reports"] and f["n_reports"] > 0),
             ("Checks passed", f"{v['passed']} / {v['total']}" if v else "-", v["run_id"] if v else "validation not run", bool(v) and v["passed"] == v["total"])]
    for col, (k, val, sub, ok) in zip(st.columns(5), tiles):
        col.markdown(f"<div class='bl-kpi{' ok' if ok else ''}'><div class='k'>{html.escape(k)}</div><div class='v'>{html.escape(val)}</div>"
                     f"<div class='s'>{html.escape(sub)}</div></div>", unsafe_allow_html=True)


def _activity():
    rows = meta.query("SELECT layer, target_table_name, report_date, status, output_count, timestamp FROM layer_audit_log ORDER BY rowid DESC LIMIT 9")
    if not rows:
        body = "<div class='bl-empty'>Nothing has run yet. Use Run Entire Pipeline to start.</div>"
    else:
        body = "<table class='bl-feed'>" + "".join(
            f"<tr><td class='t'>{html.escape(str(r['timestamp'])[5:16])}</td><td>{html.escape(str(r['target_table_name']))}</td>"
            f"<td>{badge(r['status'])}</td><td class='r'>{(r['output_count'] or 0):,} rows</td></tr>" for r in rows) + "</table>"
    st.markdown(f"<div class='bl-panel'><div class='ph'>Recent activity</div>{body}</div>", unsafe_allow_html=True)


def page():
    meta.init_db()
    f = _facts()
    _header()
    _kpis(f)
    label, target, why = _next_step(f)
    working = pipeline_run.busy()
    left, right = st.columns([2.1, 1], gap="medium")
    with left:
        _run_panel(label, target, "Run in progress" if working else why)
        run, d = f["run"], f["done"]
        t = f["total"]
        ing_state = "NOT STARTED" if not run else ("RUNNING" if ingest.running() else run["status"])
        ing_m = [("Loaded through", f"{f['through']:%d %b %Y}" if f["through"] else "-"),
                 ("Tables loaded", f"{run['tables_ok']} / {run['tables_total']}" if run else "-")]
        silver_done = d["silver_merge"] + d["silver_transform"]
        silver_all = t["silver_merge"] + t["silver_transform"]
        if f["rd"] is None:
            tr_state = "NOT STARTED"
        else:
            tr_state = "COMPLETED" if d["gold"] == t["gold"] and silver_done == silver_all else "NOT STARTED" if not (silver_done or d["gold"]) else "RUNNING" if engine.running() else "PARTIAL"
        tr_m = [("Silver tables", f"{silver_done} / {silver_all}"), ("Gold tables", f"{d['gold']} / {t['gold']}")]
        rp_state = "NOT READY" if f["ready"] == 0 else "READY"
        rp_m = [("Reports ready", f"{f['ready']} / {f['n_reports']}"), ("Report date", f"{f['rd']:%d %b %Y}" if f["rd"] else "-")]
        v = etl._validation_summary()
        va_state = "NOT STARTED" if not v else v["status"]
        va_m = [("Checks passed", f"{v['passed']} / {v['total']}" if v else "-"), ("Run", v["run_id"] if v else "-")]
        cards = [("1", "Ingestion", ing_state, ing_m, "ingestion", "Open Ingestion"),
                 ("2", "Transformation", tr_state, tr_m, "transformation", "Open Transformation"),
                 ("3", "Reporting and BI", rp_state, rp_m, "reporting", "Open Reporting"),
                 ("4", "Validation", va_state, va_m, "validation", "Open Validation")]
        for row in (cards[:2], cards[2:]):
            for col, (n, title, st_, metrics, page_key, btn) in zip(st.columns(2, gap="medium"), row):
                with col:
                    _card(n, title, st_, metrics)
                    if st.button(btn, key=f"home_{page_key}", width="stretch"):
                        nav.open_page(page_key)
    with right:
        _activity()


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


def _run_panel(label, target, why):
    busy = pipeline_run.busy()
    with st.container(border=True, key="home_runner"):
        t, c = st.columns([3, 1.2], vertical_alignment="center")
        t.markdown(f"<div class='bl-next'><b>Next step</b><small>{html.escape(why)}</small></div>", unsafe_allow_html=True)
        if c.button(label, width="stretch", key="home_continue", disabled=busy):
            nav.open_page(target)
        a, _mid, b = st.columns([1.2, 2.2, 1.4], vertical_alignment="bottom")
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
