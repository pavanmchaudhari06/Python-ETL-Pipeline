"""Professional Streamlit ETL Monitoring Dashboard for the Python ETL Pipeline."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

from src.config import ETL_DIR, INPUT_DIR, SUPPORTED_TYPES
from src.dashboard_service import (
    compute_overview_metrics,
    filter_log_entries,
    get_db_health,
    get_db_insights,
    list_input_queue,
    load_all_runs,
    parse_log_entries,
    save_uploaded_file,
    trigger_pipeline_run,
)

st.set_page_config(
    page_title="Python ETL Monitoring Dashboard",
    page_icon="📊",
    layout="wide",
    initial_sidebar_state="expanded",
)

CUSTOM_CSS = """
<style>
div[data-testid="stMetric"] {
    background: rgba(128, 128, 128, 0.06);
    border: 1px solid rgba(128, 128, 128, 0.18);
    border-radius: 10px;
    padding: 0.75rem 1rem;
}
.status-pill {
    display: inline-block;
    padding: 0.2rem 0.65rem;
    border-radius: 999px;
    font-size: 0.8rem;
    font-weight: 600;
}
.status-ok { background: #dcfce7; color: #166534; }
.status-warn { background: #fef9c3; color: #854d0e; }
.status-err { background: #fee2e2; color: #991b1b; }
</style>
"""
st.markdown(CUSTOM_CSS, unsafe_allow_html=True)


def _status_badge(label: str, ok: bool) -> str:
    cls = "status-ok" if ok else "status-err"
    return f'<span class="status-pill {cls}">{label}</span>'


@st.cache_data(ttl=30, show_spinner=False)
def _cached_db_health() -> tuple[bool, str]:
    return get_db_health()


@st.cache_data(ttl=30, show_spinner=False)
def _cached_db_insights(limit_recent: int) -> dict[str, Any]:
    return get_db_insights(limit_recent=limit_recent)


def _build_stage_funnel_chart(overview: dict[str, Any]) -> go.Figure:
    stages = [
        "Records Read",
        "Records Cleaned",
        "Records Inserted",
        "Duplicates Removed",
        "DB Conflicts Skipped",
        "Invalid Rows Dropped",
    ]
    values = [
        overview["records_read"],
        overview["records_cleaned"],
        overview["records_inserted"],
        overview["duplicates_removed"],
        overview["db_skipped"],
        overview["invalid_rows_dropped"],
    ]
    colors = ["#2563eb", "#0ea5e9", "#16a34a", "#f59e0b", "#8b5cf6", "#ef4444"]
    fig = go.Figure(
        go.Bar(
            x=stages,
            y=values,
            marker_color=colors,
            text=values,
            textposition="auto",
        )
    )
    fig.update_layout(
        title="ETL Pipeline Record Throughput & Filtering",
        xaxis_title="Pipeline Stage",
        yaxis_title="Record Count",
        height=370,
        margin=dict(l=20, r=20, t=50, b=20),
    )
    return fig


def _build_quality_breakdown_chart(runs: list[dict[str, Any]]) -> go.Figure:
    missing_totals: dict[str, int] = {}
    for run in runs:
        for file_item in run.get("files", []):
            for key, count in (file_item.get("missing_values") or {}).items():
                missing_totals[key] = missing_totals.get(key, 0) + int(count or 0)

    overview = compute_overview_metrics(runs)
    labels = [
        "Duplicates Removed (File)",
        "DB Conflicts Skipped",
        "Invalid Rows Dropped",
        "Invalid Dates (→ NULL)",
    ]
    counts = [
        overview["duplicates_removed"],
        overview["db_skipped"],
        overview["invalid_rows_dropped"],
        overview["invalid_dates"],
    ]
    for col_label, col_count in sorted(missing_totals.items()):
        labels.append(col_label)
        counts.append(col_count)

    df_quality = pd.DataFrame({"Issue": labels, "Count": counts})
    fig = px.bar(
        df_quality,
        x="Count",
        y="Issue",
        orientation="h",
        color="Count",
        color_continuous_scale="Blues",
        text="Count",
        title="Data Quality Findings Across Selected Runs",
    )
    fig.update_layout(
        height=370,
        margin=dict(l=20, r=20, t=50, b=20),
        coloraxis_showscale=False,
        yaxis=dict(autorange="reversed"),
    )
    return fig


def _build_run_trend_chart(runs: list[dict[str, Any]]) -> go.Figure:
    ordered = list(reversed(runs))
    df_trend = pd.DataFrame(
        [
            {
                "Run ID": r["run_id"],
                "Records Read": r.get("total_records_read", 0),
                "Records Cleaned": r.get("total_records_after_cleaning", 0),
                "Records Inserted": r.get("total_records_inserted", 0),
                "Skipped / Dropped": (
                    r.get("total_duplicates_removed", 0)
                    + r.get("total_duplicates_skipped_db", 0)
                    + r.get("total_invalid_rows_dropped", 0)
                ),
            }
            for r in ordered
        ]
    )
    fig = go.Figure()
    for col, color in [
        ("Records Read", "#2563eb"),
        ("Records Cleaned", "#0ea5e9"),
        ("Records Inserted", "#16a34a"),
        ("Skipped / Dropped", "#f59e0b"),
    ]:
        fig.add_trace(
            go.Scatter(
                x=df_trend["Run ID"],
                y=df_trend[col],
                mode="lines+markers",
                name=col,
                line=dict(color=color, width=2.5),
            )
        )
    fig.update_layout(
        title="Records Processed Per ETL Run",
        xaxis_title="Run ID",
        yaxis_title="Records",
        height=350,
        margin=dict(l=20, r=20, t=50, b=20),
        legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1),
    )
    return fig


def _render_sidebar(runs: list[dict[str, Any]]) -> tuple[str | None, bool, str]:
    st.sidebar.title("⚙️ ETL Control Panel")

    if st.sidebar.button("🔄 Refresh Dashboard", width="stretch"):
        st.cache_data.clear()
        st.rerun()

    st.sidebar.divider()
    st.sidebar.subheader("Pipeline Configuration")
    st.sidebar.caption(f"**Input Folder:** `{INPUT_DIR}`")
    st.sidebar.caption(f"**Runs Folder:** `{ETL_DIR}`")
    st.sidebar.caption(f"**Supported Types:** `{', '.join(SUPPORTED_TYPES)}`")

    st.sidebar.divider()
    selected_run_id: str | None = None
    if runs:
        run_ids = [r["run_id"] for r in runs]
        selected_run_id = st.sidebar.selectbox(
            "Inspect ETL Run",
            options=run_ids,
            index=0,
        )
    else:
        st.sidebar.info("No ETL runs recorded yet.")

    st.sidebar.divider()
    st.sidebar.subheader("PostgreSQL Health")
    db_ok, db_msg = _cached_db_health()
    st.sidebar.markdown(
        _status_badge("Connected" if db_ok else "Disconnected", db_ok),
        unsafe_allow_html=True,
    )
    st.sidebar.caption(db_msg)

    return selected_run_id, db_ok, db_msg


def _render_overview_kpis(overview: dict[str, Any]) -> None:
    c1, c2, c3, c4, c5, c6 = st.columns(6)
    c1.metric("ETL Runs", overview["total_runs"], f"{overview['success_rate']}% file pass")
    c2.metric("Records Read", overview["records_read"])
    c3.metric("Records Cleaned", overview["records_cleaned"])
    c4.metric("Records Inserted", overview["records_inserted"])
    c5.metric(
        "Records Skipped",
        overview["total_skipped"],
        help=(
            f"File duplicates: {overview['duplicates_removed']} | "
            f"DB conflicts: {overview['db_skipped']} | "
            f"Invalid dropped: {overview['invalid_rows_dropped']}"
        ),
    )
    c6.metric("Failed Files", overview["failed_files"])


def _render_overview_tab(
    runs: list[dict[str, Any]],
    selected_run: dict[str, Any] | None,
) -> None:
    if not runs:
        st.info("No ETL run history found yet. Trigger a run in the Pipeline Runner tab.")
        return

    scope = st.radio(
        "Chart Scope",
        options=["All Historical Runs", "Selected Run Only"],
        horizontal=True,
    )
    scoped_runs = (
        [selected_run]
        if (scope == "Selected Run Only" and selected_run is not None)
        else runs
    )
    scoped_overview = compute_overview_metrics(scoped_runs)

    col_left, col_right = st.columns(2)
    with col_left:
        st.plotly_chart(
            _build_stage_funnel_chart(scoped_overview),
            width="stretch",
        )
    with col_right:
        st.plotly_chart(
            _build_quality_breakdown_chart(scoped_runs),
            width="stretch",
        )

    st.plotly_chart(_build_run_trend_chart(runs), width="stretch")


def _render_runner_tab() -> None:
    st.subheader("Input File Queue & Pipeline Execution")

    queue_info = list_input_queue()
    col_q, col_u = st.columns([3, 2])

    with col_q:
        st.markdown("**Queued Input Files**")
        if not queue_info["exists"]:
            st.warning(f"Input folder `{INPUT_DIR}` does not exist yet.")
        elif queue_info["supported"]:
            queue_df = pd.DataFrame(queue_info["supported"]).drop(columns=["Path"])
            st.dataframe(queue_df, width="stretch", hide_index=True)
        else:
            st.info("No supported CSV or Excel files currently queued in `input/`.")

        if queue_info["unsupported"]:
            st.warning(
                "Unsupported files in input folder (ignored by ETL): "
                + ", ".join(queue_info["unsupported"])
            )

    with col_u:
        st.markdown("**Stage Additional Files**")
        uploaded_files = st.file_uploader(
            "Upload CSV or Excel (.xlsx) files to input queue",
            type=["csv", "xlsx"],
            accept_multiple_files=True,
        )
        if uploaded_files and st.button("📥 Add Uploaded Files to Queue"):
            saved = []
            for uf in uploaded_files:
                dest = save_uploaded_file(uf.name, uf.getvalue())
                saved.append(dest.name)
            st.success(f"Added to input queue: {', '.join(saved)}")
            st.rerun()

    st.divider()
    col_opt, col_btn = st.columns([2, 1])
    with col_opt:
        st.info(
            "Duplicate Strategy: **ON CONFLICT (OrderID) DO NOTHING** "
            "(existing PostgreSQL records are never overwritten)."
        )
    with col_btn:
        run_clicked = st.button(
            "🚀 Run ETL Pipeline",
            type="primary",
            width="stretch",
        )

    if run_clicked:
        with st.spinner("Executing ETL pipeline..."):
            result = trigger_pipeline_run(on_conflict="ignore")
        st.cache_data.clear()

        status = result.get("status", "Unknown")
        if status == "Success":
            st.success(f"Run `{result['run_id']}` finished with status: **{status}**")
        elif status in ("Partial Success", "No Files"):
            st.warning(f"Run `{result['run_id']}` finished with status: **{status}**")
        else:
            st.error(
                f"Run `{result['run_id']}` failed: {result.get('error', status)}"
            )

        if result.get("reports"):
            st.dataframe(
                pd.DataFrame(result["reports"])[
                    [
                        "file_name",
                        "status",
                        "records_read",
                        "records_after_cleaning",
                        "records_inserted",
                        "duplicates_removed",
                        "duplicates_skipped_db",
                        "invalid_rows_dropped",
                        "invalid_dates",
                        "duration_seconds",
                        "error_message",
                    ]
                ],
                width="stretch",
                hide_index=True,
            )


def _render_history_tab(
    runs: list[dict[str, Any]],
    selected_run: dict[str, Any] | None,
) -> None:
    st.subheader("ETL Run History & Reports")
    if not runs:
        st.info("No runs available yet.")
        return

    status_filter = st.multiselect(
        "Filter Runs by Status",
        options=sorted({r.get("status", "Unknown") for r in runs}),
        default=sorted({r.get("status", "Unknown") for r in runs}),
    )
    filtered_runs = [r for r in runs if r.get("status") in status_filter]

    if not filtered_runs:
        st.info("No runs match the selected status filter.")
    else:
        runs_table = pd.DataFrame(
            [
                {
                    "Run ID": r["run_id"],
                    "Status": r["status"],
                    "Start Time": r.get("start_time", ""),
                    "Duration (s)": r.get("duration_seconds", 0.0),
                    "Files": r.get("total_files", 0),
                    "Succeeded": r.get("succeeded_files", 0),
                    "Failed": r.get("failed_files", 0),
                    "Read": r.get("total_records_read", 0),
                    "Cleaned": r.get("total_records_after_cleaning", 0),
                    "Inserted": r.get("total_records_inserted", 0),
                    "DB Skipped": r.get("total_duplicates_skipped_db", 0),
                    "Invalid Dropped": r.get("total_invalid_rows_dropped", 0),
                    "Format": "Legacy" if r.get("is_legacy") else "Standard",
                }
                for r in filtered_runs
            ]
        )
        st.dataframe(runs_table, width="stretch", hide_index=True)

    if selected_run is None:
        return

    st.divider()
    st.markdown(f"### Selected Run Details: `{selected_run['run_id']}`")
    files = selected_run.get("files", [])

    dl_col1, dl_col2 = st.columns(2)
    with dl_col1:
        st.download_button(
            label="⬇️ Download Run Summary (JSON)",
            data=json.dumps(selected_run, indent=2, default=str),
            file_name=f"run_summary_{selected_run['run_id']}.json",
            mime="application/json",
            width="stretch",
        )
    with dl_col2:
        files_df = pd.DataFrame(files) if files else pd.DataFrame()
        st.download_button(
            label="⬇️ Download Run File Metrics (CSV)",
            data=files_df.to_csv(index=False) if not files_df.empty else "",
            file_name=f"run_files_{selected_run['run_id']}.csv",
            mime="text/csv",
            disabled=files_df.empty,
            width="stretch",
        )

    if files:
        display_cols = [
            col
            for col in (
                "file_name",
                "status",
                "records_read",
                "duplicates_removed",
                "invalid_dates",
                "invalid_rows_dropped",
                "records_after_cleaning",
                "records_inserted",
                "duplicates_skipped_db",
                "duration_seconds",
                "error_message",
            )
            if col in files_df.columns
        ]
        st.dataframe(files_df[display_cols], width="stretch", hide_index=True)

        chosen_file = st.selectbox(
            "Download or Inspect Individual File Report",
            options=[f["file_name"] for f in files],
        )
        file_obj = next((f for f in files if f["file_name"] == chosen_file), None)
        if file_obj:
            c_left, c_right = st.columns(2)
            with c_left:
                st.markdown("**Missing Values & Warnings**")
                st.json(
                    {
                        "missing_values": file_obj.get("missing_values", {}),
                        "warnings": file_obj.get("warnings", []),
                        "archived_path": file_obj.get("archived_path", ""),
                    }
                )
            with c_right:
                st.markdown("**Export File Report**")
                raw_report_path = str(file_obj.get("report_path") or "").strip()
                if raw_report_path and Path(raw_report_path).is_file():
                    csv_bytes = Path(raw_report_path).read_bytes()
                else:
                    csv_bytes = pd.DataFrame(
                        {"Metrics": list(file_obj.keys()), "Values": list(file_obj.values())}
                    ).to_csv(index=False).encode("utf-8")

                st.download_button(
                    label=f"⬇️ Download {chosen_file} Report (CSV)",
                    data=csv_bytes,
                    file_name=f"{chosen_file}_report.csv",
                    mime="text/csv",
                    width="stretch",
                )
                st.download_button(
                    label=f"⬇️ Download {chosen_file} Report (JSON)",
                    data=json.dumps(file_obj, indent=2, default=str),
                    file_name=f"{chosen_file}_report.json",
                    mime="application/json",
                    width="stretch",
                )

    else:
        st.info("No files were processed in this run.")

    if selected_run.get("archived_files"):
        st.caption(
            "**Archived Files:** " + ", ".join(selected_run["archived_files"])
        )


def _render_database_insights_tab(db_ok: bool, db_msg: str) -> None:
    st.subheader("PostgreSQL Sales Data Insights (Read-Only)")
    if not db_ok:
        st.warning(
            f"Read-only database insights unavailable while PostgreSQL is disconnected: {db_msg}"
        )
        st.info(
            "All local ETL monitoring features (Overview charts, Input Queue, Run History, "
            "Reports, and Log Viewer) continue to work offline."
        )
        if st.button("🔄 Retry PostgreSQL Connection"):
            st.cache_data.clear()
            st.rerun()
        return

    limit_recent = st.slider("Recent Orders Preview Limit", 10, 200, 50, step=10)
    insights = _cached_db_insights(limit_recent)

    if not insights["connected"]:
        st.warning(
            f"Read-only database insights unavailable: {insights['error']}"
        )
        return

    kpis = insights["kpis"]
    k1, k2, k3, k4, k5 = st.columns(5)
    k1.metric("Stored Orders", f"{kpis['total_orders']:,}")
    k2.metric("Units Sold", f"{kpis['total_units']:,}")
    k3.metric("Total Sales", f"{kpis['total_sales']:,.2f}")
    k4.metric("Total Profit", f"{kpis['total_profit']:,.2f}")
    k5.metric(
        "SQL NULL Fields",
        f"{kpis['null_order_dates']} dates / {kpis['null_profits']} profit",
    )

    if kpis["min_order_date"] or kpis["max_order_date"]:
        st.caption(
            f"OrderDate coverage: **{kpis['min_order_date']}** to **{kpis['max_order_date']}**"
        )

    c1, c2 = st.columns(2)
    with c1:
        if insights["by_category"]:
            cat_df = pd.DataFrame(insights["by_category"])
            fig_cat = px.bar(
                cat_df,
                x="Category",
                y=["Sales", "Profit"],
                barmode="group",
                title="Sales & Profit by Category",
            )
            fig_cat.update_layout(height=360, margin=dict(l=20, r=20, t=50, b=20))
            st.plotly_chart(fig_cat, width="stretch")
        else:
            st.info("No category data found in `sales_data`.")

    with c2:
        if insights["by_city"]:
            city_df = pd.DataFrame(insights["by_city"])
            fig_city = px.bar(
                city_df,
                x="Sales",
                y="City",
                orientation="h",
                color="Profit",
                color_continuous_scale="Teal",
                title="Top Cities by Sales",
            )
            fig_city.update_layout(
                height=360,
                margin=dict(l=20, r=20, t=50, b=20),
                yaxis=dict(autorange="reversed"),
            )
            st.plotly_chart(fig_city, width="stretch")
        else:
            st.info("No city data found in `sales_data`.")

    st.markdown("**Recent Records in `sales_data`**")
    if insights["recent_orders"]:
        orders_df = pd.DataFrame(insights["recent_orders"])
        st.dataframe(orders_df, width="stretch", hide_index=True)
    else:
        st.info("The `sales_data` table currently contains 0 rows.")


def _render_logs_tab(
    runs: list[dict[str, Any]],
    selected_run: dict[str, Any] | None,
) -> None:
    st.subheader("Searchable ETL Log Viewer")
    if not runs:
        st.info("No run logs available yet.")
        return

    run_map = {r["run_id"]: r for r in runs}
    default_idx = (
        list(run_map.keys()).index(selected_run["run_id"])
        if selected_run and selected_run["run_id"] in run_map
        else 0
    )
    chosen_id = st.selectbox(
        "Select Run Log",
        options=list(run_map.keys()),
        index=default_idx,
        key="log_run_selector",
    )
    log_file = run_map[chosen_id].get("log_file", "")

    if not log_file or not Path(log_file).is_file():
        st.warning(f"No `etl.log` file found for run `{chosen_id}`.")
        return

    entries = parse_log_entries(log_file)
    c_lvl, c_search, c_dl = st.columns([1, 2, 1])
    with c_lvl:
        level = st.selectbox("Log Level", options=["ALL", "INFO", "WARNING", "ERROR"])
    with c_search:
        query = st.text_input("Search Log Messages", placeholder="Filter by filename, error, or keyword...")
    with c_dl:
        st.write("")
        st.download_button(
            "⬇️ Download etl.log",
            data=Path(log_file).read_bytes(),
            file_name=f"{chosen_id}_etl.log",
            mime="text/plain",
            width="stretch",
        )

    info_cnt = sum(1 for e in entries if e["level"] == "INFO")
    warn_cnt = sum(1 for e in entries if e["level"] == "WARNING")
    err_cnt = sum(1 for e in entries if e["level"] in ("ERROR", "CRITICAL"))
    st.caption(
        f"Log entries: **{len(entries)}** total | INFO: **{info_cnt}** | WARNING: **{warn_cnt}** | ERROR: **{err_cnt}**"
    )

    filtered = filter_log_entries(entries, level=level, search_query=query)
    if not filtered:
        st.info("No log lines match the current filter.")
    else:
        st.code("\n".join(e["raw"] for e in filtered), language="log")


def main() -> None:
    st.title("📊 Python ETL Pipeline — Monitoring Dashboard")
    st.caption(
        "Operational visibility for CSV/Excel ingestion, data cleaning, PostgreSQL loading, and run artifacts."
    )

    runs = load_all_runs()
    overview = compute_overview_metrics(runs)
    _render_overview_kpis(overview)
    st.write("")

    selected_run_id, db_ok, db_msg = _render_sidebar(runs)
    selected_run = next(
        (r for r in runs if r["run_id"] == selected_run_id),
        runs[0] if runs else None,
    )

    tab_overview, tab_runner, tab_history, tab_db, tab_logs = st.tabs(
        [
            "📈 Overview & Quality",
            "🚀 Pipeline Runner",
            "🗂️ Run History & Reports",
            "🗄️ Database Insights",
            "📜 Log Viewer",
        ]
    )

    with tab_overview:
        _render_overview_tab(runs, selected_run)
    with tab_runner:
        _render_runner_tab()
    with tab_history:
        _render_history_tab(runs, selected_run)
    with tab_db:
        _render_database_insights_tab(db_ok, db_msg)
    with tab_logs:
        _render_logs_tab(runs, selected_run)


if __name__ == "__main__":
    main()
