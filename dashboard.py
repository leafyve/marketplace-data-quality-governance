"""Streamlit inspection of local releases, incidents and model lineage."""
import argparse
import os
from decimal import Decimal

import streamlit as st

from marketplace.governance import catalogue, dataset_edges, downstream, incident_csv, records
from marketplace.store import Store

parser = argparse.ArgumentParser()
parser.add_argument("--workspace", default=os.getenv("MKT_WORKSPACE", "workspace/local"))
args = parser.parse_args()
store = Store(args.workspace)

st.set_page_config(page_title="Marketplace Governance", page_icon="📊", layout="wide")
st.title("Marketplace Data Governance")
st.caption(f"Workspace · {store.path.name}")
if not store.db.is_file():
    st.info("Run the pipeline or open a workspace created by the PowerShell demo.")
    st.stop()


def table(rows, empty="No records."):
    if rows:
        display = [
            {key: str(value) if isinstance(value, Decimal) else value for key, value in row.items()}
            for row in rows
        ]
        st.dataframe(display, hide_index=True, width="stretch")
    else:
        st.info(empty)


def open_store():
    return store.open(read_only=True)


report_tab, runs_tab, issues_tab, catalog_tab = st.tabs(
    ["Payments report", "Pipeline runs", "Incident queue", "Catalogue and lineage"]
)
with report_tab:
    with open_store() as conn:
        daily = records(conn, "select * exclude(data_release_id) from published_daily order by event_date")
        release = records(conn, """
            select r.* from releases r join report_pointer p using (release_id)
        """)
        differences = records(conn, """
            select * exclude(data_release_id, release_id) from published_reconciliation
            where reconciliation_status <> 'matched' order by event_date, order_id
        """)
    if release:
        revision = release[0]
        st.caption(f"Release {revision['release_id']} · Definition {revision['kpi_version']}")
        kpi = sum(row["payments_kpi_brl"] for row in daily)
        unexplained = sum(row["unexplained_brl"] for row in daily)
        v1 = sum(row["recorded_brl"] for row in daily)
        v2 = sum(row["eligible_brl"] for row in daily)
        metrics = st.columns(3)
        metrics[0].metric("Published payments", f"BRL {kpi:,.2f}")
        metrics[1].metric("Unexplained differences", f"BRL {unexplained:,.2f}")
        metrics[2].metric("Orders", f"{sum(row['order_count'] for row in daily):,}")
        st.subheader("Daily totals")
        table(daily)
        st.subheader("KPI definition change")
        st.write("v1 includes payments on all orders. v2 excludes canceled and unavailable orders.")
        st.write(f"v1 · BRL {v1:,.2f}     |     v2 · BRL {v2:,.2f}     |     change · BRL {v2-v1:,.2f}")
        st.subheader("Order differences")
        table(differences, "All published orders reconcile.")
    else:
        st.info("No release has passed validation yet.")

with runs_tab:
    with open_store() as conn:
        runs = records(conn, "select * from runs order by started_at desc, rowid desc")
        releases = records(conn, "select * from releases order by published_at desc, rowid desc")
    table(runs)
    if runs:
        selected = st.selectbox("Inspect run", options=[row["run_id"] for row in runs],
                                format_func=lambda run: next(
                                    f"{row['status']} · {run[:10]}" for row in runs if row["run_id"] == run))
        with open_store() as conn:
            inputs = records(conn, """
                select d.* exclude(payload), i.disposition, i.observed_arrived_at
                from run_inputs i join deliveries d using (delivery_id) where i.run_id=?
                order by d.event_date, d.dataset
            """, [selected])
            findings = records(conn, "select * from findings where run_id=? order by rule_id", [selected])
        st.subheader("Source deliveries")
        table(inputs)
        st.subheader("Quality findings")
        table(findings)
    st.subheader("Release history")
    table(releases)

with issues_tab:
    with open_store() as conn:
        issues = records(conn, "select * from incident_queue order by opened_at desc, issue_id")
        history = records(conn, "select * from issue_events order by at_time desc, rowid desc")
    selection = st.selectbox("Status", ["All", "assigned", "resolved"])
    visible = [row for row in issues if selection in ("All", row["status"])]
    table(visible, "No incidents match this filter.")
    st.download_button("Export incident queue to CSV", incident_csv(visible).encode("utf-8-sig"),
                       file_name="incident-queue.csv", mime="text/csv", disabled=not visible)
    st.subheader("Issue history")
    table(history)

with catalog_tab:
    table(catalogue())
    with open_store() as conn:
        artifact_runs = records(conn, """
            select r.run_id, r.status from runs r
            where exists (select 1 from dbt_metadata m where m.run_id=r.run_id)
            order by r.started_at desc, r.rowid desc
        """)
    if artifact_runs:
        selected_artifact = st.selectbox("dbt artifact run", [row["run_id"] for row in artifact_runs],
                                         format_func=lambda run: run[:10])
        with open_store() as conn:
            nodes = records(conn, "select * from dbt_metadata where run_id=? order by unique_id",
                            [selected_artifact])
        st.subheader("Dataset lineage")
        edges = dataset_edges(nodes) + [("daily_payments", "published_daily")]
        st.graphviz_chart("digraph lineage { rankdir=LR; " + " ".join(
            f'"{left}" -> "{right}";' for left, right in edges) + " }")
        failed = [row for row in nodes if row["execution_status"] in ("fail", "warn")]
        if failed:
            import json
            selected_rule = st.selectbox("Trace a failed or warning rule",
                                         [json.loads(row["metadata"])["rule_id"] for row in failed])
            node, impact = downstream(nodes, selected_rule)
            st.write(f"{selected_rule} protects daily_payments.")
            table([{"upstream": left, "downstream": right} for left, right in impact])
            table([node])
        with st.expander("Extracted dbt metadata"):
            table(nodes)

