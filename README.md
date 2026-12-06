# Marketplace Data Quality and Governance

A portfolio pipeline for payment reconciliation with Python, SQL, dbt and DuckDB. It preserves input versions, verifies candidate data and releases a purchase-date report with an audit trail. This is an independent demonstration prepared for a Temasek-focused interview. The synthetic fixture is fictional. The Olist evidence uses its publicly available historical dataset. [Olist data on Kaggle](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce)

## Run the demo

From the project directory in PowerShell, with Python 3.12 available through `py`:

```powershell
pwsh -NoProfile -File .\demo.ps1
```

The script creates a local virtual environment and installs the pinned packages on first use. Each invocation uses a new workspace and prints its path. The output shows a clean release, a duplicate rejection at the previous total, an assigned incident, a corrected replay, an identical rerun, a stale replay and a KPI definition change.

Open the dashboard with the workspace printed by the script:

```powershell
.\.venv\Scripts\python.exe -m streamlit run dashboard.py -- --workspace "<demo workspace>"
```

Use **Incident queue** to filter and download the CSV for Excel or Sheets. In **Catalogue and lineage**, select the rejected dbt run to trace `PAYMENT_KEY` through `raw_payments → payments_per_order → order_reconciliation → daily_payments → published_daily`. The failed rule, sample record, and corrective run are available from the incident and run tabs. [dbt artifact reference](https://docs.getdbt.com/reference/artifacts/run-results-json)

## Delivery and publication rules

| Concern | Policy |
|---|---|
| Delivery grain | A full replacement CSV for one source and purchase date. The first release for a date requires orders, items and payments. A correction can replace just one source. Header-only CSVs declare an explicit empty delivery. |
| Original evidence | The database keeps the exact delivered bytes, SHA-256, physical data-row count, file name, origin, declared UTC arrival, date, version and per-run disposition. The Olist splitter also retains exact copies and hashes of the three original unpartitioned CSVs. |
| Revision order | The source assigns a monotonically increasing integer for each date and dataset. Identical bytes at the accepted revision are an idempotent replay. Identical bytes under a newer revision advance the source watermark without recomputing the report. A reused revision with different bytes blocks. A delivery below an accepted watermark is recorded as stale regardless of its arrival time. A failed version can be retried with its original bytes. |
| Corrections and backfills | A real change normally builds only its purchase dates. Child rows are partitioned by their order's purchase date and must join within that date. Move an order across dates by supplying replacement partitions for both dates in one invocation. That operation checks order uniqueness against the unaffected dates. |
| Publication | dbt builds against a separate DuckDB candidate file. One transaction writes the approved partitions, release record, source watermarks and pointer. Unchanged dates keep their existing data revision. A workspace writer lock serializes CLI, Dagster and rollback. The report database is available to cooperating readers while dbt runs on the candidate file. |
| Rollback | An actor and reason are mandatory. The rollback creates a new audited revision pointing at an earlier release's partitions and KPI definition. Accepted source watermarks keep their latest values. Identical replay leaves the rollback in place, and the next data-changing run also brings any divergent rollback partitions back to the accepted source state. |

The input manifest is called `delivery.json`. Paths are filenames next to the manifest and each listed source declares its own version:

```json
{
  "event_date": "2025-01-01",
  "arrived_at": "2025-01-02T08:00:00+00:00",
  "origin": "synthetic",
  "files": {
    "orders": {"file": "orders.csv", "version": 1},
    "items": {"file": "items.csv", "version": 1},
    "payments": {"file": "payments.csv", "version": 1}
  }
}
```

Use `run` for one atomic set of non-overlapping manifests, `replay` to process revisions in arrival order, or `backfill` to publish one atomic set of selected dates. Backfill expects at most one revision per date and source. The simulated UTC `--as-of` clock rejects a declared arrival later than the run time. A file arriving after 12:00 UTC on the day after its purchase date produces a `LATE_FILE` warning. The order-volume baseline is the median of up to seven preceding delivered purchase-date partitions in the proposed source state. Three prior partitions are required. A drop below half that median warns. A zero baseline cannot trigger a drop, and insufficient history is recorded as informational.

Ingestion blocks missing or renamed required columns, missing IDs, invalid dates or types, and malformed amounts. dbt blocks invalid domains, duplicate business keys, and child rows without matching orders. Each finding stores a stable rule ID, severity, owner, affected batch, report and up to five examples. A successful corrective release records a resolution event and links the evidence to its run and revision.

## Reconciliation and KPI

`items_per_order` sums item price plus freight. `payments_per_order` sums payment sequences. The two aggregates join to orders at one row per order. Monetary inputs use `DECIMAL(18,2)`, with wider fixed-point totals. Differences are recorded payments minus expected item price plus freight.

- **v1** sums recorded payment values in BRL across all order statuses, grouped by the local order purchase date. Olist payment records have no settlement timestamp. The metric represents recorded payment value attributed to orders.
- **v2** excludes orders with status `canceled` or `unavailable`. The synthetic correction shows BRL 155.00 under v1 and BRL 125.00 under v2, a BRL 30.00 change from the same data revision.
- A delivered order with no item rows, no payment rows, or an absolute difference of at least BRL 10.00 blocks publication. This is a demonstration threshold chosen to make a materiality policy explicit.
- Other unexplained nonzero differences warn and record the signed amount per order. The report also shows the sum of absolute unexplained differences so opposite signs cannot hide exceptions. Canceled and unavailable order differences are shown as a distinct review category.

```powershell
$py = '.\.venv\Scripts\python.exe'
& $py -m marketplace.cli --workspace '<demo workspace>' rollback '<published revision id>' --actor 'Reviewer' --reason 'Validate recovery'
& $py -m marketplace.cli --workspace '<demo workspace>' set-kpi v2 --actor 'Finance Analytics' --reason 'Exclude canceled and unavailable orders'
```

## Olist backfill

Place the official `olist_orders_dataset.csv`, `olist_order_items_dataset.csv` and `olist_order_payments_dataset.csv` files in `data/olist`. Use a new delivery directory for preparation. The splitter preserves source values and adds deterministic simulated deliveries at 08:00 UTC the next day. An unmatched child row goes to a separate diagnostic delivery so relationship validation can surface it.

```powershell
$py = '.\.venv\Scripts\python.exe'
& $py -m marketplace.cli prepare-olist data/olist data/olist-inbox
& $py -m marketplace.cli --workspace workspace/olist-sample backfill data/olist-inbox --start 2017-01-05 --end 2017-01-10 --as-of 2018-10-20T12:00:00Z
& $py -m marketplace.cli --workspace workspace/olist-full backfill data/olist-inbox --as-of 2018-10-20T12:00:00Z
```

Read the full backfill's rejected candidate and finding examples from the Olist full workspace dashboard. The sample workspace has a separate published report.

### Investigate the publication gate

The [Olist reconciliation audit](reports/olist_reconciliation_audit.md) traces 99 blocked orders to the original CSVs. The audit runner uses a fresh workspace and validates the full source counts and totals against the candidate. It writes the detail to the local `reports/olist_reconciliation_audit.csv` file.

```powershell
.\.venv\Scripts\python.exe -m marketplace.olist_audit --olist data/olist --previous-workspace workspace/olist-full
```

Omit `--previous-workspace workspace/olist-full` on a fresh checkout. The optional comparison needs the original local run artifacts.

## Dagster and CI

The Dagster job and CLI invoke `run_pipeline`. The schedule evaluates arrivals in the previous 24 hours at 12:15 UTC and processes deliveries in arrival order, including late revisions to past dates. Set `MKT_WORKSPACE` and `MKT_INBOX` to select the runner's local directories. The examples below run the real job in-process, including an atomic backfill. [Dagster schedule reference](https://docs.dagster.io/guides/automate/schedules)

```powershell
$py = '.\.venv\Scripts\python.exe'
$clock = '2025-01-20T12:00:00Z'
$inbox = 'workspace/dagster-inbox'
foreach ($day in @('2025-01-01','2025-01-02','2025-01-03')) {
    & $py -m marketplace.cli fixture $inbox --day $day
}
& $py -m marketplace.orchestration --workspace workspace/dagster --as-of $clock run "$inbox/2025-01-01/v1/delivery.json"
& $py -m marketplace.orchestration --workspace workspace/dagster --as-of $clock backfill $inbox --start 2025-01-02 --end 2025-01-03
& $py -m pytest -q --junitxml=test-results/synthetic.xml
```

[The GitHub Actions workflow](.github/workflows/synthetic.yml) runs the synthetic suite and uploads the JUnit report even when tests fail. The local JUnit report recorded **10 passed** in **111.17 seconds**. GitHub-hosted execution is pending.

## Measured evidence

| Execution | Rows and dates | Observed result |
|---|---|---|
| Synthetic PowerShell demo | 15 archived rows across five source files, including the duplicate delivery and its correction | Clean BRL 150.00. Duplicate rejected at BRL 150.00. Corrected BRL 155.00 with a BRL 5.00 review difference. Identical and stale replay kept BRL 155.00. v2 published BRL 125.00. |
| Synthetic lifecycle test | Four orders over two initial dates | BRL 300.00 survived duplicate rejection and failure injected after the pointer update. Corrected total BRL 305.00. Only the corrected date rebuilt. Rollback restored BRL 300.00. |
| Synthetic Dagster job | Three dates and six orders | Initial run built one date. Local backfill built two dates. Published BRL 450.00 against BRL 450.00 expected. |
| Olist sample, 5–10 January 2017 | 57 orders, 59 item rows and 61 payment rows, 177 source rows | Published BRL 6,298.85 against BRL 6,298.85 expected, with BRL 0.00 unexplained. |
| Full Olist diagnostic | 99,441 orders, 112,650 item rows and 103,886 payment rows, 315,977 source rows across 634 dates | Rejected at validation. dbt found 99 blocking orders across 87 dates and 484 other unexplained orders across 290 dates. The volume check warned on 20 dates. |

The integration assertions cover duplicate and orphan payments, missing IDs, malformed amount, renamed columns, future and late arrival, low volume, invalid category and amount domain, material mismatch, source-revision collision, cross-date duplicate order IDs, serialized concurrent replay, rollback, issue evidence and dashboard rendering.

## Snowflake extension

The [Snowflake runbook](snowflake/README.md) includes the dbt profile, staged-file `COPY INTO` SQL, and a runner for the same synthetic data, dbt checks and transaction failure drill in a disposable Snowflake schema. DuckDB holds the verified incremental history, issue lifecycle and rollback evidence. The Snowflake adapter parsed four models and 12 tests locally. The staging preparation emitted three typed files and detected the difference between a correction and an identical replay. Live warehouse execution requires an authorized connection.

## Interview walkthrough

1. Start with the duplicate payment. The dbt compound-key test shows the offending sequence and the incident traces why it matters to the daily KPI. The last report stays at BRL 150.00.
2. Explain the hardest design decision. Source revision order and published report revision order have different jobs. A source watermark prevents old files from undoing a correction. An independent report pointer lets Finance roll back without weakening that protection.
3. Show the tests. The lifecycle test fails after writing the candidate rows and updating the pointer, then confirms the previous rows, revision count and source watermark survived. A retry changes one partition. Identical and stale replays add no report revisions. Two concurrent CLI processes produce one committed release. An audited rollback restores the prior report.
4. Finish with the Olist sample and full diagnostic. The same rules can publish a reconciled range and stop a larger historical load when the exceptions breach the stated policy.
