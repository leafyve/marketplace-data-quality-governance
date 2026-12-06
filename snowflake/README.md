# Snowflake extension

This independent Temasek-focused example demonstrates controls that are useful for financial reporting review. It preserves staged input evidence, checks the same dbt rules and ties the visible report to a committed release record.

## Run in an authorized sandbox

The role needs a warehouse, an existing database, and permission to create a schema in that database. The runner creates a unique `MKT_DQ_…` schema and retains it for inspecting evidence. Use the organization's normal login flow and sandbox lifecycle. The example uses external-browser authentication and environment variables for connection settings. [Snowflake dbt profile reference](https://docs.getdbt.com/docs/local/connect-data-platform/snowflake-setup)

```powershell
$py = '.\.venv\Scripts\python.exe'
& $py -m pip install -r snowflake/requirements.txt
$env:SNOWFLAKE_ACCOUNT = '<account identifier>'
$env:SNOWFLAKE_USER = '<user>'
$env:SNOWFLAKE_ROLE = '<sandbox role>'
$env:SNOWFLAKE_DATABASE = '<sandbox database>'
$env:SNOWFLAKE_WAREHOUSE = '<warehouse>'
& $py -m marketplace.snowflake_demo --output workspace/snowflake-demo
```

The runner uses the Python contract and keeps original CSVs in the internal stage. It pushes typed CSVs to the stage, executes the [`COPY INTO` template](copy_into.sql) with `ABORT_STATEMENT`, records file checksums and validates the shared dbt models and 12 rules. It attempts a clean release, a duplicate rejection and a corrected release, with a simulated failure before commit. An identical-input signature check verifies the replay adds no release. [Snowflake COPY INTO reference](https://docs.snowflake.com/en/sql-reference/sql/copy-into-table)

Warehouse objects are created before publication. The publication transaction writes revision data, release metadata and the report pointer with DML. The runner uses an isolated schema and a single orchestrator for the representative batch. [Snowflake transaction reference](https://docs.snowflake.com/en/sql-reference/transactions)

| Verification scope | Status |
|---|---|
| Python contracts and local synthetic / Olist ingestion, dbt tests, reconciliation, rollback, issues and concurrency | Exercised on DuckDB |
| Snowflake profile and staging preparation | dbt-snowflake 1.12.6 parsed four models and 12 tests offline. The local fixture preparation emitted three typed CSVs and distinguished corrected and identical signatures. |
| Snowflake account, stage upload, COPY INTO, remote dbt execution and remote publication | Pending an authorized Snowflake connection |
| Production orchestration and governance history on Snowflake | The example covers one isolated synthetic batch; DuckDB owns the portfolio project’s full history and rollback implementation |

