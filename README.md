# Retail Sales Lakehouse

## Return exposure

Open [Return exposure](http://127.0.0.1:8771/?page=analysis) after starting the portal below.
Returned value uses line price, not a confirmed refund. Rates exclude cancelled lines. The chart summarizes the snapshot; filters narrow the table and CSV export.
Run `python3 -m unittest test_decisions test_key_audit` for regression checks.

## Investigate record quality

Run `python3 portal.py` and open [Key audit](http://127.0.0.1:8771/?page=audit).
The audit checks **order_line_id** in the orders snapshot, not the entire upstream history.
Open **Replay lab** to compare a retry, a conflicting update and an incomplete key without changing source data.
Run `python3 -m unittest test_key_audit` to verify the rules.

```mermaid
flowchart LR
    A[orders snapshot] --> B{Complete key?}
    B -->|No| C[Missing key]
    B -->|Yes| D{Seen before?}
    D -->|No| E[Keep reference]
    D -->|Yes| F[Compare fields]
    F --> G[Replay or conflict]
```

## Interactive analytics application

Launch the full multi-page workspace with `python3 portal.py`, then open http://127.0.0.1:8771. See [PORTAL.md](PORTAL.md) for setup, data sources, and controls.


An independent portfolio project demonstrating a practical batch data engineering workflow with PySpark, Spark SQL and Delta Lake. The synthetic retail data simulates order corrections, returns, duplicate events and invalid records.

## Architecture

```mermaid
flowchart LR
    A[Raw JSONL order events] --> B[Bronze: raw JSON and provenance]
    B --> C[Parse and validate]
    C -->|Invalid| Q[Silver: quarantine]
    C -->|Valid| D[Silver: latest order line]
    D --> E[Gold: daily sales]
    C --> F[Gold: quality metrics]
    E --> G[SQL and BI consumers]
    F --> G
```

| Layer | Purpose |
|---|---|
| Bronze | Preserve every raw event, source path and SHA-256 fingerprint |
| Silver | Validate identifiers, timestamps, quantities, prices and statuses; deduplicate by order line |
| Quarantine | Preserve invalid input and all applicable rejection reasons |
| Gold | Aggregate daily regional sales, order counts, units and quality metrics |

## Technology

- Python, Apache Spark / PySpark, Spark SQL
- Delta Lake storage; a Parquet option for local development
- Databricks-compatible notebook and volume paths
- Automated integration tests via Python unittest and GitHub Actions

## Local quickstart

Requirements: Python 3.10/3.11, Java 17 and internet access for the first dependency installation and Delta JVM package resolution.

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
export SPARK_LOCAL_IP=127.0.0.1
export PYSPARK_SUBMIT_ARGS="--master local[2] pyspark-shell"
python -m src.pipeline --input data/raw --output warehouse --format delta
```

For a local run without Delta JVM dependencies, use `--format parquet`. Use separate output folders when switching storage formats.

### Test suite

```bash
python -m unittest discover -v
LAKEHOUSE_TEST_FORMAT=delta python -m unittest discover -v
```

The default test suite uses real Spark and Parquet. The second command uses Delta Lake. The GitHub Actions workflow is designed to run the Delta suite on push and pull request.
Local verification: all four Spark integration tests passed in Parquet mode. Delta configuration is included, but its test could not start in the development environment because Maven dependency downloads were unavailable. Run the Delta suite on GitHub or compatible Databricks compute before treating Delta execution as verified.

### Explore the output

```python
from src.pipeline import build_session

spark = build_session("delta")
spark.read.format("delta").load("warehouse/gold/daily_sales").createOrReplaceTempView("daily_sales")
spark.read.format("delta").load("warehouse/gold/quality_metrics").createOrReplaceTempView("quality_metrics")
spark.sql("SELECT * FROM daily_sales ORDER BY order_date, region").show()
spark.sql("SELECT * FROM quality_metrics").show()
spark.stop()
```

Additional reporting queries are in `sql/reporting.sql`.

## Sample result

The included 15 synthetic events contain 10 valid events and 5 invalid events. Three valid events are duplicates or superseded versions, leaving seven unique order lines. The daily sales measure totals **$625.00** across the five date/region groups. It counts only currently completed lines; cancelled and returned lines contribute zero.

| Date (UTC) | Region | Sales |
|---|---|---:|
| 2026-12-10 | CA | $75.00 |
| 2026-12-10 | NY | $0.00 |
| 2026-12-10 | TX | $210.00 |
| 2026-12-11 | CA | $240.00 |
| 2026-12-11 | TX | $100.00 |

These are deterministic demonstration results for synthetic data, not employer or production performance metrics.

## Databricks deployment walkthrough

1. Import the repository into a Databricks Git folder and open `databricks_demo.py` as a notebook. Attach compute with Spark 3.5 / compatible Delta Lake support (for example, a compatible Databricks Runtime). Do not install a second copy of Spark on Databricks.
2. Create or select a Unity Catalog volume where you have read/write permission, or use an appropriately configured storage location. Upload the two directories inside `data/raw`, preserving their contents.
3. Update the notebook widgets for the raw input and a separate output folder. The notebook imports the reusable module from the Git folder; if necessary, add the repository root to Python's module search path.
4. Run the notebook and inspect the sales and quarantine tables. To schedule it, use a Databricks Job with the same input and output parameters.
5. Use the verified output as a data source for a SQL report or BI tool. No actual cloud account, cloud deployment or dashboard is required for the local example.

Azure and AWS are deployment targets, not claims of completed deployment: configure your own secure storage and workload identity (e.g., ADLS Gen2 or S3 through appropriate external locations). Never commit credentials.

## Design decisions and limitations

- Full batch snapshot rebuild from immutable input history makes replay deterministic and captures late corrections; it is **not** a streaming or CDC implementation.
- The latest valid `updated_at` event wins; raw hash resolves equal-time conflicts deterministically. A newer invalid event is quarantined rather than replacing the last valid row. A production system should define stricter conflict resolution and alerting.
- Decimal currency avoids floating-point rounding. Region is a two-letter code, not a full geographic reference dataset.
- Table overwrites are independent; there is no atomic transaction spanning all five outputs. Use staged snapshots and a publication manifest for production-grade consistency. Do not run concurrent writes to the same output location.
- Counts of distinct orders are per date/region and should not be indiscriminately summed across groups. Revenue is a simplified completed-line sales measure, not a formal accounting ledger or refund calculation.
- No real customer data or employer code is included. This is a personal demonstration built with AI assistance; review and run it before presenting it in interviews.
- For scale, an incremental Delta MERGE, orchestration, monitoring, access controls, schema evolution policies and partition/compaction strategy would be logical next steps.

See [data dictionary](docs/data_dictionary.md) for the input and output contracts.
