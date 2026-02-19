## Stock Market ETL to BigQuery with Airflow

### 1) Project Title & Overview

**Title**: Stock Market ETL to BigQuery with Airflow  
**One‑sentence summary**: A data engineering pipeline that extracts stock price data from a public API, transforms it, and loads it into Google BigQuery on a scheduled basis using Apache Airflow.  

**What it solves**:  
This project automates the collection and storage of historical and latest stock price data (OHLCV: open, high, low, close, volume). By landing this data in BigQuery with a consistent schema and predictable schedule, it becomes easy to power analytics, reporting, and BI dashboards without manual CSV downloads or ad‑hoc scripts.

---

### 2) Objectives & Scope

**Objectives**
- **Extract time‑series stock data**: Capture key OHLCV metrics and related metadata for one or more tickers.
- **Transform and clean raw API data**: Normalize field names, cast types, and ensure consistent timestamps.
- **Load into BigQuery**: Persist cleaned data into a partitioned BigQuery table optimized for analytical queries.
- **Orchestrate with Airflow**: Use an Apache Airflow DAG to coordinate extract, transform, and load steps.
- **Operate on a schedule**: Run on a recurring schedule (e.g., daily) with logging, retries, and observability.

**Out of scope**
- **Dashboard creation**: BI tooling (e.g., Looker Studio, Data Studio, Tableau) is not part of this repo.
- **Real‑time streaming**: The pipeline is batch‑oriented (e.g., daily), not a low‑latency streaming system.

---

### 3) Architecture & Data Flow

**High‑level data flow**

```mermaid
flowchart LR
    A[Public Stock API\n(e.g., Alpha Vantage)] --> B[Airflow Extract Task\nPython Operator]
    B --> C[Transform Logic\nPython Scripts]
    C --> D[(Optional) GCS Staging\nParquet/CSV Files]
    D --> E[BigQuery Load\nBQ Operator or Python Client]
    E --> F[Analytics / BI\n(External Tools)]
```

If GCS is not used, the transform step can stream rows directly into BigQuery.

**Components**
- **Data source (API)**:  
  A public stock price API (e.g., Alpha Vantage) that exposes time‑series endpoints for equities and indices.

- **Orchestration (Airflow)**:  
  An Airflow DAG (e.g., `stock_etl_dag`) scheduled by the Airflow scheduler. It manages:
  - Task ordering and dependencies  
  - Retries and failure notifications  
  - Logging and run history  

- **Transformation logic**:  
  Python scripts or inline functions that:
  - Normalize date formats and timezones  
  - Cast numeric fields to appropriate types  
  - Filter out invalid or missing data  

- **Target storage (BigQuery)**:  
  BigQuery dataset and tables (e.g., dataset `stock_market`, table `daily_prices`) storing cleaned OHLCV data, partitioned by date for efficient querying.

---

### 4) Tech Stack

| Layer               | Technology / Service                    |
|---------------------|-----------------------------------------|
| **Orchestration**   | Apache Airflow (local / Cloud Composer) |
| **Code**            | Python                                  |
| **Storage**         | Google BigQuery                         |
| **Optional Staging**| Google Cloud Storage (GCS)              |
| **API**             | Public Stock API (e.g., Alpha Vantage)  |
| **Deployment**      | Docker, docker‑compose, or Cloud Composer|

You can adapt exact versions to your environment (e.g., Airflow 2.x, Python 3.10+).

---

### 5) Data Source & API Info

> Note: Adjust the values below to match the specific provider you are using.

- **API provider**:  
  Example: **Alpha Vantage** — see official docs at `https://www.alphavantage.co/documentation/`.

- **Authentication / API key**:
  - Requires an API key passed as a query parameter (e.g., `apikey=YOUR_KEY`) or via headers.
  - Configure via Airflow connection, environment variable, or a secrets manager.

- **Rate limits & handling**:
  - Free tiers often limit the number of requests per minute and per day.
  - Strategies:
    - Batch tickers where supported by the API.  
    - Use Airflow task retries with exponential backoff.  
    - Sleep between requests or throttle concurrency.  

- **Example endpoint** (Alpha Vantage):
  - `TIME_SERIES_DAILY_ADJUSTED` for daily OHLCV:
    - Query params: `function=TIME_SERIES_DAILY_ADJUSTED`, `symbol=IBM`, `outputsize=full`, `datatype=json`.

- **Sample JSON structure** (simplified):

```json
{
  "Meta Data": {
    "1. Information": "Daily Prices (open, high, low, close) and Volumes",
    "2. Symbol": "IBM",
    "3. Last Refreshed": "2024-01-05",
    "4. Output Size": "Compact",
    "5. Time Zone": "US/Eastern"
  },
  "Time Series (Daily)": {
    "2024-01-05": {
      "1. open": "165.5000",
      "2. high": "167.0000",
      "3. low": "164.7500",
      "4. close": "166.2000",
      "5. volume": "3456789"
    }
  }
}
```

Typical fields: **date**, **open**, **high**, **low**, **close**, **adjusted_close** (if provided), **volume**.

---

### 6) ETL Process Details

#### A) Extract

- **What is extracted**
  - Time‑series daily stock prices (OHLCV) for a configurable list of tickers.

- **Parameters**
  - **Tickers**: e.g., `["AAPL", "GOOGL", "AMZN"]`.
  - **Time range**:
    - Historical load: full history (API permitting).  
    - Incremental load: from last loaded date up to today (based on the DAG run date).  

- **Rate limiting & reliability**
  - Sleep between API calls or implement a simple token bucket.
  - Airflow retries with exponential backoff if the API returns 429 or 5xx.

- **High‑level pseudo‑code**

```python
def extract_stock_data(ticker: str, start_date: str, end_date: str) -> list[dict]:
    # Call the external API
    response = call_stock_api(ticker=ticker, start_date=start_date, end_date=end_date)
    raw_rows = parse_response(response)
    return raw_rows
```

#### B) Transform

- **Transformations**
  - Normalize field names to snake_case (e.g., `1. open` → `open`).
  - Convert string prices to numeric types (e.g., `DECIMAL` / `FLOAT`).
  - Parse dates and ensure UTC or a consistent timezone.
  - Add metadata fields:
    - `ticker`  
    - `ingestion_timestamp` (time when the ETL ran)  
  - Filter out:
    - Irreconcilable or missing values.  
    - Dates outside the requested range.  

- **High‑level pseudo‑code**

```python
def transform_rows(raw_rows: list[dict], ticker: str) -> list[dict]:
    transformed = []
    for row in raw_rows:
        transformed.append(
            {
                "trade_date": parse_date(row["date"]),
                "ticker": ticker,
                "open": float(row["open"]),
                "high": float(row["high"]),
                "low": float(row["low"]),
                "close": float(row["close"]),
                "volume": int(row["volume"]),
                "ingestion_timestamp": current_utc_timestamp(),
            }
        )
    return transformed
```

#### C) Load

- **BigQuery target**
  - **Dataset**: e.g., `stock_market`
  - **Table**: e.g., `daily_prices`

- **Schema definition (example)**
  - `trade_date` — `DATE`
  - `ticker` — `STRING`
  - `open` — `NUMERIC` or `FLOAT`
  - `high` — `NUMERIC` or `FLOAT`
  - `low` — `NUMERIC` or `FLOAT`
  - `close` — `NUMERIC` or `FLOAT`
  - `volume` — `INT64`
  - `ingestion_timestamp` — `TIMESTAMP`

- **Partitioning & clustering**
  - **Partition by**: `trade_date` (ingestion or event date).  
  - **Cluster by** (optional): `ticker`.

- **High‑level load logic**
  - Option 1: Write transformed rows to GCS as Parquet / CSV, then load to BigQuery via Load Job.
  - Option 2: Use BigQuery Python client or Airflow `BigQueryInsertJobOperator` to insert rows directly.

```python
def load_to_bigquery(rows: list[dict], project_id: str, dataset: str, table: str) -> None:
    # Use BigQuery client or Airflow operator to insert rows
    # Either as streaming inserts or load jobs from staging files
    pass
```

---

### 7) Airflow DAG Design

- **DAG name**: e.g., `stock_market_etl_dag`
- **Schedule**: daily at 06:00 UTC (configurable via `schedule_interval` / `cron` string).
- **Tasks** (typical pattern):
  - `start` (Dummy/Empty operator)  
  - `extract_stock_data` (PythonOperator)  
  - `transform_stock_data` (PythonOperator)  
  - `load_to_bigquery` (PythonOperator or BigQuery operator)  
  - `end` (Dummy/Empty operator)  

- **Dependencies**
  - `start → extract_stock_data → transform_stock_data → load_to_bigquery → end`

- **Retries & SLAs**
  - Configure retries on:
    - API failures (429, 5xx).  
    - Transient network issues.  
  - Example:
    - `retries=3`, `retry_delay=timedelta(minutes=5)`.
  - Optionally define SLAs (e.g., DAG must finish within 1 hour).

- **Branching logic (optional)**
  - Could branch for:
    - Initial backfill vs. daily incremental load.  
    - Different tickers routed to separate branches.  

> In a real Airflow deployment, you can capture a screenshot of the DAG graph or Gantt view in the Airflow UI and place it in `docs/` or link it from here.

---

### 8) BigQuery Schema & Tables

**Primary table (example)**: `stock_market.daily_prices`

**Fields**

| Field               | Type      | Mode    | Description                                  |
|---------------------|---------- |---------|----------------------------------------------|
| `trade_date`        | `DATE`    | REQUIRED| Date of the trading session                  |
| `ticker`            | `STRING`  | REQUIRED| Stock ticker symbol (e.g., AAPL)             |
| `open`              | `NUMERIC` | NULLABLE| Opening price                                |
| `high`              | `NUMERIC` | NULLABLE| Highest price during the session             |
| `low`               | `NUMERIC` | NULLABLE| Lowest price during the session              |
| `close`             | `NUMERIC` | NULLABLE| Closing price                                |
| `volume`            | `INT64`   | NULLABLE| Traded volume                                |
| `ingestion_timestamp`| `TIMESTAMP`| REQUIRED| Time when record was loaded                  |

**Partitioning / clustering**
- **Partitioned by**: `trade_date` (daily partitions).  
- **Clustered by**: `ticker` (optional but recommended for multi‑ticker workloads).

**Example row**

| trade_date | ticker | open   | high   | low    | close  | volume   | ingestion_timestamp      |
|-----------|--------|--------|--------|--------|--------|----------|--------------------------|
| 2024-01-05| AAPL   | 185.12 | 186.45 | 184.90 | 186.01 | 54321000 | 2024-01-06T06:05:23Z     |

---

### 9) Deployment

#### Local development

- **Prerequisites**
  - Python 3.10+  
  - Docker and docker‑compose (if using containerized Airflow)  
  - Access to a GCP project with BigQuery enabled  

- **Install Python dependencies**

```bash
pip install -r requirements.txt
```

- **Run tests**

```bash
pytest
```

- **Environment variables**
  - `GCP_PROJECT_ID` — GCP project ID for BigQuery.  
  - `BQ_DATASET` — BigQuery dataset name (e.g., `stock_market`).  
  - `BQ_TABLE` — BigQuery table name (e.g., `daily_prices`).  
  - `STOCK_API_KEY` — API key for the stock data provider.  
  - `STOCK_API_BASE_URL` — Base URL for the stock API (if applicable).  

Configure these in:
- A `.env` file loaded by your scripts, and/or  
- Airflow connections/variables via the Airflow UI or environment.

#### Airflow (Docker / docker‑compose)

- Place your DAG file under `dags/` (e.g., `dags/stock_etl_dag.py`) and helper scripts under `scripts/` (already set up in this repo).
- Ensure these environment variables are set in your shell before starting Docker:

```bash
export GCP_PROJECT_ID="your-gcp-project-id"
export BQ_DATASET="stock_market"
export BQ_TABLE="daily_prices"
export STOCK_API_KEY="your_stock_api_key"
export STOCK_TICKERS="AAPL,GOOGL,AMZN"  # example
```

- Start Airflow:

```bash
docker compose up -d
```

Then open the Airflow UI (usually `http://localhost:8080`) and enable the DAG.

#### Cloud deployment (Cloud Composer / GCP)

- **Cloud Composer**
  - Create a Composer environment.  
  - Deploy your DAGs to the Composer `dags/` bucket.  
  - Configure Airflow connections/variables for:
    - GCP service account (BigQuery access).  
    - Stock API key and base URL.  

- **Authentication**
  - Use a GCP service account JSON with:
    - `bigquery.dataEditor` (or more restrictive custom roles).  
  - Locally, you can authenticate via:

```bash
gcloud auth application-default login
```

  - In Composer, service account is typically attached to the environment and exposed automatically.

---

### 10) Run & Test Instructions

#### Trigger the DAG manually

1. Open the Airflow UI.  
2. Locate the DAG (e.g., `stock_market_etl_dag`).  
3. Turn it **On** if it is paused.  
4. Click **Trigger DAG** to start a manual run.  

#### Verify data in BigQuery

Run a simple query:

```sql
SELECT
  trade_date,
  ticker,
  open,
  close,
  volume
FROM
  `YOUR_PROJECT_ID.stock_market.daily_prices`
ORDER BY
  trade_date DESC
LIMIT 100;
```

#### Backfills

- Use Airflow’s backfill or manual run features:

```bash
airflow dags backfill \
  stock_market_etl_dag \
  --start-date 2023-01-01 \
  --end-date 2023-12-31
```

Ensure your DAG uses the logical `execution_date` to decide which date range to extract.

#### Logs, errors & debugging

- Check task logs in the Airflow UI for:
  - API errors (HTTP 4xx/5xx).  
  - BigQuery permission issues.  
  - Schema mismatches on load jobs.  
- Common fixes:
  - Verify API key and quotas.  
  - Confirm BigQuery dataset/table exist and match expected schema.  
  - Ensure correct GCP project and service account are configured.

---

### 11) Analytics / Dashboard (Optional)

If you add a BI or analytics layer (not included by default), typical setup might include:

- **Data source**
  - BigQuery dataset `stock_market` and table `daily_prices`.

- **Metrics**
  - Daily closing price, volume.  
  - Rolling averages (e.g., 7‑day, 30‑day moving averages).  
  - High/low over a period.  

- **Dashboards**
  - Price trends over time per ticker.  
  - Volume spikes by date.  
  - Comparisons across multiple tickers.  

Link any external dashboards or `.pbix`/lookml files here if you add them later.

---

### 12) Project Folder Structure

> Adjust this to match your actual repo layout as you add code.

```text
project-root/
├── dags/
│   └── stock_etl_dag.py        # Airflow DAG definition
├── scripts/
│   ├── extract.py              # API extraction logic
│   ├── transform.py            # Transform & cleaning logic
│   └── load.py                 # BigQuery load helpers
├── tests/
│   └── test_etl.py             # Unit tests for ETL functions
├── docker-compose.yml          # Optional: local Airflow stack
├── requirements.txt            # Python dependencies
├── README.md                   # This documentation
└── docs/                       # Optional: additional diagrams, screenshots
```

---

### 13) Versioning & CI/CD (Optional)

If you add automation later, consider:

- **GitHub Actions / CI**
  - Run unit tests on PR.  
  - Lint Python code (e.g., `flake8`, `black`).  
  - Validate DAGs (e.g., `airflow dags list` in CI).  

- **Infrastructure as Code**
  - Use Terraform to manage:
    - BigQuery datasets/tables.  
    - Service accounts & IAM.  
    - Cloud Composer environment.  

Document CI/CD workflows and Terraform modules in a `ci-cd/` or `infra/` directory.

---

### 14) Risks & Limitations

- **API rate limits**
  - Free tiers may significantly limit historical backfills. Plan for slower batch runs or paid tiers.

- **Missing or inconsistent data**
  - Trading holidays, half‑days, or stale API data can create gaps.  
  - Consider implementing data quality checks before loading into production tables.

- **Authorization & credentials**
  - Expired API keys or misconfigured GCP service accounts will break the pipeline.  
  - Use a secrets manager, rotation policies, and environment‑specific configs.

- **Cost controls**
  - BigQuery storage and query costs can grow with history length and query volume.  
  - Partition and cluster wisely; consider data retention policies.

---

### 15) Future Enhancements

- **Data quality checks**
  - Integrate tools like **Great Expectations** or **dbt tests** to validate distributions, nulls, and ranges.

- **Schema evolution**
  - Add a strategy for handling new fields (e.g., `ALTER TABLE` with default values).  
  - Maintain versioned schemas and migration scripts.

- **Advanced transformations**
  - Compute technical indicators (e.g., RSI, MACD, Bollinger Bands) during the transform step.

- **CI/CD**
  - Automated testing, linting, and deployment of DAGs and infra changes via GitHub Actions or similar.

- **Multi‑source integration**
  - Combine multiple APIs or asset classes (e.g., FX, crypto) into the same warehouse with harmonized schemas.

---

### 16) Glossary & References

**Glossary**
- **ETL**: Extract, Transform, Load — a pattern for moving and preparing data.  
- **DAG**: Directed Acyclic Graph — how Airflow models workflows and task dependencies.  
- **OHLCV**: Open, High, Low, Close, Volume — common columns in financial time‑series data.  
- **Backfill**: Running historical instances of a DAG for past dates to populate older data.  

**References**
- **Apache Airflow docs**: `https://airflow.apache.org/docs/`  
- **BigQuery docs & best practices**: `https://cloud.google.com/bigquery/docs`  
- **Alpha Vantage API docs** (example provider): `https://www.alphavantage.co/documentation/`  
- **GCS docs**: `https://cloud.google.com/storage/docs`  

Use this README as a living document: update sections (especially API details, schema, and folder structure) as you build out the actual implementation.

