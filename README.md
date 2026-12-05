# Python ETL Pipeline

A modular Python ETL (Extract, Transform, Load) pipeline and Streamlit monitoring dashboard for ingesting sales data from CSV and Excel (`.xlsx`) files into PostgreSQL. Every execution validates schemas, cleans dirty records, tracks database conflicts, generates structured CSV/JSON reports, writes UTF-8 logs, and archives successfully loaded files.

---

## Features

- **Multi-format Extraction:**
  - CSV (with UTF-8 / CP1252 / Latin-1 encoding fallback, header trimming, and blank-row filtering)
  - Excel (`.xlsx` via `openpyxl`)
- **Data Cleaning & Schema Validation:**
  - Removes exact duplicate rows and duplicate `OrderID` entries within each file
  - Trims whitespace and imputes missing `Customer` / `City` values as `"Unknown"`
  - Standardizes `City` casing and enforces `VARCHAR` length bounds from `schema.sql`
  - Parses `OrderDate` values (recording invalid date counts and storing invalid/missing dates as SQL `NULL`)
  - Validates numeric fields (`OrderID`, `Quantity`, `Price`, `Sales`, `Profit`), storing missing `Profit` as SQL `NULL` and dropping invalid rows that violate `NOT NULL` or numeric constraints
- **Reliable PostgreSQL Loading:**
  - Uses `ON CONFLICT (OrderID) DO NOTHING` by default so existing records are never overwritten (optional `--on-conflict upsert` supported)
  - Tracks exact rows inserted and rows skipped due to database conflicts
- **Run Isolation, Reporting & Archiving:**
  - Creates a dedicated `ETL_Runs/<run_id>/` folder per execution containing `logs/etl.log`, per-file CSV/JSON reports, `run_summary.json`, and `archive/`
  - Archives only files that succeed; failed files remain in `input/` for inspection and retry
- **Streamlit + Plotly Monitoring Dashboard:**
  - KPI overview (runs, records read, cleaned, inserted, skipped, failed)
  - Interactive Plotly throughput, data quality, and run-trend charts
  - Input queue viewer, file uploader, and one-click pipeline runner
  - Historical run & file report explorer (backward compatible with legacy `._csv` reports) with CSV/JSON downloads
  - Read-only PostgreSQL `sales_data` insights and searchable log viewer

---

## Architecture

### Project Structure

```text
.
├── .env.example
├── .gitignore
├── README.md
├── dashboard.py
├── requirements.txt
├── schema.sql
├── ETL_Runs/
├── input/
├── src/
│   ├── __init__.py
│   ├── archive.py
│   ├── config.py
│   ├── dashboard_service.py
│   ├── db.py
│   ├── extract.py
│   ├── load.py
│   ├── logger.py
│   ├── main.py
│   ├── report.py
│   ├── run_context.py
│   ├── transform.py
│   └── utils.py
└── tests/
    ├── conftest.py
    ├── test_archive_and_utils.py
    ├── test_config_and_db.py
    ├── test_dashboard_service.py
    ├── test_extract.py
    ├── test_load.py
    ├── test_pipeline_e2e.py
    ├── test_report_and_context.py
    └── test_transform.py
```

### ETL Workflow

```text
input/ (CSV, XLSX)
      │
      ▼
Extract (src/extract.py)
      │
      ▼
Clean & Validate (src/transform.py)
      │  ├── Drop invalid rows & duplicates
      │  └── Convert missing Profit / invalid OrderDate → SQL NULL
      ▼
Load into PostgreSQL (src/load.py)
      │  └── ON CONFLICT (OrderID) DO NOTHING (default)
      ▼
Generate Reports & Summary (src/report.py)
      │
      ▼
Archive Successful Files (src/archive.py)
```

Each execution creates an isolated run directory:

```text
ETL_Runs/
└── <YYYYMMDD_HHMMSS>/
    ├── logs/
    │   └── etl.log
    ├── reports/
    │   ├── <file_name>_report.csv
    │   ├── <file_name>_report.json
    │   └── run_summary.json
    └── archive/
        └── <processed_files>
```

---

## Database Schema

Defined in [`schema.sql`](schema.sql):

```sql
CREATE TABLE SALES_DATA (
    OrderID INT PRIMARY KEY,
    Customer VARCHAR(70) NOT NULL,
    City VARCHAR(50) NOT NULL,
    Product VARCHAR(50) NOT NULL,
    Category VARCHAR(50) NOT NULL,
    Quantity INT NOT NULL,
    Price DECIMAL(10, 2) NOT NULL,
    Sales DECIMAL(10, 2) NOT NULL,
    Profit DECIMAL(10, 2),
    OrderDate DATE
);
```

---

## Installation

### 1. Clone the Repository

```bash
git clone https://github.com/pavanmchaudhari06/Python-ETL-Pipeline.git
cd Python-ETL-Pipeline
```

### 2. Create a Virtual Environment & Install Dependencies

```bash
python -m venv .venv
```

Activate the environment:

- **Windows (PowerShell):**
  ```powershell
  .\.venv\Scripts\Activate.ps1
  ```
- **macOS / Linux:**
  ```bash
  source .venv/bin/activate
  ```

Install packages:

```bash
pip install -r requirements.txt
```

---

## Configuration

Create a `.env` file in the project root (based on `.env.example`):

```env
DB_HOST=localhost
DB_PORT=5432
DB_DATABASE=your_database
DB_USER=postgres
DB_PASSWORD=your_password

# Optional overrides
# INPUT_DIR=./input
# ETL_DIR=./ETL_Runs
# LOG_LEVEL=INFO
# DB_CONNECT_TIMEOUT=10
```

> **Note:** `DB_DATABASE` is the primary environment key (`DB_NAME` is also supported as a fallback). Never commit `.env` to version control.

Create the target PostgreSQL table by executing [`schema.sql`](schema.sql) in your database.

---

## Usage

### Run the ETL Pipeline (CLI)

Place `.csv` or `.xlsx` files inside `input/`, then run:

```bash
python src/main.py
```

Optional CLI flags:

```bash
# Override input/output directories
python src/main.py --input-dir ./input --etl-dir ./ETL_Runs

# Duplicate OrderID handling: 'ignore' (default) or 'upsert'
python src/main.py --on-conflict ignore
```

### Launch the Streamlit Monitoring Dashboard

```bash
streamlit run dashboard.py
```

Or using the local virtual environment directly:

```powershell
.\.venv\Scripts\python.exe -m streamlit run dashboard.py
```

---

## Dashboard Views & Screenshots

Launch `streamlit run dashboard.py` to access five interactive views:

1. **Overview & Quality (`📈 Overview & Quality`)**
   - Top KPI cards: ETL Runs, File Pass Rate, Records Read, Records Cleaned, Records Inserted, Records Skipped, and Failed Files.
   - Interactive Plotly charts for pipeline throughput, data quality breakdown (duplicates, DB conflicts, invalid rows, invalid dates, missing values), and multi-run trends.
2. **Pipeline Runner (`🚀 Pipeline Runner`)**
   - Displays queued CSV/XLSX files waiting in `input/`, supports staging uploaded files, and runs the pipeline using `ON CONFLICT (OrderID) DO NOTHING` (never overwriting existing records).
3. **Run History & Reports (`🗂️ Run History & Reports`)**
   - Filterable run table (compatible with both current `run_summary.json` runs and historical `._csv` reports), missing-value/warning inspection, and CSV/JSON download buttons.
4. **Database Insights (`🗄️ Database Insights`)**
   - Read-only `SELECT` analytics on `sales_data`: order/revenue/profit KPIs, SQL `NULL` counts, Category & City Plotly charts, and recent orders preview.
5. **Log Viewer (`📜 Log Viewer`)**
   - Searchable `etl.log` viewer with severity filtering (`ALL`, `INFO`, `WARNING`, `ERROR`) and log file download.

*(To add static screenshots to this repository, capture images of the running dashboard and place them in a `docs/screenshots/` folder.)*

---

## Testing

Run the full `pytest` suite (uses isolated temporary directories and mocked database connections so your PostgreSQL database and `input/` datasets are never modified):

```bash
pytest -v
```

Or with the virtual environment interpreter:

```powershell
.\.venv\Scripts\python.exe -m pytest -v
```

---

## Technologies Used

- Python 3.11+
- Pandas
- Psycopg 3 (`psycopg[binary]`)
- PostgreSQL
- OpenPyXL
- python-dotenv
- Streamlit
- Plotly
- Pytest

---

## Author & Attribution

- **Original Author:** **Patil Gourav Suryakant** — [`Gourav191/Python-ETL-Pipeline`](https://github.com/Gourav191/Python-ETL-Pipeline)
- **Completed & Extended By:** [`pavanmchaudhari06`](https://github.com/pavanmchaudhari06) — added the Streamlit + Plotly monitoring dashboard (`dashboard.py`, `src/dashboard_service.py`), enhanced ETL validation/conflict tracking, and comprehensive `pytest` test suite.
