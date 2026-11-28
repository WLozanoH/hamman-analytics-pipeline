# 🧖 Hamman Analytics Pipeline

End-to-end ETL pipeline that transforms raw Excel data from a wellness spa into a clean, structured dataset ready for business analytics and reporting.

---

## 🚀 Project Summary

This project automates the transformation of operational data into a reliable analytical dataset.

It processes raw Excel files containing:

- Customer master data
- Daily transaction records

And converts them into a clean dataset suitable for tools like Power BI.

---

## ⚙️ Key Features

- Automated data extraction from Excel
- Data cleaning and standardization
- Customer identity matching and enrichment
- Business rule implementation (services, payments, pricing)
- Gender inference based on behavioral and contextual data
- Final dataset generation for analytics
- Export to CSV for downstream consumption

---

## 🔄 ETL Workflow

The pipeline is structured into clear stages:

### 1. Extract
Reads raw data from Excel sources.

### 2. Clean Customers
- Normalize names
- Clean DNI values
- Remove duplicates
- Generate matching keys

### 3. Clean Transactions
- Standardize columns
- Handle missing values
- Clean names and dates
- Normalize categorical fields

### 4. Merge & Matching
- Match transactions with customers using a safe key
- Complete missing DNI, names, and phone numbers
- Apply fallback and recovery logic

### 5. Business Rules
- Normalize payment methods
- Classify memberships / gift cards
- Standardize services and descriptions
- Infer service type from price
- Assign gender using multiple rules

### 6. Final Dataset
- Select analytical fields
- Standardize schema
- Export clean dataset to CSV

---

## ⚙️ Tech Stack

- **Python**
- **Pandas**
- **OpenPyXL**
- **python-dotenv**
- **SQL Server** and **pyodbc**

---


## 🧱 Project Structure

```text
src/
├── config.py
├── etl.py                    # ETL estable; conserva la salida CSV
├── run_pipeline.py           # Ejecuta solo Excel → CSV
├── run_sql_pipeline.py       # Carga CSV → SQL Server
├── run_full_pipeline.py      # Ejecuta ETL y SQL
└── sql_pipeline/
    ├── connection.py
    ├── csv_source.py
    ├── orchestrator.py
    └── sql_files.py

sql/
├── 00_bootstrap_database.sql
├── 03_create_raw_tables.sql
├── 04_create_staging_tables.sql
├── 05_create_dw_tables.sql
├── 06_create_bi_views.sql
└── 07–10_load_*.sql

tests/

data/
├── raw/                      # No se versiona
└── processed/                # No se versiona

```
---

## 🚀 Getting Started

### 1. Clone the repository

```bash
git clone https://github.com/WLozanoH/hamman-analytics-pipeline.git
cd hamman-analytics-pipeline
```

### 2. Create virtual environment

```
python -m venv venv
venv\Scripts\activate
```

### 3. Install dependencies

```bash
pip install -r requirements.txt
```

### 4. Configure environment

Copy `.env.example` to `.env` and set the SQL Server instance available on your machine. The default authentication is Windows integrated authentication.

### 5. Run Python ETL only

```bash
python src/run_pipeline.py
```

### 6. Load the cleaned CSV to SQL Server

```bash
python src/run_sql_pipeline.py
```

The first run creates missing database objects and loads the current snapshot. Re-running with the same file and pipeline version skips the load. To force a full refresh:

```bash
python src/run_sql_pipeline.py --force
```

### 7. Run the full Excel → Python → SQL pipeline

On Windows:

```bat
run_full_pipeline.bat
```

The existing `run_local.bat` still runs only the Python ETL and CSV export. To run tests:

```bash
python -m unittest discover -s tests -v
```

More architecture and Power BI connection details: [`docs/ARQUITECTURA_SQL_MEDALLION.md`](docs/ARQUITECTURA_SQL_MEDALLION.md).


---

### 📤 Output

The pipeline generates a clean dataset with fields such as:

- fecha
- nombre
- dni
- genero
- servicios
- descripcion
- metodo_de_pago
- total

Ready for direct use in BI tools.

---
### 🧠 What This Project Demonstrates
- Real-world ETL design and implementation
- Data cleaning strategies for messy operational data
- Identity resolution using conservative matching
- Business logic translation into data transformations
- Modular and maintainable pipeline structure

---
## SQL Server + Power BI

The Python cleaning logic remains unchanged. SQL Server now applies a Bronze/Silver/Gold flow, builds a star schema, and exposes import-ready `bi.*` views for the existing Power BI model. Loads are transactional and idempotent: unchanged CSV snapshots are skipped; use `--force` for an explicit rebuild.

- Bronze: `raw.sales_csv`
- Silver: `staging.sales_clean` and `staging.sales_reject`
- Gold: `dw.Dim_Client`, `dw.Dim_Service`, `dw.Dim_Payment`, `dw.Dim_Date`, `dw.Fact_Sales`
- Power BI: `bi.Dim_Client`, `bi.Dim_Service`, `bi.Dim_Payment`, `bi.Dim_Date`, `bi.Fact_Sales`

See [`docs/ARQUITECTURA_SQL_MEDALLION.md`](docs/ARQUITECTURA_SQL_MEDALLION.md) for procedure names, data rules, idempotency behavior, and the Power BI migration map.

---

## 🔐 Notes

- Sensitive data is not included in the repository.
- Environment variables are managed using `.env`
- Use `.env.example` as a template.
- The pipeline is designed for scalability and integration with SQL/BI tools

---

## 👤 Author

Wilmer Lozano

Data Analyst | ETL Developer
