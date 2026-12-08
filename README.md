# BCB Data Engineering Pipeline

An end-to-end data engineering project that collects, processes, and organizes Brazilian economic indicators from the **Central Bank of Brazil (BCB)**.

The pipeline uses Python, dlt, DuckDB, dbt, and Dagster to build a local data warehouse following the Medallion Architecture (Bronze, Silver, and Gold).

## Project Overview

The main goal of this project is to automate the ingestion and transformation of economic data published by the Central Bank of Brazil, making it available in a structured format for analytical purposes.

The pipeline processes three economic indicators:

- **IPCA:** Brazilian inflation index.
- **Selic:** Brazilian benchmark interest rate.
- **USD/BRL:** US dollar selling exchange rate.

Historical data is retrieved from the BCB's SGS API, stored in DuckDB, transformed with dbt, and orchestrated using Dagster.

## Architecture

```mermaid
flowchart TD
    A[Central Bank of Brazil API - SGS] --> B[Python + dlt]
    B --> C[(DuckDB - Bronze)]
    C --> D[dbt - Silver]
    D --> E[dbt - Gold]
    E --> F[Monthly Economic Indicators]

    G[Dagster] -. Orchestrates .-> B
    G -. Orchestrates .-> D
    G -. Orchestrates .-> E
```

### Medallion Architecture

| Layer | Description |
|---|---|
| Bronze | Raw data ingested from the BCB API and stored in DuckDB. |
| Silver | Cleaned and standardized data, including date and numeric conversions. |
| Gold | Monthly aggregation of economic indicators, prepared for analytical use. |

## Technologies

| Technology | Purpose |
|---|---|
| Python | Data ingestion, validation, and pipeline logic. |
| dlt | API extraction and loading into DuckDB. |
| DuckDB | Local analytical database and data warehouse. |
| dbt Core | Data transformation, documentation, and data quality tests. |
| Dagster | Pipeline orchestration and asset monitoring. |
| Pytest | Automated tests. |
| Ruff | Python code quality and linting. |

## Data Source

The project uses the Central Bank of Brazil's SGS (Time Series Management System) API.

| Indicator | SGS Series Code |
|---|---:|
| IPCA | 433 |
| Selic | 432 |
| USD/BRL selling rate | 1 |

Official API documentation:

https://dadosabertos.bcb.gov.br/

## Data Ingestion

The ingestion process is developed in Python using dlt.

Its main features include:

- Extraction of historical economic data through the BCB API.
- Incremental loading based on the latest date available in the Bronze layer.
- A two-month overlap when retrieving new data, allowing recently updated observations to be reprocessed.
- Merge-based loading to avoid duplicate records.
- Data validation for dates and numeric values.
- Logging and retry handling for temporary API and connection failures.

## Data Transformation

Transformations are performed with dbt Core.

### Silver

The Silver layer standardizes the raw data:

- Converts dates into the DATE data type.
- Converts indicator values into numeric data types.
- Standardizes the structure of the three economic indicators.

### Gold

The Gold layer contains the model:

`mart_indicadores_economicos_mensais`

It consolidates the indicators into a monthly analytical table containing:

- Monthly IPCA values.
- Average monthly Selic observations.
- Average monthly USD/BRL selling exchange rates.
- Last available observation date for each indicator.
- Number of observations per indicator.
- Data availability status.

## Data Quality

Data quality checks are implemented using dbt tests.

The project includes checks for:

- Unique and non-null dates.
- Non-null indicator values and identifiers.
- Valid reference status values.
- Non-negative observation counts.
- Unique and non-null monthly reference dates.

Python database tests are also included using Pytest.

## Orchestration

Dagster is used to orchestrate the pipeline through materializable assets.

The execution flow is:

1. `bronze_bcb_data`: executes the ingestion process.
2. Silver assets: execute the staging transformations.
3. Gold asset: generates the consolidated monthly indicators mart.

The Dagster interface allows the execution and monitoring of the pipeline and its asset dependencies.

### Dagster Asset Lineage

The following image shows the asset dependency graph, representing the flow from the Bronze ingestion layer through the Silver transformations to the Gold analytical model.

![Dagster Asset Lineage](docs/images/dagster_asset_lineage.png)

### Successful Pipeline Execution

A successful Dagster materialization demonstrates the execution of the pipeline assets and their dependencies.

![Dagster Successful Run](docs/images/dagster_successful_run.png)

## Execution Evidence

This section presents screenshots from actual project executions, demonstrating the transformations, data quality checks, and analytical output.

### dbt Build

The `dbt build` command executes the project models and associated data quality tests.

![dbt Build Results](docs/images/dbt_build_results.png)

### Gold Layer Query

The resulting monthly analytical mart can be queried directly in DuckDB.

![Gold Mart Query](docs/images/gold_mart_query.png)

### Python Tests

Pytest is used to execute the automated Python database tests.

![Pytest Results](docs/images/pytest_results.png)

### dbt Documentation

The dbt documentation provides a navigable view of the project's models, sources, and dependencies.

![dbt Documentation](docs/images/dbt_documentation.png)

## Project Structure

```text
bcb-data-engineering-pipeline/
│
├── dbt_project/
│   ├── macros/
│   ├── models/
│   │   ├── silver/
│   │   │   └── staging/
│   │   └── gold/
│   │       └── marts/
│   ├── tests/
│   └── dbt_project.yml
│
├── docs/
│   └── images/
│       ├── dagster_asset_lineage.png
│       ├── dagster_successful_run.png
│       ├── dbt_build_results.png
│       ├── dbt_documentation.png
│       ├── gold_mart_query.png
│       └── pytest_results.png
│
├── src/
│   └── data_pipeline/
│       ├── database.py
│       ├── ingestion/
│       │   └── bcb_sgs.py
│       └── orchestration/
│           └── definitions.py
│
├── tests/
│   └── test_database.py
│
├── .gitignore
├── pyproject.toml
├── requirements.txt
└── README.md
```

## Getting Started

### Prerequisites

- Python 3.12 or higher.
- Git.
- Linux, WSL2, or another compatible environment.

### 1. Clone the repository

```bash
git clone https://github.com/frn05/bcb-data-engineering-pipeline.git

cd bcb-data-engineering-pipeline
```

### 2. Create and activate a virtual environment

```bash
python3 -m venv .venv

source .venv/bin/activate
```

### 3. Install dependencies

```bash
pip install --upgrade pip

pip install -r requirements.txt

pip install -e .
```

### 4. Configure dbt

Create the dbt configuration directory:

```bash
mkdir -p ~/.dbt
```

Create the file `~/.dbt/profiles.yml` with the following content:

```yaml
bcb_data_warehouse:
  target: dev

  outputs:
    dev:
      type: duckdb
      path: /absolute/path/to/bcb-data-engineering-pipeline/data/warehouse/bcb.duckdb
      schema: silver
      threads: 4
```

Replace `/absolute/path/to/` with the actual absolute path of your project directory.

### 5. Run the ingestion pipeline

```bash
python -m data_pipeline.ingestion.bcb_sgs
```

This command extracts the economic indicators and loads them into the Bronze layer.

### 6. Run dbt transformations

```bash
dbt build --project-dir dbt_project --profiles-dir ~/.dbt
```

This command executes the Silver and Gold models along with their associated data quality tests.

### 7. Run the Dagster interface

```bash
dagster dev -m data_pipeline.orchestration.definitions
```

Open the interface:

http://localhost:3000

Use **Materialize all** to execute the pipeline through Dagster.

## Running Tests

Run the Python tests:

```bash
pytest
```

Check Python code quality:

```bash
ruff check .
```

## Project Goals and Learning Outcomes

This project was developed to practice and demonstrate fundamental data engineering concepts:

- API data ingestion.
- Incremental data loading.
- Local data warehouse development.
- Medallion Architecture.
- SQL transformations with dbt.
- Data quality testing.
- Data pipeline orchestration with Dagster.
- Python project organization and version control.

## Author

Developed as a personal Data Engineering portfolio project.

**Francisco Rocha Neto**

GitHub: https://github.com/frn05