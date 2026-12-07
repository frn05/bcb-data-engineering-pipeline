
from pathlib import Path

import duckdb

PROJECT_ROOT = Path(__file__).resolve().parents[2]
WAREHOUSE_DIR = PROJECT_ROOT / "data" / "warehouse"
DATABASE_PATH = WAREHOUSE_DIR / "bcb.duckdb"

SCHEMAS = ["bronze", "silver", "gold"]


def get_connection() -> duckdb.DuckDBPyConnection:
    """Cria uma conexão com o banco DuckDB."""
    WAREHOUSE_DIR.mkdir(parents=True, exist_ok=True)
    return duckdb.connect(str(DATABASE_PATH))


def initialize_warehouse() -> str:
    """Inicializa o Data Warehouse e cria os schemas."""
    connection = get_connection()

    try:
        for schema in SCHEMAS:
            connection.execute(
                f"CREATE SCHEMA IF NOT EXISTS {schema}"
            )
    finally:
        connection.close()

    return str(DATABASE_PATH)
