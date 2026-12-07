
from data_pipeline.database import (
    DATABASE_PATH,
    get_connection,
    initialize_warehouse,
)


def test_warehouse_creation():
    database_path = initialize_warehouse()

    assert DATABASE_PATH.exists()
    assert database_path == str(DATABASE_PATH)


def test_warehouse_schemas():
    connection = get_connection()

    try:
        schemas = {
            row[0]
            for row in connection.execute(
                """
                SELECT schema_name
                FROM information_schema.schemata
                WHERE catalog_name = 'bcb'
                """
            ).fetchall()
        }

        assert {"bronze", "silver", "gold"}.issubset(schemas)

    finally:
        connection.close()
