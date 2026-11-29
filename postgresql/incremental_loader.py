
import argparse
import os
from pathlib import Path

import psycopg2
from psycopg2 import sql
from psycopg2.extras import execute_values

from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType


BASE_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = BASE_DIR / "data" / "spark_output"

TABLES = {
    "accidents": "accident_id",
    "vehicles": "vehicle_id",
    "casualties": "casualty_id",
}


def get_connection():
    required = [
        "PGHOST", "PGPORT", "PGDATABASE",
        "PGUSER", "PGPASSWORD"
    ]

    missing = [key for key in required if not os.getenv(key)]

    if missing:
        raise EnvironmentError(
            f"Missing PostgreSQL variables: {missing}"
        )

    return psycopg2.connect(
        host=os.environ["PGHOST"],
        port=os.environ["PGPORT"],
        dbname=os.environ["PGDATABASE"],
        user=os.environ["PGUSER"],
        password=os.environ["PGPASSWORD"],
    )


def get_database_columns(cursor, table):
    cursor.execute(
        """
        SELECT column_name
        FROM information_schema.columns
        WHERE table_schema = 'public'
          AND table_name = %s
        ORDER BY ordinal_position
        """,
        (table,)
    )

    return [row[0] for row in cursor.fetchall()]


def prepare_new_records(spark, cursor, table, id_column):
    path = DATA_DIR / table

    if not path.exists():
        raise FileNotFoundError(f"Missing dataset: {path}")

    print(f"\nReading {table}...")

    dataframe = spark.read.parquet(str(path))

    # Remove streaming-only columns.
    if "batch_id" in dataframe.columns:
        dataframe = dataframe.drop("batch_id")

    # Nested records are stored in separate PostgreSQL tables.
    if table == "accidents":
        dataframe = dataframe.drop("vehicles", "casualties")

    # Remove records without IDs and duplicates across batches.
    dataframe = (
        dataframe
        .filter(dataframe[id_column].isNotNull())
        .dropDuplicates([id_column])
    )

    source_columns = set(dataframe.columns)
    database_columns = get_database_columns(cursor, table)

    if source_columns != set(database_columns):
        missing = set(database_columns) - source_columns
        extra = source_columns - set(database_columns)

        raise ValueError(
            f"Schema mismatch in {table}. "
            f"Missing: {missing}. Extra: {extra}"
        )

    dataframe = dataframe.select(*database_columns)

    # Read IDs already stored in PostgreSQL.
    cursor.execute(
        sql.SQL("SELECT {} FROM {}").format(
            sql.Identifier(id_column),
            sql.Identifier(table)
        )
    )

    existing_ids = [row[0] for row in cursor.fetchall()]

    # Keep only records whose IDs are not already stored.
    existing_df = spark.createDataFrame(
        [(value,) for value in existing_ids],
        StructType([
            StructField(id_column, StringType(), True)
        ])
    )

    new_dataframe = dataframe.join(
        existing_df,
        on=id_column,
        how="left_anti"
    )

    records = [
        tuple(row[column] for column in database_columns)
        for row in new_dataframe.collect()
    ]

    print(f"Unique source records: {dataframe.count()}")
    print(f"Existing database records: {len(existing_ids)}")
    print(f"New records to insert: {len(records)}")

    return database_columns, records


def insert_records(cursor, table, id_column, columns, records):
    if not records:
        return 0

    query = sql.SQL(
        """
        INSERT INTO {} ({})
        VALUES %s
        ON CONFLICT ({}) DO NOTHING
        RETURNING {}
        """
    ).format(
        sql.Identifier(table),
        sql.SQL(", ").join(
            sql.Identifier(column) for column in columns
        ),
        sql.Identifier(id_column),
        sql.Identifier(id_column),
    )

    inserted = execute_values(
        cursor,
        query,
        records,
        page_size=500,
        fetch=True,
    )

    return len(inserted)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--apply",
        action="store_true",
        help="Commit new records to PostgreSQL"
    )
    args = parser.parse_args()

    spark = (
        SparkSession.builder
        .master("local[2]")
        .appName("TrafficAccidentsIncrementalLoader")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    connection = None

    try:
        connection = get_connection()

        with connection.cursor() as cursor:
            prepared = {}

            for table, id_column in TABLES.items():
                columns, records = prepare_new_records(
                    spark, cursor, table, id_column
                )

                prepared[table] = (
                    id_column,
                    columns,
                    records
                )

            print("\n" + "=" * 50)

            if not args.apply:
                print("DRY RUN: No database changes were made.")

                for table, (_, _, records) in prepared.items():
                    print(f"{table}: {len(records)} new records")

                connection.rollback()
                print("\nRun again with --apply to insert.")
                return

            total_inserted = 0

            for table, (id_column, columns, records) in prepared.items():
                inserted = insert_records(
                    cursor,
                    table,
                    id_column,
                    columns,
                    records
                )

                total_inserted += inserted

                print(
                    f"Inserted into {table}: {inserted}"
                )

            connection.commit()

            print("\nINCREMENTAL LOAD COMPLETED")
            print(f"Total inserted records: {total_inserted}")

    except Exception:
        if connection is not None:
            connection.rollback()

        raise

    finally:
        if connection is not None:
            connection.close()

        spark.stop()


if __name__ == "__main__":
    main()
