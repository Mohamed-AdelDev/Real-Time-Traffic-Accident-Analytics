import os
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

import psycopg2
from psycopg2 import sql
from psycopg2.extras import execute_values

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (
    StringType,
    IntegerType,
    LongType,
    DoubleType,
    BooleanType,
    DecimalType,
    TimestampType,
    DateType,
)

from spark_streaming.config import (
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPIC,
    APP_NAME,
    SPARK_MASTER,
)

from spark_streaming.schemas import EVENT_SCHEMA

from spark_streaming.transformations import (
    apply_narrow_transformations,
    build_analytics,
)



EXPECTED_TABLES = {
    "accident_analytics",
    "vehicle_analytics",
    "casualty_analytics",
    "accident_vehicle_analytics",
    "cause_analytics",
    "time_analytics",
    "geographic_analytics",
    "weather_analytics",
    "road_analytics",
    "driver_behavior_analytics",
    "speeding_analytics",
    "vehicle_damage_analytics",
    "casualty_demographics_analytics",
    "risk_analytics",
}


def get_connection():
    required = [
        "PGHOST",
        "PGPORT",
        "PGDATABASE",
        "PGUSER",
        "PGPASSWORD",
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


def get_pg_columns(cursor, table):
    cursor.execute(
        """
        SELECT column_name, data_type
        FROM information_schema.columns
        WHERE table_schema = 'public'
          AND table_name = %s
        ORDER BY ordinal_position
        """,
        (table,),
    )

    return {
        row[0]: row[1]
        for row in cursor.fetchall()
    }


def get_pg_type(spark_type):
    if isinstance(spark_type, StringType):
        return "TEXT"

    if isinstance(spark_type, IntegerType):
        return "INTEGER"

    if isinstance(spark_type, LongType):
        return "BIGINT"

    if isinstance(spark_type, DoubleType):
        return "DOUBLE PRECISION"

    if isinstance(spark_type, BooleanType):
        return "BOOLEAN"

    if isinstance(spark_type, DecimalType):
        return "NUMERIC"

    if isinstance(spark_type, TimestampType):
        return "TIMESTAMP"

    if isinstance(spark_type, DateType):
        return "DATE"

    raise TypeError(
        f"Unsupported analytics column type: {spark_type}"
    )


def validate_analytics(analytics):
    actual_tables = set(analytics.keys())

    if actual_tables != EXPECTED_TABLES:
        raise ValueError(
            "Analytics table mismatch. "
            f"Missing: {EXPECTED_TABLES - actual_tables}. "
            f"Unexpected: {actual_tables - EXPECTED_TABLES}"
        )

    for table, dataframe in analytics.items():
        if not dataframe.columns:
            raise ValueError(f"{table} has no columns.")

        if len(dataframe.columns) != len(set(dataframe.columns)):
            raise ValueError(f"{table} has duplicate column names.")


def prepare_database(cursor, analytics, apply):
    prepared = {}

    for table, dataframe in analytics.items():
        db_columns = get_pg_columns(cursor, table)

        if not db_columns:
            raise ValueError(
                f"PostgreSQL table does not exist: {table}"
            )

        spark_fields = {
            field.name: field.dataType
            for field in dataframe.schema.fields
        }

        missing_columns = (
            set(spark_fields) - set(db_columns)
        )

        extra_columns = (
            set(db_columns) - set(spark_fields)
        )

        print(f"\nTable: {table}")
        print(f"  Result columns: {len(spark_fields)}")
        print(f"  Existing DB columns: {len(db_columns)}")
        print(f"  Missing DB columns: {sorted(missing_columns)}")
        print(f"  Extra DB columns: {sorted(extra_columns)}")

        if apply:
            for column in sorted(missing_columns):
                pg_type = get_pg_type(spark_fields[column])

                cursor.execute(
                    sql.SQL(
                        "ALTER TABLE {} ADD COLUMN IF NOT EXISTS {} {}"
                    ).format(
                        sql.Identifier("public", table),
                        sql.Identifier(column),
                        sql.SQL(pg_type),
                    )
                )

        prepared[table] = {
            "columns": list(dataframe.columns),
            "records": [
                tuple(row[column] for column in dataframe.columns)
                for row in dataframe.collect()
            ],
        }

    return prepared


def replace_analytics(cursor, prepared):
    total_inserted = 0

    # All deletions and insertions happen in one transaction.
    for table in prepared:
        cursor.execute(
            sql.SQL("DELETE FROM {}").format(
                sql.Identifier("public", table)
            )
        )

    for table, data in prepared.items():
        columns = data["columns"]
        records = data["records"]

        if records:
            query = sql.SQL(
                "INSERT INTO {} ({}) VALUES %s"
            ).format(
                sql.Identifier("public", table),
                sql.SQL(", ").join(
                    sql.Identifier(column)
                    for column in columns
                ),
            )

            execute_values(
                cursor,
                query,
                records,
                page_size=500,
            )

        total_inserted += len(records)

        print(
            f"Updated {table}: {len(records)} rows"
        )

    return total_inserted


def main():
    import argparse

    parser = argparse.ArgumentParser(
        description="Rebuild all traffic accident analytics from Kafka."
    )

    parser.add_argument(
        "--apply",
        action="store_true",
        help="Commit rebuilt analytics to PostgreSQL.",
    )

    args = parser.parse_args()

    spark = (
        SparkSession.builder
        .appName(APP_NAME + "-Analytics-Rebuild")
        .master(SPARK_MASTER)
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config(
            "spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0",
        )
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    connection = None

    try:
        connection = get_connection()

        print("=" * 60)
        print("READING ACCIDENT IDs FROM POSTGRESQL")
        print("=" * 60)

        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT accident_id
                FROM public.accidents
                WHERE accident_id IS NOT NULL
                """
            )
            pg_accident_ids = [
                row[0] for row in cursor.fetchall()
            ]

        if not pg_accident_ids:
            raise RuntimeError(
                "PostgreSQL accidents table is empty. "
                "Analytics rebuild cancelled."
            )

        print(
            f"Accidents in PostgreSQL: {len(pg_accident_ids)}"
        )

        print("=" * 60)
        print("READING HISTORICAL KAFKA DATA")
        print("=" * 60)

        kafka_df = (
            spark.read
            .format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
            .option("subscribe", KAFKA_TOPIC)
            .option("startingOffsets", "earliest")
            .option("endingOffsets", "latest")
            .load()
        )

        parsed_df = (
            kafka_df
            .select(
                F.from_json(
                    F.col("value").cast("string"),
                    EVENT_SCHEMA,
                ).alias("event")
            )
            .select("event.*")
            .cache()
        )

        total_messages = kafka_df.count()

        invalid_messages = parsed_df.filter(
            F.col("event_type").isNull()
        ).count()

        valid_events = parsed_df.filter(
            F.col("event_type") == "traffic_accident"
        )

        print(f"Kafka messages read: {total_messages}")
        print(f"Invalid/unparsed messages: {invalid_messages}")

        accidents_df = apply_narrow_transformations(
            valid_events
        )

        pg_ids_df = spark.createDataFrame(
            [(accident_id,) for accident_id in pg_accident_ids],
            ["accident_id"],
        )

        accidents_df = accidents_df.join(
            pg_ids_df,
            on="accident_id",
            how="inner",
        )

        before_deduplication = accidents_df.count()

        accidents_df = accidents_df.dropDuplicates(
            ["accident_id"]
        ).cache()

        unique_accidents = accidents_df.count()

        print(f"Kafka events matching PostgreSQL IDs: {before_deduplication}")
        print(f"Unique accidents in PostgreSQL: {len(pg_accident_ids)}")
        print(f"Unique matching Kafka accidents: {unique_accidents}")
        print(
            f"Duplicate accident records removed: "
            f"{before_deduplication - unique_accidents}"
        )

        if unique_accidents != len(pg_accident_ids):
            raise RuntimeError(
                "Not all PostgreSQL accidents were found in Kafka. "
                f"PostgreSQL: {len(pg_accident_ids)}, "
                f"Kafka matches: {unique_accidents}. "
                "Analytics rebuild cancelled."
            )

        print("\nBUILDING 14 ANALYTICS TABLES")

        analytics = build_analytics(accidents_df)

        validate_analytics(analytics)

        print(f"Analytics tables generated: {len(analytics)}")

        with connection.cursor() as cursor:
            prepared = prepare_database(
                cursor,
                analytics,
                args.apply,
            )

            print("\n" + "=" * 60)

            if not args.apply:
                print("DRY RUN COMPLETED")
                print("No PostgreSQL data was changed.")

                for table, data in prepared.items():
                    print(
                        f"{table}: {len(data['records'])} rows ready"
                    )

                connection.rollback()
                return

            total = replace_analytics(cursor, prepared)

            connection.commit()

            print("\n" + "=" * 60)
            print("ANALYTICS REBUILD COMPLETED SUCCESSFULLY")
            print(f"Updated tables: {len(prepared)}")
            print(f"Total inserted analytics rows: {total}")
            print("Base tables were not modified.")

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
