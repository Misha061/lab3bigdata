"""
PySpark ETL Завдання 1: Staging -> ODS (Очищення, парсинг JSONB, нормалізація та Upsert)
Варіант 8: Транспортна аналітика міста.
"""
import argparse
import os
from datetime import datetime, timezone
import psycopg2
import yaml
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    coalesce, col, from_json, initcap, lower, to_date, to_timestamp, trim, when
)
from pyspark.sql.types import StructField, StructType, StringType


def load_config(path: str) -> dict:
    with open(path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)


def normalize_transport_type(col_expr):
    cleaned = lower(trim(col_expr))
    return (
        when(cleaned.isin("bus", "автобус"), "Bus")
        .when(cleaned.isin("trolleybus", "тролейбус"), "Trolleybus")
        .when(cleaned.isin("tram", "трамвай"), "Tram")
        .when(cleaned.isin("metro", "метро"), "Metro")
        .otherwise(initcap(cleaned))
    )


def run_upsert_sql(db_cfg: dict, statements: list[str]) -> None:
    dsn = (
        f"host={db_cfg['host']} port={db_cfg['port']} "
        f"dbname={db_cfg['dbname']} user={db_cfg['user']} password={db_cfg['password']}"
    )
    conn = psycopg2.connect(dsn)
    cur = conn.cursor()
    try:
        for sql in statements:
            cur.execute(sql)
        conn.commit()
    finally:
        cur.close()
        conn.close()


def log_audit(db_cfg: dict, job_name: str, batch_date: str, started_at: datetime,
              status: str, rows_read: int, rows_processed: int,
              duplicates_removed: int, errors_count: int, log_text: str) -> None:
    dsn = (
        f"host={db_cfg['host']} port={db_cfg['port']} "
        f"dbname={db_cfg['dbname']} user={db_cfg['user']} password={db_cfg['password']}"
    )
    conn = psycopg2.connect(dsn)
    cur = conn.cursor()
    try:
        cur.execute(
            """
            INSERT INTO audit.etl_runs
            (job_name, batch_date, run_started, run_finished, status,
             rows_read, rows_processed, duplicates_removed, errors_count, log_text)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """,
            (
                job_name, batch_date, started_at, datetime.now(timezone.utc),
                status, rows_read, rows_processed, duplicates_removed, errors_count, log_text,
            ),
        )
        conn.commit()
    finally:
        cur.close()
        conn.close()


def main():
    parser = argparse.ArgumentParser(description="PySpark ETL Staging -> ODS (Variant 8)")
    parser.add_argument("--config", default=os.path.join(os.path.dirname(__file__), "..", "config", "etl_config.yaml"))
    parser.add_argument("--batch-date", required=False)
    args = parser.parse_args()

    cfg = load_config(args.config)
    db_cfg = cfg["database"]
    batch_date = args.batch_date or cfg["batch"]["default_date"]
    started_at = datetime.now(timezone.utc)

    spark = (
        SparkSession.builder
        .appName(cfg["spark"]["app_name_ods"])
        .master(cfg["spark"]["master"])
        .config("spark.jars", db_cfg["jdbc_driver_path"])
        .config("spark.sql.shuffle.partitions", str(cfg["spark"]["shuffle_partitions"]))
        .getOrCreate()
    )

    jdbc_url = f"jdbc:postgresql://{db_cfg['host']}:{db_cfg['port']}/{db_cfg['dbname']}"
    conn_props = {
        "user": db_cfg["user"],
        "password": db_cfg["password"],
        "driver": db_cfg["jdbc_driver_class"],
    }

    total_read = 0
    total_processed = 0
    total_dups = 0
    total_errors = 0

    try:
        # 1. ROUTES
        routes_schema = StructType([
            StructField("route_id", StringType(), True),
            StructField("route_code", StringType(), True),
            StructField("route_name", StringType(), True),
            StructField("transport_type", StringType(), True),
            StructField("distance_km", StringType(), True),
            StructField("base_fare", StringType(), True),
            StructField("is_active", StringType(), True),
        ])
        routes_raw = spark.read.jdbc(jdbc_url, f"(SELECT * FROM staging.routes_raw WHERE batch_date = '{batch_date}') t", properties=conn_props)
        raw_cnt = routes_raw.count()
        total_read += raw_cnt

        routes_parsed = (
            routes_raw
            .withColumn("d", from_json(col("payload").cast("string"), routes_schema))
            .select(
                col("d.route_id").cast("bigint").alias("route_id"),
                trim(col("d.route_code")).alias("route_code"),
                trim(col("d.route_name")).alias("route_name"),
                normalize_transport_type(col("d.transport_type")).alias("transport_type"),
                col("d.distance_km").cast("double").alias("distance_km"),
                col("d.base_fare").cast("double").alias("base_fare"),
                when(lower(trim(col("d.is_active"))) == "true", True).otherwise(False).alias("is_active"),
                col("source").alias("raw_source"),
            )
        )
        routes_valid = routes_parsed.filter(
            col("route_id").isNotNull() & col("route_code").isNotNull() & (col("distance_km") > 0)
        )
        total_errors += (raw_cnt - routes_valid.count())
        routes_clean = routes_valid.dropDuplicates(["route_id"])
        total_dups += (routes_valid.count() - routes_clean.count())
        total_processed += routes_clean.count()
        routes_clean.write.jdbc(jdbc_url, "ods.routes_tmp", mode="overwrite", properties=conn_props)

        # 2. STOPS
        stops_schema = StructType([
            StructField("stop_id", StringType(), True),
            StructField("stop_name", StringType(), True),
            StructField("district", StringType(), True),
            StructField("latitude", StringType(), True),
            StructField("longitude", StringType(), True),
            StructField("has_shelter", StringType(), True),
        ])
        stops_raw = spark.read.jdbc(jdbc_url, f"(SELECT * FROM staging.stops_raw WHERE batch_date = '{batch_date}') t", properties=conn_props)
        raw_cnt = stops_raw.count()
        total_read += raw_cnt

        stops_clean = (
            stops_raw
            .withColumn("d", from_json(col("payload").cast("string"), stops_schema))
            .select(
                col("d.stop_id").cast("bigint").alias("stop_id"),
                trim(col("d.stop_name")).alias("stop_name"),
                trim(col("d.district")).alias("district"),
                col("d.latitude").cast("double").alias("latitude"),
                col("d.longitude").cast("double").alias("longitude"),
                when(lower(trim(col("d.has_shelter"))) == "true", True).otherwise(False).alias("has_shelter"),
                col("source").alias("raw_source"),
            )
            .filter(col("stop_id").isNotNull() & col("stop_name").isNotNull())
            .dropDuplicates(["stop_id"])
        )
        total_processed += stops_clean.count()
        stops_clean.write.jdbc(jdbc_url, "ods.stops_tmp", mode="overwrite", properties=conn_props)

        # 3. VEHICLES
        vehicles_schema = StructType([
            StructField("vehicle_id", StringType(), True),
            StructField("fleet_number", StringType(), True),
            StructField("route_id", StringType(), True),
            StructField("transport_type", StringType(), True),
            StructField("capacity", StringType(), True),
            StructField("cost_per_km", StringType(), True),
            StructField("manufacture_year", StringType(), True),
        ])
        vehicles_raw = spark.read.jdbc(jdbc_url, f"(SELECT * FROM staging.vehicles_raw WHERE batch_date = '{batch_date}') t", properties=conn_props)
        raw_cnt = vehicles_raw.count()
        total_read += raw_cnt

        vehicles_clean = (
            vehicles_raw
            .withColumn("d", from_json(col("payload").cast("string"), vehicles_schema))
            .select(
                col("d.vehicle_id").cast("bigint").alias("vehicle_id"),
                trim(col("d.fleet_number")).alias("fleet_number"),
                col("d.route_id").cast("bigint").alias("route_id"),
                normalize_transport_type(col("d.transport_type")).alias("transport_type"),
                col("d.capacity").cast("int").alias("capacity"),
                col("d.cost_per_km").cast("double").alias("cost_per_km"),
                col("d.manufacture_year").cast("int").alias("manufacture_year"),
                col("source").alias("raw_source"),
            )
            .filter(col("vehicle_id").isNotNull() & (col("capacity") > 0))
            .dropDuplicates(["vehicle_id"])
        )
        total_processed += vehicles_clean.count()
        vehicles_clean.write.jdbc(jdbc_url, "ods.vehicles_tmp", mode="overwrite", properties=conn_props)

        # 4. RIDES (узгодження змішаних форматів дат та фільтрація аномалій)
        rides_schema = StructType([
            StructField("ride_id", StringType(), True),
            StructField("route_id", StringType(), True),
            StructField("vehicle_id", StringType(), True),
            StructField("start_stop_id", StringType(), True),
            StructField("end_stop_id", StringType(), True),
            StructField("departure_time", StringType(), True),
            StructField("arrival_time", StringType(), True),
            StructField("passenger_count", StringType(), True),
            StructField("ride_date", StringType(), True),
        ])
        rides_raw = spark.read.jdbc(jdbc_url, f"(SELECT * FROM staging.rides_raw WHERE batch_date = '{batch_date}') t", properties=conn_props)
        raw_cnt = rides_raw.count()
        total_read += raw_cnt

        rides_parsed = (
            rides_raw
            .withColumn("d", from_json(col("payload").cast("string"), rides_schema))
            .select(
                col("d.ride_id").cast("bigint").alias("ride_id"),
                col("d.route_id").cast("bigint").alias("route_id"),
                col("d.vehicle_id").cast("bigint").alias("vehicle_id"),
                col("d.start_stop_id").cast("bigint").alias("start_stop_id"),
                col("d.end_stop_id").cast("bigint").alias("end_stop_id"),
                coalesce(
                    to_timestamp(col("d.departure_time"), "yyyy-MM-dd HH:mm:ss"),
                    to_timestamp(col("d.departure_time"), "dd.MM.yyyy HH:mm"),
                ).alias("departure_time"),
                coalesce(
                    to_timestamp(col("d.arrival_time"), "yyyy-MM-dd HH:mm:ss"),
                    to_timestamp(col("d.arrival_time"), "dd.MM.yyyy HH:mm"),
                ).alias("arrival_time"),
                col("d.passenger_count").cast("int").alias("passenger_count"),
                to_date(col("d.ride_date"), "yyyy-MM-dd").alias("ride_date"),
                col("source").alias("raw_source"),
            )
        )
        rides_valid = rides_parsed.filter(
            col("ride_id").isNotNull()
            & col("departure_time").isNotNull()
            & col("arrival_time").isNotNull()
            & (col("passenger_count") >= 0)
        )
        total_errors += (raw_cnt - rides_valid.count())
        rides_clean = rides_valid.dropDuplicates(["ride_id"])
        total_dups += (rides_valid.count() - rides_clean.count())
        total_processed += rides_clean.count()
        rides_clean.write.jdbc(jdbc_url, "ods.rides_tmp", mode="overwrite", properties=conn_props)

        # 5. TICKETS
        tickets_schema = StructType([
            StructField("ticket_id", StringType(), True),
            StructField("ride_id", StringType(), True),
            StructField("route_id", StringType(), True),
            StructField("stop_id", StringType(), True),
            StructField("fare_type", StringType(), True),
            StructField("amount", StringType(), True),
            StructField("currency", StringType(), True),
            StructField("purchased_at", StringType(), True),
        ])
        tickets_raw = spark.read.jdbc(jdbc_url, f"(SELECT * FROM staging.tickets_raw WHERE batch_date = '{batch_date}') t", properties=conn_props)
        raw_cnt = tickets_raw.count()
        total_read += raw_cnt

        tickets_clean = (
            tickets_raw
            .withColumn("d", from_json(col("payload").cast("string"), tickets_schema))
            .select(
                col("d.ticket_id").cast("bigint").alias("ticket_id"),
                col("d.ride_id").cast("bigint").alias("ride_id"),
                col("d.route_id").cast("bigint").alias("route_id"),
                col("d.stop_id").cast("bigint").alias("stop_id"),
                lower(trim(col("d.fare_type"))).alias("fare_type"),
                col("d.amount").cast("double").alias("amount"),
                trim(col("d.currency")).alias("currency"),
                to_timestamp(col("d.purchased_at"), "yyyy-MM-dd HH:mm:ss").alias("purchased_at"),
                col("source").alias("raw_source"),
            )
            .filter(col("ticket_id").isNotNull() & (col("amount") >= 0))
            .dropDuplicates(["ticket_id"])
        )
        total_processed += tickets_clean.count()
        tickets_clean.write.jdbc(jdbc_url, "ods.tickets_tmp", mode="overwrite", properties=conn_props)

        # Атомарні SQL Upsert-операції у PostgreSQL ODS
        run_upsert_sql(db_cfg, [
            """
            INSERT INTO ods.routes (route_id, route_code, route_name, transport_type, distance_km, base_fare, is_active, raw_source, last_updated)
            SELECT route_id, route_code, route_name, transport_type, distance_km, base_fare, is_active, raw_source, NOW() FROM ods.routes_tmp
            ON CONFLICT (route_id) DO UPDATE SET
                route_code = EXCLUDED.route_code, route_name = EXCLUDED.route_name,
                transport_type = EXCLUDED.transport_type, distance_km = EXCLUDED.distance_km,
                base_fare = EXCLUDED.base_fare, is_active = EXCLUDED.is_active, last_updated = NOW();
            """,
            """
            INSERT INTO ods.stops (stop_id, stop_name, district, latitude, longitude, has_shelter, raw_source, last_updated)
            SELECT stop_id, stop_name, district, latitude, longitude, has_shelter, raw_source, NOW() FROM ods.stops_tmp
            ON CONFLICT (stop_id) DO UPDATE SET
                stop_name = EXCLUDED.stop_name, district = EXCLUDED.district, last_updated = NOW();
            """,
            """
            INSERT INTO ods.vehicles (vehicle_id, fleet_number, route_id, transport_type, capacity, cost_per_km, manufacture_year, raw_source, last_updated)
            SELECT vehicle_id, fleet_number, route_id, transport_type, capacity, cost_per_km, manufacture_year, raw_source, NOW() FROM ods.vehicles_tmp
            ON CONFLICT (vehicle_id) DO UPDATE SET
                route_id = EXCLUDED.route_id, transport_type = EXCLUDED.transport_type,
                capacity = EXCLUDED.capacity, cost_per_km = EXCLUDED.cost_per_km, last_updated = NOW();
            """,
            """
            INSERT INTO ods.rides (ride_id, route_id, vehicle_id, start_stop_id, end_stop_id, departure_time, arrival_time, passenger_count, ride_date, raw_source, last_updated)
            SELECT ride_id, route_id, vehicle_id, start_stop_id, end_stop_id, departure_time, arrival_time, passenger_count, ride_date, raw_source, NOW() FROM ods.rides_tmp
            ON CONFLICT (ride_id) DO UPDATE SET
                passenger_count = EXCLUDED.passenger_count, departure_time = EXCLUDED.departure_time, last_updated = NOW();
            """,
            """
            INSERT INTO ods.tickets (ticket_id, ride_id, route_id, stop_id, fare_type, amount, currency, purchased_at, raw_source, last_updated)
            SELECT ticket_id, ride_id, route_id, stop_id, fare_type, amount, currency, purchased_at, raw_source, NOW() FROM ods.tickets_tmp
            ON CONFLICT (ticket_id) DO UPDATE SET
                amount = EXCLUDED.amount, fare_type = EXCLUDED.fare_type, last_updated = NOW();
            """,
        ])

        log_audit(
            db_cfg, "etl_transport_ods", batch_date, started_at, "SUCCESS",
            total_read, total_processed, total_dups, total_errors,
            f"ODS upsert completed for batch {batch_date}"
        )
        print(f"[ODS ETL] Завершено успішно: read={total_read}, processed={total_processed}, dups={total_dups}, errors={total_errors}")
    except Exception as exc:
        log_audit(db_cfg, "etl_transport_ods", batch_date, started_at, "FAILED", total_read, total_processed, total_dups, total_errors, str(exc))
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
