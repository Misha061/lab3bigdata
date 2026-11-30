"""
PySpark ETL Завдання 2: ODS -> DWH (SCD Type 2, fact_rides, розрахунок transport_kpi та архівація у Parquet)
Варіант 8: визначення середньої кількості пасажирів на маршрутах, прибутковості кожної лінії,
часу пікових навантажень та запис результатів у dwh.transport_kpi.
"""
import argparse
import os
from datetime import datetime, timezone
import psycopg2
import yaml
from pyspark.sql import SparkSession, Window
from pyspark.sql.functions import (
    avg, broadcast, col, concat, count, format_string, hour, lit, lpad,
    round as _round, row_number, sum as _sum, unix_timestamp
)


def load_config(path: str) -> dict:
    with open(path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)


def execute_sql_file_or_stmts(db_cfg: dict, statements: list[str]) -> None:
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


def main():
    parser = argparse.ArgumentParser(description="PySpark ETL ODS -> DWH transport_kpi (Variant 8)")
    parser.add_argument("--config", default=os.path.join(os.path.dirname(__file__), "..", "config", "etl_config.yaml"))
    parser.add_argument("--batch-date", required=False)
    args = parser.parse_args()

    cfg = load_config(args.config)
    db_cfg = cfg["database"]
    batch_date = args.batch_date or cfg["batch"]["default_date"]
    started_at = datetime.now(timezone.utc)

    spark = (
        SparkSession.builder
        .appName(cfg["spark"]["app_name_dwh"])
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

    try:
        # 1. Заповнення dim_date та оновлення SCD Type 2 вимірів у PostgreSQL
        execute_sql_file_or_stmts(db_cfg, [
            f"""
            INSERT INTO dwh.dim_date (calendar_date, year, quarter, month, day, weekday, is_weekend)
            SELECT d::date,
                   EXTRACT(YEAR FROM d)::int,
                   EXTRACT(QUARTER FROM d)::int,
                   EXTRACT(MONTH FROM d)::int,
                   EXTRACT(DAY FROM d)::int,
                   EXTRACT(ISODOW FROM d)::int - 1,
                   EXTRACT(ISODOW FROM d)::int >= 6
            FROM (SELECT '{batch_date}'::date AS d) t
            ON CONFLICT (calendar_date) DO NOTHING;
            """,
            """
            INSERT INTO dwh.dim_stop (stop_id, stop_name, district, latitude, longitude)
            SELECT stop_id, stop_name, district, latitude, longitude FROM ods.stops
            ON CONFLICT (stop_id) DO UPDATE SET
                stop_name = EXCLUDED.stop_name, district = EXCLUDED.district;
            """,
            """
            UPDATE dwh.dim_route d SET is_current = FALSE, effective_to = NOW()
            FROM ods.routes r
            WHERE d.route_id = r.route_id AND d.is_current = TRUE
              AND (d.route_name IS DISTINCT FROM r.route_name
                   OR d.distance_km IS DISTINCT FROM r.distance_km
                   OR d.base_fare IS DISTINCT FROM r.base_fare);

            INSERT INTO dwh.dim_route (route_id, route_code, route_name, transport_type, distance_km, base_fare, effective_from, is_current)
            SELECT r.route_id, r.route_code, r.route_name, r.transport_type, r.distance_km, r.base_fare, NOW(), TRUE
            FROM ods.routes r
            LEFT JOIN dwh.dim_route d ON d.route_id = r.route_id AND d.is_current = TRUE
            WHERE d.route_id IS NULL;
            """,
            """
            UPDATE dwh.dim_vehicle d SET is_current = FALSE, effective_to = NOW()
            FROM ods.vehicles v
            WHERE d.vehicle_id = v.vehicle_id AND d.is_current = TRUE
              AND (d.capacity IS DISTINCT FROM v.capacity OR d.cost_per_km IS DISTINCT FROM v.cost_per_km);

            INSERT INTO dwh.dim_vehicle (vehicle_id, fleet_number, transport_type, capacity, cost_per_km, effective_from, is_current)
            SELECT v.vehicle_id, v.fleet_number, v.transport_type, v.capacity, v.cost_per_km, NOW(), TRUE
            FROM ods.vehicles v
            LEFT JOIN dwh.dim_vehicle d ON d.vehicle_id = v.vehicle_id AND d.is_current = TRUE
            WHERE d.vehicle_id IS NULL;
            """,
        ])

        # 2. Читання ODS даних для розрахунків у Spark
        routes_df = spark.read.jdbc(jdbc_url, "ods.routes", properties=conn_props)
        vehicles_df = spark.read.jdbc(jdbc_url, "ods.vehicles", properties=conn_props)
        rides_df = spark.read.jdbc(
            jdbc_url,
            f"(SELECT * FROM ods.rides WHERE ride_date = '{batch_date}') r",
            properties=conn_props,
        ).cache()
        tickets_df = spark.read.jdbc(jdbc_url, "ods.tickets", properties=conn_props)

        # 3. Агрегація доходів з квитків по кожному рейсу
        tickets_by_ride = (
            tickets_df
            .groupBy("ride_id")
            .agg(
                count("ticket_id").alias("tickets_sold"),
                _sum("amount").alias("ticket_revenue"),
            )
        )

        # 4. Поєднання рейсів із маршрутами (broadcast join), транспортом та виручкою
        rides_enriched = (
            rides_df
            .join(broadcast(routes_df.select("route_id", "route_code", "route_name", "transport_type", "distance_km")), on="route_id", how="inner")
            .join(broadcast(vehicles_df.select("vehicle_id", "capacity", "cost_per_km")), on="vehicle_id", how="inner")
            .join(tickets_by_ride, on="ride_id", how="left")
            .fillna({"tickets_sold": 0, "ticket_revenue": 0.0})
            .withColumn("ride_hour", hour(col("departure_time")))
            .withColumn("operating_cost", _round(col("distance_km") * col("cost_per_km"), 2))
            .withColumn("ride_duration_min", _round((unix_timestamp(col("arrival_time")) - unix_timestamp(col("departure_time"))) / 60.0, 2))
        )

        # 5. Розрахунок часу пікових навантажень по кожному маршруту (віконна функція)
        hourly_load = (
            rides_enriched
            .groupBy("route_id", "ride_hour")
            .agg(_sum("passenger_count").alias("hour_passengers"))
        )
        hour_window = Window.partitionBy("route_id").orderBy(col("hour_passengers").desc(), col("ride_hour").asc())
        peak_hours_df = (
            hourly_load
            .withColumn("rn", row_number().over(hour_window))
            .filter(col("rn") == 1)
            .select(
                col("route_id"),
                col("ride_hour").alias("peak_hour"),
                concat(
                    lpad(col("ride_hour").cast("string"), 2, "0"),
                    lit(":00–"),
                    lpad(((col("ride_hour") + 1) % 24).cast("string"), 2, "0"),
                    lit(":00"),
                ).alias("peak_hour_label"),
                col("hour_passengers").alias("peak_hour_passengers"),
            )
        )

        # 6. Головна агрегація KPI маршрутів: пасажиропотік та прибутковість лінії
        route_kpi_base = (
            rides_enriched
            .groupBy("ride_date", "route_id", "route_code", "route_name", "transport_type")
            .agg(
                count("ride_id").alias("total_rides"),
                _sum("passenger_count").alias("total_passengers"),
                _round(avg("passenger_count"), 2).alias("avg_passengers_per_ride"),
                _round(_sum("ticket_revenue"), 2).alias("total_revenue"),
                _round(_sum("operating_cost"), 2).alias("operating_cost"),
                _round((_sum("passenger_count") / _sum("capacity")) * 100.0, 2).alias("load_factor_pct"),
            )
            .withColumn("net_profit", _round(col("total_revenue") - col("operating_cost"), 2))
            .withColumn(
                "profit_margin_pct",
                _round((col("net_profit") / col("total_revenue")) * 100.0, 2),
            )
        )

        transport_kpi_df = (
            route_kpi_base
            .join(peak_hours_df, on="route_id", how="left")
            .select(
                col("ride_date").alias("kpi_date"),
                col("route_id"),
                col("route_code"),
                col("route_name"),
                col("transport_type"),
                col("total_rides").cast("int"),
                col("total_passengers").cast("int"),
                col("avg_passengers_per_ride"),
                col("total_revenue"),
                col("operating_cost"),
                col("net_profit"),
                col("profit_margin_pct"),
                col("peak_hour").cast("int"),
                col("peak_hour_label"),
                col("peak_hour_passengers").cast("int"),
                col("load_factor_pct"),
            )
        )

        # 7. Запис у тимчасову таблицю + атомарний Upsert у dwh.transport_kpi
        transport_kpi_df.write.jdbc(jdbc_url, "dwh.transport_kpi_tmp", mode="overwrite", properties=conn_props)

        execute_sql_file_or_stmts(db_cfg, [
            """
            INSERT INTO dwh.transport_kpi (
                kpi_date, route_id, route_code, route_name, transport_type,
                total_rides, total_passengers, avg_passengers_per_ride,
                total_revenue, operating_cost, net_profit, profit_margin_pct,
                peak_hour, peak_hour_label, peak_hour_passengers, load_factor_pct, updated_at
            )
            SELECT
                kpi_date, route_id, route_code, route_name, transport_type,
                total_rides, total_passengers, avg_passengers_per_ride,
                total_revenue, operating_cost, net_profit, profit_margin_pct,
                peak_hour, peak_hour_label, peak_hour_passengers, load_factor_pct, NOW()
            FROM dwh.transport_kpi_tmp
            ON CONFLICT (kpi_date, route_id) DO UPDATE SET
                total_rides = EXCLUDED.total_rides,
                total_passengers = EXCLUDED.total_passengers,
                avg_passengers_per_ride = EXCLUDED.avg_passengers_per_ride,
                total_revenue = EXCLUDED.total_revenue,
                operating_cost = EXCLUDED.operating_cost,
                net_profit = EXCLUDED.net_profit,
                profit_margin_pct = EXCLUDED.profit_margin_pct,
                peak_hour = EXCLUDED.peak_hour,
                peak_hour_label = EXCLUDED.peak_hour_label,
                peak_hour_passengers = EXCLUDED.peak_hour_passengers,
                load_factor_pct = EXCLUDED.load_factor_pct,
                updated_at = NOW();
            """
        ])

        # 8. Архівування у колонковий формат Parquet (партиціонування за датою)
        archive_path = os.path.join(cfg["paths"]["parquet_archive_dir"], "transport_kpi")
        transport_kpi_df.write.mode("append").partitionBy("kpi_date").parquet(archive_path)

        kpi_rows = transport_kpi_df.count()
        rides_count = rides_df.count()

        execute_sql_file_or_stmts(db_cfg, [
            f"""
            INSERT INTO audit.etl_runs (job_name, batch_date, run_started, run_finished, status, rows_read, rows_processed, duplicates_removed, errors_count, log_text)
            VALUES ('etl_transport_dwh', '{batch_date}', '{started_at.isoformat()}', NOW(), 'SUCCESS', {rides_count}, {kpi_rows}, 0, 0, 'DWH & transport_kpi updated + Parquet archived');
            """
        ])
        print(f"[DWH ETL] Оновлено dwh.transport_kpi ({kpi_rows} маршрутів) за {batch_date} та збережено Parquet у {archive_path}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
