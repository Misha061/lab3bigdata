"""
Етап Extract (початкове завантаження сирих даних у staging.* PostgreSQL).
Зчитує гетерогенні CSV (routes, vehicles, tickets) та JSON (stops, rides) файли
і записує їх як сирі JSONB payload у таблиці staging.*_raw.
"""
import argparse
import csv
import json
import os
from datetime import datetime, timezone
import psycopg2
from psycopg2.extras import Json, execute_batch
import yaml


def load_config(config_path: str) -> dict:
    with open(config_path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)


def get_connection(db_cfg: dict):
    dsn = (
        f"host={db_cfg['host']} port={db_cfg['port']} "
        f"dbname={db_cfg['dbname']} user={db_cfg['user']} password={db_cfg['password']}"
    )
    return psycopg2.connect(dsn)


def ingest_csv(cur, file_path: str, table_name: str, id_field: str, source_name: str, batch_date: str) -> int:
    rows = []
    now_utc = datetime.now(timezone.utc)
    with open(file_path, "r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            rows.append((row.get(id_field), Json(row), source_name, batch_date, now_utc))

    execute_batch(
        cur,
        f"INSERT INTO {table_name} (raw_id, payload, source, batch_date, ingested_at) VALUES (%s, %s, %s, %s, %s)",
        rows,
        page_size=500,
    )
    return len(rows)


def ingest_json(cur, file_path: str, table_name: str, id_field: str, source_name: str, batch_date: str) -> int:
    now_utc = datetime.now(timezone.utc)
    with open(file_path, "r", encoding="utf-8") as f:
        records = json.load(f)

    rows = [
        (str(rec.get(id_field)), Json(rec), source_name, batch_date, now_utc)
        for rec in records
    ]
    execute_batch(
        cur,
        f"INSERT INTO {table_name} (raw_id, payload, source, batch_date, ingested_at) VALUES (%s, %s, %s, %s, %s)",
        rows,
        page_size=500,
    )
    return len(rows)


def main():
    parser = argparse.ArgumentParser(description="Ingest raw CSV/JSON data into PostgreSQL staging tables")
    parser.add_argument("--config", default=os.path.join(os.path.dirname(__file__), "..", "config", "etl_config.yaml"))
    parser.add_argument("--batch-date", required=False)
    args = parser.parse_args()

    cfg = load_config(args.config)
    batch_date = args.batch_date or cfg["batch"]["default_date"]
    raw_dir = cfg["paths"]["raw_data_dir"]

    conn = get_connection(cfg["database"])
    cur = conn.cursor()

    try:
        counts = {
            "staging.routes_raw": ingest_csv(cur, os.path.join(raw_dir, "routes.csv"), "staging.routes_raw", "route_id", "csv_routes", batch_date),
            "staging.stops_raw": ingest_json(cur, os.path.join(raw_dir, "stops.json"), "staging.stops_raw", "stop_id", "json_stops", batch_date),
            "staging.vehicles_raw": ingest_csv(cur, os.path.join(raw_dir, "vehicles.csv"), "staging.vehicles_raw", "vehicle_id", "csv_vehicles", batch_date),
            "staging.rides_raw": ingest_json(cur, os.path.join(raw_dir, "rides.json"), "staging.rides_raw", "ride_id", "json_rides", batch_date),
            "staging.tickets_raw": ingest_csv(cur, os.path.join(raw_dir, "tickets.csv"), "staging.tickets_raw", "ticket_id", "csv_tickets", batch_date),
        }
        conn.commit()
        print(f"[EXTRACT] Batch {batch_date} успішно завантажено в staging: {counts}")
    except Exception as exc:
        conn.rollback()
        raise exc
    finally:
        cur.close()
        conn.close()


if __name__ == "__main__":
    main()
