# Лабораторна робота №3 — Варіант 8: Транспортна аналітика міста

## Предметна область та структура сховища
Сховище PostgreSQL складається з чотирьох шарів:
1. `staging.*`: `routes_raw`, `stops_raw`, `vehicles_raw`, `rides_raw`, `tickets_raw` (сирі JSONB payload).
2. `ods.*`: `routes`, `stops`, `vehicles`, `rides`, `tickets` (очищені нормалізовані таблиці).
3. `dwh.*`: `dim_date`, `dim_route` (SCD2), `dim_stop`, `dim_vehicle` (SCD2), `fact_rides`, `transport_kpi`.
4. `audit.etl_runs`: журнал виконання та контролю якості даних.

## Швидкий старт
```bash
python -m venv venv
source venv/bin/activate
pip install pyspark psycopg2-binary pyyaml pandas pyarrow

psql -U postgres -d city_transport_dwh -f sql/01_create_schemas_and_tables.sql
python scripts/generate_test_data.py
bash orchestration/run_batch_etl.sh 2026-11-29
```
