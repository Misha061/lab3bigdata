#!/usr/bin/env bash
set -euo pipefail

# Скрипт періодичного batch-оновлення сховища даних (Варіант 8)
# Приклад додавання у crontab (щоденний запуск о 01:30 ночі):
# 30 1 * * * /opt/lab_var8/orchestration/run_batch_etl.sh >> /var/log/transport_etl.log 2>&1

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(dirname "$SCRIPT_DIR")"
CONFIG_FILE="${PROJECT_DIR}/config/etl_config.yaml"
JDBC_JAR="/opt/spark/jars/postgresql-42.7.3.jar"
BATCH_DATE="${1:-$(date -d "yesterday" +%Y-%m-%d 2>/dev/null || date +%Y-%m-%d)}"

echo "=== [$(date -Iseconds)] Запуск Batch ETL для дати ${BATCH_DATE} ==="

# Крок 1: Extract (інгест сирих CSV/JSON у staging.* PostgreSQL)
python3 "${PROJECT_DIR}/scripts/ingest_to_staging.py" \
  --config "${CONFIG_FILE}" \
  --batch-date "${BATCH_DATE}"

# Крок 2: Transform & Load ODS (PySpark очищення, дедуплікація, приведення типів)
spark-submit \
  --master local[*] \
  --jars "${JDBC_JAR}" \
  "${PROJECT_DIR}/spark/etl_transport_ods.py" \
  --config "${CONFIG_FILE}" \
  --batch-date "${BATCH_DATE}"

# Крок 3: DWH Aggregation & transport_kpi (SCD2, прибутковість, пікові години, Parquet)
spark-submit \
  --master local[*] \
  --jars "${JDBC_JAR}" \
  "${PROJECT_DIR}/spark/etl_transport_dwh.py" \
  --config "${CONFIG_FILE}" \
  --batch-date "${BATCH_DATE}"

echo "=== [$(date -Iseconds)] Batch ETL успішно завершено ==="
