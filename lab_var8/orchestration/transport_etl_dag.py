"""
Apache Airflow DAG для оркестрації періодичного batch-оновлення
сховища громадського транспорту (Варіант 8).
"""
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

default_args = {
    "owner": "transport_analytics",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="city_transport_batch_etl_var8",
    default_args=default_args,
    description="Щоденний batch ETL-пайплайн: Staging -> ODS -> DWH (transport_kpi)",
    schedule_interval="30 1 * * *",  # Щодня о 01:30
    start_date=datetime(2026, 11, 1),
    catchup=False,
    tags=["spark", "postgresql", "transport", "var8"],
) as dag:

    ingest_staging = BashOperator(
        task_id="ingest_raw_to_staging",
        bash_command=(
            "python3 /opt/lab_var8/scripts/ingest_to_staging.py "
            "--config /opt/lab_var8/config/etl_config.yaml "
            "--batch-date {{ ds }}"
        ),
    )

    spark_ods_etl = BashOperator(
        task_id="spark_staging_to_ods",
        bash_command=(
            "spark-submit --jars /opt/spark/jars/postgresql-42.7.3.jar "
            "/opt/lab_var8/spark/etl_transport_ods.py "
            "--config /opt/lab_var8/config/etl_config.yaml "
            "--batch-date {{ ds }}"
        ),
    )

    spark_dwh_kpi = BashOperator(
        task_id="spark_ods_to_dwh_transport_kpi",
        bash_command=(
            "spark-submit --jars /opt/spark/jars/postgresql-42.7.3.jar "
            "/opt/lab_var8/spark/etl_transport_dwh.py "
            "--config /opt/lab_var8/config/etl_config.yaml "
            "--batch-date {{ ds }}"
        ),
    )

    ingest_staging >> spark_ods_etl >> spark_dwh_kpi
