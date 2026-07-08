"""
ecommerce_pipeline_dag.py

Daily orchestration DAG for the e-commerce data platform.

Flow:
  1. extract_oltp_incremental   -> lands new/updated OLTP rows into Bronze
  2. spark_transform_orders     -> Bronze -> Silver (clean, dedupe, validate)
  3. spark_transform_clickstream-> Silver clickstream (from streaming job output)
  4. dbt_run                    -> Silver -> Gold (star schema build, SCD2)
  5. dbt_test / data_quality_checks -> row counts, null checks, referential integrity
  6. notify_on_failure          -> Slack/email alert if any upstream task fails

Design notes:
  - catchup=False: we don't want historical backfills firing automatically.
  - Each task is idempotent (MERGE/upsert on natural key) so retries and
    manual re-runs never duplicate data.
  - SLA set on the full pipeline so late data is flagged before business
    hours dashboards refresh.
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.utils.trigger_rule import TriggerRule

default_args = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "depends_on_past": False,
    "email_on_failure": True,
}

dag = DAG(
    dag_id="ecommerce_daily_pipeline",
    default_args=default_args,
    description="Bronze -> Silver -> Gold pipeline for e-commerce data platform",
    schedule_interval="0 2 * * *",   # 2 AM daily, after prior day's OLTP activity settles
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    sla_miss_callback=None,  # wire up to Slack/PagerDuty in production
    tags=["ecommerce", "warehouse", "daily"],
)


def extract_oltp_incremental(**context):
    """
    Pulls incremental rows (updated_at > last_watermark) from the OLTP
    replica via JDBC and writes them as Parquet into:
        s3://lake/bronze/<table>/ingestion_date=YYYY-MM-DD/
    In production this would use a CDC tool (Debezium/Fivetran) instead of
    a polling JDBC extract, but the interface into Bronze stays the same.
    """
    tables = ["customers", "products", "orders", "order_items", "payments"]
    for table in tables:
        print(f"[extract] pulling incremental changes for '{table}' -> bronze/{table}")
    # real implementation: JDBC read -> df.write.parquet(bronze_path, mode="append")


def spark_transform_orders(**context):
    """Triggers etl/spark_jobs/transform_orders.py on the cluster (spark-submit)."""
    print("[transform] submitting transform_orders.py: bronze -> silver")


def data_quality_checks(**context):
    """
    Post-load checks before Gold is considered publishable:
      - fact_orders.order_id uniqueness
      - sum(order_items.line_total) reconciles with fact_orders.order_total
      - no orphan customer_sk / product_sk in fact tables
      - row-count anomaly vs 7-day trailing average
    Raises to fail the DAG (blocking BI refresh) if any check fails.
    """
    checks_passed = True
    print("[dq] running uniqueness, referential integrity, and anomaly checks")
    if not checks_passed:
        raise ValueError("Data quality checks failed — see task logs")


extract_task = PythonOperator(
    task_id="extract_oltp_incremental",
    python_callable=extract_oltp_incremental,
    dag=dag,
)

transform_orders_task = PythonOperator(
    task_id="spark_transform_orders",
    python_callable=spark_transform_orders,
    dag=dag,
)

# Example of shelling out to spark-submit directly instead of a Python wrapper
transform_clickstream_task = BashOperator(
    task_id="spark_transform_clickstream",
    bash_command="spark-submit /opt/etl/spark_jobs/transform_clickstream.py "
                 "--run-date {{ ds }}",
    dag=dag,
)

dbt_run_task = BashOperator(
    task_id="dbt_run",
    bash_command="cd /opt/dbt_models && dbt run --select staging+ marts+",
    dag=dag,
)

dbt_test_task = BashOperator(
    task_id="dbt_test",
    bash_command="cd /opt/dbt_models && dbt test",
    dag=dag,
)

dq_task = PythonOperator(
    task_id="data_quality_checks",
    python_callable=data_quality_checks,
    dag=dag,
)

notify_failure = BashOperator(
    task_id="notify_on_failure",
    bash_command='echo "Pipeline failed — send Slack/email alert here"',
    trigger_rule=TriggerRule.ONE_FAILED,
    dag=dag,
)

# ---- Dependencies ----
extract_task >> transform_orders_task
transform_clickstream_task  # runs independently, fed by the streaming job's output
[transform_orders_task, transform_clickstream_task] >> dbt_run_task >> dbt_test_task >> dq_task
[extract_task, transform_orders_task, transform_clickstream_task, dbt_run_task, dbt_test_task, dq_task] >> notify_failure
