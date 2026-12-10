from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator


with DAG(
    dag_id='chicago_taxi_pipeline',
    start_date=datetime(2023, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={'retries': 2, 'retry_delay': timedelta(minutes=1)},
    tags=['taxi', 'medallion'],
) as dag:
    ingest = BashOperator(task_id='ingest_to_bronze', bash_command='cd /opt/airflow/project && python -m src.ingest')
    silver = BashOperator(task_id='bronze_to_silver', bash_command='cd /opt/airflow/project && python -m src.transform silver')
    gold = BashOperator(task_id='silver_to_gold', bash_command='cd /opt/airflow/project && python -m src.transform gold')
    quality = BashOperator(task_id='quality_check', bash_command='cd /opt/airflow/project && python -m src.transform quality')
    ingest >> silver >> gold >> quality
