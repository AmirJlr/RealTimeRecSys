from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime

with DAG(
    dag_id="kafka_producer_job",
    start_date=datetime(2026, 1, 1),
    schedule=None,       
    catchup=False,
    tags=["kafka", "producer"],
) as dag:

    run_kafka_producer = BashOperator(
        task_id="run_kafka_producer",
        bash_command="""
        export PYTHONPATH=$PYTHONPATH:/opt/airflow/dags && \
        cd /opt/kafka && \
        MAX_EVENTS=100 python3 producer.py
        """
    )
