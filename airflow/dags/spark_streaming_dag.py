from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime

with DAG(
    dag_id="spark_streaming_job",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["spark", "streaming", "kafka"],
) as dag:

    run_spark_streaming = BashOperator(
        task_id="run_spark_streaming",
        bash_command="""
        # Check if spark-streaming is already running to avoid duplicates
        if docker exec spark-master ps aux | grep -v grep | grep spark-streaming.py > /dev/null; then
          echo 'Spark streaming job is already running.'
          exit 0
        fi

        docker exec -d spark-master bash -c "
          unset PYSPARK_DRIVER_PYTHON && \
          spark-submit \
            --master spark://spark-master:7077 \
            --deploy-mode client \
            --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1,org.postgresql:postgresql:42.7.2 \
            /opt/spark/app/spark-streaming.py
        "
        """
    )
