from airflow.decorators import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.exceptions import AirflowFailException
from airflow.utils import timezone  
from datetime import timedelta
import pendulum

@dag(
    dag_id="recommender_maintenance",
    start_date=timezone.datetime(2025, 12, 30),
    schedule="*/10 * * * *",
    catchup=False,
    max_active_runs=1,
    tags=["recommender", "ops", "streaming"],
)
def recommender_maintenance():

    @task
    def validate_stream_health():
        """Check if Spark has written data in the last 15 minutes"""
        hook = PostgresHook(postgres_conn_id="postgres_rec")
        
        result = hook.get_first("SELECT MAX(processed_at) FROM recommendations")
        last_processed_at = result[0] if result and result[0] else None

        if last_processed_at is None:
            raise AirflowFailException("Table 'recommendations' is empty. Spark might be down!")

        
        # Using configured timezone
        import pendulum
        local_tz = pendulum.timezone("Asia/Tehran")
        now = pendulum.now(local_tz)
        
        # Ensure last_processed_at is aware
        if last_processed_at.tzinfo is None:
             # Use pendulum.instance to convert naive datetime to aware pendulum datetime
             last_processed_at = pendulum.instance(last_processed_at, tz=local_tz)
        else:
             # Convert to the same timezone to be safe
             last_processed_at = pendulum.instance(last_processed_at).in_timezone(local_tz)

        if last_processed_at < now - timedelta(minutes=15):
            raise AirflowFailException(
                f"Streaming delay detected! Last update was at {last_processed_at}. "
                "Check Spark Streaming logs."
            )

    @task
    def cleanup_old_realtime_data():
        """Cleanup old real-time records to maintain query performance"""
        hook = PostgresHook(postgres_conn_id="postgres_rec")
        hook.run("DELETE FROM recommendations WHERE window_end < NOW() - INTERVAL '2 hours'")

    validate_stream_health() >> cleanup_old_realtime_data()

dag_ops = recommender_maintenance()