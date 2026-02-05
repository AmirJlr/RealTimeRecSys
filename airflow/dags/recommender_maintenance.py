from airflow.decorators import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.exceptions import AirflowFailException
from datetime import timedelta
import pendulum


@dag(
    dag_id="recommender_maintenance",
    start_date=pendulum.datetime(2025, 12, 30, tz="Asia/Tehran"),
    schedule="*/10 * * * *",
    catchup=False,
    max_active_runs=1,
    tags=["recommender", "ops", "streaming"],
)
def recommender_maintenance():
    """
    Monitors real-time recommendation freshness and removes old rows to keep queries fast.
    """

    @task
    def validate_stream_health():
        """Fails if Spark hasn't written data within the last 20 minutes."""
        hook = PostgresHook(postgres_conn_id="postgres_rec")

        result = hook.get_first("SELECT MAX(processed_at) FROM recommendations")
        last_processed_at = result[0] if result and result[0] else None

        if last_processed_at is None:
            print("⚠️ Table 'recommendations' is empty. Spark might not have started yet.")
            return

        local_tz = pendulum.timezone("Asia/Tehran")
        now = pendulum.now(tz=local_tz)

        if last_processed_at.tzinfo is None:
            last_processed_at = pendulum.instance(last_processed_at, tz=local_tz)
        else:
            last_processed_at = pendulum.instance(last_processed_at).in_timezone(local_tz)

        if last_processed_at < now - timedelta(minutes=20):
            raise AirflowFailException(
                f"🚨 Streaming delay detected! Last update was at {last_processed_at}. "
                "Check Spark Streaming logs."
            )
        print(f"✅ Stream health OK. Last processed at: {last_processed_at}")

    @task
    def cleanup_old_realtime_data():
        """Deletes old real-time records to keep table small and queries fast."""
        hook = PostgresHook(postgres_conn_id="postgres_rec")
        hook.run("""
            DELETE FROM recommendations 
            WHERE window_end < NOW() - INTERVAL '6 hours'
        """)
        print("🧹 Cleaned up real-time records older than 6 hours.")

    validate_stream_health() >> cleanup_old_realtime_data()

dag_ops = recommender_maintenance()
