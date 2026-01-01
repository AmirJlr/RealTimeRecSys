from airflow.decorators import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook
from datetime import datetime, timedelta
import pendulum

@dag(
    dag_id="daily_item_popularity",
    start_date=pendulum.datetime(2025, 1, 1, tz="Asia/Tehran"),
    schedule="0 2 * * *",  # Every night at 2 AM
    catchup=False,
    tags=["recommender", "batch", "analytics"],
)
def daily_item_popularity():

    @task
    def aggregate_daily_popularity():
        """Aggregating granular data and converting it into daily data"""
        hook = PostgresHook(postgres_conn_id="postgres_rec")

        # Using ON CONFLICT for Idempotency 
        aggregation_sql = """
        INSERT INTO daily_popularity (
            day,
            item_id,
            item_category,
            item_brand,
            total_score,
            total_events,
            unique_users,
            avg_rating,
            processed_at
        )
        SELECT
            DATE(window_start) AS day,
            item_id,
            item_category,
            item_brand,
            SUM(total_score) AS total_score,
            SUM(event_count) AS total_events,
            MAX(unique_users) AS unique_users, -- Approximate daily user count
            AVG(avg_rating) AS avg_rating,
            NOW() AS processed_at
        FROM recommendations_analytics
        WHERE window_start >= CURRENT_DATE - INTERVAL '1 day'
          AND window_start < CURRENT_DATE
        GROUP BY 1, 2, 3, 4
        ON CONFLICT (day, item_id)
        DO UPDATE SET
            total_score   = EXCLUDED.total_score,
            total_events  = EXCLUDED.total_events,
            unique_users  = EXCLUDED.unique_users,
            avg_rating    = EXCLUDED.avg_rating,
            processed_at  = NOW();
        """
        hook.run(aggregation_sql)

    aggregate_daily_popularity()

dag_analytics = daily_item_popularity()