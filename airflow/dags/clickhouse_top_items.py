from airflow import DAG
from airflow.decorators import task
from datetime import datetime, timedelta
from clickhouse_driver import Client
from config import CLICKHOUSE_HOST, CLICKHOUSE_PORT, CLICKHOUSE_DB, CLICKHOUSE_USER, CLICKHOUSE_PASSWORD


# -----------------------------
# ClickHouse connection config
# -----------------------------
def get_client():
    return Client(
        host=CLICKHOUSE_HOST,
        port=CLICKHOUSE_PORT,
        user=CLICKHOUSE_USER,
        password=CLICKHOUSE_PASSWORD,
        database=CLICKHOUSE_DB
    )



# -----------------------------
# DAG definition
# -----------------------------
with DAG(
    dag_id="clickhouse_serving_top_tables",
    start_date=datetime(2026, 1, 1),
    schedule="0 3 * * *",  # هر روز ساعت ۳ صبح (بعد از batch aggregation)
    catchup=False,
    tags=["clickhouse", "serving", "dashboard", "recommender"],
    default_args={
        "retries": 3,
        "retry_delay": timedelta(minutes=5),
    },
) as dag:

    # -------------------------------------------------
    # Create Serving Tables
    # -------------------------------------------------
    @task
    def create_serving_tables():
        client = get_client()

        # ---------- Daily Top Items ----------
        client.execute(
            """
        CREATE TABLE IF NOT EXISTS analytics_db.daily_top_items
        (
            day Date,
            rank UInt8,
            item_id String,
            item_category String,
            item_brand String,
            total_score Float64,
            total_events UInt64,
            unique_users UInt64,
            avg_rating Float64,
            processed_at DateTime
        )
        ENGINE = MergeTree
        PARTITION BY day
        ORDER BY (day, rank)
        """
        )

        # ---------- Weekly Top Items ----------
        client.execute(
            """
        CREATE TABLE IF NOT EXISTS analytics_db.weekly_top_items
        (
            week Date,
            rank UInt8,
            item_id String,
            item_category String,
            item_brand String,
            total_score Float64,
            total_events UInt64,
            unique_users UInt64,
            avg_rating Float64,
            processed_at DateTime
        )
        ENGINE = MergeTree
        PARTITION BY week
        ORDER BY (week, rank)
        """
        )

        # ---------- Daily Top Categories ----------
        client.execute(
            """
        CREATE TABLE IF NOT EXISTS analytics_db.daily_top_categories
        (
            day Date,
            rank UInt8,
            item_category String,
            total_score Float64,
            total_events UInt64,
            unique_users UInt64,
            avg_rating Float64,
            processed_at DateTime
        )
        ENGINE = MergeTree
        PARTITION BY day
        ORDER BY (day, rank)
        """
        )

        # ---------- Weekly Top Categories ----------
        client.execute(
            """
        CREATE TABLE IF NOT EXISTS analytics_db.weekly_top_categories
        (
            week Date,
            rank UInt8,
            item_category String,
            total_score Float64,
            total_events UInt64,
            unique_users UInt64,
            avg_rating Float64,
            processed_at DateTime
        )
        ENGINE = MergeTree
        PARTITION BY week
        ORDER BY (week, rank)
        """
        )

        print("All serving tables are ready")

    # -------------------------------------------------
    # Daily Top Items
    # -------------------------------------------------
    @task
    def refresh_daily_top_items():
        client = get_client()

        client.execute(
            """
        ALTER TABLE analytics_db.daily_top_items
        DELETE WHERE day = yesterday()
        """
        )

        query = """
        INSERT INTO analytics_db.daily_top_items
        SELECT
            day,
            row_number() OVER (PARTITION BY day ORDER BY total_score DESC) AS rank,
            item_id,
            item_category,
            item_brand,
            total_score,
            total_events,
            unique_users,
            avg_rating,
            now() AS processed_at
        FROM (
            SELECT
                day,
                item_id,
                item_category,
                item_brand,
                -- Scoring logic: weight purchases, clicks and views
                (purchases * 10 + clicks * 2 + views * 1) as total_score,
                total_events,
                unique_users,
                avg_rating
            FROM analytics_db.daily_item_stats
            WHERE day = yesterday()
            ORDER BY total_score DESC
            LIMIT 10
        )
        """
        client.execute(query)

        print("Daily Top Items refreshed")

    # -------------------------------------------------
    # Weekly Top Items
    # -------------------------------------------------
    @task
    def refresh_weekly_top_items():
        client = get_client()

        client.execute(
            """
        ALTER TABLE analytics_db.weekly_top_items
        DELETE WHERE week = toStartOfWeek(today() - INTERVAL 1 WEEK)
        """
        )

        query = """
        INSERT INTO analytics_db.weekly_top_items
        SELECT
            week,
            row_number() OVER (PARTITION BY week ORDER BY total_score DESC) AS rank,
            item_id,
            item_category,
            item_brand,
            total_score,
            total_events,
            unique_users,
            avg_rating,
            now() AS processed_at
        FROM (
            SELECT
                week,
                item_id,
                item_category,
                item_brand,
                -- Scoring logic: weight purchases, clicks and views
                (purchases * 10 + clicks * 2 + views * 1) as total_score,
                total_events,
                unique_users,
                avg_rating
            FROM analytics_db.weekly_item_stats
            WHERE week = toStartOfWeek(today() - INTERVAL 1 WEEK)
            ORDER BY total_score DESC
            LIMIT 10
        )
        """
        client.execute(query)

        print("Weekly Top Items refreshed")

    # -------------------------------------------------
    # Daily Top Categories
    # -------------------------------------------------
    @task
    def refresh_daily_top_categories():
        client = get_client()

        client.execute(
            """
        ALTER TABLE analytics_db.daily_top_categories
        DELETE WHERE day = yesterday()
        """
        )

        query = """
        INSERT INTO analytics_db.daily_top_categories
        SELECT
            day,
            row_number() OVER (PARTITION BY day ORDER BY total_score DESC) AS rank,
            item_category,
            total_score,
            total_events,
            unique_users,
            avg_rating,
            now() AS processed_at
        FROM (
            SELECT
                day,
                item_category,
                SUM(purchases * 10 + clicks * 2 + views * 1) AS total_score,
                SUM(total_events) AS total_events,
                MAX(unique_users) AS unique_users,
                AVG(avg_rating) AS avg_rating
            FROM analytics_db.daily_item_stats
            WHERE day = yesterday()
            GROUP BY day, item_category
            ORDER BY total_score DESC
            LIMIT 10
        )
        """
        client.execute(query)

        print("Daily Top Categories refreshed")

    # -------------------------------------------------
    # Weekly Top Categories
    # -------------------------------------------------
    @task
    def refresh_weekly_top_categories():
        client = get_client()

        client.execute(
            """
        ALTER TABLE analytics_db.weekly_top_categories
        DELETE WHERE week = toStartOfWeek(today() - INTERVAL 1 WEEK)
        """
        )

        query = """
        INSERT INTO analytics_db.weekly_top_categories
        SELECT
            week,
            row_number() OVER (PARTITION BY week ORDER BY total_score DESC) AS rank,
            item_category,
            total_score,
            total_events,
            unique_users,
            avg_rating,
            now() AS processed_at
        FROM (
            SELECT
                week,
                item_category,
                SUM(purchases * 10 + clicks * 2 + views * 1) AS total_score,
                SUM(total_events) AS total_events,
                MAX(unique_users) AS unique_users,
                AVG(avg_rating) AS avg_rating
            FROM analytics_db.weekly_item_stats
            WHERE week = toStartOfWeek(today() - INTERVAL 1 WEEK)
            GROUP BY week, item_category
            ORDER BY total_score DESC
            LIMIT 10
        )
        """
        client.execute(query)

        print("Weekly Top Categories refreshed")

    # -------------------------------------------------
    # DAG Graph
    # -------------------------------------------------
    create = create_serving_tables()

    daily_items = refresh_daily_top_items()
    weekly_items = refresh_weekly_top_items()
    daily_categories = refresh_daily_top_categories()
    weekly_categories = refresh_weekly_top_categories()

    create >> [daily_items, weekly_items, daily_categories, weekly_categories]
