from airflow import DAG
from airflow.decorators import task
from datetime import datetime, timedelta
from clickhouse_driver import Client
from config import CLICKHOUSE_HOST, CLICKHOUSE_PORT, CLICKHOUSE_DB, CLICKHOUSE_USER, CLICKHOUSE_PASSWORD

CH_DB = CLICKHOUSE_DB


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
    schedule="0 3 * * *",  # Every day at 3AM (after batch aggregation)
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
            f"""
        CREATE TABLE IF NOT EXISTS {CH_DB}.daily_top_items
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
            processed_at DateTime('Asia/Tehran')
        )
        ENGINE = MergeTree
        PARTITION BY day
        ORDER BY (day, rank)
        """
        )

        # ---------- Weekly Top Items ----------
        client.execute(
            f"""
        CREATE TABLE IF NOT EXISTS {CH_DB}.weekly_top_items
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
            processed_at DateTime('Asia/Tehran')
        )
        ENGINE = MergeTree
        PARTITION BY week
        ORDER BY (week, rank)
        """
        )

        # ---------- Daily Top Categories ----------
        client.execute(
            f"""
        CREATE TABLE IF NOT EXISTS {CH_DB}.daily_top_categories
        (
            day Date,
            rank UInt8,
            item_category String,
            total_score Float64,
            total_events UInt64,
            unique_users UInt64,
            avg_rating Float64,
            processed_at DateTime('Asia/Tehran')
        )
        ENGINE = MergeTree
        PARTITION BY day
        ORDER BY (day, rank)
        """
        )

        # ---------- Weekly Top Categories ----------
        client.execute(
            f"""
        CREATE TABLE IF NOT EXISTS {CH_DB}.weekly_top_categories
        (
            week Date,
            rank UInt8,
            item_category String,
            total_score Float64,
            total_events UInt64,
            unique_users UInt64,
            avg_rating Float64,
            processed_at DateTime('Asia/Tehran')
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

        latest_day = client.execute(
            f"SELECT max(day) FROM {CH_DB}.daily_item_stats"
        )[0][0]
        if not latest_day:
            print("⚠️ No daily_item_stats found; skipping daily top items")
            return

        client.execute(
            f"""
        ALTER TABLE {CH_DB}.daily_top_items
        DELETE WHERE day = toDate('{latest_day}')
        """
        )

        query = f"""
        INSERT INTO {CH_DB}.daily_top_items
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
            now('Asia/Tehran') AS processed_at
        FROM (
            SELECT
                day,
                item_id,
                item_category,
                item_brand,
                -- Scoring logic: weight purchases, clicks and views
                (purchases * 10 + clicks * 3 + views * 1) as total_score,
                total_events,
                unique_users,
                avg_rating
            FROM {CH_DB}.daily_item_stats
            WHERE day = toDate('{latest_day}')
            ORDER BY total_score DESC
            LIMIT 10
        )
        """
        client.execute(query)

        print(f"Daily Top Items refreshed for {latest_day}")

    # -------------------------------------------------
    # Weekly Top Items
    # -------------------------------------------------
    @task
    def refresh_weekly_top_items():
        client = get_client()

        latest_week = client.execute(
            f"SELECT max(week) FROM {CH_DB}.weekly_item_stats"
        )[0][0]
        if not latest_week:
            print("⚠️ No weekly_item_stats found; skipping weekly top items")
            return

        client.execute(
            f"""
        ALTER TABLE {CH_DB}.weekly_top_items
        DELETE WHERE week = toDate('{latest_week}')
        """
        )

        query = f"""
        INSERT INTO {CH_DB}.weekly_top_items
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
            now('Asia/Tehran') AS processed_at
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
            FROM {CH_DB}.weekly_item_stats
            WHERE week = toDate('{latest_week}')
            ORDER BY total_score DESC
            LIMIT 10
        )
        """
        client.execute(query)

        print(f"Weekly Top Items refreshed for {latest_week}")

    # -------------------------------------------------
    # Daily Top Categories
    # -------------------------------------------------
    @task
    def refresh_daily_top_categories():
        client = get_client()

        latest_day = client.execute(
            f"SELECT max(day) FROM {CH_DB}.daily_item_stats"
        )[0][0]
        if not latest_day:
            print("⚠️ No daily_item_stats found; skipping daily top categories")
            return

        client.execute(
            f"""
        ALTER TABLE {CH_DB}.daily_top_categories
        DELETE WHERE day = toDate('{latest_day}')
        """
        )

        query = f"""
        INSERT INTO {CH_DB}.daily_top_categories
        SELECT
            day,
            row_number() OVER (PARTITION BY day ORDER BY total_score DESC) AS rank,
            item_category,
            total_score,
            total_events,
            unique_users,
            avg_rating,
            now('Asia/Tehran') AS processed_at
        FROM (
            SELECT
                day,
                item_category,
                SUM(purchases * 10 + clicks * 2 + views * 1) AS total_score,
                SUM(total_events) AS total_events,
                MAX(unique_users) AS unique_users,
                AVG(avg_rating) AS avg_rating
            FROM {CH_DB}.daily_item_stats
            WHERE day = toDate('{latest_day}')
            GROUP BY day, item_category
            ORDER BY total_score DESC
            LIMIT 10
        )
        """
        client.execute(query)

        print(f"Daily Top Categories refreshed for {latest_day}")

    # -------------------------------------------------
    # Weekly Top Categories
    # -------------------------------------------------
    @task
    def refresh_weekly_top_categories():
        client = get_client()

        latest_week = client.execute(
            f"SELECT max(week) FROM {CH_DB}.weekly_item_stats"
        )[0][0]
        if not latest_week:
            print("⚠️ No weekly_item_stats found; skipping weekly top categories")
            return

        client.execute(
            f"""
        ALTER TABLE {CH_DB}.weekly_top_categories
        DELETE WHERE week = toDate('{latest_week}')
        """
        )

        query = f"""
        INSERT INTO {CH_DB}.weekly_top_categories
        SELECT
            week,
            row_number() OVER (PARTITION BY week ORDER BY total_score DESC) AS rank,
            item_category,
            total_score,
            total_events,
            unique_users,
            avg_rating,
            now('Asia/Tehran') AS processed_at
        FROM (
            SELECT
                week,
                item_category,
                SUM(purchases * 10 + clicks * 3 + views * 1) AS total_score,
                SUM(total_events) AS total_events,
                MAX(unique_users) AS unique_users,
                AVG(avg_rating) AS avg_rating
            FROM {CH_DB}.weekly_item_stats
            WHERE week = toDate('{latest_week}')
            GROUP BY week, item_category
            ORDER BY total_score DESC
            LIMIT 10
        )
        """
        client.execute(query)

        print(f"Weekly Top Categories refreshed for {latest_week}")

    # -------------------------------------------------
    # DAG Graph
    # -------------------------------------------------
    create = create_serving_tables()

    daily_items = refresh_daily_top_items()
    weekly_items = refresh_weekly_top_items()
    daily_categories = refresh_daily_top_categories()
    weekly_categories = refresh_weekly_top_categories()

    create >> [daily_items, weekly_items, daily_categories, weekly_categories]
