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
    dag_id="clickhouse_fact_aggregations",
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["clickhouse", "batch", "fact"],
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
    },
) as dag:

    # -----------------------------
    # Health check
    # -----------------------------
    @task
    def clickhouse_health_check():
        client = get_client()
        result = client.execute("SELECT 1")
        print("✅ ClickHouse health check OK:", result)

    # -----------------------------
    # Create Fact Tables (idempotent)
    # -----------------------------
    @task
    def create_fact_tables():
        client = get_client()

        # Daily
        client.execute(
            f"""
        CREATE TABLE IF NOT EXISTS {CH_DB}.daily_item_stats
        (
            day Date,
            item_id String,
            item_category String,
            item_brand Nullable(String),

            views UInt64,
            clicks UInt64,
            purchases UInt64,

            total_events UInt64,
            unique_users UInt64,

            avg_rating Float32,
            avg_price Float64,
            revenue Float64,

            processed_at DateTime('Asia/Tehran')
        )
        ENGINE = MergeTree
        PARTITION BY day
        ORDER BY (day, item_id)
        """
        )

        # Weekly
        client.execute(
            f"""
        CREATE TABLE IF NOT EXISTS {CH_DB}.weekly_item_stats
        (
            week Date,
            item_id String,
            item_category String,
            item_brand Nullable(String),

            views UInt64,
            clicks UInt64,
            purchases UInt64,

            total_events UInt64,
            unique_users UInt64,

            avg_rating Float32,
            avg_price Float64,
            revenue Float64,

            processed_at DateTime('Asia/Tehran')
        )
        ENGINE = MergeTree
        PARTITION BY week
        ORDER BY (week, item_id)
        """
        )

        # Monthly
        client.execute(
            f"""
        CREATE TABLE IF NOT EXISTS {CH_DB}.monthly_item_stats
        (
            month Date,
            item_id String,
            item_category String,
            item_brand Nullable(String),

            views UInt64,
            clicks UInt64,
            purchases UInt64,

            total_events UInt64,
            unique_users UInt64,

            avg_rating Float32,
            avg_price Float64,
            revenue Float64,

            processed_at DateTime('Asia/Tehran')
        )
        ENGINE = MergeTree
        PARTITION BY month
        ORDER BY (month, item_id)
        """
        )

        print("✅ Fact tables created / already exist")

    # -----------------------------
    # Daily aggregation
    # -----------------------------
    @task
    def daily_aggregations():
        client = get_client()

        latest_day = client.execute(
            f"SELECT max(toDate(event_time)) FROM {CH_DB}.raw_events"
        )[0][0]
        if not latest_day:
            print("⚠️ No raw_events found; skipping daily aggregation")
            return

        # Idempotent: delete data for the day before inserting
        client.execute(
            f"""
        ALTER TABLE {CH_DB}.daily_item_stats
        DELETE WHERE day = toDate('{latest_day}')
        """
        )

        # Re-insert fresh data
        client.execute(
            f"""
        INSERT INTO {CH_DB}.daily_item_stats
        SELECT
            toDate(event_time) AS day,
            item_id,
            item_category,
            item_brand,

            countIf(event_type = 'view')     AS views,
            countIf(event_type = 'click')    AS clicks,
            countIf(event_type = 'purchase') AS purchases,

            count()                          AS total_events,
            uniqExact(user_id)               AS unique_users,

            avgIf(item_rating, item_rating IS NOT NULL) AS avg_rating,
            avgIf(base_price, base_price IS NOT NULL)   AS avg_price,
            sumIf(final_price, event_type = 'purchase') AS revenue,

            now('Asia/Tehran') AS processed_at
        FROM {CH_DB}.raw_events
        WHERE toDate(event_time) = toDate('{latest_day}')
        GROUP BY
            day, item_id, item_category, item_brand
        """
        )

        print(f"✅ Daily aggregation completed for {latest_day}")

    # -----------------------------
    # Weekly aggregation
    # -----------------------------
    @task
    def weekly_aggregations():
        client = get_client()

        latest_day = client.execute(
            f"SELECT max(toDate(event_time)) FROM {CH_DB}.raw_events"
        )[0][0]
        if not latest_day:
            print("⚠️ No raw_events found; skipping weekly aggregation")
            return

        latest_week = client.execute(
            f"SELECT toStartOfWeek(toDate('{latest_day}'))"
        )[0][0]

        # Current week (start day depends on ClickHouse settings)
        client.execute(
            f"""
        ALTER TABLE {CH_DB}.weekly_item_stats
        DELETE WHERE week = toDate('{latest_week}')
        """
        )

        client.execute(
            f"""
        INSERT INTO {CH_DB}.weekly_item_stats
        SELECT
            toStartOfWeek(event_time) AS week,
            item_id,
            item_category,
            item_brand,

            countIf(event_type = 'view')     AS views,
            countIf(event_type = 'click')    AS clicks,
            countIf(event_type = 'purchase') AS purchases,

            count()                          AS total_events,
            uniqExact(user_id)               AS unique_users,

            avgIf(item_rating, item_rating IS NOT NULL) AS avg_rating,
            avgIf(base_price, base_price IS NOT NULL)   AS avg_price,
            sumIf(final_price, event_type = 'purchase') AS revenue,

            now('Asia/Tehran') AS processed_at
        FROM {CH_DB}.raw_events
        WHERE toStartOfWeek(event_time) = toDate('{latest_week}')
        GROUP BY
            week, item_id, item_category, item_brand
        """
        )

        print(f"✅ Weekly aggregation completed for {latest_week}")

    # -----------------------------
    # Monthly aggregation
    # -----------------------------
    @task
    def monthly_aggregations():
        client = get_client()

        latest_day = client.execute(
            f"SELECT max(toDate(event_time)) FROM {CH_DB}.raw_events"
        )[0][0]
        if not latest_day:
            print("⚠️ No raw_events found; skipping monthly aggregation")
            return

        latest_month = client.execute(
            f"SELECT toStartOfMonth(toDate('{latest_day}'))"
        )[0][0]

        client.execute(
            f"""
        ALTER TABLE {CH_DB}.monthly_item_stats
        DELETE WHERE month = toDate('{latest_month}')
        """
        )

        client.execute(
            f"""
        INSERT INTO {CH_DB}.monthly_item_stats
        SELECT
            toStartOfMonth(event_time) AS month,
            item_id,
            item_category,
            item_brand,

            countIf(event_type = 'view')     AS views,
            countIf(event_type = 'click')    AS clicks,
            countIf(event_type = 'purchase') AS purchases,

            count()                          AS total_events,
            uniqExact(user_id)               AS unique_users,

            avgIf(item_rating, item_rating IS NOT NULL) AS avg_rating,
            avgIf(base_price, base_price IS NOT NULL)   AS avg_price,
            sumIf(final_price, event_type = 'purchase') AS revenue,

            now('Asia/Tehran') AS processed_at
        FROM {CH_DB}.raw_events
        WHERE toStartOfMonth(event_time) = toDate('{latest_month}')
        GROUP BY
            month, item_id, item_category, item_brand
        """
        )

        print(f"✅ Monthly aggregation completed for {latest_month}")

    # -----------------------------
    # Cleanup old raw data (optional but recommended)
    # -----------------------------
    @task
    def cleanup_old_raw_events():
        client = get_client()

        client.execute(
            f"""
        ALTER TABLE {CH_DB}.raw_events
        DELETE WHERE event_time < today('Asia/Tehran') - INTERVAL 30 DAY
        """
        )

        print("🧹 Old raw events cleaned up")

    # -----------------------------
    # DAG dependency graph
    # -----------------------------
    health = clickhouse_health_check()
    create_tables = create_fact_tables()

    daily = daily_aggregations()
    weekly = weekly_aggregations()
    monthly = monthly_aggregations()
    cleanup = cleanup_old_raw_events()

    health >> create_tables >> [daily, weekly, monthly] >> cleanup
