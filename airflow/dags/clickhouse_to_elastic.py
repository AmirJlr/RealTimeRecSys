from airflow import DAG
from airflow.decorators import task
from datetime import datetime, timedelta
from clickhouse_driver import Client
from elasticsearch import Elasticsearch, helpers
from airflow.models import Variable
from config import CLICKHOUSE_HOST, CLICKHOUSE_PORT, CLICKHOUSE_DB, CLICKHOUSE_USER, CLICKHOUSE_PASSWORD
from config import ELASTIC_URL, ELASTIC_USER, ELASTIC_PASSWORD
# -----------------------------
# ClickHouse config
# -----------------------------
def get_ch_client():
    return Client(
        host=CLICKHOUSE_HOST,
        port=CLICKHOUSE_PORT,
        user=CLICKHOUSE_USER,
        password=CLICKHOUSE_PASSWORD,
        database=CLICKHOUSE_DB
    )

# -----------------------------
# Elasticsearch config
# -----------------------------

def get_es_client():
    return Elasticsearch(
        ELASTIC_URL,
        basic_auth=(ELASTIC_USER, ELASTIC_PASSWORD),
        verify_certs=False  # Disable SSL verification for local dev if needed
    )


# -----------------------------
# Index names
# -----------------------------
DAILY_INDEX = "item-stats-daily"
WEEKLY_INDEX = "item-stats-weekly"
MONTHLY_INDEX = "item-stats-monthly"

# -----------------------------
# Mapping
# -----------------------------
BASE_MAPPING = {
    "mappings": {
        "properties": {
            "date": {"type": "date"},

            "item_id": {"type": "keyword"},
            "item_category": {"type": "keyword"},
            "item_brand": {"type": "keyword"},

            "views": {"type": "long"},
            "clicks": {"type": "long"},
            "purchases": {"type": "long"},

            "total_events": {"type": "long"},
            "unique_users": {"type": "long"},
            "avg_rating": {"type": "float"},
            "avg_price": {"type": "float"},
            "revenue": {"type": "float"},

            "processed_at": {"type": "date"}
        }
    }
}

# -----------------------------
# DAG
# -----------------------------
with DAG(
    dag_id="sync_item_stats_to_elasticsearch",
    start_date=datetime(2026, 1, 1),
    schedule="@hourly",
    catchup=False,
    tags=["clickhouse", "elasticsearch", "serving", "sync"],
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
    },
) as dag:

    # -----------------------------
    # Create indices if not exist
    # -----------------------------
    @task
    def create_indices():
        es = get_es_client()

        for index in [DAILY_INDEX, WEEKLY_INDEX, MONTHLY_INDEX]:
            if not es.indices.exists(index=index):
                es.indices.create(index=index, body=BASE_MAPPING)
                print(f"✅ Index created: {index}")
            else:
                print(f"ℹ️ Index already exists: {index}")

    # -----------------------------
    # Helper: get last synced timestamp
    # -----------------------------
    def get_last_sync(key):
        return Variable.get(key, default_var="1970-01-01 00:00:00")

    def set_last_sync(key, value):
        Variable.set(key, value)

    # -----------------------------
    # Sync Daily
    # -----------------------------
    @task
    def sync_daily():
        ch = get_ch_client()
        es = get_es_client()

        last_sync = get_last_sync("daily_item_stats_last_sync")

        rows = ch.execute(
            f"""
            SELECT
                day,
                item_id,
                item_category,
                item_brand,

                views,
                clicks,
                purchases,

                total_events,
                unique_users,
                avg_rating,
                avg_price,
                revenue,
                processed_at
            FROM {CLICKHOUSE_DB}.daily_item_stats
            WHERE processed_at > toDateTime('{last_sync}', 'Asia/Tehran')
            ORDER BY processed_at
            """
        )

        actions = []
        max_ts = last_sync

        for r in rows:
            actions.append({
                "_index": DAILY_INDEX,
                "_id": f"{r[0]}_{r[1]}",
                "_source": {
                    "date": str(r[0]),
                    "item_id": r[1],
                    "item_category": r[2],
                    "item_brand": r[3],

                    "views": int(r[4]),
                    "clicks": int(r[5]),
                    "purchases": int(r[6]),

                    "total_events": int(r[7]),
                    "unique_users": int(r[8]),
                    "avg_rating": float(r[9]) if r[9] else None,
                    "avg_price": float(r[10]) if r[10] else None,
                    "revenue": float(r[11]) if r[11] else None,

                    "processed_at": r[12].isoformat()
                }
            })

            if str(r[12]) > max_ts:
                max_ts = str(r[12])

        if actions:
            helpers.bulk(es, actions)
            set_last_sync("daily_item_stats_last_sync", max_ts)

        print(f"✅ Synced {len(actions)} DAILY records")

    # -----------------------------
    # Sync Weekly
    # -----------------------------
    @task
    def sync_weekly():
        ch = get_ch_client()
        es = get_es_client()

        last_sync = get_last_sync("weekly_item_stats_last_sync")

        rows = ch.execute(
            f"""
            SELECT
                week,
                item_id,
                item_category,
                item_brand,

                views,
                clicks,
                purchases,

                total_events,
                unique_users,
                avg_rating,
                avg_price,
                revenue,
                processed_at
            FROM {CLICKHOUSE_DB}.weekly_item_stats
            WHERE processed_at > toDateTime('{last_sync}', 'Asia/Tehran')
            ORDER BY processed_at
            """
        )

        actions = []
        max_ts = last_sync

        for r in rows:
            actions.append({
                "_index": WEEKLY_INDEX,
                "_id": f"{r[0]}_{r[1]}",
                "_source": {
                    "date": str(r[0]),
                    "item_id": r[1],
                    "item_category": r[2],
                    "item_brand": r[3],

                    "views": int(r[4]),
                    "clicks": int(r[5]),
                    "purchases": int(r[6]),

                    "total_events": int(r[7]),
                    "unique_users": int(r[8]),
                    "avg_rating": float(r[9]) if r[9] else None,
                    "avg_price": float(r[10]) if r[10] else None,
                    "revenue": float(r[11]) if r[11] else None,

                    "processed_at": r[12].isoformat()
                }
            })

            if str(r[12]) > max_ts:
                max_ts = str(r[12])

        if actions:
            helpers.bulk(es, actions)
            set_last_sync("weekly_item_stats_last_sync", max_ts)

        print(f"✅ Synced {len(actions)} WEEKLY records")

    # -----------------------------
    # Sync Monthly
    # -----------------------------
    @task
    def sync_monthly():
        ch = get_ch_client()
        es = get_es_client()

        last_sync = get_last_sync("monthly_item_stats_last_sync")

        rows = ch.execute(
            f"""
            SELECT
                month,
                item_id,
                item_category,
                item_brand,

                views,
                clicks,
                purchases,

                total_events,
                unique_users,
                avg_rating,
                avg_price,
                revenue,
                processed_at
            FROM {CLICKHOUSE_DB}.monthly_item_stats
            WHERE processed_at > toDateTime('{last_sync}', 'Asia/Tehran')
            ORDER BY processed_at
            """
        )

        actions = []
        max_ts = last_sync

        for r in rows:
            actions.append({
                "_index": MONTHLY_INDEX,
                "_id": f"{r[0]}_{r[1]}",
                "_source": {
                    "date": str(r[0]),
                    "item_id": r[1],
                    "item_category": r[2],
                    "item_brand": r[3],

                    "views": int(r[4]),
                    "clicks": int(r[5]),
                    "purchases": int(r[6]),

                    "total_events": int(r[7]),
                    "unique_users": int(r[8]),
                    "avg_rating": float(r[9]) if r[9] else None,
                    "avg_price": float(r[10]) if r[10] else None,
                    "revenue": float(r[11]) if r[11] else None,

                    "processed_at": r[12].isoformat()
                }
            })

            if str(r[12]) > max_ts:
                max_ts = str(r[12])

        if actions:
            helpers.bulk(es, actions)
            set_last_sync("monthly_item_stats_last_sync", max_ts)

        print(f"✅ Synced {len(actions)} MONTHLY records")


    # -----------------------------
    # DAG graph
    # -----------------------------
    indices = create_indices()

    daily = sync_daily()
    weekly = sync_weekly()
    monthly = sync_monthly()

    indices >> [daily, weekly, monthly]
