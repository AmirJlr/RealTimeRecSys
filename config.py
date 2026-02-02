import os
from dotenv import load_dotenv
from pathlib import Path

# Load .env from project root or current directory
env_path = Path(__file__).parent / ".env"
load_dotenv(dotenv_path=env_path)


# ------------------------
# General
# ------------------------
PROJECT_NAME = os.getenv("PROJECT_NAME", "realtime-recommender")


# ------------------------
# PostgreSQL
# ------------------------
POSTGRES_HOST = os.getenv("POSTGRES_HOST")
POSTGRES_PORT = int(os.getenv("POSTGRES_PORT", 5432))
POSTGRES_DB = os.getenv("POSTGRES_DB")
POSTGRES_USER = os.getenv("POSTGRES_USER")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD")

POSTGRES_JDBC_URL = f"jdbc:postgresql://{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"


# ------------------------
# ClickHouse
# ------------------------
CLICKHOUSE_HOST = os.getenv("CLICKHOUSE_HOST", "clickhouse")
CLICKHOUSE_PORT = int(os.getenv("CLICKHOUSE_PORT", 9000))      # Native port
CLICKHOUSE_HTTP_PORT = int(os.getenv("CLICKHOUSE_HTTP_PORT", 8123)) # HTTP port
CLICKHOUSE_DB = os.getenv("CLICKHOUSE_DB")
CLICKHOUSE_USER = os.getenv("CLICKHOUSE_USER")
CLICKHOUSE_PASSWORD = os.getenv("CLICKHOUSE_PASSWORD")


# ------------------------
# Elasticsearch
# ------------------------
ELASTIC_HOST = os.getenv("ELASTIC_HOST", "es01")
ELASTIC_PORT = int(os.getenv("ELASTIC_PORT", 9200)) # Internal port for container communication
ELASTIC_USER = os.getenv("ELASTIC_USER", "elastic")
ELASTIC_PASSWORD = os.getenv("ELASTIC_PASSWORD")

ELASTIC_PROTOCOL = os.getenv("ELASTIC_PROTOCOL", "https")
ELASTIC_URL = f"{ELASTIC_PROTOCOL}://{ELASTIC_HOST}:{ELASTIC_PORT}"


# ------------------------
# Kafka
# ------------------------
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS")


# ------------------------
# Spark
# ------------------------
SPARK_MASTER = os.getenv("SPARK_MASTER")
SPARK_CHECKPOINT_DIR = os.getenv("SPARK_CHECKPOINT_DIR", "/tmp/spark-checkpoint")


# ------------------------
# Validation
# ------------------------
def validate_config():
    required = {
        "POSTGRES_HOST": POSTGRES_HOST,
        "POSTGRES_DB": POSTGRES_DB,
        "POSTGRES_USER": POSTGRES_USER,
        "POSTGRES_PASSWORD": POSTGRES_PASSWORD,
        "CLICKHOUSE_HOST": CLICKHOUSE_HOST,
        "CLICKHOUSE_DB": CLICKHOUSE_DB,
        "ELASTIC_PASSWORD": ELASTIC_PASSWORD,
    }

    missing = [k for k, v in required.items() if not v]

    if missing:
        raise RuntimeError(f"❌ Missing required environment variables: {missing}")


# Auto-validate on import
validate_config()
