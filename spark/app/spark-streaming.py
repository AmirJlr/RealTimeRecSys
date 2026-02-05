from pyspark.sql import SparkSession
from pyspark.sql.types import *
from pyspark.sql.functions import *
from pyspark.sql.window import Window
import psycopg2
from elasticsearch import Elasticsearch, helpers
import urllib3
import json

# Suppress insecure request warnings for self-signed certs
urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

from config import (
    POSTGRES_HOST, POSTGRES_DB, POSTGRES_USER, 
    POSTGRES_PASSWORD, POSTGRES_JDBC_URL,
    ELASTIC_URL, ELASTIC_USER, ELASTIC_PASSWORD,
    KAFKA_BOOTSTRAP_SERVERS, SPARK_MASTER,
)

# --------------------
# 1. Spark Session
# --------------------
spark = (
    SparkSession.builder.master(SPARK_MASTER)
    .appName("Streaming-Recommender")
    .config("spark.executor.memory", "1g")
    .config("spark.sql.shuffle.partitions", "4") 
    .config("spark.sql.session.timeZone", "Asia/Tehran")
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1,org.postgresql:postgresql:42.7.2")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

# --------------------
# 2. Event Schema (Unchanged as requested)
# --------------------
schema = StructType([
    StructField("event_id", StringType()),
    StructField("session_id", StringType()),
    StructField("user_id", StringType()),
    StructField("item_id", StringType()),
    StructField("event_type", StringType()),
    StructField("event_time", StringType()),
    StructField("event_source", StringType()),
    StructField("user_age_group", StringType()),
    StructField("user_gender", StringType()),
    StructField("user_member_since", StringType()),
    StructField("item_category", StringType()),
    StructField("item_subcategory", StringType()),
    StructField("item_brand", StringType(), nullable=True),
    StructField("item_rating", DoubleType(), nullable=True),
    StructField("item_stock_status", StringType()),
    StructField("base_price", DoubleType()),
    StructField("final_price", DoubleType(), nullable=True),
    StructField("discount_percent", DoubleType(), nullable=True),
    StructField("currency", StringType()),
    StructField("platform", StringType()),
    StructField("country", StringType()),
    StructField("device_type", StringType()),
    StructField("browser", StringType(), nullable=True),
    StructField("is_late_event", BooleanType()),
    StructField("preferred_category_action", BooleanType()),
    StructField("processing_time", StringType()),
])

# --------------------
# 3. Read from Kafka
# --------------------
raw_df = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
    .option("subscribe", "user_interactions")
    .option("startingOffsets", "earliest")
    .option("failOnDataLoss", "false")
    .load()
)

# --------------------
# 4. Parse and Normalize
# --------------------
events_df = (
    raw_df.select(from_json(col("value").cast("string"), schema).alias("e"))
    .select("e.*")
    .withColumn("event_ts", to_timestamp("event_time"))
    .dropna(subset=["event_ts", "user_id", "item_id"])
    .fillna({"item_rating": 3.0, "final_price": 0.0, "item_brand": "unknown"})
)

# --------------------
# 5. Event Weighting & Aggregation
# --------------------
weighted_df = events_df.withColumn(
    "event_weight",
    (
        when(col("event_type") == "view", 1)
        .when(col("event_type") == "click", 3)
        .when(col("event_type") == "wishlist_add", 4)
        .when(col("event_type") == "add_to_cart", 6)
        .when(col("event_type") == "purchase", 10)
        .otherwise(1)
    )
    * when(col("preferred_category_action"), 2).otherwise(1)
    * when(col("final_price") > 0, log10(col("final_price") + 1)).otherwise(1)
)

popularity_df = (
    weighted_df.withWatermark("event_ts", "15 minutes")
    .groupBy(
        window("event_ts", "10 minutes", "5 minutes"),
        "item_id", "item_category", "item_brand"
    )
    .agg(
        sum("event_weight").alias("total_score"),
        count("*").alias("event_count"),
        approx_count_distinct("user_id").alias("unique_users"),
        avg("item_rating").alias("avg_rating"),
        avg("final_price").alias("avg_price"),
    )
    .withColumn(
        "engagement_rate",
        when(col("unique_users") > 0, col("event_count") / col("unique_users")).otherwise(0)
    )
)

# --------------------
# 6. Sinks Configurations
# --------------------
ES_INDEX = "realtime_recommendations"
es_client = Elasticsearch(
    ELASTIC_URL,
    basic_auth=(ELASTIC_USER, ELASTIC_PASSWORD),
    verify_certs=False  # Set to True and provide ca_certs in production
)

# --------------------
# 7. Batch Processing Function
# --------------------
def process_batch(batch_df, batch_id):
    if batch_df.isEmpty():
        return

    # Cache to prevent re-computation for two sinks
    batch_df.cache()
    conn = None
    
    try:
        # Prepare Ranked Data (Top 15)
        rank_window = Window.partitionBy("window_start").orderBy(col("total_score").desc())
        
        final_clean_df = batch_df.select(
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            "item_id", "item_category", "item_brand",
            "total_score", "event_count", "unique_users",
            "avg_rating", "avg_price", "engagement_rate",
            current_timestamp().alias("processed_at")
        ).withColumn("rank", row_number().over(rank_window)) \
         .filter(col("rank") <= 15)

        # A) POSTGRES SINK (UPSERT)
        temp_table_name = f"recommendations_temp_{batch_id}"
        
        final_clean_df.write.format("jdbc").mode("overwrite").options(
            url=POSTGRES_JDBC_URL, dbtable=temp_table_name, 
            user=POSTGRES_USER, password=POSTGRES_PASSWORD, 
            driver="org.postgresql.Driver"
        ).save()

        conn = psycopg2.connect(
            host=POSTGRES_HOST, database=POSTGRES_DB, 
            user=POSTGRES_USER, password=POSTGRES_PASSWORD
        )
        cur = conn.cursor()

        upsert_query = f"""
            INSERT INTO recommendations (
                window_start, window_end, item_id, item_category, 
                item_brand, total_score, event_count, unique_users, 
                avg_rating, avg_price, engagement_rate, processed_at, rank
            ) 
            SELECT window_start, window_end, item_id, item_category, 
                   item_brand, total_score, event_count, unique_users, 
                   avg_rating, avg_price, engagement_rate, processed_at, rank 
            FROM {temp_table_name}
            ON CONFLICT (window_start, item_id) 
            DO UPDATE SET 
                total_score = EXCLUDED.total_score,
                event_count = EXCLUDED.event_count,
                unique_users = EXCLUDED.unique_users,
                avg_rating = EXCLUDED.avg_rating,
                engagement_rate = EXCLUDED.engagement_rate,
                rank = EXCLUDED.rank,
                processed_at = EXCLUDED.processed_at;
                
            DROP TABLE {temp_table_name};
        """
        cur.execute(upsert_query)
        conn.commit()
        cur.close()

        # B) ELASTICSEARCH SINK
        records = final_clean_df.toJSON().collect()
        actions = []
        for r in records:
            doc = json.loads(r)
            doc_id = f"{doc.get('window_start', '')}_{doc.get('item_id', '')}".replace(":", "_").replace(" ", "_")
            actions.append({"_index": ES_INDEX, "_id": doc_id, "_source": doc})
        if actions:
            helpers.bulk(es_client, actions, raise_on_error=False)

        print(f"✅ Batch {batch_id} processed successfully.")

    except Exception as e:
        print(f"❌ Error in Batch {batch_id}: {str(e)}")
    finally:
        if conn:
            conn.close()
        batch_df.unpersist()

# --------------------
# 8. Start Query
# --------------------


print("🚀 Streaming Recommendation Engine started...")

query = (
    popularity_df.writeStream
    .outputMode("update")
    .foreachBatch(process_batch)
    .option("checkpointLocation", "/opt/spark/data/checkpoints/recommender")
    .trigger(processingTime="30 seconds")
    .start()
)

query.awaitTermination()
