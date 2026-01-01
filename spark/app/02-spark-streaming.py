from pyspark.sql import SparkSession
from pyspark.sql.types import *
from pyspark.sql.functions import *
from pyspark.sql.window import Window
from datetime import datetime, timezone

# --------------------
# Spark Session
# --------------------
spark = (
    SparkSession.builder
    .master("spark://spark-master:7077")
    .appName("Streaming-Recommender")
    .config("spark.executor.memory", "1g")
    .config("spark.executor.cores", "2")
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.sql.session.timeZone", "Asia/Tehran")
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1, org.postgresql:postgresql:42.7.2")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

# --------------------
# Event schema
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
    StructField("processing_time", StringType())
])

# --------------------
#  Read from Kafka
# --------------------
raw_df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "redpanda:29092")
    .option("subscribe", "user_interactions")
    .option("startingOffsets", "latest")
    .option("failOnDataLoss", "false")
    .load()
)

# --------------------
# Parse and normalize
# --------------------
events_df = (
    raw_df
    .select(from_json(col("value").cast("string"), schema).alias("e"))
    .select("e.*")
    .withColumn("event_ts", to_timestamp("event_time"))
    .dropna(subset=["event_ts", "user_id", "item_id"])
    .fillna({"item_rating": 3.0, "final_price": 0.0, "item_brand": "unknown"})
)

# --------------------
# Event weighting logic
# --------------------
weighted_df = events_df.withColumn(
    "event_weight",
    (when(col("event_type") == "view", 1)
     .when(col("event_type") == "click", 3)
     .when(col("event_type") == "wishlist_add", 4)
     .when(col("event_type") == "add_to_cart", 6)
     .when(col("event_type") == "purchase", 10).otherwise(1)) *
    when(col("preferred_category_action"), 2).otherwise(1) *
    when(col("final_price") > 0, log10(col("final_price") + 1)).otherwise(1)
)

# --------------------
# Aggregation with Watermark
# --------------------
popularity_df = (
    weighted_df
    .withWatermark("event_ts", "15 minutes")
    .groupBy(
        window("event_ts", "10 minutes", "5 minutes"),
        "item_id", "item_category", "item_brand"
    )
    .agg(
        sum("event_weight").alias("total_score"),
        count("*").alias("event_count"),
        approx_count_distinct("user_id").alias("unique_users"),
        avg("item_rating").alias("avg_rating"),
        avg("final_price").alias("avg_price")
    )
    .withColumn("engagement_rate", 
                when(col("unique_users") > 0, col("event_count") / col("unique_users")).otherwise(0))
)



# --------------------
# PostgreSQL sink
# --------------------
POSTGRES_URL = "jdbc:postgresql://postgres:5432/rec_db"
POSTGRES_OPTS = {"user": "rec_user", 
                 "password": "rec_pass", 
                 "driver": "org.postgresql.Driver"}


import os
import psycopg2
from pyspark.sql.functions import col, lit, row_number
from pyspark.sql.window import Window
from datetime import datetime, timezone

def write_to_postgres(batch_df, batch_id):
    """
    Handles writing micro-batches to PostgreSQL with pre-upsert deduplication.
    """
    if batch_df.isEmpty():
        return

    batch_df.cache()
    
    try:
        # 1. Prepare base DataFrame
        final_batch = batch_df.select(
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            "item_id", 
            "item_category", 
            "item_brand",
            "total_score", 
            "event_count", 
            "unique_users",
            "avg_rating", 
            "avg_price", 
            "engagement_rate",
            current_timestamp().alias("processed_at")
        )

        # 2. Global Ranking for Analytics (includes all duplicates across windows)
        rank_window = Window.partitionBy("window_start").orderBy(col("total_score").desc())
        analytics_df = final_batch.withColumn("rank", row_number().over(rank_window))
        
        analytics_df.write.format("jdbc").mode("append") \
            .options(url=POSTGRES_URL, dbtable="recommendations_analytics", **POSTGRES_OPTS).save()

        # 3. Deduplication for UPSERT 
        # We ensure only ONE row per (window_start, item_id) exists in the temp table
        dedup_window = Window.partitionBy("window_start", "item_id").orderBy(col("total_score").desc())
        
        upsert_ready_df = analytics_df \
            .withColumn("_row_num", row_number().over(dedup_window)) \
            .filter(col("_row_num") == 1) \
            .drop("_row_num") \
            .filter(col("rank") <= 15)

        # 4. Write Deduplicated Top 15 to temp table
        upsert_ready_df.write.format("jdbc").mode("overwrite") \
            .options(url=POSTGRES_URL, dbtable="recommendations_temp", **POSTGRES_OPTS).save()

        # 5. Execute PostgreSQL UPSERT
        conn = psycopg2.connect(
            host=os.getenv("POSTGRES_HOST", "postgres"),
            database=os.getenv("POSTGRES_DB", "rec_db"),
            user=os.getenv("POSTGRES_USER", "rec_user"),
            password=os.getenv("POSTGRES_PASSWORD", "rec_pass")
        )
        cur = conn.cursor()
        
        upsert_query = """
            INSERT INTO recommendations (
                window_start, window_end, item_id, item_category, 
                item_brand, total_score, event_count, unique_users, 
                avg_rating, avg_price, engagement_rate, processed_at, rank
            ) 
            SELECT * FROM recommendations_temp
            ON CONFLICT (window_start, item_id) 
            DO UPDATE SET 
                total_score = EXCLUDED.total_score,
                event_count = EXCLUDED.event_count,
                unique_users = EXCLUDED.unique_users,
                avg_rating = EXCLUDED.avg_rating,
                engagement_rate = EXCLUDED.engagement_rate,
                rank = EXCLUDED.rank,
                processed_at = EXCLUDED.processed_at;
        """
        
        cur.execute(upsert_query)
        conn.commit()
        cur.close()
        conn.close()

        print(f"Batch {batch_id}: Success. Deduplicated and Upserted.")

    except Exception as e:
        print(f"Error in Batch {batch_id}: {str(e)}")
    finally:
        batch_df.unpersist()



# --------------------
# Start Streaming
# --------------------
print("Recommendation Engine is Live...")

query = (
    popularity_df
    .writeStream
    .outputMode("update")
    .foreachBatch(write_to_postgres)
    .option("checkpointLocation", "/tmp/spark-final-checkpoint")
    .trigger(processingTime="30 seconds")
    .start()
)

query.awaitTermination()