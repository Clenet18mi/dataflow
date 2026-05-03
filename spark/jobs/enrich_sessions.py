from pyspark.sql.functions import col, when, unix_timestamp
from spark.utils.spark_session import get_spark_session
from spark.utils.schema_definitions import SESSION_SCHEMA, ORDER_SCHEMA
import argparse

def run_enrichment(date):
    spark = get_spark_session("EnrichSessions")
    
    sessions_df = spark.read.schema(SESSION_SCHEMA).parquet(f"data/bronze/sessions/{date}")
    orders_df = spark.read.schema(ORDER_SCHEMA).parquet(f"data/staging/orders/{date}")
    
    # Enrichment
    enriched_df = sessions_df.join(orders_df, on="order_id", how="left") \
        .withColumn("session_duration", 
                    (unix_timestamp(col("ended_at")) - unix_timestamp(col("started_at")))) \
        .withColumn("is_bounced", col("pages_viewed") <= 1)
        
    enriched_df.write.mode("overwrite").parquet(f"data/staging/sessions/{date}")
    print("Enrichment complete.")

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", required=True)
    args = parser.parse_args()
    run_enrichment(args.date)
