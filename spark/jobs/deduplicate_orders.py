# spark/jobs/deduplicate_orders.py

import argparse
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from spark.utils.spark_session import get_spark_session
from spark.utils.schema_definitions import ORDER_SCHEMA
import os

def deduplicate_orders(execution_date: str):
    spark = get_spark_session("DeduplicateOrders")
    
    # DB connection properties
    url = f"jdbc:postgresql://{os.getenv('POSTGRES_HOST', 'localhost')}:5432/{os.getenv('POSTGRES_DB', 'datawarehouse')}"
    properties = {
        "user": os.getenv("POSTGRES_USER", "dataflow"),
        "password": os.getenv("POSTGRES_PASSWORD", "changeme"),
        "driver": "org.postgresql.Driver"
    }

    # 1. Read from Bronze
    df = spark.read.jdbc(url, "raw.raw_orders", properties=properties)
    
    # 2. Deduplicate using window function
    # We keep the latest update for each order_id
    window_spec = Window.partitionBy("order_id").orderBy(F.col("updated_at").desc(), F.col("_ingested_at").desc())
    
    deduped_df = df.withColumn("row_num", F.row_number().over(window_spec)) \
        .filter(F.col("row_num") == 1) \
        .drop("row_num")

    # 3. Write to Staging (or temporary location for dbt)
    # Here we write to a specific table in staging schema
    deduped_df.write.jdbc(url, "staging.orders_deduplicated", mode="overwrite", properties=properties)
    
    total_count = df.count()
    final_count = deduped_df.count()
    print(f"Deduplication complete: {total_count} -> {final_count} ({(total_count - final_count)} duplicates removed)")

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", type=str, required=True)
    args = parser.parse_args()
    deduplicate_orders(args.date)
