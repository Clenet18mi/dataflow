# spark/jobs/enrich_sessions.py

import argparse
import os
from pyspark.sql import functions as F
from spark.utils.spark_session import get_spark_session

def enrich_sessions(execution_date: str):
    spark = get_spark_session("EnrichSessions")
    
    url = f"jdbc:postgresql://{os.getenv('POSTGRES_HOST', 'localhost')}:5432/{os.getenv('POSTGRES_DB', 'datawarehouse')}"
    properties = {
        "user": os.getenv("POSTGRES_USER", "dataflow"),
        "password": os.getenv("POSTGRES_PASSWORD", "changeme"),
        "driver": "org.postgresql.Driver"
    }

    # Read sessions and orders
    sessions = spark.read.jdbc(url, "raw.raw_sessions", properties=properties)
    orders = spark.read.jdbc(url, "raw.raw_orders", properties=properties)

    # Join and enrich
    enriched = sessions.join(
        orders.select("order_id", "total_amount", "status").withColumnRenamed("status", "order_status"),
        on="order_id",
        how="left"
    ).withColumn(
        "session_duration_seconds",
        F.unix_timestamp(F.col("ended_at")) - F.unix_timestamp(F.col("started_at"))
    ).withColumn(
        "acquisition_channel",
        F.when(F.col("source") == "organic", "SEO")
         .when(F.col("source") == "paid", "SEM")
         .when(F.col("source").startswith("email"), "Email")
         .otherwise("Direct")
    )

    # Write to Silver/Staging
    enriched.write.jdbc(url, "staging.sessions_enriched", mode="overwrite", properties=properties)
    print(f"Sessions enrichment complete. Count: {enriched.count()}")

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", type=str, required=True)
    args = parser.parse_args()
    enrich_sessions(args.date)
