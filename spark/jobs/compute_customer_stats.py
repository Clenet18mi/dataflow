# spark/jobs/compute_customer_stats.py

import argparse
import os
from pyspark.sql import functions as F
from spark.utils.spark_session import get_spark_session

def compute_customer_stats():
    spark = get_spark_session("CustomerStats")
    
    url = f"jdbc:postgresql://{os.getenv('POSTGRES_HOST', 'localhost')}:5432/{os.getenv('POSTGRES_DB', 'datawarehouse')}"
    properties = {
        "user": os.getenv("POSTGRES_USER", "dataflow"),
        "password": os.getenv("POSTGRES_PASSWORD", "changeme"),
        "driver": "org.postgresql.Driver"
    }

    orders = spark.read.jdbc(url, "raw.raw_orders", properties=properties)

    # Aggregate by customer
    stats = orders.groupBy("customer_id").agg(
        F.count("order_id").alias("total_orders"),
        F.sum("total_amount").alias("total_revenue"),
        F.avg("total_amount").alias("avg_order_value"),
        F.min("created_at").alias("first_order_date"),
        F.max("created_at").alias("last_order_date")
    ).withColumn(
        "days_since_last_order",
        F.datediff(F.current_date(), F.col("last_order_date"))
    ).withColumn(
        "customer_segment",
        F.when(F.col("total_revenue") > 1000, "Platinum")
         .when(F.col("total_revenue") > 500, "Gold")
         .when(F.col("total_revenue") > 100, "Silver")
         .otherwise("Bronze")
    )

    stats.write.jdbc(url, "intermediate.customer_stats", mode="overwrite", properties=properties)
    print(f"Customer stats compute complete. Customers processed: {stats.count()}")

if __name__ == "__main__":
    compute_customer_stats()
