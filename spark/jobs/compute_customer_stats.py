from pyspark.sql.functions import count, sum, avg, min, max
from spark.utils.spark_session import get_spark_session
from spark.utils.schema_definitions import ORDER_SCHEMA
import argparse

def run_stats(date):
    spark = get_spark_session("CustomerStats")
    
    df = spark.read.schema(ORDER_SCHEMA).parquet(f"data/staging/orders/{date}")
    
    stats_df = df.groupBy("customer_id").agg(
        count("order_id").alias("nb_orders"),
        sum("total_amount").alias("total_revenue"),
        avg("total_amount").alias("avg_order_value"),
        min("created_at").alias("first_order"),
        max("created_at").alias("last_order")
    )
    
    stats_df.write.mode("overwrite").parquet(f"data/intermediate/customer_stats/{date}")
    print("Customer stats computation complete.")

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", required=True)
    args = parser.parse_args()
    run_stats(args.date)
