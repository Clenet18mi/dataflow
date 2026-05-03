from pyspark.sql import Window
from pyspark.sql.functions import col, row_number
from spark.utils.spark_session import get_spark_session
from spark.utils.schema_definitions import ORDER_SCHEMA
import argparse

def run_deduplication(date):
    spark = get_spark_session("DeduplicateOrders")
    
    # Lecture Bronze
    df = spark.read.schema(ORDER_SCHEMA).parquet(f"data/bronze/orders/{date}")
    
    # Déduplication
    window_spec = Window.partitionBy("order_id").orderBy(col("updated_at").desc())
    deduped_df = df.withColumn("row_num", row_number().over(window_spec)) \
                   .filter(col("row_num") == 1) \
                   .drop("row_num")
    
    # Écriture Staging
    deduped_df.write.mode("overwrite").parquet(f"data/staging/orders/{date}")
    
    print(f"Deduplication complete. Input: {df.count()}, Output: {deduped_df.count()}")

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", required=True)
    args = parser.parse_args()
    run_deduplication(args.date)
