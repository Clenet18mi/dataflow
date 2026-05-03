# spark/utils/schema_definitions.py

from pyspark.sql.types import (
    StructType, StructField, StringType, 
    TimestampType, DoubleType, IntegerType, BooleanType
)

ORDER_SCHEMA = StructType([
    StructField("order_id", StringType(), False),
    StructField("customer_id", StringType(), False),
    StructField("created_at", StringType(), False),
    StructField("updated_at", StringType(), False),
    StructField("status", StringType(), True),
    StructField("total_amount", DoubleType(), True),
    StructField("currency", StringType(), True),
    StructField("shipping_country", StringType(), True),
    StructField("payment_method", StringType(), True),
    StructField("discount_code", StringType(), True),
    StructField("_ingested_at", TimestampType(), True),
    StructField("_source_name", StringType(), True),
    StructField("_run_id", StringType(), True),
    StructField("_row_hash", StringType(), True),
])

SESSION_SCHEMA = StructType([
    StructField("session_id", StringType(), False),
    StructField("user_id", StringType(), False),
    StructField("started_at", StringType(), False),
    StructField("ended_at", StringType(), False),
    StructField("device_type", StringType(), True),
    StructField("source", StringType(), True),
    StructField("converted", BooleanType(), True),
    StructField("order_id", StringType(), True),
    StructField("_ingested_at", TimestampType(), True),
    StructField("_source_name", StringType(), True),
    StructField("_run_id", StringType(), True),
    StructField("_row_hash", StringType(), True),
])
