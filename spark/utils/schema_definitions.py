from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType, IntegerType, BooleanType

ORDER_SCHEMA = StructType([
    StructField("order_id", StringType(), False),
    StructField("customer_id", StringType(), False),
    StructField("total_amount", DoubleType(), True),
    StructField("currency", StringType(), True),
    StructField("status", StringType(), True),
    StructField("created_at", TimestampType(), False),
    StructField("updated_at", TimestampType(), True),
    StructField("_ingested_at", TimestampType(), True)
])

SESSION_SCHEMA = StructType([
    StructField("session_id", StringType(), False),
    StructField("customer_id", StringType(), True),
    StructField("started_at", TimestampType(), False),
    StructField("ended_at", TimestampType(), True),
    StructField("device_type", StringType(), True),
    StructField("pages_viewed", IntegerType(), True),
    StructField("order_id", StringType(), True),
    StructField("_ingested_at", TimestampType(), True)
])
