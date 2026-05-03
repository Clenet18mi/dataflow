# spark/utils/spark_session.py

from pyspark.sql import SparkSession
import os

def get_spark_session(app_name: str, local: bool = True) -> SparkSession:
    """
    Factory for creating a configured SparkSession.
    """
    builder = SparkSession.builder \
        .appName(app_name) \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
    
    # Check if running in a container or local
    if local:
        builder = builder \
            .master("local[*]") \
            .config("spark.driver.memory", "4g") \
            .config("spark.executor.memory", "2g") \
            .config("spark.sql.shuffle.partitions", "8")
    else:
        # Production config (e.g., inside Docker)
        spark_master = os.getenv("SPARK_MASTER_URL", "spark://spark-master:7077")
        builder = builder.master(spark_master)

    # Add PostgreSQL JDBC driver to the classpath
    # In local, we assume the JAR is downloaded or provided via --jars
    # In Docker, it's in /opt/bitnami/spark/jars/
    
    return builder.getOrCreate()
