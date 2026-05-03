from pyspark.sql import SparkSession
import os

def get_spark_session(app_name: str, local: bool = True) -> SparkSession:
    builder = SparkSession.builder.appName(app_name)
    
    if local:
        builder = builder.master("local[*]") \
            .config("spark.driver.memory", "4g") \
            .config("spark.driver.extraClassPath", "/opt/spark/jars/postgresql-42.7.1.jar")
    else:
        builder = builder.master(os.getenv("SPARK_MASTER_URL", "spark://spark-master:7077"))
        
    return builder.config("spark.serializer", "org.apache.spark.serializer.KryoSerializer") \
                  .config("spark.sql.adaptive.enabled", "true") \
                  .getOrCreate()
