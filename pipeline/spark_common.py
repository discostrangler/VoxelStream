"""SparkSession factory shared by the NeuroStream Spark jobs (Spark 4.0.1 + Delta 4.0.0 + Kafka)."""
import os
import sys

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

KAFKA_PKG = "org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1"


def spark_session(app, master=None):
    # Python workers must use the driver's interpreter (system python3 on the nodes is a different version)
    os.environ["PYSPARK_PYTHON"] = os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    b = (SparkSession.builder.appName(app)
         .master(master or os.environ.get("SPARK_MASTER", "local[4]"))
         .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
         .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
         .config("spark.jars.ivy", os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "tools", "ivy"))
         .config("spark.sql.shuffle.partitions", os.environ.get("SPARK_SHUFFLE_PARTITIONS", "4"))
         .config("spark.driver.memory", os.environ.get("SPARK_DRIVER_MEMORY", "4g"))
         .config("spark.ui.enabled", "false"))
    spark = configure_spark_with_delta_pip(b, extra_packages=[KAFKA_PKG]).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
