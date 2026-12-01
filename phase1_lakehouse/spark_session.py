"""Shared SparkSession for Phase 1: local PySpark + Delta Lake + ADLS Gen2."""
import os
from dotenv import load_dotenv
from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip

load_dotenv(os.path.join(os.path.dirname(__file__), "..", ".env"))
ACCOUNT = os.environ["AZURE_STORAGE_ACCOUNT"]


def lake_path(container: str, path: str = "") -> str:
    """Build an abfss:// path, e.g. lake_path('bronze', 'warehouse_iot')."""
    return f"abfss://{container}@{ACCOUNT}.dfs.core.windows.net/{path}"


def get_spark(app_name: str = "BDA-CW2-Phase1") -> SparkSession:
    builder = (SparkSession.builder
               .appName(app_name)
               .master("local[*]")
               .config("spark.sql.shuffle.partitions", "8")
               .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
               .config("spark.sql.catalog.spark_catalog",
                       "org.apache.spark.sql.delta.catalog.DeltaCatalog")
               .config(f"spark.hadoop.fs.azure.account.key.{ACCOUNT}.dfs.core.windows.net",
                       os.environ["AZURE_STORAGE_KEY"]))
    return configure_spark_with_delta_pip(
        builder, extra_packages=["org.apache.hadoop:hadoop-azure:3.3.4"]
    ).getOrCreate()
