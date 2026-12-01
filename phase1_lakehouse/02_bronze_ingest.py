#!/usr/bin/env python
# coding: utf-8

# In[1]:


from pyspark.sql import functions as F
from spark_session import get_spark, lake_path

spark = get_spark("BDA-CW2-Bronze")

SOURCE_PATH = lake_path("bronze", "landing/warehouse_iot_dataset.csv")
BRONZE_PATH = lake_path("bronze", "warehouse_iot")
print(SOURCE_PATH)
print(BRONZE_PATH)


# In[2]:


SOURCE_URL = "https://www.kaggle.com/datasets/colabsss/warehouse-iot-multi-source-operations-data"

raw_df = (spark.read
          .option("header", "true")
          .option("inferSchema", "false")   # keep every value exactly as text; casting happens in Silver
          .csv(SOURCE_PATH))

bronze_df = (raw_df
    .withColumn("source_row_number", F.monotonically_increasing_id())
    .withColumn("source_file", F.col("_metadata.file_path"))
    .withColumn("ingest_timestamp", F.current_timestamp())
    .withColumn("source_dataset", F.lit("colabsss/warehouse-iot-multi-source-operations-data"))
    .withColumn("source_url", F.lit(SOURCE_URL))
    .withColumn("source_licence", F.lit("CC0: Public Domain"))
    .withColumn("source_md5", F.lit("LAG4Hc9d5ZLfXXmQs0vRLg==")))

(bronze_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(BRONZE_PATH))

print("Bronze written to:", BRONZE_PATH)


# In[4]:


from delta.tables import DeltaTable

bronze = spark.read.format("delta").load(BRONZE_PATH)
print("Bronze rows:", bronze.count(), "| columns:", len(bronze.columns))
bronze.printSchema()

bronze.agg(F.min("source_row_number").alias("min_row"),
           F.max("source_row_number").alias("max_row"),
           F.countDistinct("source_row_number").alias("distinct_rows")).show()

bronze.select("source_row_number", "Timestamp", "Product_ID",
              "source_file", "ingest_timestamp").orderBy("source_row_number").show(3, truncate=False)

DeltaTable.forPath(spark, BRONZE_PATH).history() \
    .select("version", "timestamp", "operation", "operationMetrics").show(truncate=False)


# In[ ]:




