#!/usr/bin/env python
# coding: utf-8

# In[1]:


from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip

builder = (SparkSession.builder
           .appName("BDA-CW2-Phase1")
           .master("local[*]")
           .config("spark.sql.shuffle.partitions", "8")
           .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
           .config("spark.sql.catalog.spark_catalog",
                   "org.apache.spark.sql.delta.catalog.DeltaCatalog"))

spark = configure_spark_with_delta_pip(builder).getOrCreate()
print("Spark version:", spark.version)

spark.range(5).write.format("delta").mode("overwrite").save("/tmp/delta_test")
spark.read.format("delta").load("/tmp/delta_test").show()


# In[2]:


spark.read.format("delta").load("/tmp/delta_test").show()

import os
print(os.listdir("/tmp/delta_test"))
print(os.listdir("/tmp/delta_test/_delta_log"))


# In[1]:


import os
from dotenv import load_dotenv
from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip

load_dotenv("../.env")
ACCOUNT = os.environ["AZURE_STORAGE_ACCOUNT"]
KEY = os.environ["AZURE_STORAGE_KEY"]

builder = (SparkSession.builder
           .appName("BDA-CW2-Phase1")
           .master("local[*]")
           .config("spark.sql.shuffle.partitions", "8")
           .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
           .config("spark.sql.catalog.spark_catalog",
                   "org.apache.spark.sql.delta.catalog.DeltaCatalog")
           .config(f"spark.hadoop.fs.azure.account.key.{ACCOUNT}.dfs.core.windows.net", KEY))

spark = configure_spark_with_delta_pip(
    builder, extra_packages=["org.apache.hadoop:hadoop-azure:3.3.4"]
).getOrCreate()

path = f"abfss://bronze@{ACCOUNT}.dfs.core.windows.net/landing/warehouse_iot_dataset.csv"
df = spark.read.option("header", True).csv(path)
print("Rows:", df.count(), "| Columns:", len(df.columns))
df.show(3)


# In[2]:


df.show(3, vertical=True)


# In[ ]:




