#!/usr/bin/env python
# coding: utf-8

# In[1]:


from pyspark.sql import functions as F
from spark_session import get_spark, lake_path

spark = get_spark("BDA-CW2-Gold")
SILVER_PATH = lake_path("silver", "warehouse_iot")
GOLD_PATH = lake_path("gold", "warehouse_product_summary")

silver = spark.read.format("delta").load(SILVER_PATH)

gold = (silver.groupBy("category", "product_id")
        .agg(F.count("*").alias("record_count"),
             F.avg("primary_metric").alias("avg_primary_metric"),       # stock, units
             F.avg("secondary_metric").alias("avg_secondary_metric"),   # fulfilment time, seconds
             F.avg("target_label").alias("positive_target_rate"))       # share of at-risk records (0–1)
        .withColumn("gold_built_at", F.current_timestamp()))

gold.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(GOLD_PATH)
print("Gold groups written:", gold.count())


# In[2]:


g = spark.read.format("delta").load(GOLD_PATH)

# Reconciliation: Gold must account for every Silver row
print("Sum of record_count:", g.agg(F.sum("record_count")).first()[0], "(should equal 2500)")
g.select(F.min("record_count"), F.avg("record_count"), F.max("record_count")).show()

# Highest-risk product/warehouse combinations
g.orderBy(F.desc("positive_target_rate"), F.desc("record_count")) \
 .select("category", "product_id", "record_count",
         F.round("avg_primary_metric", 1).alias("avg_stock_units"),
         F.round("avg_secondary_metric", 1).alias("avg_fulfil_sec"),
         F.round("positive_target_rate", 3).alias("at_risk_rate")).show(5)

# Warehouse-level view, computed from Silver rows (not an average of Gold averages)
silver.groupBy("category").agg(
    F.count("*").alias("records"),
    F.round(F.avg("primary_metric"), 1).alias("avg_stock_units"),
    F.round(F.avg("secondary_metric"), 1).alias("avg_fulfil_sec"),
    F.round(F.avg("target_label"), 3).alias("at_risk_rate")).orderBy("category").show()


# In[3]:


from delta.tables import DeltaTable
DeltaTable.forPath(spark, GOLD_PATH).history().select("version", "timestamp", "operation").show()
print("Version 0 rows:", spark.read.format("delta").option("versionAsOf", 0).load(GOLD_PATH).count())


# In[ ]:




