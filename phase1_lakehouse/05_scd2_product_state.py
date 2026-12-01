#!/usr/bin/env python
# coding: utf-8

# In[1]:


from pyspark.sql import functions as F, Window
from delta.tables import DeltaTable
from spark_session import get_spark, lake_path

spark = get_spark("BDA-CW2-SCD2")
SILVER_PATH = lake_path("silver", "warehouse_iot")
DIM_PATH    = lake_path("silver", "dim_product_state")
BATCH_PATH  = lake_path("bronze", "scd_change_batch")

silver = spark.read.format("delta").load(SILVER_PATH)

# Initial state = each product's most recent observed stock in the Kaggle data
w = Window.partitionBy("product_id").orderBy(F.desc("event_timestamp"), F.desc("record_id"))
initial = (silver
    .withColumn("rn", F.row_number().over(w))
    .filter("rn = 1")
    .select("product_id", "scd_value",
            F.col("event_timestamp").alias("valid_from"),
            F.lit(None).cast("timestamp").alias("valid_to"),
            F.lit(True).alias("is_current"),
            F.lit("kaggle_source_latest").alias("change_source")))

initial.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(DIM_PATH)

dim0 = spark.read.format("delta").load(DIM_PATH)
print("Initial dimension rows:", dim0.count(), "| current:", dim0.filter("is_current").count())
dim0.orderBy("product_id").show(5)


# In[2]:


SEED = 42
EFFECTIVE_TS = "2024-01-19 00:00:00"   # one fixed batch time, the day after the source data ends

n = F.substring("product_id", 2, 10).cast("int")          # P118 -> 118
change = F.when(n % 4 == 0, F.lit(0)) \
          .otherwise(((n * 7 + SEED) % 31) - 15)          # -15..+15 units, 0 for every 4th product

batch = (dim0.filter("is_current")
    .select("product_id",
            F.greatest(F.lit(0.0), F.col("scd_value") + change).alias("scd_value"),
            F.to_timestamp(F.lit(EFFECTIVE_TS)).alias("effective_ts"),
            F.lit(f"synthetic_change_batch_seed{SEED}").alias("change_source"))
    .orderBy("product_id"))

batch.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(BATCH_PATH)

cmp = batch.alias("b").join(dim0.alias("d"), "product_id")
print("Batch rows:", batch.count(),
      "| changed:", cmp.filter("NOT (b.scd_value <=> d.scd_value)").count(),
      "| unchanged:", cmp.filter("b.scd_value <=> d.scd_value").count())


# In[3]:


SAMPLE = ["P101", "P104", "P129"]
print("BEFORE MERGE:")
spark.read.format("delta").load(DIM_PATH).filter(F.col("product_id").isin(SAMPLE)) \
     .orderBy("product_id", "valid_from").show(truncate=False)

dim = DeltaTable.forPath(spark, DIM_PATH)
current = dim.toDF().filter("is_current")

# Rows whose value really changed (null-safe comparison, as on the lecture slide)
changed = (batch.alias("s")
           .join(current.alias("t"), F.col("s.product_id") == F.col("t.product_id"))
           .filter("NOT (s.scd_value <=> t.scd_value)")
           .select("s.*"))

# Source union: two streams from one batch
staged = (changed.withColumn("merge_key", F.lit(None).cast("string"))        # stream 1: NULL key -> forced INSERT
          .unionByName(batch.withColumn("merge_key", F.col("product_id"))))  # stream 2: real key -> MATCH to expire

(dim.alias("t")
    .merge(staged.alias("s"), "t.product_id = s.merge_key")
    .whenMatchedUpdate(
        condition="t.is_current = true AND NOT (t.scd_value <=> s.scd_value)",
        set={"is_current": "false",
             "valid_to": "s.effective_ts"})
    .whenNotMatchedInsert(values={
        "product_id": "s.product_id",
        "scd_value": "s.scd_value",
        "valid_from": "s.effective_ts",
        "valid_to": "CAST(NULL AS TIMESTAMP)",
        "is_current": "true",
        "change_source": "s.change_source"})
    .execute())

print("MERGE committed.")


# In[5]:


after = spark.read.format("delta").load(DIM_PATH)

print("AFTER MERGE:")
after.filter(F.col("product_id").isin(SAMPLE)).orderBy("product_id", "valid_from").show(truncate=False)

print("Total rows:", after.count(),
      "| current:", after.filter("is_current").count(),
      "| closed:", after.filter("NOT is_current").count())

# Integrity: exactly one current row per product
after.filter("is_current").groupBy("product_id").count() \
     .agg(F.max("count").alias("max_current_per_product"),
          F.count("*").alias("products_with_current")).show()

# Integrity: each closed version ends exactly where its successor begins (no gaps/overlaps)
closed = after.filter("NOT is_current").select("product_id", F.col("valid_to").alias("closed_at"))
newv = after.filter("change_source LIKE 'synthetic%'").select("product_id", F.col("valid_from").alias("new_from"))
print("Boundary mismatches:", closed.join(newv, "product_id").filter("closed_at <> new_from").count())

DeltaTable.forPath(spark, DIM_PATH).history() \
    .select("version", "operation", "operationMetrics").show(truncate=False)


# In[ ]:




