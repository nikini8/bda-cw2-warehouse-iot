#!/usr/bin/env python
# coding: utf-8

# In[2]:


from pyspark.sql import functions as F
from spark_session import get_spark, lake_path

spark = get_spark("BDA-CW2-Silver")
BRONZE_PATH = lake_path("bronze", "warehouse_iot")
SILVER_PATH = lake_path("silver", "warehouse_iot")
REJECT_PATH = lake_path("silver", "warehouse_iot_rejects")

bronze = spark.read.format("delta").load(BRONZE_PATH)

INT_COLS = ["Current_Stock_Level", "Stock_Capacity", "Order_Quantity",
            "Order_Fulfillment_Time_sec", "Transport_Delay_sec", "Actual_Demand", "Target"]
DBL_COLS = ["Temperature_C", "Humidity_%"]

typed = (bronze
         .withColumnRenamed("Product_ID", "Product_ID_src")
         .withColumn("Timestamp", F.to_timestamp("Timestamp", "yyyy-MM-dd HH:mm:ss")))
for c in INT_COLS:
    typed = typed.withColumn(c, F.col(c).cast("int"))
for c in DBL_COLS:
    typed = typed.withColumn(c, F.col(c).cast("double"))

# A failed cast becomes NULL silently, so count NULLs to prove every value converted
typed.select([F.sum(F.col(c).isNull().cast("int")).alias(c)
              for c in ["Timestamp"] + INT_COLS + DBL_COLS]).show(vertical=True)


# In[3]:


file_name = F.element_at(F.split(F.col("source_file"), "/"), -1)

silver_all = (typed
    # --- Table 3 standardised contract ---
    .withColumn("record_id", F.concat_ws(":", file_name,
                F.lpad(F.col("source_row_number").cast("string"), 5, "0")))
    .withColumn("product_id", F.trim(F.col("Product_ID_src")))
    .withColumn("category", F.col("Warehouse_ID"))
    .withColumn("primary_metric", F.col("Current_Stock_Level").cast("double"))
    .withColumn("secondary_metric", F.col("Order_Fulfillment_Time_sec").cast("double"))
    .withColumn("target_label", F.col("Target"))
    .withColumn("event_timestamp", F.col("Timestamp"))
    .withColumn("scd_value", F.col("Current_Stock_Level").cast("double"))
    # --- derived data-quality fields (documented, not source data) ---
    .withColumn("stock_utilisation",
                F.when(F.col("Stock_Capacity") > 0,
                       F.col("Current_Stock_Level") / F.col("Stock_Capacity")))
    .withColumn("stock_exceeds_capacity", F.col("Current_Stock_Level") > F.col("Stock_Capacity"))
    # --- generated factual sentence from native fields ---
    .withColumn("summary_context", F.format_string(
        "Warehouse %s section %s shelf %s: product %s holds %d of %d units of stock "
        "(%.0f%% of capacity); temperature %.2f C, humidity %.2f%%; transport delay %d s.",
        "Warehouse_ID", "Section_ID", "Shelf_ID", "product_id",
        "Current_Stock_Level", "Stock_Capacity", F.col("stock_utilisation") * 100,
        "Temperature_C", "Humidity_%", "Transport_Delay_sec")))

# Reject rule: product_id must exist and match the native pattern P<digits>
is_valid = F.coalesce(F.col("product_id").rlike("^P[0-9]+$"), F.lit(False))
silver  = silver_all.filter(is_valid)
rejects = (silver_all.filter(~is_valid)
           .withColumn("reject_reason", F.lit("empty or invalid product_id")))

# Column order: contract first, then QA flags, then all native + provenance columns
CONTRACT = ["record_id", "product_id", "category", "primary_metric", "secondary_metric",
            "target_label", "event_timestamp", "summary_context", "scd_value"]
QA = ["stock_utilisation", "stock_exceeds_capacity"]
silver = silver.select(CONTRACT + QA + [c for c in silver.columns if c not in CONTRACT + QA])

(silver.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
       .partitionBy("category").save(SILVER_PATH))
(rejects.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
        .save(REJECT_PATH))

print("Input:", silver_all.count(), "| Silver:", silver.count(), "| Rejected:", rejects.count())


# In[4]:


from delta.tables import DeltaTable

s = spark.read.format("delta").load(SILVER_PATH)
print("Silver rows:", s.count(), "| columns:", len(s.columns))
s.select(CONTRACT + QA).printSchema()

# record_id must be unique
s.agg(F.countDistinct("record_id").alias("distinct_record_ids"),
      F.min("record_id").alias("first_id"), F.max("record_id").alias("last_id")).show(truncate=False)

# rows per partition (category = warehouse)
s.groupBy("category").agg(F.count("*").alias("rows"),
                          F.round(F.avg("target_label"), 3).alias("at_risk_rate")) \
 .orderBy("category").show()

print("Over-capacity rows flagged:", s.filter("stock_exceeds_capacity").count())

s.select("record_id", "product_id", "category", "primary_metric",
         "secondary_metric", "target_label", "event_timestamp").show(3, truncate=False)
s.select("summary_context").show(2, truncate=False)

DeltaTable.forPath(spark, SILVER_PATH).detail().select("numFiles", "partitionColumns").show()
print("Rejects:", spark.read.format("delta").load(REJECT_PATH).count())


# In[ ]:




