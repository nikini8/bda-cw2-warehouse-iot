#!/usr/bin/env python
# coding: utf-8

# In[1]:


import time
from pyspark.sql import functions as F
from spark_session import get_spark, lake_path

spark = get_spark("BDA-CW2-Plans")
sc = spark.sparkContext
silver = spark.read.format("delta").load(lake_path("silver", "warehouse_iot"))

# ---------- RDD: imperative, row-by-row Python functions ----------
sc.setJobDescription("RDD map + reduceByKey")
rdd_counts = (silver.rdd
    .filter(lambda r: r["Stock_Capacity"] > 0
                      and r["Current_Stock_Level"] / r["Stock_Capacity"] < 0.25)   # low-outcome rows
    .map(lambda r: ((r["category"], r["Section_ID"]), 1))                          # narrow: emit (key, 1)
    .reduceByKey(lambda a, b: a + b))                                              # wide: shuffle + sum

rdd_result = sorted(rdd_counts.collect())
print("RDD groups:", len(rdd_result), "| low-outcome records:", sum(c for _, c in rdd_result))
print(rdd_result[:5])
print("\n===== RDD LINEAGE (toDebugString) =====")
print(rdd_counts.toDebugString().decode())


# In[2]:


sc.setJobDescription("DataFrame filter + groupBy")
df_counts = (silver
    .filter((F.col("Stock_Capacity") > 0) &
            (F.col("Current_Stock_Level") / F.col("Stock_Capacity") < 0.25))
    .groupBy("category", "Section_ID")
    .count())

df_result = sorted((r["category"], r["Section_ID"], r["count"]) for r in df_counts.collect())
print("DataFrame groups:", len(df_result), "| low-outcome records:", sum(r[2] for r in df_result))

print("\n===== DATAFRAME PLANS (explain extended) =====")
df_counts.explain(extended=True)


# In[3]:


# 1. Both APIs must give identical results
rdd_as_rows = sorted((k[0], k[1], c) for k, c in rdd_result)
print("Results identical:", rdd_as_rows == df_result)

# 2. Timing: rebuild the query every run, otherwise Spark reuses the earlier shuffle output
def run_rdd():
    sc.setJobDescription("TIMING RDD")
    return (silver.rdd
            .filter(lambda r: r["Stock_Capacity"] > 0
                              and r["Current_Stock_Level"] / r["Stock_Capacity"] < 0.25)
            .map(lambda r: ((r["category"], r["Section_ID"]), 1))
            .reduceByKey(lambda a, b: a + b)
            .collect())

def run_df():
    sc.setJobDescription("TIMING DataFrame")
    return (silver.filter((F.col("Stock_Capacity") > 0) &
                          (F.col("Current_Stock_Level") / F.col("Stock_Capacity") < 0.25))
                  .groupBy("category", "Section_ID").count()
                  .collect())

def time_it(fn, runs=5):
    fn()                                   # warm-up run (JIT, connections, caching of file metadata)
    times = []
    for _ in range(runs):
        t0 = time.perf_counter(); fn(); times.append(time.perf_counter() - t0)
    return sorted(times)[runs // 2], min(times), max(times)

for name, fn in [("RDD", run_rdd), ("DataFrame", run_df)]:
    med, lo, hi = time_it(fn)
    print(f"{name:10s} median {med:.3f}s  (min {lo:.3f}s, max {hi:.3f}s) over 5 runs")


# In[ ]:




