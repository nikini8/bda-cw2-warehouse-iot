"""Phase 3 prep: export the cleaned Silver table to two small local files.

  data/cosmos_docs.jsonl  - 1,000 most recent Silver records (Task 3.1, Cosmos DB)
  data/adx_silver.csv     - all cleaned Silver records      (Task 3.2, ADX)

Run from the project root:  python phase3_serving/00_export_silver.py
"""
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.append(os.path.join(HERE, "..", "phase1_lakehouse"))   # reuse the Phase 1 Spark helper

from pyspark.sql import functions as F
from spark_session import get_spark, lake_path

OUT = os.path.join(HERE, "data")
os.makedirs(OUT, exist_ok=True)
N_DOCS = 1000                                   # brief: "up to 1,000" documents

spark = get_spark("BDA-CW2-Phase3-Export")
silver = spark.read.format("delta").load(lake_path("silver", "warehouse_iot"))
print("Silver rows read:", silver.count())

# ---------- Cosmos DB documents (Task 3.1) ----------
# Rule: keep the N most recent readings (event_timestamp desc, record_id as tie-break),
# so the selection is deterministic and every run picks the same 1,000 rows.
docs = (silver
        .orderBy(F.col("event_timestamp").desc(), F.col("record_id"))
        .limit(N_DOCS)
        .select(F.col("record_id").alias("id"),            # Cosmos needs a unique id
                "product_id", "category",
                "primary_metric", "secondary_metric", "target_label",
                F.date_format("event_timestamp", "yyyy-MM-dd'T'HH:mm:ss").alias("event_timestamp"),
                F.col("Section_ID").alias("section_id"),
                F.col("Shelf_ID").alias("shelf_id"))
        .toPandas())

with open(os.path.join(OUT, "cosmos_docs.jsonl"), "w") as f:
    for rec in docs.to_dict(orient="records"):
        rec["target_label"] = int(rec["target_label"])
        f.write(json.dumps(rec) + "\n")
print(f"Cosmos documents written: {len(docs)} "
      f"({docs['event_timestamp'].min()} to {docs['event_timestamp'].max()})")

# Partition-key evidence: cardinality and skew of /product_id versus /category
for key in ["product_id", "category"]:
    c = docs.groupby(key).size()
    print(f"/{key}: {c.size} distinct values | docs per value min {c.min()}, "
          f"max {c.max()}, mean {c.mean():.1f} | largest share {c.max() / len(docs):.1%}")

# ---------- ADX table (Task 3.2) ----------
adx = (silver
       .select("record_id", "product_id", "category", "primary_metric", "secondary_metric",
               "target_label",
               F.date_format("event_timestamp", "yyyy-MM-dd'T'HH:mm:ss").alias("event_timestamp"),
               "summary_context")
       .orderBy("event_timestamp", "record_id")
       .toPandas())
adx.to_csv(os.path.join(OUT, "adx_silver.csv"), index=False)
print("ADX rows written:", len(adx))

spark.stop()
