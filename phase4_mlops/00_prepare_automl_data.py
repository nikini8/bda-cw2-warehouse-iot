"""Task 4.1 prep: build chronological train/validation CSVs for Azure ML AutoML.

Run from the project root:  python phase4_mlops/00_prepare_automl_data.py

Outputs (phase4_mlops/data/):
  runA_train.csv / runA_valid.csv  - all 10 brief features + Target
  runB_train.csv / runB_valid.csv  - same, WITHOUT Actual_Demand (leakage test)
Split: chronological - first 80% of readings (by original Timestamp) train, last 20% validate.
"""
import os

import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__))
RAW = os.path.join(HERE, "..", "data", "raw", "warehouse_iot_dataset.csv")
OUT = os.path.join(HERE, "data")
os.makedirs(OUT, exist_ok=True)

FEATURES = ["Warehouse_ID", "Section_ID", "Current_Stock_Level", "Stock_Capacity",
            "Temperature_C", "Humidity_%", "Order_Quantity", "Order_Fulfillment_Time_sec",
            "Transport_Delay_sec", "Actual_Demand"]          # brief's pre-outcome features
TARGET = "Target"

df = pd.read_csv(RAW, parse_dates=["Timestamp"])
print(f"Native rows: {len(df):,}  |  unique timestamps: {df['Timestamp'].nunique():,}")

# Chronological split: sort by the ORIGINAL timestamp, train on the past, validate on the future
df = df.sort_values("Timestamp").reset_index(drop=True)
cut = int(len(df) * 0.8)
train, valid = df.iloc[:cut], df.iloc[cut:]
print(f"Train: {len(train):,} rows  {train['Timestamp'].min()} -> {train['Timestamp'].max()}")
print(f"Valid: {len(valid):,} rows  {valid['Timestamp'].min()} -> {valid['Timestamp'].max()}")

# Class balance (needed for the report)
for name, part in [("all", df), ("train", train), ("valid", valid)]:
    pos = int(part[TARGET].sum())
    print(f"Class balance {name:<5}: Target=1 {pos:,} ({pos / len(part):.1%}) | Target=0 {len(part) - pos:,}")

# Leakage check: is the label simply 'stock below demand'?
rule = (df["Current_Stock_Level"] < df["Actual_Demand"]).astype(int)
print(f"Leakage check: Target == (Current_Stock_Level < Actual_Demand) on "
      f"{(rule == df[TARGET]).mean():.1%} of rows")


def save(part, cols, name):
    out = part[cols + [TARGET]].rename(columns={"Humidity_%": "Humidity_pct"})  # '%' is unsafe in Azure ML column names
    out.to_csv(os.path.join(OUT, name), index=False)
    return out.shape


print("runA_train", save(train, FEATURES, "runA_train.csv"),
      "| runA_valid", save(valid, FEATURES, "runA_valid.csv"))
no_demand = [c for c in FEATURES if c != "Actual_Demand"]
print("runB_train", save(train, no_demand, "runB_train.csv"),
      "| runB_valid", save(valid, no_demand, "runB_valid.csv"))
