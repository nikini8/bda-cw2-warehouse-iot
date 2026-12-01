#!/usr/bin/env python
# coding: utf-8

# In[2]:


import pandas as pd
df = pd.read_csv("../data/raw/warehouse_iot_dataset.csv", parse_dates=["Timestamp"])
print(df.shape)
df.info()
print(df.describe().T)
print(df["Target"].value_counts())
print(df["Timestamp"].diff().value_counts().head())


# In[3]:


df["util"] = df["Current_Stock_Level"] / df["Stock_Capacity"]
df["stock_lt_demand"] = (df["Current_Stock_Level"] < df["Actual_Demand"]).astype(int)

print(pd.crosstab(df["Target"], df["stock_lt_demand"]))
print(df.groupby("Target")[["Current_Stock_Level", "Actual_Demand", "util",
                            "Order_Fulfillment_Time_sec", "Transport_Delay_sec"]].mean().round(2))
print("Stock > capacity rows:", (df["Current_Stock_Level"] > df["Stock_Capacity"]).sum())
print(df["Order_ID"].min(), df["Order_ID"].max(), df["RFID_Tag_ID"].min(), df["RFID_Tag_ID"].max())


# In[ ]:




