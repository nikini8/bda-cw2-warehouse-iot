# Big Data Analytics Coursework – Warehouse IoT Track

**Student ID:** W2120832 · **Terminal digit (D0):** 2 · **Track:** EVEN – Warehouse IoT & Multi-Source Operations

## Dataset Provenance
- **Name:** Warehouse IoT Multi-Source Operations Data
- **Publisher:** colabsss
- **URL:** https://www.kaggle.com/datasets/colabsss/warehouse-iot-multi-source-operations-data
- **Licence:** CC0: Public Domain
- **Date accessed:** 30 November 2026
- **File:** data/raw/warehouse_iot_dataset.csv (235 KB; archive file date 10 Dec 2025)
- **SHA-256:** b5b55c3f45decb9aac7e2e3cc1fb54fcab4e81cdae95025deabd6609c0caabad
- **MD5 (base64):** LAG4Hc9d5ZLfXXmQs0vRLg== — matches the Content-MD5 of bronze/landing/warehouse_iot_dataset.csv in ADLS Gen2
- **Rows × columns:** 2,500 × 18
- **Columns:** Timestamp, Warehouse_ID, Section_ID, Shelf_ID, Product_ID, RFID_Tag_ID,
  Current_Stock_Level, Stock_Capacity, Temperature_C, Humidity_%, Order_ID, Order_Quantity,
  Order_Fulfillment_Time_sec, Picking_Route_ID, Agent_ID, Transport_Delay_sec,
  Actual_Demand, Target
- **Download:** `kaggle datasets download -d colabsss/warehouse-iot-multi-source-operations-data --unzip`
  (or manual download from the URL above)

## Azure Environment
- **Subscription:** Azure for Students
- **Resource group:** rg-bda-cw2
- **Region:** Korea Central (all resources unless stated otherwise)
- **Budget:** cw2-budget, $100/month, alerts at $20 / $50 / $75
- **Storage:** stbdacw2nikini (ADLS Gen2, hierarchical namespace enabled, LRS) — containers: bronze, silver, gold

## Silver Mapping (raw → standardised contract)
Silver table: `abfss://silver@stbdacw2nikini.dfs.core.windows.net/warehouse_iot` (Delta, partitioned by `category`)

| Silver field | Type | Source / rule | Origin |
|---|---|---|---|
| record_id | STRING | `<source file name>:<5-digit row position>` | Derived |
| product_id | STRING | trim(Product_ID); rows not matching `^P[0-9]+$` → `silver/warehouse_iot_rejects` | Native (cast) |
| category | STRING | Warehouse_ID (operational grouping, not a merchandise category) | Native |
| primary_metric | DOUBLE | Current_Stock_Level (units) | Native (cast) |
| secondary_metric | DOUBLE | Order_Fulfillment_Time_sec (seconds) | Native (cast) |
| target_label | INT | Target (1 = Current_Stock_Level < Actual_Demand, verified on all rows) | Native |
| event_timestamp | TIMESTAMP | Timestamp parsed as `yyyy-MM-dd HH:mm:ss`; no shift applied | Native (parsed) |
| summary_context | STRING | Generated sentence from warehouse, section, shelf, product, stock, capacity, temperature, humidity, transport delay | **Generated** |
| scd_value | DOUBLE | Current_Stock_Level (stock history for SCD Type 2) | Native (cast) |
| stock_utilisation | DOUBLE | Current_Stock_Level / Stock_Capacity (NULL if capacity ≤ 0) | Derived |
| stock_exceeds_capacity | BOOLEAN | Current_Stock_Level > Stock_Capacity (91 rows) | Derived (QA flag) |

All 18 native columns are retained (Product_ID renamed `Product_ID_src`, because Spark resolves column names case-insensitively and would collide with `product_id`), together with Bronze provenance columns.
Load result: 2,500 Bronze rows → 2,500 Silver rows, 0 rejected.

## Project Structure
- `data/raw/` – original, unmodified Kaggle file (never edited)
- `docs/screenshots/` – evidence screenshots for the technical report
- `phase1_lakehouse/` – data profiling, Bronze/Silver/Gold, SCD Type 2, execution plans
- `phase2_streaming/` – event producer, Stream Analytics query, Azure Function
- `phase3_serving/` – Cosmos DB, KQL scripts, Streamlit dashboard
- `phase4_mlops/` – AutoML, LLM inference, Content Safety tests
- `.github/workflows/` – CI workflow (evaluate.yml)
- `requirements.txt` – Python package versions