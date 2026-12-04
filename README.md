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

## Gold Summary
Gold table: `abfss://gold@stbdacw2nikini.dfs.core.windows.net/warehouse_product_summary` (Delta)
Grain: one row per `category` (warehouse) × `product_id` — 300 rows, reconciled to 2,500 Silver records.

| Field | Unit | Business interpretation (EVEN track) |
|---|---|---|
| record_count | records | Observations for this product at this warehouse (2–17; small groups give unstable rates) |
| avg_primary_metric | units | Mean on-shelf stock level |
| avg_secondary_metric | seconds | Mean order-fulfilment time (operational speed) |
| positive_target_rate | proportion 0–1 | Share of observations where stock was below realised demand (stock-out risk) |

## SCD Type 2 — Dim_ProductState
Table: `abfss://silver@stbdacw2nikini.dfs.core.windows.net/dim_product_state` (Delta)
- Business key: `product_id`; tracked attribute: `scd_value` (= Current_Stock_Level, units)
- Initial state (v0): latest observed stock per product from Silver (100 products, `change_source = kaggle_source_latest`)
- Synthetic change batch: `bronze/scd_change_batch` — all 100 products, deterministic rule with SEED = 42:
  change = 0 if product number % 4 == 0, else ((n × 7 + 42) mod 31) − 15 units; new value floored at 0;
  single batch effective time 2024-01-19 00:00:00; labelled `synthetic_change_batch_seed42`. Kaggle data is unchanged.
- Result: 73 changed / 27 unchanged → one atomic Delta MERGE (source-union pattern) closed 73 versions
  (`is_current = false`, `valid_to` set) and inserted 73 new current versions (`valid_to = NULL`). 173 rows, 1 current per product, 0 interval gaps.

## Project Structure
- `data/raw/` – original, unmodified Kaggle file (never edited)
- `docs/screenshots/` – evidence screenshots for the technical report
- `phase1_lakehouse/` – data profiling, Bronze/Silver/Gold, SCD Type 2, execution plans
- `phase2_streaming/` – event producer, Stream Analytics query, Azure Function
- `phase3_serving/` – Cosmos DB, KQL scripts, Streamlit dashboard
- `phase4_mlops/` – AutoML, LLM inference, Content Safety tests
- `.github/workflows/` – CI workflow (evaluate.yml)
- `requirements.txt` – Python package versions