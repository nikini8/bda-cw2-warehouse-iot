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

## Derived and Synthetic Data (Phases 2–4)
- **Phase 2 replay:** `phase2_streaming` producer reads the raw CSV row by row and emits the seven-field event contract (event_id, product_id, category, event_type, metric_value, latency_ms, event_timestamp). [confirm which time event_timestamp holds and how latency_ms is filled]. Runs: full replay 2,500 events; low-stock replay 688 events.
- **Phase 3 exports:** `cosmos_docs.jsonl` = the 1,000 most recent Silver rows (id = record_id); `adx_silver.csv` = all 2,500 Silver rows. Both are regenerated by `phase3_serving/00_export_silver.py` and are git-ignored.
- **Phase 4 AutoML:** chronological 80/20 split by the original Timestamp (2,000 train / 500 validation); `Humidity_%` renamed `Humidity_pct`; Run B drops `Actual_Demand` (leakage test). Regenerated by `phase4_mlops/00_prepare_automl_data.py`.
- **Phase 4 LLM evidence:** the 10 most recent raw records for P146 plus aggregates computed in code (`llm_inference.py`); output saved in `phase4_mlops/outputs/`.
- **Test-only synthetic data:** `tests/fixtures/sample_warehouse.csv` (13 made-up rows for CI) and the 8 constructed safety test prompts in `content_safety_test.py`. Neither comes from Kaggle.

## Cloud Resources (rg-bda-cw2)
- Event Hubs `evhns-bda-cw2-nikini` and Stream Analytics `asa-bda-cw2-nikini` (deleted after capture)
- Function App `fn-bda-cw2-nikini` (Linux Consumption)
- Cosmos DB `cosmos-bda-cw2-nikini` (NoSQL, serverless): WarehouseDB / ProductReadings, partition key `/product_id`
- Azure Data Explorer free cluster `bdacw2nikini`: WarehouseAnalytics / WarehouseReadings
- Azure ML workspace `mlw-bda-cw2-nikini` (serverless AutoML compute)
- Microsoft Foundry project `proj-bda-cw2-nikini`: `gpt-4.1-mini` (Global Standard) and Content Safety

## Setup
1. Python 3.9 and Java 11/17; then `python -m venv .venv && source .venv/bin/activate && pip install -r requirements.txt`
2. Download the dataset to `data/raw/` (see Dataset Provenance).
3. Create `.env` in the project root (never committed) with: `AZURE_STORAGE_ACCOUNT`, `AZURE_STORAGE_KEY`, `COSMOS_ENDPOINT`, `COSMOS_KEY`, `AZURE_OPENAI_ENDPOINT`, `AZURE_OPENAI_API_KEY`, `AZURE_OPENAI_DEPLOYMENT`, `CONTENT_SAFETY_ENDPOINT`, `CONTENT_SAFETY_KEY`. [confirm the exact storage variable names used in phase1_lakehouse/spark_session.py]
4. Run each phase from the project root, e.g.
   - `python phase3_serving/00_export_silver.py`, then `streamlit run phase3_serving/app.py`
   - `python phase4_mlops/llm_inference.py` and `python phase4_mlops/content_safety_test.py`
5. Tests: `ruff check phase4_mlops tests` and `pytest -v` (also run automatically by GitHub Actions on every push).

## Video Demonstration
[unlisted link, to be added before submission]
