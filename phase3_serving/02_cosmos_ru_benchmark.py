"""Task 3.1: Request Unit benchmark for three access patterns (SDK-reported request charge).

  (a) point read by id + partition key
  (b) projected single-partition query (one product_id)
  (c) cross-partition query filtering on secondary_metric

Each test runs 3 times; the median RU and median time are reported.
Secrets come from COSMOS_ENDPOINT / COSMOS_KEY environment variables.
Usage:  python 02_cosmos_ru_benchmark.py cosmos_docs.jsonl
"""
import json
import os
import statistics
import sys
import time

from azure.cosmos import CosmosClient

DB, CONTAINER = "WarehouseDB", "ProductReadings"
RUNS = 3
SLOW_FULFILMENT_SEC = 400            # cross-partition filter: orders slower than this

client = CosmosClient(os.environ["COSMOS_ENDPOINT"], credential=os.environ["COSMOS_KEY"])
container = client.get_database_client(DB).get_container_client(CONTAINER)


def charge():
    return float(container.client_connection.last_response_headers["x-ms-request-charge"])


def point_read(doc):
    container.read_item(item=doc["id"], partition_key=doc["product_id"])
    return charge(), 1


def run_query(sql, params, **kwargs):
    total_ru, rows = 0.0, 0
    for page in container.query_items(sql, parameters=params, **kwargs).by_page():
        rows += len(list(page))
        total_ru += charge()                      # sum the charge of every result page
    return total_ru, rows


def projected_single_partition(doc):
    return run_query(
        "SELECT c.id, c.primary_metric, c.secondary_metric FROM c WHERE c.product_id = @pid",
        [{"name": "@pid", "value": doc["product_id"]}],
        partition_key=doc["product_id"])


def cross_partition(_doc):
    return run_query(
        "SELECT c.id, c.product_id, c.secondary_metric FROM c WHERE c.secondary_metric > @t",
        [{"name": "@t", "value": SLOW_FULFILMENT_SEC}],
        enable_cross_partition_query=True)


def bench(name, fn, doc):
    rus, ms, rows = [], [], 0
    for _ in range(RUNS):
        start = time.perf_counter()
        ru, rows = fn(doc)
        ms.append((time.perf_counter() - start) * 1000)
        rus.append(ru)
    print(f"{name:<44} {statistics.median(rus):>9.2f} {statistics.median(ms):>10.1f} {rows:>6}"
          f"   runs RU: {', '.join(f'{r:.2f}' for r in rus)}")


if __name__ == "__main__":
    path = sys.argv[1] if len(sys.argv) > 1 else "cosmos_docs.jsonl"
    with open(path) as f:
        sample = json.loads(f.readline())
    print(f"Sample document: id={sample['id']}  product_id={sample['product_id']}\n")
    print(f"{'Access pattern':<44} {'RU (med)':>9} {'ms (med)':>10} {'rows':>6}")
    print("-" * 74)
    bench("(a) Point read: id + partition key", point_read, sample)
    bench("(b) Projected single-partition query", projected_single_partition, sample)
    bench(f"(c) Cross-partition: secondary_metric > {SLOW_FULFILMENT_SEC}", cross_partition, sample)
