"""Task 3.1: bulk-upsert the Silver documents into Cosmos DB (WarehouseDB / ProductReadings).

Runs in Azure Cloud Shell. Secrets come from environment variables, never from this file:
  COSMOS_ENDPOINT, COSMOS_KEY
Usage:  python 01_cosmos_load.py cosmos_docs.jsonl
"""
import asyncio
import json
import os
import sys
import time

from azure.cosmos.aio import CosmosClient

DB, CONTAINER = "WarehouseDB", "ProductReadings"
CONCURRENCY = 20                      # parallel upserts in flight (keeps within serverless limits)


async def main(path):
    with open(path) as f:
        docs = [json.loads(line) for line in f if line.strip()]

    charges, failed = [], []
    sem = asyncio.Semaphore(CONCURRENCY)

    async with CosmosClient(os.environ["COSMOS_ENDPOINT"], credential=os.environ["COSMOS_KEY"]) as client:
        container = client.get_database_client(DB).get_container_client(CONTAINER)

        async def upsert(doc):
            async with sem:
                try:
                    # upsert = insert or replace by id, so re-running the load never creates duplicates
                    await container.upsert_item(
                        doc,
                        response_hook=lambda headers, _: charges.append(float(headers["x-ms-request-charge"])))
                except Exception as exc:                     # keep going, report at the end
                    failed.append((doc["id"], str(exc)[:120]))

        start = time.perf_counter()
        await asyncio.gather(*(upsert(d) for d in docs))
        elapsed = time.perf_counter() - start

    print(f"Documents read from file : {len(docs)}")
    print(f"Upserted successfully    : {len(charges)}")
    print(f"Failed                   : {len(failed)}")
    print(f"Total RU charged         : {sum(charges):.1f}  (mean {sum(charges) / max(len(charges), 1):.2f} RU per write)")
    print(f"Elapsed                  : {elapsed:.1f} s with {CONCURRENCY} concurrent upserts")
    for doc_id, err in failed[:5]:
        print("  failed:", doc_id, err)


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1] if len(sys.argv) > 1 else "cosmos_docs.jsonl"))
