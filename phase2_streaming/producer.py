"""
Phase 2.1 - Asynchronous Event Hubs producer (EVEN track: Warehouse IoT).

Replays rows of the ORIGINAL Kaggle file (bronze/landing in ADLS Gen2) in
timestamp order as warehouse telemetry events. These are REPLAYED events,
not a live feed: each carries event_origin and the original source_timestamp,
while event_timestamp is the replay (send) time used by Stream Analytics.
"""
import argparse
import asyncio
import io
import json
import logging
import os
import signal
import time
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
from dotenv import load_dotenv

load_dotenv(Path(__file__).resolve().parent.parent / ".env")

SOURCE_CONTAINER = "bronze"
SOURCE_BLOB = "landing/warehouse_iot_dataset.csv"
SOURCE_FILE = "warehouse_iot_dataset.csv"
EVENT_ORIGIN = "replayed_from_kaggle_colabsss_warehouse_iot"
ALERT_RISK = 0.75                                  # coursework threshold, not operational policy
ROTATING_TYPES = ["rfid_scan", "pick", "pack"]
DEAD_LETTER = Path(__file__).resolve().parent / "failed_events.jsonl"

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("producer")
logging.getLogger("azure").setLevel(logging.WARNING)   # hide Azure SDK HTTP request logs


def load_rows(local_path=None):
    """Read the original CSV (from ADLS by default) and sort it by timestamp."""
    if local_path:
        df = pd.read_csv(local_path)
    else:
        from azure.storage.blob import BlobServiceClient
        account = os.environ["AZURE_STORAGE_ACCOUNT"]
        svc = BlobServiceClient(f"https://{account}.blob.core.windows.net",
                                credential=os.environ["AZURE_STORAGE_KEY"])
        data = svc.get_blob_client(SOURCE_CONTAINER, SOURCE_BLOB).download_blob().readall()
        df = pd.read_csv(io.BytesIO(data))
    df["source_row_number"] = range(len(df))        # file position, same as Bronze/Silver
    df["Timestamp"] = pd.to_datetime(df["Timestamp"])
    return df.sort_values(["Timestamp", "source_row_number"]).reset_index(drop=True)


def risk_ratio(stock, capacity):
    """Stock-risk ratio 1 - stock/capacity, clipped to [0, 1]; None if capacity <= 0."""
    if capacity is None or capacity <= 0:
        return None
    return float(min(1.0, max(0.0, 1.0 - stock / capacity)))


def event_type_for(row_number, metric):
    """Documented replay rule (event types are NOT source fields)."""
    if metric is not None and metric > ALERT_RISK:
        return "alert"
    return ROTATING_TYPES[row_number % 3]


def build_event(row, run_id, replay_started_at, scenario):
    metric = risk_ratio(row["Current_Stock_Level"], row["Stock_Capacity"])
    rn = int(row["source_row_number"])
    return {
        # ---- 7-field streaming contract ----
        "event_id": f"{run_id}-{rn:05d}",
        "product_id": str(row["Product_ID"]),
        "category": str(row["Warehouse_ID"]),
        "event_type": event_type_for(rn, metric),
        "metric_value": None if metric is None else round(metric, 4),
        "latency_ms": int(row["Transport_Delay_sec"]) * 1000,
        "event_timestamp": datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
        # ---- provenance: replay labelling ----
        "event_origin": EVENT_ORIGIN,
        "record_id": f"{SOURCE_FILE}:{rn:05d}",
        "source_timestamp": row["Timestamp"].isoformat(),
        "replay_started_at": replay_started_at,
        "replay_scenario": scenario,
    }


async def send_with_retry(producer, events, attempts=3):
    """Send one batch; retry with exponential backoff; dead-letter on final failure."""
    from azure.eventhub import EventData
    from azure.eventhub.exceptions import EventHubError
    for attempt in range(1, attempts + 1):
        try:
            batch = await producer.create_batch()
            for e in events:
                batch.add(EventData(json.dumps(e)))
            await producer.send_batch(batch)
            return True
        except EventHubError as exc:
            wait = 2 ** attempt
            log.warning("send failed (attempt %d/%d): %s - retrying in %ds", attempt, attempts, exc, wait)
            await asyncio.sleep(wait)
    with DEAD_LETTER.open("a") as f:
        for e in events:
            f.write(json.dumps(e) + "\n")
    log.error("%d events written to %s after %d failed attempts", len(events), DEAD_LETTER.name, attempts)
    return False


async def run(args):
    rows = load_rows(args.local)
    if args.low_stock_only:   # documented test scenario: real rows with utilisation < 0.25
        rows = rows[(rows["Stock_Capacity"] > 0) &
                    (rows["Current_Stock_Level"] / rows["Stock_Capacity"] < 0.25)]
    scenario = "low_stock_subset" if args.low_stock_only else "full_replay"
    if args.limit:
        rows = rows.head(args.limit)
    records = rows.to_dict("records")
    run_id = datetime.now(timezone.utc).strftime("r%Y%m%dT%H%M%SZ")
    started = datetime.now(timezone.utc).isoformat(timespec="seconds")

    # Graceful shutdown: Ctrl+C / SIGTERM sets a flag instead of killing mid-send
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)

    producer = None
    if not args.dry_run:
        from azure.eventhub.aio import EventHubProducerClient
        producer = EventHubProducerClient.from_connection_string(
            os.environ["EH_CONN_STR"],
            eventhub_name=os.environ.get("EH_NAME", "eh-warehouse-telemetry"))

    log.info("Replay %s [%s]: %d rows at %d events/sec (dry_run=%s)",
             run_id, scenario, len(records), args.rate, args.dry_run)
    sent = failed = 0
    try:
        for i in range(0, len(records), args.rate):
            if stop.is_set():
                log.info("Shutdown requested - stopping cleanly after %d events", sent)
                break
            tick = time.monotonic()
            events = [build_event(r, run_id, started, scenario) for r in records[i:i + args.rate]]
            if args.dry_run:
                if i == 0:
                    log.info("Sample event: %s", json.dumps(events[0]))
                ok = True
            else:
                ok = await send_with_retry(producer, events)
            if ok:
                sent += len(events)
            else:
                failed += len(events)
            if (i // args.rate) % 10 == 0:
                log.info("sent=%d failed=%d last_source_ts=%s", sent, failed, events[-1]["source_timestamp"])
            # Pace to `rate` events per second, but wake immediately on shutdown
            try:
                await asyncio.wait_for(stop.wait(), timeout=max(0.0, 1.0 - (time.monotonic() - tick)))
            except asyncio.TimeoutError:
                pass
    finally:
        if producer is not None:
            await producer.close()
        log.info("Finished %s: sent=%d failed=%d dead_letter=%s",
                 run_id, sent, failed, DEAD_LETTER.name if failed else "none")


def parse_args():
    p = argparse.ArgumentParser(description="Replay warehouse IoT rows into Azure Event Hubs")
    p.add_argument("--rate", type=int, default=10, help="events per second (coursework range 5-20)")
    p.add_argument("--limit", type=int, default=0, help="replay only the first N rows (0 = all)")
    p.add_argument("--dry-run", action="store_true", help="build and log events without sending")
    p.add_argument("--local", help="read a local CSV instead of ADLS (offline testing)")
    p.add_argument("--low-stock-only", action="store_true",
                   help="replay only real rows with stock/capacity < 0.25 (alert test scenario)")
    a = p.parse_args()
    if not 5 <= a.rate <= 20:
        p.error("--rate must be between 5 and 20 (coursework limit)")
    return a


if __name__ == "__main__":
    asyncio.run(run(parse_args()))
