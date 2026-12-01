"""Phase 2.3 - Blob-triggered validation function (Python v2 programming model).

Fires when Stream Analytics writes a window file under streaming-sink/windows/,
parses every 10-second window and logs a structured alert when
AvgMetricValue > 0.75 (low shelf capacity remaining - coursework threshold).
"""
import json
import logging

import azure.functions as func

from alert_logic import evaluate_window, parse_window_lines

app = func.FunctionApp()


@app.blob_trigger(arg_name="blob",
                  path="streaming-sink/windows/{name}",
                  connection="SinkStorage")
def validate_window_file(blob: func.InputStream):
    text = blob.read().decode("utf-8")
    records, errors = parse_window_lines(text)

    for err in errors:
        logging.error(json.dumps({"event": "WINDOW_PARSE_ERROR", "blob": blob.name, "detail": err}))

    alerts = 0
    for rec in records:
        result = evaluate_window(rec)
        if result["is_alert"]:
            alerts += 1
            logging.warning(json.dumps({"event": "LOW_CAPACITY_ALERT", "blob": blob.name, **result}))

    logging.info(json.dumps({
        "event": "WINDOW_FILE_PROCESSED", "blob": blob.name, "bytes": blob.length,
        "windows": len(records), "alerts": alerts, "parse_errors": len(errors),
    }))
