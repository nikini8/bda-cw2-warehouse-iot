"""Pure, testable logic for the Phase 2.3 blob-triggered validation function."""
import json

# Coursework threshold from the brief - NOT an observed operational policy.
ALERT_THRESHOLD = 0.75
REQUIRED = ("windowend", "category", "eventvolume", "avgmetricvalue", "maxlatencyms")


def parse_window_lines(text):
    """Parse newline-delimited JSON written by Stream Analytics.

    Keys are lower-cased so the parser is robust to ASA column-name casing.
    Returns (records, errors); bad lines are reported, never silently dropped.
    """
    records, errors = [], []
    for n, line in enumerate(text.splitlines(), start=1):
        line = line.strip()
        if not line:
            continue
        try:
            rec = {k.lower(): v for k, v in json.loads(line).items()}
        except (json.JSONDecodeError, AttributeError) as exc:
            errors.append(f"line {n}: invalid JSON ({exc})")
            continue
        missing = [k for k in REQUIRED if k not in rec]
        if missing:
            errors.append(f"line {n}: missing fields {missing}")
            continue
        records.append(rec)
    return records, errors


def evaluate_window(rec, threshold=ALERT_THRESHOLD):
    """Apply the low-capacity-remaining rule to one window record."""
    avg = rec["avgmetricvalue"]
    return {
        # Deterministic ID: the same window always gives the same alert_id,
        # so re-processing a file (at-least-once delivery) is detectable.
        "alert_id": f"lowcap-{rec['category']}-{rec['windowend']}",
        "category": rec["category"],
        "window_end": rec["windowend"],
        "event_volume": int(rec["eventvolume"]),
        "avg_metric_value": None if avg is None else round(float(avg), 4),
        "max_latency_ms": rec["maxlatencyms"],
        "threshold": threshold,
        "is_alert": avg is not None and float(avg) > threshold,
    }
