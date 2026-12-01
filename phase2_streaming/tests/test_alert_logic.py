import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "function"))
from alert_logic import ALERT_THRESHOLD, evaluate_window, parse_window_lines  # noqa: E402


def line(avg, cat="W1", end="2026-12-02T10:00:10Z", vol=33, lat=119000):
    return json.dumps({"WindowEnd": end, "category": cat, "EventVolume": vol,
                       "AvgMetricValue": avg, "MaxLatencyMs": lat})


def test_parses_multiple_lines_and_skips_blanks():
    recs, errs = parse_window_lines(line(0.5) + "\n\n" + line(0.9, cat="W2") + "\n")
    assert len(recs) == 2 and errs == []


def test_invalid_json_is_reported_not_dropped():
    recs, errs = parse_window_lines(line(0.5) + "\n{not json}\n")
    assert len(recs) == 1 and len(errs) == 1 and "line 2" in errs[0]


def test_missing_field_is_reported():
    recs, errs = parse_window_lines(json.dumps({"WindowEnd": "x", "category": "W1"}))
    assert recs == [] and "missing fields" in errs[0]


def test_keys_are_case_insensitive():
    recs, _ = parse_window_lines(line(0.8).lower())
    assert evaluate_window(recs[0])["is_alert"] is True


def test_threshold_is_strictly_greater_than():
    recs, _ = parse_window_lines("\n".join([line(ALERT_THRESHOLD), line(0.7501)]))
    assert [evaluate_window(r)["is_alert"] for r in recs] == [False, True]


def test_null_average_never_alerts():
    recs, _ = parse_window_lines(line(None))
    assert evaluate_window(recs[0])["is_alert"] is False


def test_alert_id_is_deterministic():
    r1, _ = parse_window_lines(line(0.9))
    r2, _ = parse_window_lines(line(0.9))
    assert evaluate_window(r1[0])["alert_id"] == evaluate_window(r2[0])["alert_id"]
