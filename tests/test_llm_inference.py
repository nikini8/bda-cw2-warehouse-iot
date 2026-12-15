"""Unit tests for Task 4.2: JSON schema, grounding rules and prompt script (no Azure calls)."""
import json
import re
from pathlib import Path

import pytest

import llm_inference as L

FIXTURE = Path(__file__).parent / "fixtures" / "sample_warehouse.csv"


@pytest.fixture
def evidence():
    records = L.load_records(FIXTURE, product_id="P001")
    text, agg = L.build_evidence(records)
    return records, text, agg


def good_output(agg):
    return {
        "key_findings": [f"{agg['at_risk_count']} of {agg['record_count']} records are AT_RISK",
                         f"Mean stock level is {agg['mean_stock_level']}"],
        "evidence_fields": ["Current_Stock_Level", "at_risk_count"],
        "recommended_action": "Replenish stock in the warehouses with AT_RISK records.",
    }


# ---------- prompt script ----------
def test_prompt_file_contains_grounding_rules():
    prompt = L.PROMPT_FILE.read_text()
    assert "ONLY" in prompt and "evidence" in prompt
    assert "Never invent sensor measurements" in prompt
    for key in ("key_findings", "evidence_fields", "recommended_action"):
        assert key in prompt


def test_no_api_key_in_source():
    src = Path(L.__file__).read_text()
    assert "os.environ" in src                                  # env-based auth
    assert not re.search(r"api_key\s*=\s*['\"]", src)          # no hard-coded key


# ---------- record selection & evidence ----------
def test_load_records_returns_10_most_recent_for_one_product(evidence):
    records, _, _ = evidence
    assert len(records) == 10
    assert {r["Product_ID"] for r in records} == {"P001"}
    assert records[-1]["Timestamp"] == "2024-01-01 11:00"      # newest row kept, oldest 2 dropped


def test_evidence_uses_only_native_fields(evidence):
    _, text, agg = evidence
    assert "Current_Stock_Level=" in text and "Temperature_C=" in text
    assert agg["record_count"] == 10
    assert agg["at_risk_count"] == 2                            # stock 40, 50 < demand 60


# ---------- JSON schema ----------
def test_valid_output_passes(evidence):
    _, text, agg = evidence
    assert L.validate_output(good_output(agg), text, agg) == []


def test_missing_key_is_rejected(evidence):
    _, text, agg = evidence
    bad = good_output(agg)
    del bad["recommended_action"]
    assert L.validate_output(bad, text, agg)


def test_extra_key_is_rejected(evidence):
    _, text, agg = evidence
    bad = {**good_output(agg), "confidence": "high"}
    assert L.validate_output(bad, text, agg)


def test_non_json_object_is_rejected(evidence):
    _, text, agg = evidence
    assert L.validate_output(["not", "a", "dict"], text, agg)


# ---------- grounding rules ----------
def test_invented_measurement_is_rejected(evidence):
    _, text, agg = evidence
    bad = good_output(agg)
    bad["key_findings"].append("Humidity peaked at 87.3")       # not in the evidence
    problems = L.validate_output(bad, text, agg)
    assert any("not found in evidence" in p for p in problems)


def test_unknown_evidence_field_is_rejected(evidence):
    _, text, agg = evidence
    bad = {**good_output(agg), "evidence_fields": ["Customer_Review"]}
    assert L.validate_output(bad, text, agg)


def test_saved_llm_sample_is_valid():
    """The committed real model output (Task 4.2) must still pass the validator."""
    saved = json.loads((L.OUT_DIR / "llm_summary_P146.json").read_text())
    agg_line = saved["evidence"].splitlines()[-1]
    agg = {kv.split("=")[0].strip(): kv.split("=")[1] for kv in agg_line.split("|")[1:]}
    assert saved["validation_passed"] is True
    assert L.validate_output(saved["output"], saved["evidence"], agg) == []
