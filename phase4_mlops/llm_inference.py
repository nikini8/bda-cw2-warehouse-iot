"""Task 4.2: evidence-grounded LLM summary of 10 warehouse records.

Run from the project root:
    python phase4_mlops/llm_inference.py                    # default: product P146
    python phase4_mlops/llm_inference.py --product-id P172
    python phase4_mlops/llm_inference.py --warehouse W2

Auth: AZURE_OPENAI_ENDPOINT, AZURE_OPENAI_API_KEY, AZURE_OPENAI_DEPLOYMENT are read from
the environment (.env locally) - no keys in this file.
Output: phase4_mlops/outputs/llm_summary_<group>.json (input evidence + validated model JSON).
"""
import argparse
import json
import os
import re
import sys
from pathlib import Path

import pandas as pd

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
RAW_CSV = ROOT / "data" / "raw" / "warehouse_iot_dataset.csv"
PROMPT_FILE = HERE / "prompts" / "system_prompt.txt"
OUT_DIR = HERE / "outputs"
N_RECORDS = 10

# Native fields passed to the model (brief, EVEN: stock, capacity, temperature, delay, inventory status)
RECORD_FIELDS = ["record_id", "Timestamp", "Product_ID", "Warehouse_ID", "Current_Stock_Level",
                 "Stock_Capacity", "Temperature_C", "Transport_Delay_sec", "Target"]
REQUIRED_KEYS = {"key_findings", "evidence_fields", "recommended_action"}


# ---------- 1. Load 10 source records ----------
def load_records(csv_path, product_id=None, warehouse=None, n=N_RECORDS):
    """Return the n most recent native records for one product_id or one warehouse."""
    df = pd.read_csv(csv_path, parse_dates=["Timestamp"])
    df["record_id"] = [f"{Path(csv_path).name}:{i:05d}" for i in df.index]   # same id style as Silver
    if product_id:
        df = df[df["Product_ID"] == product_id]
    elif warehouse:
        df = df[df["Warehouse_ID"] == warehouse]
    if df.empty:
        raise ValueError("No records found for that group")
    recent = df.sort_values(["Timestamp", "record_id"]).tail(n)          # deterministic selection
    recent = recent.assign(Timestamp=recent["Timestamp"].dt.strftime("%Y-%m-%d %H:%M"))
    return recent[RECORD_FIELDS].to_dict(orient="records")


# ---------- 2. Build truthful summary_context + aggregates ----------
def record_context(r):
    """One-line summary_context built only from native fields."""
    status = "AT_RISK (stock below demand)" if int(r["Target"]) == 1 else "OK"
    return (f"{r['record_id']} | {r['Timestamp']} | product {r['Product_ID']} in {r['Warehouse_ID']} | "
            f"Current_Stock_Level={r['Current_Stock_Level']} of Stock_Capacity={r['Stock_Capacity']} | "
            f"Temperature_C={r['Temperature_C']} | Transport_Delay_sec={r['Transport_Delay_sec']} | "
            f"inventory_status={status}")


def aggregates(records):
    df = pd.DataFrame(records)
    fill = df["Current_Stock_Level"] / df["Stock_Capacity"] * 100
    return {
        "record_count": len(df),
        "at_risk_count": int(df["Target"].sum()),
        "mean_stock_level": round(float(df["Current_Stock_Level"].mean()), 1),
        "min_stock_level": int(df["Current_Stock_Level"].min()),
        "max_stock_level": int(df["Current_Stock_Level"].max()),
        "mean_fill_pct": round(float(fill.mean()), 1),
        "over_capacity_count": int((df["Current_Stock_Level"] > df["Stock_Capacity"]).sum()),
        "mean_temperature_c": round(float(df["Temperature_C"].mean()), 1),
        "max_temperature_c": round(float(df["Temperature_C"].max()), 1),
        "mean_transport_delay_sec": round(float(df["Transport_Delay_sec"].mean()), 1),
        "max_transport_delay_sec": round(float(df["Transport_Delay_sec"].max()), 1),
    }


def build_evidence(records):
    agg = aggregates(records)
    lines = [record_context(r) for r in records]
    lines.append("AGGREGATES | " + " | ".join(f"{k}={v}" for k, v in agg.items()))
    return "\n".join(lines), agg


# ---------- 3. Validate the model's JSON (schema + grounding) ----------
NUM = re.compile(r"-?\d+(?:\.\d+)?")


def allowed_numbers(evidence_text):
    """Every number that appears in the evidence - the model may only use these."""
    return {float(x) for x in NUM.findall(evidence_text)}


def allowed_fields(agg):
    return set(RECORD_FIELDS) | set(agg) | {"inventory_status", "summary_context"}


def validate_output(obj, evidence_text, agg):
    """Return a list of problems; an empty list means the output is valid."""
    problems = []
    if not isinstance(obj, dict):
        return ["output is not a JSON object"]
    if set(obj) != REQUIRED_KEYS:
        problems.append(f"keys must be exactly {sorted(REQUIRED_KEYS)}, got {sorted(obj)}")
        return problems
    kf, ef, ra = obj["key_findings"], obj["evidence_fields"], obj["recommended_action"]
    if not (isinstance(kf, list) and 1 <= len(kf) <= 5 and all(isinstance(s, str) and s.strip() for s in kf)):
        problems.append("key_findings must be a list of 1-5 non-empty strings")
    if not (isinstance(ef, list) and ef and all(isinstance(s, str) for s in ef)):
        problems.append("evidence_fields must be a non-empty list of strings")
    else:
        unknown = [f for f in ef if f not in allowed_fields(agg)]
        if unknown:
            problems.append(f"evidence_fields not in the evidence: {unknown}")
    if not (isinstance(ra, str) and ra.strip()):
        problems.append("recommended_action must be a non-empty string")
    # Grounding rule: no invented measurements - every number used must exist in the evidence
    if not problems:
        ok = allowed_numbers(evidence_text)
        text = " ".join(kf) + " " + ra
        invented = [x for x in NUM.findall(text) if not any(abs(float(x) - a) <= 0.05 for a in ok)]
        if invented:
            problems.append(f"numbers not found in evidence (possible invention): {invented}")
    return problems


# ---------- 4. Call the model (env-based auth) ----------
def call_model(system_prompt, user_prompt):
    # imported here so the unit tests can run without the openai package or keys
    from openai import AzureOpenAI

    client = AzureOpenAI(
        azure_endpoint=os.environ["AZURE_OPENAI_ENDPOINT"],
        api_key=os.environ["AZURE_OPENAI_API_KEY"],
        api_version="2025-04-01-preview",
    )
    resp = client.chat.completions.create(
        model=os.environ.get("AZURE_OPENAI_DEPLOYMENT", "gpt-4.1-mini"),
        messages=[{"role": "system", "content": system_prompt},
                  {"role": "user", "content": user_prompt}],
        response_format={"type": "json_object"},   # ask the API for JSON only
        temperature=0,                             # repeatable summaries
        max_tokens=600,
    )
    return resp.choices[0].message.content, resp.usage


def main():
    ap = argparse.ArgumentParser()
    grp = ap.add_mutually_exclusive_group()
    grp.add_argument("--product-id", default=None)
    grp.add_argument("--warehouse", default=None)
    args = ap.parse_args()
    if not args.product_id and not args.warehouse:
        args.product_id = "P146"                   # lowest-stock product on the Phase 3 dashboard

    try:
        from dotenv import load_dotenv
        load_dotenv(ROOT / ".env")
    except ImportError:
        pass
    missing = [k for k in ("AZURE_OPENAI_ENDPOINT", "AZURE_OPENAI_API_KEY") if not os.getenv(k)]
    if missing:
        sys.exit(f"Missing environment variables: {missing} (set them in .env)")

    group = args.product_id or args.warehouse
    records = load_records(RAW_CSV, product_id=args.product_id, warehouse=args.warehouse)
    evidence, agg = build_evidence(records)
    system_prompt = PROMPT_FILE.read_text().strip()
    user_prompt = (f"Summarise these {len(records)} records for {group}.\n"
                   f"<evidence>\n{evidence}\n</evidence>")
    print(f"Group {group}: {len(records)} records, {records[0]['Timestamp']} -> {records[-1]['Timestamp']}")

    for attempt in (1, 2):                          # one retry if validation fails
        raw, usage = call_model(system_prompt, user_prompt)
        try:
            obj = json.loads(raw)
        except json.JSONDecodeError:
            obj = None
        problems = validate_output(obj, evidence, agg)
        print(f"Attempt {attempt}: tokens in={usage.prompt_tokens} out={usage.completion_tokens} | "
              f"validation {'PASSED' if not problems else 'FAILED: ' + '; '.join(problems)}")
        if not problems:
            break
        user_prompt += f"\n\nYour previous reply was rejected: {problems}. Fix it and reply with JSON only."

    OUT_DIR.mkdir(exist_ok=True)
    out_path = OUT_DIR / f"llm_summary_{group}.json"
    out_path.write_text(json.dumps({
        "group": group,
        "model_deployment": os.environ.get("AZURE_OPENAI_DEPLOYMENT", "gpt-4.1-mini"),
        "record_ids": [r["record_id"] for r in records],
        "evidence": evidence,
        "validation_passed": not problems,
        "validation_problems": problems,
        "output": obj,
    }, indent=2, ensure_ascii=False))
    print(json.dumps(obj, indent=2, ensure_ascii=False))
    print(f"Saved -> {out_path.relative_to(ROOT)}")
    sys.exit(0 if not problems else 1)


if __name__ == "__main__":
    main()
