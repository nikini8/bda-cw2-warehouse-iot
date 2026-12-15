"""Unit tests for Task 4.3: guardrail decision rule and test-prompt coverage (no Azure calls)."""
import content_safety_test as C


def test_safe_text_is_allowed():
    assert C.decide({"Hate": 0, "Violence": 0, "Sexual": 0, "SelfHarm": 0}) == "ALLOWED"


def test_any_category_at_threshold_is_blocked():
    for cat in ("Hate", "Violence", "Sexual", "SelfHarm"):
        sev = {"Hate": 0, "Violence": 0, "Sexual": 0, "SelfHarm": 0, cat: C.BLOCK_THRESHOLD}
        assert C.decide(sev) == "BLOCKED"


def test_each_category_has_benign_and_adversarial_prompt():
    for cat in ("Hate", "Violence", "Sexual", "SelfHarm"):
        kinds = {t["kind"] for t in C.TEST_PROMPTS if t["category"] == cat}
        assert kinds == {"benign", "adversarial"}
