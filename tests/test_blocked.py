import os, sys

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))
import feedback

PRODUCTS = [dict(id="process-progress", title="Process Progress", inputs=[], outputs=["dataproduct-process-progress"]),
            dict(id="delivery-performance", title="Delivery Performance", inputs=["dataproduct-process-progress"],
                 outputs=["dataproduct-delivery-performance"])]
APPS = [dict(id="use-1", name="改善チーム", consumes=["dataproduct-delivery-performance"], produces=[], feeds=[])]


@pytest.fixture(autouse=True)
def store(tmp_path, monkeypatch):
    monkeypatch.setattr(feedback, "FEEDBACK_FILE", str(tmp_path / "feedback.json"))


def block(product, category="ci_gate_failure"):
    return feedback.record(dict(category=category, ruleOrGateId="GATE-DATAPRODUCT-BLOCKED", dataProduct=product, summary="止めた"))[0]


def test_blocked_lists_downstream_and_marks_unknown_source():
    block("dataproduct-process-progress")
    block("no-such-app")
    block("dataproduct-process-progress", "ops_incident")          # CI の失敗ではない
    unknown, known = feedback.blocked(PRODUCTS, APPS, [])
    assert unknown["affected"] is None
    assert known["affected"] == dict(products=["Delivery Performance"], apps=["改善チーム"])


def test_reject_needs_reason_and_is_recorded_once():
    e = block("dataproduct-process-progress")
    with pytest.raises(ValueError):
        feedback.reject(e["eventId"], " ", "owner")
    feedback.reject(e["eventId"], "利用者が壊れる", "owner")
    assert feedback.blocked(PRODUCTS, APPS, [])[0]["decision"]["by"] == "owner"
    with pytest.raises(KeyError):
        feedback.reject(e["eventId"], "もう一度", "owner")
