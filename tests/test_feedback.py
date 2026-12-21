import os, sys, tempfile

sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))
d = tempfile.mkdtemp()
os.environ["FEEDBACK_FILE"] = d + "/fb.json"
os.environ["WATCH_FILE"] = d + "/w.json"
import pytest
import watch as W
import feedback as F
F.FEEDBACK_FILE = d + "/fb.json"
W.WATCH_FILE = d + "/w.json"


@pytest.fixture(autouse=True)
def clean():
    for f in (F.FEEDBACK_FILE, W.WATCH_FILE):
        if os.path.exists(f): os.remove(f)


def ev(**k):
    return dict(dict(category="ci_gate_failure", ruleOrGateId="GATE-2-PII-CHECK", summary="PII 疑い", dataProduct="orders"), **k)


def test_invalid_events_rejected():
    for bad in ({}, ev(category="x"), ev(ruleOrGateId="a b;"), "str"):
        with pytest.raises(ValueError): F.record(bad)


def test_promotion_after_threshold_once():
    assert F.record(ev())[1] == [] and F.record(ev())[1] == []
    _, made = F.record(ev())
    assert len(made) == 1
    p = W.get(made[0])
    assert p["kind"] == "rule_promotion" and p["promotion"]["target"] == "ci_policy" and p["status"] == "open"
    assert F.record(ev())[1] == []                 # 同じルールは再起票しない


def test_old_events_do_not_count():
    F.record(ev()); F.record(ev())
    st = F._load()
    st["events"][0]["ts"] -= 40 * 86400 * 1000
    F._save(st)
    assert F.record(ev())[1] == []


def test_mark_promoted_resets_count_and_decision_events():
    for _ in range(3): F.record(ev())
    assert F.mark_promoted("GATE-2-PII-CHECK") == 3
    assert F.candidates() == []
    p = dict(id="abc", kind="api_change", title="t", event=dict(app="orders"))
    r = F.from_decision(p, dict(outcome="rejected", reason="x", llm=dict(outcome="edited", edits=2), risk="high"))
    assert {e["ruleOrGateId"] for e in r} == {"REVIEW-REJECTED-api_change", "LLM-EDITED-api_change"}
    assert F.summary()["total"] == 5


def test_promotion_has_pr_draft_per_target():
    for _ in range(3): F.record(ev())
    p = W.list_proposals()[0]
    d = p["pr_draft"]
    assert d["draft"] and d["branch"] == "guardrail/gate-2-pii-check" and d["target"] == "ci_policy"
    paths = [f["path"] for f in d["files"]]
    assert "policy/gate_2_pii_check.rego" in paths and "policy/gate_2_pii_check_test.rego" in paths and "docs/guardrails/gate-2-pii-check.md" in paths
    rego = next(f["content"] for f in d["files"] if f["path"].endswith("check.rego"))
    assert "package datamesh.guardrails.gate_2_pii_check" in rego and "\tfalse\n" in rego      # 雛形は何も拒否しない
    assert "pr_draft" in p["suggest_prompt"] or "PR" in p["suggest_prompt"]


def test_pr_draft_other_targets_have_only_doc():
    import pr_draft
    d = pr_draft.build(dict(rule="TEMPLATE-MISSING-OWNER", target="template", count=3, window_days=30, products=["a"], domains=[], examples=["x"]))
    assert [f["path"] for f in d["files"]] == ["docs/guardrails/template-missing-owner.md"] and d["branch"] == "guardrail/template-missing-owner"
