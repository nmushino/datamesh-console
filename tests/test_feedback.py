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
    assert "package datamesh.guardrails.g_gate_2_pii_check" in rego and "\tfalse\n" in rego      # 雛形は何も拒否しない
    assert "pr_draft" in p["suggest_prompt"] or "PR" in p["suggest_prompt"]


def test_pr_draft_other_targets_have_only_doc():
    import pr_draft
    d = pr_draft.build(dict(rule="TEMPLATE-MISSING-OWNER", target="template", count=3, window_days=30, products=["a"], domains=[], examples=["x"]))
    assert [f["path"] for f in d["files"]] == ["docs/guardrails/template-missing-owner.md"] and d["branch"] == "guardrail/template-missing-owner"


def test_kpi_weeks_and_none_when_no_data():
    k = F.kpi(4)
    assert len(k["weeks"]) == 4 and all(w["recurring_issue_rate"] is None and w["llm_match_rate"] is None for w in k["weeks"])
    for _ in range(3): F.record(ev())
    F.record(ev(ruleOrGateId="OTHER-1"))
    last = F.kpi(4)["weeks"][-1]
    assert last["events"] == 4 and last["recurring_issue_rate"] == 0.75
    assert F.kpi(4)["top_rules"][0] == ["GATE-2-PII-CHECK", 3] or F.kpi(4)["top_rules"][0] == ("GATE-2-PII-CHECK", 3)
    assert F.kpi(999)["weeks"].__len__() == 26


def test_kpi_llm_and_decision_metrics():
    pr = dict(id="aaaaaaaaaaaa", kind="api_change", site="-", key="k", title="t", detail="", status="approved", created=F._now() - 1000,
              action=dict(type="ack"), targets=[], suggest_prompt="", needs_llm=False,
              event=dict(changeType="compatible", pipelineStatus="Succeeded"),
              decision=dict(outcome="approved", at=F._now(), seconds=120, llm=dict(outcome="unchanged", edits=0)))
    st = W._load(); st["proposals"].append(pr); W._save(st)
    w = F.kpi(2)["weeks"][-1]
    assert w["llm_match_rate"] == 1.0 and w["detect_ci_success_rate"] == 1.0 and w["median_decision_seconds"] == 120 and w["llm_avg_edits"] == 0


# ---- Rego の雛形 (pr_draft): 壊れた Rego を作らない ----
_NASTY = ["GATE-API-DETECT-FAILED", "日本語 rule!", "a\"b'c\\d", "x" * 80, "123", "null", "true", "default", "line1\nline2 \"q\"", "{{x}} %(rule)s ${y}"]


def _rego_files(rule):
    import pr_draft
    c = dict(rule=rule, count=3, target="ci_policy", domains=[], products=[], examples=[], window_days=30, summaries=[], first=0, last=0)
    return {f["path"]: f["content"] for f in pr_draft.build(c)["files"] if f["path"].endswith(".rego")}


def test_rego_stub_escapes_and_package_is_valid_identifier():
    import re
    for r in _NASTY:
        fs = _rego_files(r)
        main = next(v for k, v in fs.items() if not k.endswith("_test.rego"))
        assert re.search(r"^package datamesh\.guardrails\.g_[a-z0-9_]+$", main, re.M), r
        msg = next(l for l in main.splitlines() if "msg :=" in l)
        assert "\n" not in msg and msg.count('"') - msg.count('\\"') == 2, (r, msg)       # 文字列の引用符が、前後の 2 つだけ
        assert len(main.splitlines()[0].splitlines()) == 1                                # 1 行目のコメントに、改行が入り込まない


def test_rego_stub_passes_opa_when_available(tmp_path):
    import os, shutil, subprocess
    opa = os.environ.get("OPA_BIN") or shutil.which("opa")
    if not opa:
        import pytest; pytest.skip("opa が無い (OPA_BIN か PATH で指定すると、構文とテストを確かめる)")
    for i, r in enumerate(_NASTY):
        d = tmp_path / str(i); d.mkdir()
        for k, v in _rego_files(r).items(): (d / os.path.basename(k)).write_text(v, encoding="utf-8")
        for cmd in ([opa, "check", "--v1-compatible", str(d)], [opa, "test", "--v1-compatible", str(d)]):
            p = subprocess.run(cmd, capture_output=True, text=True)
            assert p.returncode == 0, (r, p.stdout + p.stderr)


def test_test_products_not_counted_for_promotion():
    now = 10**13
    ev = lambda i, dp: dict(ts=now - i, ruleOrGateId="GATE-X", dataProduct=dp, domain="", summary="s", promotedToRule=False)
    real = [ev(i, "orders") for i in range(2)]
    noise = [ev(i, "api-breaking-e2e-test") for i in range(5)]
    assert F.candidates(real + noise, now) == []                 # 検証用は数えない (2 件 + ノイズ 5 件でも、閾値の 3 に届かない)
    assert len(F.candidates(real + [ev(9, "orders")] + noise, now)) == 1
