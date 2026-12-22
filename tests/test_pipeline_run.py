import json, os, sys, tempfile

sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))
d = tempfile.mkdtemp()
os.environ["WATCH_FILE"] = d + "/w.json"
import pytest
import watch as W
import onboarding as O
import pipeline_run as P
W.WATCH_FILE = d + "/w.json"
DOMAINS = {"sales"}
SHA = "a" * 40


@pytest.fixture(autouse=True)
def clean(monkeypatch):
    if os.path.exists(W.WATCH_FILE): os.remove(W.WATCH_FILE)
    monkeypatch.setattr(P, "enabled", lambda: True)


def req(**k):
    return dict(dict(name="demo-x", domain="sales", owner="group:t", visibility="internal", purpose="p", site="B", source_topic="orders-in", contains_pii="no"), **k)


class FakeK8s:
    def __init__(self): self.calls, self.run = [], None
    def __call__(self, method, path, body=None):
        self.calls.append((method, path))
        if method == "POST": return 201, {"metadata": {"name": "dpo-demo-x-abcde"}}
        if method == "GET": return (200, self.run) if self.run else (404, {})
        return 200, {}


def make(monkeypatch):
    k = FakeK8s(); monkeypatch.setattr(P, "_api", k)
    return O.ingest(req(), DOMAINS, set(), set()), k


def run_doc(ok=True, status="True", commit=SHA):
    rep = {"ok": ok, "summary": "エラー 0・警告 1・OK 5", "checks": [{"id": "scope", "level": "ok", "label": "範囲", "detail": ""}]}
    return {"status": {"conditions": [{"type": "Succeeded", "status": status, "message": "boom"}], "results": [{"name": "commit", "value": commit}, {"name": "report", "value": json.dumps(rep)}]}}


def test_build_run_uses_validated_values_only():
    r = O.clean_request(req(), DOMAINS)
    run = P.build_run(r, SHA, "http://reg", "pid1")
    ps = {x["name"]: x["value"] for x in run["spec"]["params"]}
    assert ps["BRANCH"] == "dataproduct/demo-x" and ps["SITE"] == "B" and ps["SOURCE_TOPIC"] == "orders-in" and ps["REGISTRY_URL"] == "http://reg"
    assert run["metadata"]["labels"]["datamesh-console/proposal"] == "pid1" and run["spec"]["workspaces"][0]["volumeClaimTemplate"]


def test_start_validates_and_limits(monkeypatch):
    p, k = make(monkeypatch)
    for bad in ("", "zz", "A" * 40, SHA[:-1]):
        with pytest.raises(ValueError): P.start(p["id"], bad)
    with pytest.raises(ValueError): P.start("nonexistent", SHA)
    pl = P.start(p["id"], SHA)
    assert pl["status"] == "running" and pl["run"] == "dpo-demo-x-abcde"
    with pytest.raises(ValueError, match="実行中"): P.start(p["id"], SHA)          # 二重に起動しない
    W.set_status(p["id"], "rejected")
    with pytest.raises(ValueError, match="処理済み"): P.start(p["id"], SHA)


def test_run_count_limit(monkeypatch):
    p, k = make(monkeypatch)
    for _ in range(P.MAX_RUNS):
        P.start(p["id"], SHA)
        st = W._load(); st["proposals"][0]["pipeline"]["status"] = "done"; W._save(st)
    with pytest.raises(ValueError, match="上限"): P.start(p["id"], SHA)


def test_refresh_imports_result_and_deletes_run(monkeypatch):
    p, k = make(monkeypatch); P.start(p["id"], SHA)
    k.run = {"status": {"conditions": [{"type": "Succeeded", "status": "Unknown"}]}}
    assert P.refresh() == 0                                   # まだ終わっていない
    k.run = run_doc(ok=True)
    assert P.refresh() == 1
    pl = W.get(p["id"])["pipeline"]
    assert pl["status"] == "done" and pl["ok"] is True and pl["commit_matches"] is True and pl["report"]["checks"][0]["id"] == "scope"
    assert ("DELETE", P._runs_path("dpo-demo-x-abcde")) in k.calls      # 成功した実行は、PVC を残さない
    assert P.refresh() == 0


def test_refresh_flags_commit_mismatch_failure_and_garbage(monkeypatch):
    p, k = make(monkeypatch); P.start(p["id"], SHA)
    k.run = run_doc(commit="b" * 40); P.refresh()
    assert W.get(p["id"])["pipeline"]["commit_matches"] is False
    st = W._load(); st["proposals"][0]["pipeline"]["status"] = "running"; W._save(st)
    k.run = run_doc(status="False"); P.refresh()
    assert W.get(p["id"])["pipeline"]["status"] == "error" and "boom" in W.get(p["id"])["pipeline"]["message"]
    st = W._load(); st["proposals"][0]["pipeline"]["status"] = "running"; W._save(st)
    k.run = {"status": {"conditions": [{"type": "Succeeded", "status": "True"}], "results": [{"name": "report", "value": "not json"}]}}; P.refresh()
    assert W.get(p["id"])["pipeline"]["status"] == "error"


def test_changed_request_makes_previous_result_stale(monkeypatch):
    p, k = make(monkeypatch); P.start(p["id"], SHA)
    O.ingest(req(), DOMAINS, set(), set())
    assert W.get(p["id"])["pipeline"]["status"] == "running"      # 同じ内容なら、そのまま
    O.ingest(req(purpose="変えた"), DOMAINS, set(), set())
    pl = W.get(p["id"])["pipeline"]
    assert pl["status"] == "stale" and pl["runs"] == 1             # 内容が変わったら、古い。回数は引き継ぐ


def test_missing_run_becomes_error(monkeypatch):
    p, k = make(monkeypatch); P.start(p["id"], SHA)
    assert P.refresh() == 1 and W.get(p["id"])["pipeline"]["status"] == "error"


def test_failed_run_is_kept_for_logs_until_next_start(monkeypatch):
    p, k = make(monkeypatch); P.start(p["id"], SHA)
    k.run = run_doc(status="False"); P.refresh()
    assert W.get(p["id"])["pipeline"]["status"] == "error"
    assert ("DELETE", P._runs_path("dpo-demo-x-abcde")) not in k.calls   # 失敗は、残す (ログを見る)
    P.start(p["id"], SHA)
    assert ("DELETE", P._runs_path("dpo-demo-x-abcde")) in k.calls       # 次の起動で、前の失敗を片付ける
