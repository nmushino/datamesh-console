import os, sys, tempfile

sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))
d = tempfile.mkdtemp()
os.environ["WATCH_FILE"] = d + "/w.json"
import pytest
import watch as W
import onboarding as O
W.WATCH_FILE = d + "/w.json"
DOMAINS = {"sales", "inventory"}


@pytest.fixture(autouse=True)
def clean():
    if os.path.exists(W.WATCH_FILE): os.remove(W.WATCH_FILE)


def req(**k):
    return dict(dict(name="orders-fulfillment", domain="sales", owner="group:order-team", visibility="internal-restricted", purpose="出荷確定イベントの公開",
                     site="A", source_topic="orders-in", contains_pii="no"), **k)


def test_validation_rejects_bad_input():
    for bad in (req(name="Bad_Name"), req(domain="nope"), req(owner="a b"), req(visibility="public"), req(purpose=""), req(site="Z"),
                req(source_topic="bad topic"), req(output_topic="orders-x"), req(compatibility_mode="NONE"), req(contains_pii="maybe"), "x"):
        with pytest.raises(ValueError): O.clean_request(bad, DOMAINS)
    r = O.clean_request(req(), DOMAINS)
    assert r["output_topic"] == "dataproduct-orders-fulfillment" and r["compatibility_mode"] == "BACKWARD"


def _seed(topics=None, schemas=None):
    st = W._load(); st["snapshot"] = {"kafka": {"A": topics} if topics is not None else {}, "registry": {"A": schemas} if schemas is not None else {}}; W._save(st)


def test_checks_and_risk():
    _seed(["orders-in"], {"orders-in-value": "1"})
    p = O.ingest(req(), DOMAINS, set(), set())
    c = p["review"]["auto_checks"]
    assert c["topic_found"] is True and c["schema_found"] is True and c["name_free"] and p["review"]["risk"] == "low"
    # 既存の利用者がいる / PII 不明 / Topic が無い / 名前衝突 は high、スナップショット無しは medium
    assert O.ingest(req(name="a-1", existing_consumers=[{"name": "counter"}]), DOMAINS, set(), set())["review"]["risk"] == "high"
    assert O.ingest(req(name="a-2", contains_pii="unknown"), DOMAINS, set(), set())["review"]["risk"] == "high"
    assert O.ingest(req(name="a-3", source_topic="missing"), DOMAINS, set(), set())["review"]["auto_checks"]["topic_found"] is False
    assert O.ingest(req(name="a-4"), DOMAINS, {"a-4"}, set())["review"]["risk"] == "high"
    _seed()
    assert O.ingest(req(name="a-5"), DOMAINS, set(), set())["review"]["risk"] == "medium"


def test_draft_files_and_no_invented_values():
    _seed(["orders-in"], {})
    p = O.ingest(req(existing_consumers=[{"name": "counter", "usage": "注文の表示"}]), DOMAINS, set(), set())
    d = p["pr_draft"]
    paths = [f["path"] for f in d["files"]]
    assert d["draft"] and d["branch"] == "dataproduct/orders-fulfillment"
    assert "dataproducts/orders-fulfillment/data-product.yaml" in paths and "dataproducts/orders-fulfillment/README.md" in paths and any("/mappings/" in x for x in paths)
    y = next(f["content"] for f in d["files"] if f["path"].endswith("data-product.yaml"))
    assert "freshness_seconds: null" in y and "contains_pii: no" in y and '"counter"' in y      # SLA は決めていない
    m = next(f["content"] for f in d["files"] if "/mappings/" in f["path"])
    assert "rules: []" in m


def test_resubmit_updates_open_and_reopens_rejected():
    _seed(["orders-in"], {})
    p1 = O.ingest(req(), DOMAINS, set(), set())
    p2 = O.ingest(req(purpose="更新した目的"), DOMAINS, set(), set())
    assert p1["id"] == p2["id"] and p2["event"]["purpose"] == "更新した目的" and len(W.list_proposals()) == 1
    W.set_status(p1["id"], "rejected", note="x")
    p3 = O.ingest(req(purpose="直して出し直し"), DOMAINS, set(), set())
    assert p3["id"] == p1["id"] and p3["status"] == "open" and p3["event"]["purpose"] == "直して出し直し"


def _fake_fetch(rule="BACKWARD", incompatible=False):
    import json, schema_compat
    v1 = json.dumps(dict(type="record", name="O", fields=[dict(name="id", type="string")]))
    v2 = json.dumps(dict(type="record", name="O", fields=[dict(name="id", type="string"), dict(name="email", type="string")] if incompatible else [dict(name="id", type="string")]))
    return lambda registry, aid, get=None: dict(artifact=aid, group="default", versions=2, rule=rule, rule_scope="global", latest=v2, previous=v1, error="")


def test_schema_and_consumers_in_review(monkeypatch):
    import schema_compat
    _seed(["orders-in"], {"orders-in-value": "1"})
    monkeypatch.setattr(schema_compat, "fetch", _fake_fetch())
    p = O.ingest(req(), DOMAINS, set(), set(), "http://reg", [])
    assert p["review"]["schema"]["check"]["compatible"] is True and p["review"]["auto_checks"]["compat_rule_matches"] is True and p["review"]["risk"] == "low"
    # 検出した既存の利用者がいると high。Registry のルールが依頼と違っても high
    p = O.ingest(req(name="b-1"), DOMAINS, set(), set(), "http://reg", ["Sales Trends", "counter"])
    assert p["review"]["risk"] == "high" and p["review"]["affected_consumers"] == ["Sales Trends", "counter"]
    assert "Sales Trends" in next(f["content"] for f in p["pr_draft"]["files"] if f["path"].endswith("README.md"))
    monkeypatch.setattr(schema_compat, "fetch", _fake_fetch(rule="FULL"))
    assert O.ingest(req(name="b-2"), DOMAINS, set(), set(), "http://reg", [])["review"]["auto_checks"]["compat_rule_matches"] is False
    monkeypatch.setattr(schema_compat, "fetch", _fake_fetch(incompatible=True))
    p = O.ingest(req(name="b-3"), DOMAINS, set(), set(), "http://reg", [])
    assert p["review"]["schema"]["check"]["compatible"] is False and p["review"]["risk"] == "high"
    assert [f["name"] for f in p["review"]["schema"]["fields"]] == ["id", "email"] and p["review"]["schema"]["fields"][1]["pii_suspect"]


def test_registry_unreachable_is_unconfirmed_not_failure(monkeypatch):
    import schema_compat
    _seed(["orders-in"], None)
    monkeypatch.setattr(schema_compat, "fetch", lambda r, a, get=None: dict(artifact=a, group="", versions=0, rule=None, rule_scope="", latest=None, previous=None, error="Registry を読めませんでした: down"))
    p = O.ingest(req(), DOMAINS, set(), set(), "http://reg", [])
    assert p["review"]["auto_checks"]["schema_found"] is False and "読めませんでした" in p["review"]["schema"]["error"]


def test_schema_changed_proposal_gets_compat_review(monkeypatch):
    import schema_compat
    st = W._load()
    W._add(st, "schema_changed", "A", "orders-in-value@2", "スキーマが更新されました", "d")
    W._add(st, "schema_changed", "B", "x@1", "他サイト", "d")
    W._save(st)
    monkeypatch.setattr(schema_compat, "fetch", _fake_fetch(incompatible=True))
    W.enrich_schema_changes(lambda s: "http://reg" if s == "A" else "")
    ps = {p["site"]: p for p in W.list_proposals()}
    assert ps["A"]["review"]["schema"]["check"]["compatible"] is False and "review" not in ps["B"]
    monkeypatch.setattr(schema_compat, "fetch", lambda *a, **k: (_ for _ in ()).throw(AssertionError("再取得しない")))
    W.enrich_schema_changes(lambda s: "http://reg" if s == "A" else "")      # 付いた A は再取得しない (B は Registry が無いので、何もしない)


def test_rate_limiter():
    rl = O.RateLimiter(per_key=2, total=3, window=60)
    assert rl.allow("a", 0) and rl.allow("a", 1)
    assert not rl.allow("a", 2)                 # 同じ相手は 2 回まで
    assert rl.allow("b", 3)
    assert not rl.allow("c", 4)                 # 全体は 3 回まで
    assert rl.allow("a", 100)                   # 窓が過ぎれば戻る


def test_open_cap(monkeypatch):
    st = dict(proposals=[dict(kind="topic_onboarding", status="open", key="x%d" % i) for i in range(O.MAX_OPEN)])
    monkeypatch.setattr(W, "_load", lambda: st)
    with pytest.raises(ValueError):
        O.ingest(dict(name="new-one", domain="sales", owner="group:t", purpose="p", visibility="internal", site="A", source_topic="orders-in"), {"sales"}, set(), set())


def test_schema_lookup_treats_underscore_and_hyphen_alike(monkeypatch):
    import schema_compat
    ok = _fake_fetch()
    tried = []
    def f(registry, aid, get=None):
        tried.append(aid)
        return ok(registry, aid) if aid == "component-stock-current-value" else dict(artifact=aid, error="Registry に %s がありません" % aid, unreachable=False)
    monkeypatch.setattr(schema_compat, "fetch", f)
    info = O.schema_info(O.clean_request(req(source_topic="component_stock_current"), DOMAINS), "http://r")
    assert info["artifact"] == "component-stock-current-value" and not info["error"]


def test_unreachable_registry_is_unknown_not_missing(monkeypatch):
    import schema_compat
    monkeypatch.setattr(schema_compat, "fetch", lambda registry, aid, get=None: dict(artifact=aid, error="Registry を読めませんでした: x", unreachable=True))
    r = O.clean_request(req(), DOMAINS)
    info = O.schema_info(r, "http://r")
    assert info["unreachable"] is True
    assert O.auto_checks(r, dict(snapshot={}), set(), set(), info)["schema_found"] is None
