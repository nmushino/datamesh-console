import json, os, sys, tempfile

sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))
d = tempfile.mkdtemp()
os.environ["WATCH_FILE"] = d + "/w.json"
import pytest
import watch as W
import onboarding as O
import passthrough as P
import schema_compat
W.WATCH_FILE = d + "/w.json"
DOMAINS = {"sales"}

SCHEMA = json.dumps({"type": "record", "name": "Stock", "namespace": "io.x", "fields": [
    {"name": "skuId", "type": "string"},
    {"name": "qty", "type": ["null", "long"], "default": None},
    {"name": "price", "type": {"type": "bytes", "logicalType": "decimal", "precision": 10, "scale": 2}},
    {"name": "at", "type": {"type": "long", "logicalType": "timestamp-millis"}},
    {"name": "status", "type": {"type": "enum", "name": "St", "symbols": ["A", "B"]}},
    {"name": "tags", "type": {"type": "array", "items": "string"}},
    {"name": "attrs", "type": {"type": "map", "values": "int"}},
    {"name": "inner", "type": {"type": "record", "name": "Inner", "fields": [{"name": "a", "type": "string"}, {"name": "again", "type": "St"}]}},
    {"name": "timestamp", "type": "string"},
]})


def req(**k):
    return O.clean_request(dict(dict(name="demo-x", domain="sales", owner="group:t", visibility="internal", purpose="p", site="B",
                                     source_topic="component_stock_current", contains_pii="no"), **k), DOMAINS)


def test_avro_to_flink_columns():
    cols = dict(P.columns(SCHEMA))
    assert cols["skuId"] == "STRING" and cols["qty"] == "BIGINT" and cols["price"] == "DECIMAL(10, 2)" and cols["at"] == "TIMESTAMP(3)"
    assert cols["status"] == "STRING" and cols["tags"] == "ARRAY<STRING>" and cols["attrs"] == "MAP<STRING, INT>"
    assert cols["inner"] == "ROW<a STRING, again STRING>"          # 名前つきの型の参照も、解決する
    assert "`timestamp`" in cols                                    # 予約語は、バッククォートで囲む


@pytest.mark.parametrize("bad", [
    '{"type":"record","name":"R","fields":[{"name":"x","type":["string","int"]}]}',            # 複数の型の union
    '{"type":"record","name":"R","fields":[{"name":"x","type":{"type":"fixed","name":"F","size":4}}]}',
    '{"type":"record","name":"R","fields":[{"name":"x","type":{"type":"long","logicalType":"local-timestamp-millis"}}]}',
    '{"type":"record","name":"R","fields":[{"name":"bad-name","type":"string"}]}',              # 列名にできない
    '{"type":"string"}', '{"type":"record","name":"R","fields":[]}', 'not json'])
def test_unsupported_schemas_are_refused_not_guessed(bad):
    with pytest.raises(P.Unsupported): P.columns(bad)


def test_build_generates_deployable_files_for_site():
    pt = P.build(req(), SCHEMA, "avro-confluent")
    assert pt["supported"] and pt["columns"] == 9
    paths = {f["path"] for f in pt["files"]}
    assert paths == {"dataproduct/dataproduct-demo-x/schema/demo-x.avsc", "dataproduct/dataproduct-demo-x/flink/demo-x-copy.sql", "dataproduct/dataproduct-demo-x/deploy/topics.yaml",
                     "dataproduct/dataproduct-demo-x/kustomization.yaml", "dataproduct/dataproduct-demo-x/deploy/jobs.yaml", "dataproduct/dataproduct-demo-x/deploy/argocd/application-bsite.yaml",
                     "sites/bsite/demo-x/kustomization.yaml"}
    sql = next(f["content"] for f in pt["files"] if f["path"].endswith(".sql"))
    assert "'topic' = 'component_stock_current'" in sql and "'topic' = 'dataproduct-demo-x'" in sql
    assert "'value.avro-confluent.subject' = 'demo-x-value'" in sql and "SET 'pipeline.name' = 'demo-x/copy';" in sql
    assert "'scan.startup.mode' = 'group-offsets'" in sql and "${KAFKA_BOOTSTRAP_URLS}" in sql
    app = next(f["content"] for f in pt["files"] if "application-bsite" in f["path"])
    assert "name: datamesh-demo-x" in app and "path: sites/bsite/demo-x" in app
    topics = next(f["content"] for f in pt["files"] if f["path"].endswith("topics.yaml"))
    assert "name: dataproduct-demo-x" in topics and "strimzi.io/cluster: shop-cluster" in topics


def test_build_is_deterministic():
    assert P.build(req(), SCHEMA, "avro-confluent") == P.build(req(), SCHEMA, "avro-confluent")


def test_build_refuses_json_topics_and_bad_schema():
    pt = P.build(req(source_topic="orders-in"), SCHEMA, "unknown")
    assert not pt["supported"] and "JSON" in pt["reason"] and pt["files"] == []
    assert not P.build(req(), '{"type":"string"}', "avro-confluent")["supported"]
    assert not P.build(req(), "", "avro-confluent")["supported"]


def test_ingest_adds_generated_files_and_summary_without_schema_text(monkeypatch):
    if os.path.exists(W.WATCH_FILE): os.remove(W.WATCH_FILE)
    def fake(registry, aid, get=None):
        if aid != "component_stock_current-value": return dict(artifact=aid, error="なし", unreachable=False)
        return dict(artifact=aid, group="default", versions=1, rule="BACKWARD", rule_scope="global", latest=SCHEMA, previous=None, error="")
    monkeypatch.setattr(schema_compat, "fetch", fake)
    p = O.ingest(dict(name="demo-x", domain="sales", owner="group:t", visibility="internal", purpose="p", site="B", source_topic="component_stock_current", contains_pii="no"),
                 DOMAINS, set(), set(), "http://r")
    pt = p["review"]["pass_through"]
    assert pt["supported"] and "dataproduct/dataproduct-demo-x/flink/demo-x-copy.sql" in pt["files"]
    assert "latest_text" not in p["review"]["schema"]                           # 提案には、スキーマの全文を残さない
    paths = {f["path"] for f in p["pr_draft"]["files"]}
    assert "onboarding/demo-x/data-product.yaml" in paths and "dataproduct/dataproduct-demo-x/deploy/jobs.yaml" in paths
    readme = next(f["content"] for f in p["pr_draft"]["files"] if f["path"].endswith("README.md"))
    assert "生成した (9 列" in readme


def test_ingest_without_registry_makes_definition_only(monkeypatch):
    if os.path.exists(W.WATCH_FILE): os.remove(W.WATCH_FILE)
    p = O.ingest(dict(name="demo-y", domain="sales", owner="group:t", visibility="internal", purpose="p", site="B", source_topic="orders-in", contains_pii="no"), DOMAINS, set(), set(), "")
    assert p["review"]["pass_through"]["supported"] is False
    assert all(f["path"].startswith("onboarding/demo-y/") for f in p["pr_draft"]["files"])


def test_vendored_gen_deploy_matches_dataproducts_repo_when_available():
    src = os.path.join(os.path.dirname(os.path.dirname(__file__)), "..", "datamesh-dataproducts", "release", "gen_deploy.py")
    if not os.path.exists(src): pytest.skip("datamesh-dataproducts が、隣にありません")
    mine = open(os.path.join(os.path.dirname(os.path.dirname(__file__)), "gen_deploy.py")).read().split('"""', 1)[1]
    theirs = open(src).read().split('"""', 1)[1]
    assert mine == theirs, "gen_deploy.py が、元 (datamesh-dataproducts/release/gen_deploy.py) とずれています。複製し直してください"


# ---------------- 段階 2-2: 承認の条件・記録・サイト側の API ----------------
def _proposal(monkeypatch, name="demo-x", site="B", pii_names=(), pipeline=None, supported=True):
    if os.path.exists(W.WATCH_FILE): os.remove(W.WATCH_FILE)
    sch = {"fields": [dict(name=n, type="string", pii_suspect=True) for n in pii_names] + [dict(name="id", type="string", pii_suspect=False)]}
    monkeypatch.setattr(O, "schema_info", lambda r, u: dict(artifact="a", versions=1, fields=sch["fields"], format_hint="avro-confluent", latest_text=SCHEMA, rule="BACKWARD", error="", unreachable=False, rule_scope="global", group="default", previous=None, compat=None))
    p = O.ingest(dict(name=name, domain="sales", owner="group:t", visibility="internal", purpose="p", site=site, source_topic="component_stock_current", contains_pii="no"), DOMAINS, set(), set(), "http://r")
    if pipeline is not False:
        pl = pipeline or dict(status="done", ok=True, commit="a" * 40, commit_matches=True)
        with W._LOCK:
            st = W._load(); next(x for x in st["proposals"] if x["id"] == p["id"])["pipeline"] = pl; W._save(st)
    return W.get(p["id"])


def test_approval_requires_pii_decision(monkeypatch):
    p = _proposal(monkeypatch)
    for body in ({}, {"pii": ""}, {"pii": "unknown"}, {"pii": True}):
        with pytest.raises(ValueError, match="PII"): O.approval_gate(p, body)
    a = O.approval_gate(p, {"pii": "no"})
    assert a["deployable"] and a["commit"] == "a" * 40 and a["branch"] == "dataproduct/demo-x" and a["site"] == "B"


@pytest.mark.parametrize("pl,msg", [(None, "まだ動いていません"), (dict(status="running"), "実行中"), (dict(status="stale"), "古く"), (dict(status="error"), "失敗"),
                                    (dict(status="done", ok=False, commit="a" * 40), "止める項目"), (dict(status="done", ok=True, commit="a" * 40, commit_matches=False), "違います")])
def test_approval_needs_passing_pipeline_and_matching_commit(monkeypatch, pl, msg):
    p = _proposal(monkeypatch, pipeline=pl if pl else False)
    with pytest.raises(ValueError, match=msg): O.approval_gate(p, {"pii": "no"})


def test_pii_yes_blocks_pass_through_approval(monkeypatch):
    p = _proposal(monkeypatch)
    with pytest.raises(ValueError, match="個人情報を含む"): O.approval_gate(p, {"pii": "yes"})


def test_pii_yes_without_generated_files_is_recorded_not_deployable(monkeypatch):
    p = _proposal(monkeypatch, supported=False)
    p["review"]["pass_through"]["supported"] = False
    a = O.approval_gate(p, {"pii": "yes"})
    assert a["deployable"] is False


def test_pii_like_fields_need_a_reason(monkeypatch):
    p = _proposal(monkeypatch, pii_names=("email",))
    with pytest.raises(ValueError, match="email"): O.approval_gate(p, {"pii": "no"})
    with pytest.raises(ValueError, match="理由"): O.approval_gate(p, {"pii": "no", "pii_reason": "ok"})
    assert O.approval_gate(p, {"pii": "no", "pii_reason": "メールではなく、部品の識別子"})["pii_reason"].startswith("メール")


def test_approved_list_per_site_and_release_report(monkeypatch):
    p = _proposal(monkeypatch)
    assert O.approved_for_site("B") == []                       # 未承認は、出さない
    W.set_status(p["id"], "approved", decision=dict(by="someone"))
    O.record_approval(p["id"], O.approval_gate(W.get(p["id"]), {"pii": "no"}))
    lst = O.approved_for_site("B")
    assert [x["name"] for x in lst] == ["demo-x"] and lst[0]["commit"] == "a" * 40
    assert "by" not in json.dumps(lst) and O.approved_for_site("A") == []        # 他のサイトには出さない・承認者の名前は出さない
    with pytest.raises(ValueError): O.record_release(p["id"], "weird")
    O.record_release(p["id"], "synced", "ok")
    assert O.approved_for_site("B") == []                       # 報告のあった依頼は、一覧から外れる
    assert W.get(p["id"])["release"]["status"] == "synced"


def test_release_report_rejected_for_unapproved(monkeypatch):
    p = _proposal(monkeypatch)
    with pytest.raises(ValueError): O.record_release(p["id"], "synced")


def test_merged_report_requires_synced_release(monkeypatch):
    p = _proposal(monkeypatch)
    W.set_status(p["id"], "approved", decision=dict(by="x"))
    O.record_approval(p["id"], O.approval_gate(W.get(p["id"]), {"pii": "no"}))
    with pytest.raises(ValueError, match="Sync 済み"): O.record_release(p["id"], "merged")        # Sync 前は、不可
    O.record_release(p["id"], "synced", "ok")
    with pytest.raises(ValueError, match="すでに報告"): O.record_release(p["id"], "failed")        # 報告の上書きは、不可
    r = O.record_release(p["id"], "merged", "main に取り込まれました")
    assert r["status"] == "merged" and r["merged_at"] and r["at"]
    assert O.record_release(p["id"], "merged")["status"] == "merged"                              # 重複の報告は、そのまま


def test_retry_release_only_for_blocked_or_failed(monkeypatch):
    p = _proposal(monkeypatch)
    W.set_status(p["id"], "approved", decision=dict(by="x"))
    O.record_approval(p["id"], O.approval_gate(W.get(p["id"]), {"pii": "no"}))
    with pytest.raises(ValueError): O.retry_release(p["id"])                 # 報告が無い
    O.record_release(p["id"], "blocked", "検査で止めた")
    assert O.approved_for_site("B") == []
    O.retry_release(p["id"])
    assert [x["name"] for x in O.approved_for_site("B")] == ["demo-x"]       # 承認済みの一覧に戻る
    assert W.get(p["id"])["release_history"][0]["status"] == "blocked"
    O.record_release(p["id"], "synced", "ok")
    with pytest.raises(ValueError): O.retry_release(p["id"])                 # Sync 済みは、やり直せない


def test_close_release_only_for_synced_waiting_merge(monkeypatch):
    p = _proposal(monkeypatch)
    W.set_status(p["id"], "approved", decision=dict(by="x"))
    O.record_approval(p["id"], O.approval_gate(W.get(p["id"]), {"pii": "no"}))
    with pytest.raises(ValueError): O.close_release(p["id"])                   # 報告が無い
    O.record_release(p["id"], "synced", "ok")
    r = O.close_release(p["id"], "  検証用のため  Application を削除した ")
    assert r["status"] == "closed" and r["close_note"] == "検証用のため Application を削除した"
    assert W.get(p["id"])["approval"]["commit"]                                # 承認の記録は、残る
    with pytest.raises(ValueError): O.close_release(p["id"])                   # 二重には、閉じられない
