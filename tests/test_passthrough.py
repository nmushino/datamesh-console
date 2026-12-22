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
    assert paths == {"dataproduct-demo-x/schema/demo-x.avsc", "dataproduct-demo-x/flink/demo-x-copy.sql", "dataproduct-demo-x/deploy/topics.yaml",
                     "dataproduct-demo-x/kustomization.yaml", "dataproduct-demo-x/deploy/jobs.yaml", "dataproduct-demo-x/deploy/argocd/application-bsite.yaml",
                     "sites/bsite/demo-x/kustomization.yaml"}
    sql = next(f["content"] for f in pt["files"] if f["path"].endswith(".sql"))
    assert "'topic' = 'component_stock_current'" in sql and "'topic' = 'dataproduct-demo-x'" in sql
    assert "'value.avro-confluent.subject' = 'demo-x-value'" in sql and "SET 'pipeline.name' = 'demo-x/copy';" in sql
    assert "'scan.startup.mode' = 'group-offsets'" in sql and "${KAFKA_BOOTSTRAP_URLS}" in sql
    app = next(f["content"] for f in pt["files"] if "application-bsite" in f["path"])
    assert "name: dp-bsite-demo-x" in app and "path: sites/bsite/demo-x" in app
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
    assert pt["supported"] and "dataproduct-demo-x/flink/demo-x-copy.sql" in pt["files"]
    assert "latest_text" not in p["review"]["schema"]                           # 提案には、スキーマの全文を残さない
    paths = {f["path"] for f in p["pr_draft"]["files"]}
    assert "onboarding/demo-x/data-product.yaml" in paths and "dataproduct-demo-x/deploy/jobs.yaml" in paths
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
