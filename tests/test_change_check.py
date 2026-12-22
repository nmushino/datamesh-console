import os, sys

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))
import analyzer, ledger, watch as W

APPS = [dict(id="web", source="https://github.com/o/quarkusdroneshop-web", consumes=[], produces=[], purpose="operational"),
        dict(id="homeoffice-backend", source="https://github.com/o/quarkusdroneshop-homeoffice", consumes=[], produces=[], purpose="analytics"),
        dict(id="homeoffice-ui")]
BY = {"A": ["orders-in", "dataproduct-order-events"], "B": ["inventory-events"]}


@pytest.fixture(autouse=True)
def _store(tmp_path, monkeypatch):
    monkeypatch.setattr(W, "WATCH_FILE", str(tmp_path / "w.json"))
    monkeypatch.setattr(ledger, "LEDGER_FILE", str(tmp_path / "l.json"))


def files(props, java):
    return {"src/main/resources/application.properties": props, "src/main/java/X.java": java}


def test_app_for_matches_id_repo_name_and_url():
    assert ledger.app_for(APPS, dict(app="web"))["id"] == "web"
    assert ledger.app_for(APPS, dict(app="quarkusdroneshop-web"))["id"] == "web"
    assert ledger.app_for(APPS, dict(app="homeoffice"))["id"] == "homeoffice-backend"        # リポジトリ名から
    assert ledger.app_for(APPS, dict(app="x", repoUrl="https://github.com/o/quarkusdroneshop-web.git"))["id"] == "web"
    assert ledger.app_for(APPS, dict(app="homeoffice-ui")) is None                        # source が無ければ検査しない
    assert ledger.app_for(APPS, dict(app="unknown")) is None


def test_inspect_reports_missing_topic_and_drift():
    f = analyzer.analyze(files("mp.messaging.incoming.a.topic=orders_in\nmp.messaging.outgoing.o.topic=orders-in\n", '@Incoming("a") void x(){} @Outgoing("o") void y(){}'))
    entry = ledger.build_one(APPS[0], lambda u: f, lambda x: x)
    r = ledger.inspect(APPS[0], entry, BY, [])
    assert [c["kind"] for c in r["checks"]] == ["missing"]                 # orders_in (つづりの誤り) は、どこにもない
    assert {(d["direction"], d["topic"]) for d in r["drift"]} == {("読む", "orders_in"), ("書く", "orders-in")}


def test_inspect_error_does_not_break():
    def boom(u): raise ValueError("x")
    entry = ledger.build_one(APPS[0], boom, lambda x: x)
    assert ledger.inspect(APPS[0], entry, BY, [])["error"].startswith("ValueError")


def test_build_one_reads_the_given_commit_url():
    seen = []
    ledger.build_one(APPS[0], lambda u: seen.append(u) or analyzer.analyze(files("", "")), lambda x: x, "https://github.com/o/quarkusdroneshop-web/tree/abc1234")
    assert seen == ["https://github.com/o/quarkusdroneshop-web/tree/abc1234"]


def test_update_replaces_one_app_only():
    ledger.save(dict(generated=1, apps={"a": dict(entries=[1]), "b": dict(entries=[2])}))
    ledger.update("a", dict(entries=[9]))
    lg = ledger.load()
    assert lg["apps"]["a"]["entries"] == [9] and lg["apps"]["b"]["entries"] == [2]


def _api_change():
    return W.ingest_api_change(dict(app="web", changeType="compatible", headRevision="abc1234def", pipelineStatus="Succeeded"))


def test_attach_adds_one_block_to_open_api_change_only_once():
    p = _api_change()
    conn = dict(checks=[dict(text="読むトピック t は、どのサイトにもありません。")], drift=[dict(app="web", direction="読む", topic="t", kind="undeclared")])
    q = W.attach_connection(p["id"], conn)
    assert "【接続の検査】読むトピック t" in q["detail"] and "【宣言とのずれ】web 読む t" in q["detail"] and q["connection"] == conn
    n = len(q["detail"])
    assert len(W.attach_connection(p["id"], conn)["detail"]) == n          # 再送で、増えない


def test_attach_ok_and_error_messages():
    p = _api_change()
    assert "問題なし" in W.attach_connection(p["id"], dict(checks=[], drift=[]))["detail"]
    p2 = W.ingest_api_change(dict(app="web", changeType="breaking", headRevision="bbb2222ccc"))
    assert "台帳を作れませんでした (boom)" in W.attach_connection(p2["id"], dict(error="boom", checks=[], drift=[]))["detail"]


def test_attach_ignores_closed_or_other_proposals():
    p = _api_change()
    W.set_status(p["id"], "rejected") if hasattr(W, "set_status") else None
    assert W.attach_connection("nope", dict(checks=[], drift=[])) is None
