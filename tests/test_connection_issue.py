import os, sys

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))
import ledger, watch as W

WARN = dict(kind="missing", level="warn", direction="読む", topic="orders_in", site="A", channel="a", text="読むトピック orders_in は、どのサイトにもありません。")


@pytest.fixture(autouse=True)
def _store(tmp_path, monkeypatch):
    monkeypatch.setattr(W, "WATCH_FILE", str(tmp_path / "w.json"))
    monkeypatch.setattr(ledger, "LEDGER_FILE", str(tmp_path / "l.json"))


def issues(status=None):
    return [p for p in W.list_proposals(status) if p["kind"] == "connection_issue"]


def test_warn_makes_one_proposal_and_info_does_not():
    W.sync_connection_issues("web", [WARN, dict(WARN, level="info", topic="x"), dict(WARN, kind="use_dataproduct", topic="y")])
    W.sync_connection_issues("web", [WARN])                                    # 同じものは、1 件
    ps = issues()
    assert len(ps) == 1 and "orders_in" in ps[0]["title"] and "web" in ps[0]["title"] and "つづり" in ps[0]["detail"]


def test_resolved_when_fixed_and_reopened_when_it_comes_back():
    W.sync_connection_issues("web", [WARN])
    W.sync_connection_issues("web", [])
    assert [p["status"] for p in issues()] == ["resolved"]
    W.sync_connection_issues("web", [WARN])
    assert [p["status"] for p in issues()] == ["open"]


def test_rejected_means_intended_and_is_not_proposed_again():
    W.sync_connection_issues("web", [WARN])
    pid = issues()[0]["id"]
    W.set_status(pid, "rejected", note="意図したもの")
    W.sync_connection_issues("web", [WARN])
    assert [p["status"] for p in issues()] == ["rejected"]                    # 再提案しない
    W.sync_connection_issues("web", [])                                      # 直ったら解消。あとで再発したら、また提案にする
    assert [p["status"] for p in issues()] == ["resolved"]
    W.sync_connection_issues("web", [WARN])
    assert [p["status"] for p in issues()] == ["open"]


def test_other_apps_and_unchecked_kinds_are_untouched():
    W.sync_connection_issues("web", [WARN])
    W.sync_connection_issues("counter", [dict(WARN, topic="t2")])
    W.sync_connection_issues("web", [], kinds=("direct_write",))               # A / B を判断しない検査では、A の提案を解消しない
    W.sync_connection_issues("counter", [])                                  # counter が直っても、web には触れない
    st = {(p["key"].split("|")[0], p["status"]) for p in issues()}
    assert st == {("web", "open"), ("counter", "resolved")}


def test_direct_write_and_wrong_site_have_their_own_text():
    W.sync_connection_issues("hb", [dict(kind="direct_write", level="warn", direction="書く", topic="dataproduct-order-events", site="A", channel="o",
                                         text="書くトピック dataproduct-order-events は、データプロダクト X の出力です。"),
                                    dict(kind="wrong_site", level="warn", direction="読む", topic="t", site="B", channel="c", text="読むトピック t は、Bサイトにありません。Aサイトにあります。")])
    ts = sorted(p["title"] for p in issues())
    assert any("直接書いています" in t for t in ts) and any("サイトが違います" in t for t in ts)
    assert any("writes に宣言" in p["detail"] for p in issues())


# ---- app.py: 検査の時機 (トピックの一覧が変わったとき) ----
import app as A

APP = dict(id="web", source="https://github.com/o/web", purpose="operational", consumes=[], produces=[])
ENTRY = dict(entries=[dict(direction="読む", channel="a", topic="orders-in", site="A"),
                      dict(direction="書く", channel="o", topic="dataproduct-order-events", site="A")], updated=1)
PRODUCTS = [dict(id="order-events", title="OrderEvents", inputs=["orders-in"], outputs=["dataproduct-order-events"])]


@pytest.fixture
def world(monkeypatch):
    monkeypatch.setitem(A.DEF, "apps", [APP])
    monkeypatch.setitem(A.DEF, "products", PRODUCTS)
    ledger.save(dict(generated=1, apps={"web": ENTRY}))


def snap(**sites):
    return {s: list(ts) for s, ts in sites.items()}


def test_A_B_are_judged_only_when_all_three_sites_have_reported(world, monkeypatch):
    monkeypatch.setattr(W, "site_topics", lambda: snap(A=[], B=["dataproduct-order-events"]))        # A だけ未報告
    A.recheck_connections()
    kinds = sorted(p["key"].split("|")[1] for p in issues())
    assert kinds == ["direct_write"]                                       # A / B (orders-in が無い) は、まだ判断しない。D は、トピックの一覧に頼らない


def test_missing_topic_after_all_sites_report(world, monkeypatch):
    monkeypatch.setattr(W, "site_topics", lambda: snap(A=["dataproduct-order-events"], B=["x"], C=["y"]))     # orders-in が、どこにもない
    A.recheck_connections()
    assert sorted(p["key"].split("|")[1] for p in issues()) == ["direct_write", "missing"]
    monkeypatch.setattr(W, "site_topics", lambda: snap(A=["orders-in", "dataproduct-order-events"], B=["x"], C=["y"]))   # トピックが戻った
    A.recheck_connections()
    assert sorted((p["key"].split("|")[1], p["status"]) for p in issues()) == [("direct_write", "open"), ("missing", "resolved")]


def test_declared_write_is_not_an_issue(world, monkeypatch):
    monkeypatch.setitem(A.DEF, "apps", [dict(APP, writes=["dataproduct-order-events"])])
    monkeypatch.setattr(W, "site_topics", lambda: snap(A=["orders-in", "dataproduct-order-events"], B=["x"], C=["y"]))
    A.recheck_connections()
    assert issues() == []


def test_recheck_never_raises(world, monkeypatch):
    monkeypatch.setattr(ledger, "load", lambda: (_ for _ in ()).throw(RuntimeError("boom")))
    A.recheck_connections()          # 取り込みを、止めない


def test_applied_summary_records_what_was_reflected():
    s = W.applied_summary("om_relation", dict(from_term="A", relation="calculatedFrom", to_term="B", ok=True))
    assert s["target"] == "OpenMetadata" and "A" in s["text"] and "calculatedFrom" in s["text"] and "B" in s["text"]
    assert "x" in W.applied_summary("register_app", dict(app="x", domain="d", consumes=["t"]))["text"]
    assert "x" in W.applied_summary("remove_app", dict(app="x", removed=True))["text"]
    assert W.applied_summary("topic_added", dict(openmetadata=dict(ok=1), console=dict(ok=1)))["target"].startswith("OpenMetadata")
    assert W.applied_summary("ack", None) is None            # 記録のみの承認は、反映なし


def test_metrics_counts_resolved():
    W.sync_connection_issues("web", [WARN]); W.sync_connection_issues("web", [])
    assert W.metrics()["connection_issue"]["resolved"] == 1


# ---- 追加のアプリ (承認や画面で登録したもの) も、台帳と検査の対象 ----
def test_registered_app_keeps_source_and_purpose(tmp_path, monkeypatch):
    monkeypatch.setattr(A, "APPS_FILE", str(tmp_path / "extra.json"))
    a = A.validate_app(dict(id="zz-app", source="https://github.com/o/zz-app", purpose="analytics"))
    assert a["source"] == "https://github.com/o/zz-app" and a["purpose"] == "analytics"
    assert A.validate_app(dict(id="zz-b"))["source"] == ""                        # 無くてもよい (台帳の対象にならないだけ)
    for bad in (dict(id="zz-c", source="git@github.com:o/x"), dict(id="zz-d", purpose="x")):
        with pytest.raises(ValueError): A.validate_app(bad)


def test_ledger_and_recheck_cover_registered_apps(tmp_path, monkeypatch, world):
    monkeypatch.setattr(A, "APPS_FILE", str(tmp_path / "extra.json"))
    A.save_extra_apps([A.validate_app(dict(id="zz-app", source="https://github.com/o/zz-app"))])
    assert [a["id"] for a in A.all_apps()] == ["web", "zz-app"]
    ledger.save(dict(generated=1, apps={"web": ENTRY, "zz-app": dict(source="s", updated=1, entries=[dict(direction="読む", channel="c", topic="nothing-here", site="")])}))
    monkeypatch.setattr(W, "site_topics", lambda: snap(A=["orders-in", "dataproduct-order-events"], B=["x"], C=["y"]))
    A.recheck_connections()
    assert any(p["key"].startswith("zz-app|missing") for p in issues())


# ---- 台帳の更新で、前回と違う接続を拾う ----
def _lg(**apps):
    return dict(generated=1, apps={k: (v if isinstance(v, dict) else dict(source="s", entries=[dict(direction=d, channel="c", topic=t, site="") for d, t in v])) for k, v in apps.items()})


def test_changes_lists_added_and_removed_connections():
    old = _lg(web=[("読む", "a"), ("書く", "b")], same=[("読む", "x")], broken=[("読む", "q")])
    new = _lg(web=[("読む", "a"), ("書く", "c")], same=[("読む", "x")], broken=dict(source="s", entries=[], error="E"), fresh=[("読む", "z")])
    assert ledger.changes(old, new) == [dict(app="web", added=[("書く", "c")], removed=[("書く", "b")])]          # 基準が無い (fresh)・読めない (broken) は、比べない


def test_sync_app_changes_makes_one_proposal_per_change():
    ch = [dict(app="web", added=[("読む", "t1")], removed=[])]
    W.sync_app_changes(ch); W.sync_app_changes(ch)
    ps = [p for p in W.list_proposals() if p["kind"] == "app_changed"]
    assert len(ps) == 1 and "web" in ps[0]["title"] and "読む t1" in ps[0]["detail"] and "products.json" in ps[0]["detail"]
    W.sync_app_changes([dict(app="web", added=[("読む", "t1"), ("読む", "t2")], removed=[])])      # 別の変更は、別の提案
    assert len([p for p in W.list_proposals() if p["kind"] == "app_changed"]) == 2
