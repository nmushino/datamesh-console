import json, analyzer, ledger


def facts(props, java):
    return analyzer.analyze({"src/main/resources/application.properties": props, "src/main/java/X.java": java})


F = facts("mp.messaging.incoming.a.topic=shop-bsite.dataproduct-x\nmp.messaging.outgoing.o.topic=orders-in\nmp.messaging.incoming.e.topic=${ENV_ONLY}\n",
          '@Incoming("a") void x(){} @Outgoing("o") void y(){} @Incoming("e") void z(){}')


def test_entries_skip_unresolved():
    e = ledger.entries(F)
    assert {(x["direction"], x["topic"]) for x in e} == {("読む", "shop-bsite.dataproduct-x"), ("書く", "orders-in")}


def test_build_keeps_going_when_one_app_fails():
    apps = [dict(id="ok", source="u1"), dict(id="ng", source="u2"), dict(id="none")]
    def fetch(u):
        if u == "u2": raise ValueError("boom")
        return {}
    lg = ledger.build(apps, fetch, lambda files: F, now=lambda: 5)
    assert set(lg["apps"]) == {"ok", "ng"} and lg["apps"]["ng"]["error"].startswith("ValueError") and lg["apps"]["ok"]["entries"]


def test_drift_both_directions_and_mirror_prefix_ignored():
    lg = dict(apps={"ok": dict(entries=ledger.entries(F)), "ng": dict(entries=[], error="x")})
    apps = [dict(id="ok", consumes=["dataproduct-old"], produces=[]), dict(id="ng", consumes=["z"], produces=[])]
    d = ledger.drift(apps, lg)
    assert {(x["direction"], x["topic"], x["kind"]) for x in d} == {("読む", "dataproduct-x", "undeclared"), ("読む", "dataproduct-old", "unconfirmed"), ("書く", "orders-in", "undeclared")}


def test_every_source_app_in_products_json_has_github_url():
    for a in json.load(open("products.json"))["apps"]:
        if "source" in a:
            assert a["source"].startswith("https://github.com/quarkusdroneshop/quarkusdroneshop-")


def test_save_and_load(tmp_path, monkeypatch):
    monkeypatch.setattr(ledger, "LEDGER_FILE", str(tmp_path / "l.json"))
    ledger.save(dict(generated=1, apps={}))
    assert ledger.load()["generated"] == 1
    monkeypatch.setattr(ledger, "LEDGER_FILE", str(tmp_path / "none.json"))
    assert ledger.load() == dict(generated=0, apps={})


def test_ignore_removes_from_drift_but_stays_visible_with_reason():
    lg = dict(apps={"ok": dict(entries=ledger.entries(F))})
    apps = [dict(id="ok", consumes=["dataproduct-old"], produces=[], ledger_ignore=dict(consumes={"dataproduct-old": "別経路で読む"}, produces={"orders-in": "オーナーの印"}))]
    assert {(x["direction"], x["topic"]) for x in ledger.drift(apps, lg)} == {("読む", "dataproduct-x")}
    ig = {(x["topic"], x["reason"]) for x in ledger.ignored(apps, lg)}
    assert ig == {("dataproduct-old", "別経路で読む"), ("orders-in", "オーナーの印")}


def test_every_ignore_in_products_json_has_a_reason():
    for a in json.load(open("products.json"))["apps"]:
        for key, m in (a.get("ledger_ignore") or {}).items():
            assert key in ("consumes", "produces") and all(isinstance(r, str) and r for r in m.values()), a["id"]


def test_reads_and_writes_count_as_declared_but_stay_out_of_the_graph():
    lg = dict(apps={"ok": dict(entries=ledger.entries(F))})
    base = dict(id="ok", consumes=[], produces=[])
    assert {x["topic"] for x in ledger.drift([base], lg)} >= {"dataproduct-x"}
    ref = dict(base, reads=["dataproduct-x"])
    assert "dataproduct-x" not in {x["topic"] for x in ledger.drift([ref], lg)}
    stale = dict(base, reads=["dataproduct-gone"])                    # 参照のみでも、ソースに無ければ unconfirmed
    assert ("読む", "dataproduct-gone", "unconfirmed") in {(x["direction"], x["topic"], x["kind"]) for x in ledger.drift([stale], lg)}
    import impact
    _, rev = impact.build_graph([], [ref])
    assert rev == {}                                                    # 影響分析のグラフには、載らない


def test_reads_writes_in_products_json_are_clean():
    for a in json.load(open("products.json"))["apps"]:
        for ref, main in (("reads", "consumes"), ("writes", "produces")):
            r = a.get(ref, [])
            assert all(isinstance(t, str) and t for t in r) and len(set(r)) == len(r), a["id"]
            assert not set(r) & set(a.get(main, [])), (a["id"], "参照のみと、通常の宣言が、重なっています")
