import analyzer, connection_check as cc

BY = {"A": ["orders-in", "shop-bsite.dataproduct-customer-360", "dataproduct-order-events"],
      "B": ["dataproduct-customer-360", "inventory-events"], "C": ["shop-bsite.dataproduct-customer-360"]}


def facts(props, java=""):
    return analyzer.analyze({"src/main/resources/application.properties": props, "src/main/java/X.java": java})


def test_prod_profile_overrides_and_matches_mirror_name():
    f = facts("mp.messaging.incoming.c.topic=dataproduct-customer-360\n%prod.mp.messaging.incoming.c.topic=shop-bsite.dataproduct-customer-360\n",
              '@Incoming("c") void x(){}')
    assert f["kafka"]["consumes"][0]["topic"] == "shop-bsite.dataproduct-customer-360"
    assert cc.check(f, BY) == []


def test_default_value_is_resolved_and_unresolved_is_skipped():
    f = facts("mp.messaging.incoming.a.topic=${T:orders-in}\nmp.messaging.incoming.b.topic=${ONLY_ENV}\n", '@Incoming("a") void x(){} @Incoming("b") void y(){}')
    byc = {c["channel"]: c for c in f["kafka"]["consumes"]}
    assert byc["a"]["topic"] == "orders-in" and byc["a"]["resolved"] is True
    assert byc["b"]["resolved"] is False
    assert cc.check(f, BY) == []          # 環境変数だけのものは、検査しない


def test_missing_topic_is_A():
    f = facts("mp.messaging.incoming.a.topic=orders_in\n", '@Incoming("a") void x(){}')
    r = cc.check(f, BY)
    assert [(x["kind"], x["level"]) for x in r] == [("missing", "warn")]


def test_wrong_site_is_B():
    f = facts("mp.messaging.incoming.a.topic=inventory-events\nmp.messaging.incoming.a.bootstrap.servers=${ASITE_KAFKA_BOOTSTRAP}\n", '@Incoming("a") void x(){}')
    r = cc.check(f, BY)
    assert r[0]["kind"] == "wrong_site" and r[0]["found"] == ["B"] and r[0]["site"] == "A"


def test_channel_site_from_bootstrap_env():
    f = facts("mp.messaging.outgoing.r.topic=orders-in\nmp.messaging.outgoing.r.bootstrap.servers=${ASITE_KAFKA_EXTERNAL_BOOTSTRAP_URLS}\n", '@Outgoing("r") void x(){}')
    assert f["kafka"]["produces"][0]["site"] == "A"
    assert cc.check(f, BY) == []


def test_producer_missing_is_info_only():
    f = facts("mp.messaging.outgoing.o.topic=new-topic\n", '@Outgoing("o") void x(){}')
    r = cc.check(f, BY)
    assert r[0]["level"] == "info"


def test_channel_annotation_for_incoming_only_is_not_a_producer():
    f = facts("mp.messaging.incoming.c.topic=orders-in\n", '@Channel("c") Multi<String> m;')
    assert f["kafka"]["produces"] == []


def test_no_topic_snapshot_means_no_findings():
    f = facts("mp.messaging.incoming.a.topic=nothing\n", '@Incoming("a") void x(){}')
    assert cc.check(f, {}) == []
