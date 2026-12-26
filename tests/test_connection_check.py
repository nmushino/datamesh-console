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


PRODUCTS = [{"id": "sales-trends", "inputs": ["dataproduct-order-events"], "outputs": ["dataproduct-sales-trends-5m"]},
            {"id": "order-events", "inputs": ["orders-in", "orders-up"], "outputs": ["dataproduct-order-events"]}]


def test_rule_c_only_for_analytics_apps():
    f = facts("mp.messaging.incoming.a.topic=orders-in\n", '@Incoming("a") void x(){}')
    r = cc.check(f, BY, purpose="analytics", products=PRODUCTS)
    assert [x["kind"] for x in r] == ["use_dataproduct"] and r[0]["suggest"] == ["dataproduct-order-events"]
    assert "8 分" in r[0]["text"]
    for p in ("operational", ""):          # 業務用と、書かれていないものには、出さない
        assert cc.check(f, BY, purpose=p, products=PRODUCTS) == []


def test_rule_c_skips_when_already_reading_a_dataproduct_or_no_dataproduct():
    f = facts("mp.messaging.incoming.a.topic=dataproduct-order-events\nmp.messaging.incoming.b.topic=inventory-events\n", '@Incoming("a") void x(){} @Incoming("b") void y(){}')
    assert cc.check(f, BY, purpose="analytics", products=PRODUCTS) == []


def test_products_json_declares_purpose_for_every_app():
    import json
    apps = json.load(open("products.json"))["apps"]
    assert all(a.get("purpose") in ("analytics", "operational") for a in apps)
    # 業務の処理に使うアプリに、規則 C を出さない
    assert {a["id"] for a in apps if a["purpose"] == "analytics"} == {"homeoffice-backend", "homeoffice-ui", "homecustomer-ui"}


PRODUCTS = [dict(id="order-events", title="OrderEvents", inputs=["orders-in"], outputs=["dataproduct-order-events"]),
            dict(id="component-stock", title="ComponentStock", inputs=["dataproduct-component-stock-decrement"], outputs=["dataproduct-component-stock-quantity"])]


def _w(topic):
    return facts("mp.messaging.outgoing.o.topic=%s\n" % topic, '@Outgoing("o") void y(){}')


def test_direct_write_to_a_product_output_is_D():
    r = cc.check(_w("dataproduct-order-events"), BY, products=PRODUCTS)
    assert [(x["kind"], x["level"], x["product"]) for x in r] == [("direct_write", "warn", "order-events")]
    assert "writes に宣言" in r[0]["text"]


def test_declared_exception_and_mirror_prefix():
    assert cc.check(_w("dataproduct-order-events"), BY, products=PRODUCTS, declared=["dataproduct-order-events"]) == []
    assert cc.check(_w("dataproduct-order-events"), BY, products=PRODUCTS, declared=["shop-asite.dataproduct-order-events"]) == []
    r = cc.check(_w("shop-asite.dataproduct-order-events"), BY, products=PRODUCTS)          # 接頭辞つきでも、同じトピックとして検知する
    assert [x["kind"] for x in r] == ["direct_write"]


def _kinds(f, **kw):
    return [x["kind"] for x in cc.check(f, BY, **kw)]


def test_input_of_a_product_and_plain_topics_are_not_D():
    assert "direct_write" not in _kinds(_w("dataproduct-component-stock-decrement"), products=PRODUCTS)    # 名前は dataproduct- でも、プロダクトの出力ではない
    assert "direct_write" not in _kinds(_w("orders-in"), products=PRODUCTS)
    assert _kinds(_w("${ONLY_ENV}"), products=PRODUCTS) == []                                          # 環境変数だけのものは、見ない
    assert _kinds(_w("dataproduct-order-events")) == []                                                # products を渡さなければ、検査しない


def test_D_works_without_site_topics():
    assert [x["kind"] for x in cc.check(_w("dataproduct-order-events"), {}, products=PRODUCTS)] == ["direct_write"]
