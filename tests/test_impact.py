import json, os, sys

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))
import impact as I

HERE = os.path.dirname(os.path.dirname(__file__))
D = json.load(open(os.path.join(HERE, "products.json")))
NAMES = ["OrderEvents", "SalesTrends5m", "SalesTrendsDaily", "AssemblyLeadTimeQDCA10", "AssemblyLeadTimeQDCA10Pro", "Customer360",
         "InventoryEvents", "ComponentStockQuantity", "StockoutRisk", "AssemblyDispatch", "AssemblyOrderWork"]
EDGES = {"SalesTrends5m": ["OrderEvents"], "SalesTrendsDaily": ["OrderEvents"], "AssemblyLeadTimeQDCA10": ["OrderEvents"],
         "AssemblyLeadTimeQDCA10Pro": ["OrderEvents"], "Customer360": ["OrderEvents"], "StockoutRisk": ["OrderEvents", "InventoryEvents"]}


def terms(edges=EDGES):
    return [dict(name=n, fullyQualifiedName="G." + n, id=n, relatedTerms=[{"relationType": "calculatedFrom", "term": {"fullyQualifiedName": "G." + b}} for b in edges.get(n, [])]) for n in NAMES]


def run(start, direction="downstream", t=None):
    return I.analyze(start, D["products"], D["apps"], terms() if t is None else t, direction)


def ids(r, k): return {x["id"] for x in r[k]}


def test_downstream_of_order_events_reaches_products_apps_and_terms():
    r = run("OrderEvents")
    assert ids(r, "products") == {"sales-trends", "lead-time-qdca10", "lead-time-qdca10pro", "customer-360", "inventory-analytics", "delivery-performance"}
    assert ids(r, "apps") == {"homeoffice-backend", "homeoffice-ui", "homecustomer-ui"}
    assert {x["name"] for x in r["terms"]} == {"SalesTrends5m", "SalesTrendsDaily", "AssemblyLeadTimeQDCA10", "AssemblyLeadTimeQDCA10Pro", "Customer360", "StockoutRisk"}
    assert r["terms_missing_in_om"] == []


def test_start_can_be_topic_product_app_or_term_and_unknown_is_an_error():
    assert run("dataproduct-order-events")["resolved"] == ["topic:dataproduct-order-events"]
    assert run("sales-trends")["resolved"] == ["product:sales-trends"]
    assert ids(run("homeoffice-backend"), "apps") == {"homeoffice-ui", "homecustomer-ui"}
    assert run("G.OrderEvents")["resolved"] == ["topic:dataproduct-order-events"]
    with pytest.raises(ValueError): run("nope")
    with pytest.raises(ValueError): run("")
    with pytest.raises(ValueError): run("OrderEvents", "sideways")


def test_cycles_are_counted_once_and_start_is_excluded():
    r = run("orders-up")                      # orders-up → order-events → ... → qdca10 → orders-up の循環がある
    all_ids = [x["id"] for k in ("topics", "products", "apps") for x in r[k]]
    assert len(all_ids) == len(set(all_ids)) and "orders-up" not in ids(r, "topics")


def test_missing_om_relation_is_flagged():
    r = run("OrderEvents", t=terms({k: v for k, v in EDGES.items() if k != "Customer360"}))
    assert r["terms_missing_in_om"] == ["Customer360"]
    assert all(x["in_om_graph"] for x in r["terms"] if x["name"] != "Customer360")


def test_upstream_of_stockout_risk():
    r = run("StockoutRisk", "upstream")
    assert {"order-events", "component-stock"} <= ids(r, "products") and {x["name"] for x in r["terms"]} >= {"OrderEvents", "InventoryEvents"}


def test_proposal_start_per_kind():
    ps = I.proposal_start
    assert ps(dict(kind="topic_removed", key="orders-in")) == "orders-in"
    assert ps(dict(kind="schema_changed", key="dataproduct-customer-360-value@2026-12-22T00:50:47+0000")) == "dataproduct-customer-360"
    assert ps(dict(kind="schema_added", key="orders-in-key@1")) == "orders-in"
    assert ps(dict(kind="api_change", key="quarkusdroneshop-counter@abc123")) == "quarkusdroneshop-counter"
    assert ps(dict(kind="topic_onboarding", key="x", event=dict(source_topic="orders-in"))) == "orders-in"
    assert ps(dict(kind="topic_onboarding", key="x")) is None and ps(dict(kind="deployment_unhealthy", key="x")) is None


def test_attach_only_open_and_resolvable():
    ps = [dict(kind="topic_removed", key="dataproduct-order-events", status="open"),
          dict(kind="topic_removed", key="dataproduct-order-events", status="approved"),
          dict(kind="topic_added", key="no-such-topic", status="open"),
          dict(kind="deployment_unhealthy", key="x", status="open")]
    I.attach(ps, D["products"], D["apps"], terms())
    assert "customer-360" in ps[0]["impact"]["products"] and "Customer360" in ps[0]["impact"]["terms"]
    assert all("impact" not in p for p in ps[1:])
