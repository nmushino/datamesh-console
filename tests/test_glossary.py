import json, os, sys

sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))
import glossary as G

HERE = os.path.dirname(os.path.dirname(__file__))
PRODUCTS = json.load(open(os.path.join(HERE, "products.json")))["products"]
NAMES = ["OrderEvents", "SalesTrends5m", "SalesTrendsDaily", "AssemblyLeadTimeQDCA10", "AssemblyLeadTimeQDCA10Pro", "Customer360",
         "InventoryEvents", "ComponentStockQuantity", "StockoutRisk", "AssemblyDispatch", "AssemblyOrderWork", "AssemblyLeadTime", "orderId"]


def terms(names=NAMES, **extra):
    return [dict(name=n, fullyQualifiedName="G." + n, **extra.get(n, {})) for n in names]


def test_topics_map_by_name_only():
    m = G.map_topics(PRODUCTS, terms())
    assert m["dataproduct-sales-trends-5m"]["name"] == "SalesTrends5m"
    assert m["dataproduct-assembly-lead-time-qdca10pro"]["name"] == "AssemblyLeadTimeQDCA10Pro"   # QDCA10 に誤一致しない
    assert m["dataproduct-customer-360"]["name"] == "Customer360"
    assert len(m) == 11


def test_candidates_follow_product_inputs():
    r = G.candidates(PRODUCTS, terms())
    pairs = {(c["from_term"], c["to_term"]) for c in r["candidates"]}
    assert ("G.SalesTrends5m", "G.OrderEvents") in pairs and ("G.SalesTrendsDaily", "G.OrderEvents") in pairs
    assert ("G.StockoutRisk", "G.InventoryEvents") in pairs and ("G.AssemblyOrderWork", "G.ComponentStockQuantity") in pairs
    assert all(c["relation"] == "calculatedFrom" for c in r["candidates"]) and len(r["candidates"]) == 9 and r["unmapped"] == []


def test_missing_term_is_unmapped_not_guessed():
    r = G.candidates(PRODUCTS, terms([n for n in NAMES if n != "Customer360"]))
    assert "dataproduct-customer-360" in r["unmapped"]
    assert all("Customer360" not in c["from_term"] for c in r["candidates"])


def test_duplicate_names_are_not_mapped():
    t = terms() + [dict(name="OrderEvents", fullyQualifiedName="Other.OrderEvents")]
    assert "dataproduct-order-events" not in G.map_topics(PRODUCTS, t)


def test_existing_relation_is_separated_and_odd_shapes_ignored():
    rel = {"SalesTrends5m": dict(relatedTerms=[{"relationType": "calculatedFrom", "term": {"fullyQualifiedName": "G.OrderEvents"}}, "junk", {"x": 1}])}
    r = G.candidates(PRODUCTS, terms(**rel))
    assert [(c["from_term"], c["to_term"]) for c in r["exists"]] == [("G.SalesTrends5m", "G.OrderEvents")]
    assert len(r["candidates"]) == 8
