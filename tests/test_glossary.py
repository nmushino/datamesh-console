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
    assert all(c["relation"] == "calculatedFrom" for c in r["candidates"]) and len(r["candidates"]) == 9
    # 納期遵守分析と、その工場の入力には、用語がまだない (推測で当てない)
    assert set(r["unmapped"]) == {"dataproduct-delivery-performance", "dataproduct-process-progress", "dataproduct-production-result"}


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


def _with_ids(names=NAMES, **extra):
    return [dict(t, id="id-" + t["name"]) for t in terms(names, **extra)]


def test_relation_request_shape_and_checks():
    ts = _with_ids()
    path, body = G.relation_request(ts, "G.SalesTrends5m", "G.OrderEvents", "calculatedFrom")
    assert path == "/api/v1/glossaryTerms/id-SalesTrends5m/relations"
    assert body == {"term": {"id": "id-OrderEvents", "type": "glossaryTerm"}, "relationType": "calculatedFrom"}
    import pytest
    with pytest.raises(ValueError): G.relation_request(ts, "G.SalesTrends5m", "G.Nope", "calculatedFrom")        # 用語が無い
    with pytest.raises(ValueError): G.relation_request(ts, "G.SalesTrends5m", "G.OrderEvents", "broader")        # 許可外の関係
    with pytest.raises(ValueError): G.relation_request(ts, "G.OrderEvents", "G.OrderEvents", "calculatedFrom")   # 自分自身
    dup = _with_ids(**{"SalesTrends5m": dict(relatedTerms=[{"relationType": "calculatedFrom", "term": {"fullyQualifiedName": "G.OrderEvents"}}])})
    with pytest.raises(ValueError): G.relation_request(dup, "G.SalesTrends5m", "G.OrderEvents", "calculatedFrom")  # 既にある


def test_proposals_are_created_once_per_candidate(tmp_path, monkeypatch):
    import watch as W
    monkeypatch.setattr(W, "WATCH_FILE", str(tmp_path / "w.json"))
    cands = G.candidates(PRODUCTS, terms())["candidates"]
    first = W.ingest_glossary_relations(cands)
    again = W.ingest_glossary_relations(cands)
    assert len(first) == 9 and {p["id"] for p in first} == {p["id"] for p in again}
    p = first[0]
    assert p["kind"] == "glossary_relation" and p["action"]["type"] == "om_relation" and p["action"]["relation"] == "calculatedFrom"
    assert len([x for x in W.list_proposals() if x["kind"] == "glossary_relation"]) == 9
