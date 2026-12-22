import json, os, sys

sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))
import jsonld as J

HERE = os.path.dirname(os.path.dirname(__file__))
CAT = json.load(open(os.path.join(HERE, "products.json")))


def by_id(g, i):
    return next(x for x in g["@graph"] if x["@id"] == i)


def test_every_product_becomes_a_dataset_served_by_the_service():
    g = J.to_jsonld(CAT, base_url="")
    ds = [x for x in g["@graph"] if x.get("@type") == "dcat:Dataset"]
    assert len(ds) == len(CAT["products"])
    n = by_id(g, "urn:datamesh:product:order-events")
    titles = {d["dcterms:title"] for d in n["dcat:distribution"]}
    assert "dataproduct-order-events" in titles and "order_events_current" in titles
    assert {"@id": "urn:datamesh:topic:orders-in"} in n["dm:upstream"]
    svc = by_id(g, J.SERVICE_ID)
    assert "ods:DataExchangeService" in svc["@type"] and len(svc["dcat:servesDataset"]) == len(ds)


def test_ods_vocabulary_is_not_polluted_with_custom_terms():
    s = json.dumps(J.to_jsonld(CAT, base_url="https://x.example"))
    assert "ods:productType" not in s and "ods:usage" not in s and "ods:DomainApp" not in s


def test_endpoints_only_when_base_url_is_known():
    g = J.to_jsonld(CAT, base_url="")
    assert "ods:hasBaseEndpoint" not in by_id(g, J.SERVICE_ID) and len(g["@graph"]) == 1 + len(CAT["products"])
    g = J.to_jsonld(CAT, base_url="https://console.example/")
    base = by_id(g, J.SERVICE_ID + ":base")
    assert base["@type"] == "ods:BaseEndpoint" and base["ods:accessURL"] == {"@type": "xsd:anyURI", "@value": "https://console.example"}
    assert by_id(g, J.SERVICE_ID + ":jsonld")["ods:accessURL"]["@value"] == "https://console.example/api/jsonld"


def test_namespace_default_and_override(monkeypatch):
    monkeypatch.delenv("ODS_NS", raising=False)
    assert J.to_jsonld(CAT, base_url="")["@context"]["ods"] == "https://github.com/open-dataspaces/SDK-for-semantics/"
    monkeypatch.setenv("ODS_NS", "https://github.com/ODS-DFS-L4/ods/")
    assert J.to_jsonld(CAT, base_url="")["@context"]["ods"] == "https://github.com/ODS-DFS-L4/ods/"


def test_no_internal_hosts_and_empty_fields_dropped():
    s = json.dumps(J.to_jsonld(CAT, base_url=""), ensure_ascii=False)
    assert "svc.cluster.local" not in s and "bootstrap" not in s
    g = J.to_jsonld({"products": [{"id": "x"}], "domains": []}, base_url="")
    assert by_id(g, "urn:datamesh:product:x") == {"@id": "urn:datamesh:product:x", "@type": "dcat:Dataset", "dcterms:identifier": "x", "dcterms:title": "x"}
