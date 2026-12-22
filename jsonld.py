"""データプロダクトのカタログを JSON-LD にする (読み取り専用。外部へは何も送らない)。

ODS (Open Data Spaces) の L4 Metadata Exchange に合わせた形:
- `ods:` は、公開 SDK (open-dataspaces/SDK-for-semantics) のサンプルが使う IRI。ODP の文書は別の IRI (https://github.com/ODS-DFS-L4/ods/) と
  クラス名 (ods:DomainApp) を書いており、公開物の間で食い違っている。実装側 (SDK のサンプル) に合わせ、`ODS_NS` で差し替えられる。
- ODS が表すのは「Web サービス (エンドポイントを持つ)」。このコンソールを ods:DataExchangeService とし、
  公開 URL (`PUBLIC_BASE_URL`) があるときだけ ods:BaseEndpoint を付ける。URL を作り話で埋めない。
- データプロダクトは DCAT の dcat:Dataset。ODS の語彙に無い項目は、独自の名前空間 `dm:` に分けて出す (ods: に混ぜない)。
Kafka の接続先 (ホスト名) と内部の URL は出さない。名前だけを出す。
"""
import os

import glossary

DEFAULT_ODS_NS = "https://github.com/open-dataspaces/SDK-for-semantics/"
SERVICE_ID = "urn:datamesh:service:console"


def _ods_ns():
    return os.environ.get("ODS_NS", "").strip() or DEFAULT_ODS_NS


def _uri(v):
    return {"@type": "xsd:anyURI", "@value": v}


def _dist(kind, name):
    return {"@type": "dcat:Distribution", "dcterms:title": name, "dcterms:format": kind}


def product_node(p, domains):
    pid = p["id"]
    dom = domains.get(p.get("domain"), p.get("domain"))
    dist = [_dist("kafka-topic", t) for t in p.get("outputs", [])]
    dist += [_dist("iceberg-table", t) for t in p.get("iceberg", [])]
    dist += [_dist("trino-table", t) for t in p.get("trino", [])]
    node = {
        "@id": "urn:datamesh:product:" + pid,
        "@type": "dcat:Dataset",
        "dcterms:identifier": pid,
        "dcterms:title": p.get("title") or pid,
        "dcterms:description": p.get("description", ""),
        "dcterms:hasVersion": str(p.get("version", "")),
        "dcat:keyword": list(p.get("tags", [])),
        "dcat:distribution": dist,
        "dm:productType": p.get("type", ""),
        "dm:status": p.get("status", ""),
        "dm:usage": p.get("usage", ""),
        "dm:upstream": [{"@id": "urn:datamesh:topic:" + t} for t in p.get("inputs", [])],
    }
    if dom: node["dcterms:subject"] = dom
    if p.get("team"): node["dcterms:publisher"] = p["team"]
    return {k: v for k, v in node.items() if v not in ("", [], None)}


def service_node(products, base_url):
    node = {
        "@id": SERVICE_ID,
        "@type": ["ods:DataExchangeService", "dcat:DataService"],
        "dcterms:title": "Datamesh Console",
        "dcat:servesDataset": [{"@id": "urn:datamesh:product:" + p["id"]} for p in products],
    }
    if base_url:
        base = base_url.rstrip("/")
        node["ods:hasBaseEndpoint"] = {"@id": SERVICE_ID + ":base"}
        node["ods:hasEndpoint"] = [{"@id": SERVICE_ID + ":jsonld"}]
        return node, [
            {"@id": SERVICE_ID + ":base", "@type": "ods:BaseEndpoint", "ods:accessURL": _uri(base)},
            {"@id": SERVICE_ID + ":jsonld", "@type": "ods:DataExchangeEndpoint",
             "ods:accessURL": _uri(base + "/api/jsonld"), "ods:endpointInformation": "カタログ (JSON-LD, GET)"},
        ]
    return node, []


# OpenMetadata の関係の種類 → RDF の述語 (glossaryTermRelationSettings の rdfPredicate。実機で確認した値)。無い種類は OpenMetadata の ontology 名前空間に置く。
OM_ONTOLOGY = "https://open-metadata.org/ontology/"
SKOS = "http://www.w3.org/2004/02/skos/core#"
PREDICATES = {"synonym": SKOS + "exactMatch", "broader": SKOS + "broader", "narrower": SKOS + "narrower",
              "seeAlso": "http://www.w3.org/2000/01/rdf-schema#seeAlso"}


def predicate(rel):
    return PREDICATES.get(rel) or OM_ONTOLOGY + rel


def term_id(fqn):
    return "urn:datamesh:term:" + fqn


def term_nodes(products, terms):
    """データプロダクトの出力トピックに対応する用語と、その関係を JSON-LD のノードにする (読み取り専用)。
    戻り値は ({トピック: 用語の @id}, [ノード])。関係は述語の IRI をそのままキーにする。"""
    tm = glossary.map_topics(products, terms)
    by = {t["fullyQualifiedName"]: t for t in terms}
    nodes = {}
    for t in tm.values():
        n = nodes.setdefault(t["fullyQualifiedName"], {"@id": term_id(t["fullyQualifiedName"]), "@type": "skos:Concept",
                                                       "dcterms:title": t.get("displayName") or t["name"], "dcterms:identifier": t["name"]})
        if t.get("description"): n["dcterms:description"] = t["description"]
        for rel, to in sorted(glossary.relations(by.get(t["fullyQualifiedName"], t))):
            n.setdefault(predicate(rel), []).append({"@id": term_id(to)})
    return {o: term_id(t["fullyQualifiedName"]) for o, t in tm.items()}, list(nodes.values())


def to_jsonld(cat, base_url=None, terms=None):
    """catalog() の結果 (dict) を JSON-LD の dict にする。base_url が無ければ、エンドポイントは出さない。"""
    if base_url is None: base_url = os.environ.get("PUBLIC_BASE_URL", "").strip()
    domains = {d["id"]: d.get("name", d["id"]) for d in cat.get("domains", [])}
    prods = cat.get("products", [])
    svc, eps = service_node(prods, base_url)
    topic_term, tnodes = term_nodes(prods, terms) if terms else ({}, [])
    pnodes = [product_node(p, domains) for p in prods]
    for p, n in zip(prods, pnodes):
        th = [{"@id": topic_term[o]} for o in p.get("outputs", []) if o in topic_term]
        if th: n["dcat:theme"] = th
    return {
        "@context": {
            "dcat": "http://www.w3.org/ns/dcat#",
            "dcterms": "http://purl.org/dc/terms/",
            "xsd": "http://www.w3.org/2001/XMLSchema#",
            "ods": _ods_ns(),
            "dm": "urn:datamesh:vocab#",
            "skos": SKOS,
        },
        "@graph": [svc] + eps + pnodes + tnodes,
    }
