import os, sys

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))
import glossary
import watch as W


def T(name, desc="", rel=()):
    return dict(name=name, fullyQualifiedName="G." + name, description=desc,
                relatedTerms=[dict(relationType=r, term=dict(fullyQualifiedName="G." + o)) for r, o in rel])


@pytest.fixture(autouse=True)
def _store(tmp_path, monkeypatch):
    monkeypatch.setattr(W, "WATCH_FILE", str(tmp_path / "w.json"))


def by(c): return {(x["from_term"][2:], x["to_term"][2:]): x for x in c}


def test_field_of_entity_is_partof_and_other_mentions_are_relatedto():
    c = by(glossary.mention_candidates([T("orderId", "LiveOrder のフィールド。"), T("LiveOrder"),
                                        T("Foo", "Bar と関係する。"), T("Bar")]))
    assert c[("orderId", "LiveOrder")]["relation"] == "partOf" and "のフィールド" in c[("orderId", "LiveOrder")]["evidence"]
    assert c[("Foo", "Bar")]["relation"] == "relatedTo"


def test_field_without_field_phrase_is_only_relatedto():
    c = by(glossary.mention_candidates([T("itemId", "LiveOrder では別の名前で出る。"), T("LiveOrder")]))
    assert c[("itemId", "LiveOrder")]["relation"] == "relatedTo"


def test_sentences_saying_they_are_different_are_not_evidence():
    assert glossary.mention_candidates([T("createdAt", "ProductSales の createdTimestamp とは別物。"), T("ProductSales"), T("createdTimestamp")]) == []


def test_already_related_reverse_and_hub_pairs_are_skipped():
    terms = [T("A", "B に似る。", rel=[("relatedTo", "B")]), T("B", "A を参照。"),
             T("C", "D を参照。"), T("D", "C を参照。")]
    c = by(glossary.mention_candidates(terms))
    assert ("A", "B") not in c and ("B", "A") not in c                 # 既に関係がある組は出さない
    assert len([k for k in c if set(k) == {"C", "D"}]) == 1           # 同じ組の逆向きは出さない
    hub = [T("Hub")] + [T("x%d" % i, "Hub を参照。") for i in range(6)]
    assert glossary.mention_candidates(hub) == []                      # 多くの用語から挙げられる総称は外す


def test_html_entities_and_backticks_are_cleaned_in_evidence():
    c = glossary.mention_candidates([T("a", "&#96;B&#96; のフィールド。"), T("B")])
    assert c[0]["evidence"] == "B のフィールド。"


def test_proposals_carry_evidence_and_dedupe():
    cands = glossary.mention_candidates([T("orderId", "LiveOrder のフィールド。"), T("LiveOrder")])
    W.ingest_glossary_relations(cands); W.ingest_glossary_relations(cands)
    ps = [p for p in W.list_proposals() if p["kind"] == "glossary_relation"]
    assert len(ps) == 1 and ps[0]["action"]["relation"] == "partOf"
    assert "根拠の文" in ps[0]["detail"] and "推測" in ps[0]["title"]


def test_relation_request_allows_partof_relatedto_but_not_broader():
    terms = [dict(T("a"), id="1"), dict(T("B"), id="2")]
    assert glossary.relation_request(terms, "G.a", "G.B", "partOf")[1]["relationType"] == "partOf"
    assert glossary.relation_request(terms, "G.a", "G.B", "relatedTo")[1]["relationType"] == "relatedTo"
    with pytest.raises(ValueError): glossary.relation_request(terms, "G.a", "G.B", "broader")
