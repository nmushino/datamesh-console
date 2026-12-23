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


def test_rest_scope_reads_field_lists_tables_and_sentences_only_for_untouched_terms():
    terms = [T("Ent", "概要。\n- フィールド: aField（説明）、bField（説明）"), T("aField", "x"), T("bField", "y"),
             T("Used", "概要。\n| Ent | 使われる先 |"), T("orderId", "概要。\n| Ent | 注文 |\n"),
             T("Svc", "概要。\n- 呼び出し元は Ent。"), T("Lonely", "手がかりなし")]
    c = by(glossary.mention_candidates(terms, "rest"))
    assert c[("aField", "Ent")]["relation"] == "partOf" and c[("bField", "Ent")]["relation"] == "partOf"     # フィールドの一覧
    assert c[("orderId", "Ent")]["relation"] == "partOf"                                                 # 使われる先の表
    assert c[("Svc", "Ent")]["relation"] == "relatedTo"                                                   # 普通の文は弱い
    assert not any("Lonely" in k for k in c)


def test_rest_scope_skips_pairs_the_first_scope_already_offers_or_that_are_linked():
    terms = [T("orderId", "Ent のフィールド。"), T("Ent", "概要。\n| orderId | 注文 |")]
    assert by(glossary.mention_candidates(terms)).keys() == {("orderId", "Ent")}
    assert glossary.mention_candidates(terms, "rest") == []                      # 第 1 段で出す組は、第 2 段では出さない
    linked = [T("orderId", "x", rel=[("partOf", "Ent")]), T("Ent", "概要。\n| orderId | 注文 |")]
    assert glossary.mention_candidates(linked, "rest") == []                     # 既にある関係は出さない


def test_generic_timestamp_fields_are_not_proposed():
    terms = [T("createdAt", "LiveOrder の作成時刻。"), T("updatedAt", "LiveOrder のフィールド。"), T("calculatedAt", "StockoutRisk の計算時刻。"),
             T("createdTimestamp", "ProductSales のフィールド。"), T("LiveOrder"), T("StockoutRisk"), T("ProductSales"),
             T("orderId", "LiveOrder のフィールド。")]
    for scope in ("first", "rest"):
        c = by(glossary.mention_candidates(terms, scope))
        assert not any(k[0] in glossary.GENERIC_FIELDS or k[1] in glossary.GENERIC_FIELDS for k in c), c
    assert ("orderId", "LiveOrder") in by(glossary.mention_candidates(terms))      # 汎用でない項目は、今までどおり出る


def test_generic_filter_matches_exact_names_only():
    c = by(glossary.mention_candidates([T("orderCreatedAt", "LiveOrder のフィールド。"), T("LiveOrder")]))
    assert ("orderCreatedAt", "LiveOrder") in c                                     # 名前が違う項目 (orderCreatedAt) は、除かない
    assert glossary._generic(dict(from_term="G.x", to_term="G.createdAt"))
    assert not glossary._generic(dict(from_term="G.x", to_term="G.orderCreatedAt"))
