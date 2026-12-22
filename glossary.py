"""OpenMetadata の用語集と、データプロダクトの突き合わせ (読み取り専用。OpenMetadata へは書かない)。

- 出力トピック `dataproduct-<name>` ごとに、名前が一致する用語を 1 つ決める (説明文の検索はしない。誤一致が多いため)。
  一致規則: トピック名から `dataproduct-` を除き、英数字だけにして小文字にしたものと、用語名 (name) を同じ形にしたものが等しい。
  例: dataproduct-sales-trends-5m ↔ SalesTrends5m。
- プロダクト P の入力に別プロダクトの `dataproduct-*` があるとき、P の出力の用語 → 入力の用語 の `calculatedFrom` を候補にする。
  (OpenMetadata の関係の種類 calculatedFrom。逆は usedToCalculate)
- 用語が見つからないトピックは、候補にせず `unmapped` に出す (推測で埋めない)。
- 既に同じ関係がある候補は `exists` に分ける。relatedTerms の形は、現状 0 件のため未確認。dict 以外・想定外の形は無視する。
"""
import re

PREFIX = "dataproduct-"


def _norm(s):
    return re.sub(r"[^a-z0-9]", "", (s or "").lower())


def topic_key(topic):
    return _norm(topic[len(PREFIX):] if topic.startswith(PREFIX) else topic)


def map_topics(products, terms):
    """{トピック: 用語 (name, fullyQualifiedName)}。名前の一致が 1 件のものだけ。"""
    by = {}
    for t in terms:
        by.setdefault(_norm(t.get("name")), []).append(t)
    out = {}
    for p in products:
        for o in p.get("outputs", []):
            if not o.startswith(PREFIX): continue
            hit = by.get(topic_key(o), [])
            if len(hit) == 1: out[o] = hit[0]
    return out


def relations(term):
    """用語に既にある関係を {(関係, 相手の FQN)} にする。形は {"relationType", "term": {"fullyQualifiedName"}} (実機で確認済み)。違う形は無視する。"""
    s = set()
    for r in term.get("relatedTerms") or []:
        if not isinstance(r, dict): continue
        tgt = r.get("term") if isinstance(r.get("term"), dict) else r
        fqn = tgt.get("fullyQualifiedName") if isinstance(tgt, dict) else None
        if fqn: s.add((r.get("relationType") or "relatedTo", fqn))
    return s


def candidates(products, terms):
    tm = map_topics(products, terms)
    owner = {o: p["id"] for p in products for o in p.get("outputs", []) if o.startswith(PREFIX)}
    new, exists, unmapped = [], [], set()
    for p in products:
        ins = [i for i in p.get("inputs", []) if i.startswith(PREFIX) and i in owner]
        outs = [o for o in p.get("outputs", []) if o.startswith(PREFIX)]
        for o in outs:
            if o not in tm: unmapped.add(o)
        for i in ins:
            if i not in tm: unmapped.add(i)
        for o in outs:
            for i in ins:
                if o not in tm or i not in tm: continue
                a, b = tm[o], tm[i]
                c = dict(relation="calculatedFrom", product=p["id"], from_term=a["fullyQualifiedName"], to_term=b["fullyQualifiedName"],
                         from_topic=o, to_topic=i, upstream_product=owner[i])
                (exists if ("calculatedFrom", b["fullyQualifiedName"]) in relations(a) else new).append(c)
    return dict(terms=len(terms), mapped_topics=len(tm), candidates=new, exists=exists, unmapped=sorted(unmapped))


ALLOWED_RELATIONS = ("calculatedFrom",)     # この機能が書く関係。他の種類は書かない


def by_fqn(terms, fqn):
    return next((t for t in terms if t.get("fullyQualifiedName") == fqn), None)


def relation_request(terms, from_fqn, to_fqn, relation):
    """承認時の書き込みを組み立てる。(path, body) を返す。用語が無い・同じ関係が既にある・許可外の関係は ValueError。
    提案に保存した値は信用せず、最新の用語を引き直して確かめる。"""
    if relation not in ALLOWED_RELATIONS: raise ValueError("書き込める関係は %s だけです" % ", ".join(ALLOWED_RELATIONS))
    a, b = by_fqn(terms, from_fqn), by_fqn(terms, to_fqn)
    if not a or not b: raise ValueError("用語が見つかりません: %s" % (from_fqn if not a else to_fqn))
    if a["id"] == b["id"]: raise ValueError("同じ用語どうしは結べません")
    if (relation, to_fqn) in relations(a): raise ValueError("すでに同じ関係があります")
    return "/api/v1/glossaryTerms/%s/relations" % a["id"], {"term": {"id": b["id"], "type": "glossaryTerm"}, "relationType": relation}
