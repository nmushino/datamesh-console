"""OpenMetadata の用語集と、データプロダクトの突き合わせ (読み取り専用。OpenMetadata へは書かない)。

- 出力トピック `dataproduct-<name>` ごとに、名前が一致する用語を 1 つ決める (説明文の検索はしない。誤一致が多いため)。
  一致規則: トピック名から `dataproduct-` を除き、英数字だけにして小文字にしたものと、用語名 (name) を同じ形にしたものが等しい。
  例: dataproduct-sales-trends-5m ↔ SalesTrends5m。
- 出力トピック O が、入力トピック I を読むとき (両方 `dataproduct-*`)、O の用語 → I の用語 の `calculatedFrom` を候補にする。
  読み取りは、lineage.json (Flink SQL から tools/sql_lineage.py で作る) があればそれを使う。無いときだけ、products.json の入力と出力の総当たり (多めになる)。
  (OpenMetadata の関係の種類 calculatedFrom。逆は usedToCalculate)
- 用語が見つからないトピックは、候補にせず `unmapped` に出す (推測で埋めない)。
- 既に同じ関係がある候補は `exists` に分ける。relatedTerms の形は、現状 0 件のため未確認。dict 以外・想定外の形は無視する。
"""
import collections
import html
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


def _edges(products, lineage):
    """(出力トピック, 入力トピック, プロダクト) の辺。lineage (Flink SQL の読み取り。tools/sql_lineage.py) があれば、SQL に書かれた読み取りだけ。
    無ければ、プロダクトの入力と出力の総当たり (SQL で裏が取れないので、多めになる)。"""
    owner = {o: p["id"] for p in products for o in p.get("outputs", []) if o.startswith(PREFIX)}
    if lineage:
        return [(e["to"], e["from"], owner[e["to"]]) for e in lineage.get("edges", [])
                if e.get("to") in owner and e.get("from") in owner], owner
    es = []
    for p in products:
        ins = [i for i in p.get("inputs", []) if i.startswith(PREFIX) and i in owner]
        es += [(o, i, p["id"]) for o in p.get("outputs", []) if o.startswith(PREFIX) for i in ins]
    return es, owner


def candidates(products, terms, lineage=None):
    tm = map_topics(products, terms)
    es, owner = _edges(products, lineage)
    new, exists, unmapped = [], [], set()
    for o, i, pid in es:
        for t in (o, i):
            if t not in tm: unmapped.add(t)
        if o not in tm or i not in tm: continue
        a, b = tm[o], tm[i]
        c = dict(relation="calculatedFrom", product=pid, from_term=a["fullyQualifiedName"], to_term=b["fullyQualifiedName"],
                 from_topic=o, to_topic=i, upstream_product=owner[i])
        (exists if ("calculatedFrom", b["fullyQualifiedName"]) in relations(a) else new).append(c)
    return dict(terms=len(terms), mapped_topics=len(tm), candidates=new, exists=exists, unmapped=sorted(unmapped),
                source="flink-sql" if lineage else "products.json")


ALLOWED_RELATIONS = ("calculatedFrom", "partOf", "relatedTo")     # この機能が書く関係。他の種類 (broader・narrower など、向きを取り違えやすいもの) は書かない


HUB_MAX = 5
NEGATIONS = ("別物", "とは別", "と区別")


def _sentences(text):
    """説明の最初の段落を、文に分ける (。 と改行の区切り)。"""
    first = html.unescape((text or "").strip().split("\n")[0]).replace("`", "")
    return [s.strip() for s in re.split(r"(?<=[。！？])", first) if s.strip()]


def _word(name, text):
    return re.search(r"(?<![A-Za-z0-9_])%s(?![A-Za-z0-9_])" % re.escape(name), text) is not None


# 汎用の時刻の項目: どのエンティティにも付くので、1 つのエンティティとの関係にすると誤解を招く。
# 12/22 の判断で、却下 9 件のうち 7 件がこの型だった。候補に出さない (名前が、完全に一致するものだけ)。
GENERIC_FIELDS = frozenset(("createdAt", "updatedAt", "calculatedAt", "createdTimestamp"))


def _generic(c):
    return any(c[k].rsplit(".", 1)[-1] in GENERIC_FIELDS for k in ("from_term", "to_term"))


def mention_candidates(terms, scope="first"):
    """scope="rest" は、第 1 段 (最初の段落) の候補に触れなかった用語だけを対象に、説明の 2 段落目以降を調べる (mention_rest_candidates)。
    汎用の時刻の項目 (GENERIC_FIELDS) が関わる候補は、除く。"""
    out = mention_rest_candidates(terms) if scope == "rest" else _first_candidates(terms)
    return [c for c in out if not _generic(c)]


def _first_candidates(terms):
    """説明の最初の段落に、他の用語の名前が出てくる組を、関係の候補にする (根拠の文つき)。
    関係の種類は 2 つだけ: 小文字始まりの用語 (フィールド) が、大文字始まりの用語 (エンティティ) を挙げ、かつ根拠の文に「のフィールド」があれば partOf、それ以外は relatedTo。
    これは推測なので、人が根拠を読んで承認する。既に何か関係がある組と、同じ組の逆向きは出さない。"""
    by = {t["name"]: t for t in terms if t.get("name") and t.get("fullyQualifiedName")}
    linked = set()
    for t in terms:
        for _, fqn in relations(t): linked.add(frozenset((t.get("fullyQualifiedName"), fqn)))
    isolated = {t.get("fullyQualifiedName") for t in terms if not relations(t) and not any(t.get("fullyQualifiedName") == f for r in terms for _, f in relations(r))}
    out, seen = [], set()
    for t in sorted(terms, key=lambda x: x.get("name") or ""):
        a = t.get("name")
        if a not in by: continue
        for sent in _sentences(t.get("description")):
            for m in sorted(by):
                if m == a or not re.search(r"(?<![A-Za-z0-9_])%s(?![A-Za-z0-9_])" % re.escape(m), sent): continue
                pair = frozenset((by[a]["fullyQualifiedName"], by[m]["fullyQualifiedName"]))
                if pair in linked or pair in seen or not (pair & isolated): continue      # 孤立した用語に関わらない組は出さない
                seen.add(pair)
                if any(w in sent for w in NEGATIONS): continue                      # 「別物」と書いてある文は、関係の根拠にならない
                rel = "partOf" if a[0].islower() and m[0].isupper() and "のフィールド" in sent else "relatedTo"
                out.append(dict(relation=rel, from_term=by[a]["fullyQualifiedName"], to_term=by[m]["fullyQualifiedName"], evidence=sent[:300], basis="description"))
    hub = collections.Counter(c["to_term"] for c in out)       # 多くの用語から挙げられる総称 (QDCA10 など) は、関係が意味を持たないので外す
    return [c for c in out if hub[c["to_term"]] <= HUB_MAX]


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


def mention_rest_candidates(terms):
    """第 1 段の候補に触れなかった (まだ孤立の) 用語を対象に、説明の 2 段落目以降から候補を作る。根拠の強さは 3 種類:
    (1) 「フィールド: a(…)、b(…)」の一覧   → 一覧にある小文字始まりの用語 a, b が、この (大文字始まりの) 用語の partOf
    (2) 表の行「| a | 型 | 説明 |」        → 第 1 列が用語なら、小文字始まり (フィールド) のほうが、大文字始まり (エンティティ) の partOf
    (3) 普通の文に他の用語が出てくる        → relatedTo (弱い)
    第 1 段の候補と同じ組、既にある関係、「別物」の文、総称は出さない。"""
    first = _first_candidates(terms)
    taken = {frozenset((c["from_term"], c["to_term"])) for c in first}
    touched = {c["from_term"] for c in first} | {c["to_term"] for c in first}
    linked = set(); related = set()
    for t in terms:
        for _, f in relations(t): linked.add(frozenset((t.get("fullyQualifiedName"), f))); related.add(f); related.add(t.get("fullyQualifiedName"))
    rest = {t.get("fullyQualifiedName") for t in terms} - touched - related
    by = {t["name"]: t for t in terms if t.get("name") and t.get("fullyQualifiedName")}
    out, seen = [], set()

    def add(a, m, rel, ev):
        fa, fm = by[a]["fullyQualifiedName"], by[m]["fullyQualifiedName"]
        pair = frozenset((fa, fm))
        if a == m or pair in linked or pair in taken or pair in seen or not (pair & rest): return
        if any(w in ev for w in NEGATIONS): return
        seen.add(pair)
        out.append(dict(relation=rel, from_term=fa, to_term=fm, evidence=ev[:300], basis="description-structured" if rel == "partOf" else "description"))

    for t in sorted(terms, key=lambda x: x.get("name") or ""):
        a = t.get("name")
        if a not in by: continue
        lines = [html.unescape(p).replace("`", "").strip() for p in (t.get("description") or "").split("\n") if p.strip()][1:]
        for line in lines:
            cells = [c.strip() for c in line.strip("|").split("|")] if line.startswith("|") else []
            head = cells[0] if cells else ""
            if "フィールド:" in line or "フィールド：" in line:                          # (1) フィールドの一覧
                for m in sorted(by):
                    if m != a and m[0].islower() and a[0].isupper() and _word(m, line): add(m, a, "partOf", line)
            elif head in by and head != a:                                              # (2) 表の行
                if head[0].islower() and a[0].isupper(): add(head, a, "partOf", line)       # 自分 (エンティティ) の表に並ぶフィールド
                elif head[0].isupper() and a[0].islower(): add(a, head, "partOf", line)     # フィールドの説明の、使われる先の表
                else: add(a, head, "relatedTo", line)
            elif not line.startswith("|"):                                              # (3) 普通の文
                for sent in re.split(r"(?<=[。！？])", line):
                    for m in sorted(by):
                        if m != a and _word(m, sent): add(a, m, "relatedTo", sent.strip())
    hub = collections.Counter(c["to_term"] for c in out)
    return [c for c in out if hub[c["to_term"]] <= HUB_MAX]
