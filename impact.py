"""影響分析: ある Topic・プロダクト・アプリ・用語を起点に、下流 (または上流) をたどる (読み取り専用。決定論で、AI は使わない)。

グラフの節 (kind:id) と辺:
  topic → product   (プロダクトの入力)      product → topic (プロダクトの出力)
  topic → app       (アプリが購読)          app → topic     (アプリが出力)
  app → app         (feeds)
用語は、`dataproduct-*` の出力 Topic に名前で対応づけたもの (glossary.map_topics) を、Topic の節に付ける。
各用語には、OpenMetadata の calculatedFrom の関係でも到達できるか (`in_om_graph`) を付ける。False は、関係が OpenMetadata に未登録のしるし。
循環 (orders-up → order-events → ... ) があっても、最短の経路で一度だけ数える。
"""
from collections import deque

import glossary


def build_graph(products, apps):
    fwd, rev = {}, {}

    def edge(a, b):
        fwd.setdefault(a, set()).add(b)
        rev.setdefault(b, set()).add(a)
    for p in products:
        for t in p.get("inputs", []): edge("topic:" + t, "product:" + p["id"])
        for t in p.get("outputs", []): edge("product:" + p["id"], "topic:" + t)
    for a in apps:
        for t in a.get("consumes", []): edge("topic:" + t, "app:" + a["id"])
        for t in a.get("produces", []): edge("app:" + a["id"], "topic:" + t)
        for f in a.get("feeds", []): edge("app:" + a["id"], "app:" + f)
    return fwd, rev


def resolve(start, products, apps, terms):
    """起点の文字列を節にする。Topic 名・プロダクト id・アプリ id・用語名 (または FQN)。見つからなければ ValueError。曖昧なら全部を返す。"""
    s = (start or "").strip()
    if not s: raise ValueError("start を指定してください (Topic 名・プロダクト id・アプリ id・用語名)")
    topics = {t for p in products for t in p.get("inputs", []) + p.get("outputs", [])} | {t for a in apps for t in a.get("consumes", []) + a.get("produces", [])}
    out = []
    if s in topics: out.append("topic:" + s)
    if any(p["id"] == s for p in products): out.append("product:" + s)
    if any(a["id"] == s for a in apps): out.append("app:" + s)
    tm = glossary.map_topics(products, terms)
    for o, t in tm.items():
        if s in (t["name"], t["fullyQualifiedName"]): out.append("topic:" + o)
    if not out: raise ValueError("起点が見つかりません: %s" % s)
    return out


def _walk(starts, edges):
    seen = {n: (0, None) for n in starts}
    q = deque(starts)
    while q:
        n = q.popleft()
        for m in sorted(edges.get(n, ())):
            if m not in seen:
                seen[m] = (seen[n][0] + 1, n)
                q.append(m)
    return seen


def _om_closure(terms, start_fqns, downstream):
    """OpenMetadata の calculatedFrom で、起点の用語から到達できる用語の FQN の集合 (下流 = その用語から計算されるもの)。"""
    to_from = {}
    for t in terms:
        for rel, tgt in glossary.relations(t):
            if rel == "calculatedFrom": to_from.setdefault(t["fullyQualifiedName"], set()).add(tgt)
    edges = {}
    for a, bs in to_from.items():
        for b in bs:
            (edges.setdefault(b, set()) if downstream else edges.setdefault(a, set())).add(a if downstream else b)
    return set(_walk(list(start_fqns), edges))


def analyze(start, products, apps, terms, direction="downstream"):
    if direction not in ("downstream", "upstream"): raise ValueError("direction は downstream / upstream")
    starts = resolve(start, products, apps, terms)
    fwd, rev = build_graph(products, apps)
    seen = _walk(starts, fwd if direction == "downstream" else rev)
    tm = glossary.map_topics(products, terms)
    term_of = {o: t for o, t in tm.items()}
    start_fqns = {term_of[n[6:]]["fullyQualifiedName"] for n in starts if n.startswith("topic:") and n[6:] in term_of}
    om = _om_closure(terms, start_fqns, direction == "downstream") if start_fqns else set()
    nodes = {"topic": [], "product": [], "app": [], "term": []}
    for n, (d, via) in sorted(seen.items(), key=lambda kv: (kv[1][0], kv[0])):
        if n in starts: continue
        kind, ident = n.split(":", 1)
        item = dict(id=ident, depth=d, via=via)
        nodes[kind].append(item)
        if kind == "topic" and ident in term_of:
            t = term_of[ident]
            nodes["term"].append(dict(id=t["fullyQualifiedName"], name=t["name"], topic=ident, depth=d, in_om_graph=t["fullyQualifiedName"] in om))
    return dict(start=start, resolved=starts, direction=direction, total=sum(len(v) for k, v in nodes.items() if k != "term"),
                topics=nodes["topic"], products=nodes["product"], apps=nodes["app"], terms=nodes["term"],
                terms_missing_in_om=[t["name"] for t in nodes["term"] if not t["in_om_graph"]])
