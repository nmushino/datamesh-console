"""新しいアプリの接続先の検査 (規則で決まるものだけ。何も変えず、提案に書く材料を返す)。

A. 接続先のトピックが、どのサイトにも無い        → kind "missing"
B. 接続先のサイトに無いが、別のサイトにある      → kind "wrong_site"
C. 分析用 (purpose=analytics) のアプリが、元のトピックを読んでいて、そこから作ったデータプロダクトがある → kind "use_dataproduct"
   業務用 (operational) と、書かれていないアプリには出さない (データプロダクトは約 8 分遅れるため)。
D. アプリが、データプロダクトの出力トピック (プロダクトの outputs) に、直接書いている      → kind "direct_write" (warn)
   書き手は Flink のジョブのはず。アプリの produces / writes に宣言してあるもの (意図した例外) には出さない。
   名前が dataproduct- でも、どのプロダクトの出力でもないもの (例: component-stock-decrement は入力) は対象外。
読む側 (consumes) は warn、書く側 (produces) は info (新しいアプリが自分でトピックを作ることがあるため)。
トピック名が環境変数で、既定値もない (resolved が False) ものは、検査しない。
"""
import re

_MIRROR = re.compile(r"^shop-[abc]site\.")


def _base(t):
    return _MIRROR.sub("", t)


def _where(topic, by_site):
    """topic が見つかるサイトの一覧。ミラー先の接頭辞 (shop-bsite.) つきの名前も、同じものとみなす。"""
    b = _base(topic)
    return sorted(s for s, ts in by_site.items() if any(_base(x) == b for x in ts))


def dataproducts_of(topic, products):
    """元のトピックを入力に持つデータプロダクトの、出力トピック。"""
    b = _base(topic)
    return sorted({o for p in products or [] if b in [_base(i) for i in p.get("inputs", [])] for o in p.get("outputs", []) if o.startswith("dataproduct-")})


def check(facts, by_site, home="", purpose="", products=None, declared=None):
    """facts: analyzer.analyze の結果。by_site: {"A": [トピック名…], …} (watch の snapshot の kafka)。
    home: アプリの既定のサイト (分かれば)。チャネルごとの接続先 (site) が優先。
    declared: アプリが宣言済みの書き込み先 (produces と writes)。規則 D の例外 (意図して書くもの)。"""
    by_site = {k: v for k, v in (by_site or {}).items() if v}
    out = []
    if purpose == "analytics":
        for c in facts.get("kafka", {}).get("consumes", []):
            if c.get("resolved") is False or _base(c["topic"]).startswith("dataproduct-"):
                continue
            dp = dataproducts_of(c["topic"], products)
            if dp:
                out.append(dict(kind="use_dataproduct", level="info", channel=c["channel"], topic=c["topic"], site=c.get("site") or home, suggest=dp, direction="読む",
                                text="分析用のアプリが、元のトピック %s を読んでいます。データプロダクト %s が使えます (約 8 分遅れます。業務の処理には使わないでください)。" % (c["topic"], "・".join(dp))))
    owned = {_base(o): p for p in products or [] for o in p.get("outputs", [])}
    ok = {_base(t) for t in declared or []}
    for c in facts.get("kafka", {}).get("produces", []):
        b = _base(c["topic"])
        if c.get("resolved") is False or b not in owned or b in ok:
            continue
        p = owned[b]
        out.append(dict(kind="direct_write", level="warn", channel=c["channel"], topic=c["topic"], site=c.get("site") or home, direction="書く", product=p.get("id"),
                        text="書くトピック %s は、データプロダクト %s の出力です。書き手は Flink のジョブのはずです。アプリが直接書く意図があれば、products.json の writes に宣言してください。" % (c["topic"], p.get("title") or p.get("id"))))
    if not by_site:
        return out
    for direction, key in (("読む", "consumes"), ("書く", "produces")):
        for c in facts.get("kafka", {}).get(key, []):
            if c.get("resolved") is False:
                continue
            topic, site = c["topic"], c.get("site") or home
            found = _where(topic, by_site)
            level = "warn" if key == "consumes" else "info"
            if site and site in found or (not site and found):
                continue
            if not found:
                out.append(dict(kind="missing", level=level, channel=c["channel"], topic=topic, site=site, direction=direction,
                                text="%sトピック %s は、どのサイトにもありません (つづり・接頭辞を確認)。" % (direction, topic)))
            elif site:
                out.append(dict(kind="wrong_site", level=level, channel=c["channel"], topic=topic, site=site, found=found, direction=direction,
                                text="%sトピック %s は、%sサイトにありません。%sサイトにあります。" % (direction, topic, site, "・".join(found))))
    return out
