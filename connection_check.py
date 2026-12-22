"""新しいアプリの接続先の検査 (規則で決まるものだけ。何も変えず、提案に書く材料を返す)。

A. 接続先のトピックが、どのサイトにも無い        → kind "missing"
B. 接続先のサイトに無いが、別のサイトにある      → kind "wrong_site"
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


def check(facts, by_site, home=""):
    """facts: analyzer.analyze の結果。by_site: {"A": [トピック名…], …} (watch の snapshot の kafka)。
    home: アプリの既定のサイト (分かれば)。チャネルごとの接続先 (site) が優先。"""
    by_site = {k: v for k, v in (by_site or {}).items() if v}
    out = []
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
