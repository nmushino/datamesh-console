"""接続台帳: アプリのソースから読んだ接続 (アプリ × チャネル × トピック × サイト) と、宣言 (products.json) とのずれ。

読むだけ。何も書き換えず、提案にも、まだ、しない (影の段階)。ずれの内容を人が見て、本当に直すべきものが分かってから、提案にする。
products.json の consumes / produces は、マップに描く接続を選んだもの。ソースの接続の全部ではないので、「ずれ」は、まず、一覧で見る。
"""
import json, os, re, time

LEDGER_FILE = os.environ.get("LEDGER_FILE", os.path.join(os.path.dirname(os.environ.get("WATCH_FILE", "/data/watch.json")) or ".", "connection-ledger.json"))
_MIRROR = re.compile(r"^shop-[abc]site\.")


def base(t):
    return _MIRROR.sub("", t)


def entries(facts):
    """analyzer.analyze の結果 → 接続の一覧。環境変数だけで決まるトピック (resolved が False) は、含めない。"""
    out = []
    for key, d in (("consumes", "読む"), ("produces", "書く")):
        for c in facts.get("kafka", {}).get(key, []):
            if c.get("resolved") is False:
                continue
            out.append(dict(direction=d, channel=c["channel"], topic=c["topic"], site=c.get("site", "")))
    return out


def build(apps, fetch, analyze, now=time.time):
    """source (GitHub の URL) を持つアプリを解析して、台帳を作る。取れなかったアプリは、error を残し、ほかは続ける。"""
    res = {}
    for a in apps:
        if not a.get("source"):
            continue
        try:
            res[a["id"]] = dict(source=a["source"], entries=entries(analyze(fetch(a["source"]))))
        except Exception as e:
            res[a["id"]] = dict(source=a["source"], entries=[], error="%s: %s" % (type(e).__name__, str(e)[:80]))
    return dict(generated=int(now()), apps=res)


def _ignore(a, key):
    """宣言 (products.json) の ledger_ignore: {"consumes": {トピック: 理由}, "produces": {…}}。ずれの一覧から外す (理由を書く)。"""
    return (a.get("ledger_ignore") or {}).get(key) or {}


def _diff(apps, ledger):
    for a in apps:
        L = (ledger.get("apps") or {}).get(a["id"])
        if not L or L.get("error"):
            continue
        for d, key in (("読む", "consumes"), ("書く", "produces")):
            src = {base(e["topic"]) for e in L["entries"] if e["direction"] == d}
            dec = set(a.get(key, []))
            for t in sorted(src - dec):
                yield dict(app=a["id"], direction=d, topic=t, kind="undeclared"), _ignore(a, key).get(t)
            for t in sorted(dec - src):
                yield dict(app=a["id"], direction=d, topic=t, kind="unconfirmed"), _ignore(a, key).get(t)


def drift(apps, ledger):
    """台帳 (ソース) と、宣言 (consumes / produces) の差。ledger_ignore に理由つきで書いたものは、含めない。
    undeclared = ソースにあるが、宣言にない / unconfirmed = 宣言にあるが、ソースにない。台帳が取れなかったアプリは、出さない。"""
    return [x for x, why in _diff(apps, ledger) if why is None]


def ignored(apps, ledger):
    """ずれの一覧から外したもの (理由つき)。外した理由が、見えるように返す。"""
    return [dict(x, reason=why) for x, why in _diff(apps, ledger) if why is not None]


def load():
    try:
        return json.load(open(LEDGER_FILE))
    except Exception:
        return dict(generated=0, apps={})


def save(ledger):
    os.makedirs(os.path.dirname(LEDGER_FILE) or ".", exist_ok=True)
    tmp = LEDGER_FILE + ".tmp"
    json.dump(ledger, open(tmp, "w"), ensure_ascii=False)
    os.replace(tmp, LEDGER_FILE)
