"""接続台帳: アプリのソースから読んだ接続 (アプリ × チャネル × トピック × サイト) と、宣言 (products.json) とのずれ。

読むだけ。何も書き換えず、提案にも、まだ、しない (影の段階)。ずれの内容を人が見て、本当に直すべきものが分かってから、提案にする。
products.json の consumes / produces は、マップに描く接続を選んだもの。ソースの接続の全部ではないので、「ずれ」は、まず、一覧で見る。
"""
import json, os, re, threading, time

LEDGER_FILE = os.environ.get("LEDGER_FILE", os.path.join(os.path.dirname(os.environ.get("WATCH_FILE", "/data/watch.json")) or ".", "connection-ledger.json"))
_MIRROR = re.compile(r"^shop-[abc]site\.")
_LOCK = threading.Lock()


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
            dec = set(a.get(key, [])) | set(a.get("reads" if key == "consumes" else "writes", []))     # reads / writes = 参照のみ (地図・影響分析には使わないが、台帳では宣言済み)
            for t in sorted(src - dec):
                yield dict(app=a["id"], direction=d, topic=t, kind="undeclared"), _ignore(a, key).get(t)
            for t in sorted(dec - src):
                yield dict(app=a["id"], direction=d, topic=t, kind="unconfirmed"), _ignore(a, key).get(t)


def build_one(app, fetch, analyze, url=""):
    """1 アプリ分の台帳。url を渡すと、その版 (例: <source>/tree/<コミット>) を読む。失敗は error に残す。"""
    try:
        return dict(source=app["source"], entries=entries(analyze(fetch(url or app["source"]))), updated=int(time.time()))
    except Exception as e:
        return dict(source=app["source"], entries=[], error="%s: %s" % (type(e).__name__, str(e)[:80]), updated=int(time.time()))


def facts_of(entry):
    """台帳の 1 アプリ分 → connection_check.check の入力の形。"""
    f = dict(consumes=[], produces=[])
    for e in entry.get("entries", []):
        f["consumes" if e["direction"] == "読む" else "produces"].append(dict(channel=e["channel"], topic=e["topic"], site=e.get("site", ""), resolved=True))
    return dict(kafka=f)


def inspect(app, entry, by_site, products):
    """1 アプリ分の接続の検査 (規則 A・B・C) と、宣言とのずれ。台帳が取れていなければ、error だけ返す。"""
    import connection_check
    if not entry or entry.get("error"):
        return dict(error=(entry or {}).get("error") or "台帳がありません", checks=[], drift=[], ignored=[])
    led = dict(apps={app["id"]: entry})
    return dict(checks=connection_check.check(facts_of(entry), by_site, purpose=app.get("purpose", ""), products=products,
                                      declared=list(app.get("produces", [])) + list(app.get("writes", []))),
                drift=drift([app], led), ignored=ignored([app], led))


def update(app_id, entry):
    """保存済みの台帳に、1 アプリ分を入れ替える (一括の refresh と同時に書いても壊れないよう、ロックする)。"""
    with _LOCK:
        lg = load()
        lg.setdefault("apps", {})[app_id] = entry
        lg["generated"] = int(time.time())
        save(lg)


def app_for(apps, ev):
    """CI のイベントの app / repoUrl から、products.json の apps を探す (id、リポジトリ名、source の URL のどれかが合えば)。"""
    name = str(ev.get("app") or "").strip().lower()
    repo = str(ev.get("repoUrl") or "").strip().lower().removesuffix(".git").rstrip("/")
    for a in apps:
        src = (a.get("source") or "").lower().removesuffix(".git").rstrip("/")
        if not src:
            continue
        tail = src.rsplit("/", 1)[-1]
        if name and name in (a["id"].lower(), tail, tail.removeprefix("quarkusdroneshop-")) or (repo and repo == src):
            return a
    return None


def drift(apps, ledger):
    """台帳 (ソース) と、宣言 (consumes / produces) の差。ledger_ignore に理由つきで書いたものは、含めない。
    undeclared = ソースにあるが、宣言にない / unconfirmed = 宣言にあるが、ソースにない。台帳が取れなかったアプリは、出さない。"""
    return [x for x, why in _diff(apps, ledger) if why is None]


def ignored(apps, ledger):
    """ずれの一覧から外したもの (理由つき)。外した理由が、見えるように返す。"""
    return [dict(x, reason=why) for x, why in _diff(apps, ledger) if why is not None]


def changes(old, new):
    """前回と今回の台帳を比べて、接続 (読む・書くトピック) が変わったアプリを返す。
    前回が無い・読めなかったアプリ、今回読めなかったアプリは、比べられないので、含めない (基準にするだけ)。"""
    out = []
    for aid, n in sorted((new.get("apps") or {}).items()):
        o = (old.get("apps") or {}).get(aid)
        if not o or o.get("error") or n.get("error"):
            continue
        so = {(e["direction"], e["topic"]) for e in o.get("entries", [])}
        sn = {(e["direction"], e["topic"]) for e in n.get("entries", [])}
        if so != sn:
            out.append(dict(app=aid, added=sorted(sn - so), removed=sorted(so - sn)))
    return out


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
