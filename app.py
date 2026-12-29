import re, html
#!/usr/bin/env python3
"""OpsManager: Dataproduct のデータの流れと基盤 OSS の状態を 1 画面に出す。
標準ライブラリのみ。環境変数で各 API の URL を渡すとライブ収集、未指定ならモック。
  FLINK_URL=http://dataproducts-flink-rest:8081   APICURIO_URL=http://droneshop-apicurioregistry-kafkasql-service:8080
  LAKEKEEPER_URL=http://dataproducts-lakekeeper:8181  TRINO_URL=http://trino:8080  MINIO_URL=http://minio:9000
  KAFKA_BOOTSTRAP=host:9092 (kafka-python が入っている場合のみ。トピックの件数/鮮度)
"""
import json, os, time, threading, urllib.request, urllib.parse, urllib.error, concurrent.futures as cf
import onboarding as _onb
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

HERE = os.path.dirname(os.path.abspath(__file__))
DEF = json.load(open(os.path.join(HERE, "products.json")))
ENV = lambda k: os.environ.get(k, "").rstrip("/")
T0 = time.time()
STALE_SEC = int(os.environ.get("STALE_SEC", "900"))

def get(url, timeout=4):
    with urllib.request.urlopen(url, timeout=timeout) as r:
        return json.loads(r.read() or b"null")

def ok(state, detail="", **kw): return dict(state=state, detail=detail, **kw)

# ---- collectors: それぞれ {state: ok|warn|down|unknown, detail, ...} を返す ----
def URLS(k): return [x.strip().rstrip("/") for x in os.environ.get(k, "").split(",") if x.strip()]

# FLINK_URL / APICURIO_URL はカンマ区切りで複数指定できる (A/B/C サイトごとに別クラスタのため結果を合算する)
def _sink_records(u, jid):
    """ジョブ最終 vertex のシンク (Kafka/Iceberg の Writer) が受け取った累計レコード数。取れなければ None。"""
    try:
        vs = get(f"{u}/jobs/{jid}")["vertices"]
        v = vs[-1]["id"]
        names = sorted({m["id"].split(".", 1)[1] for m in get(f"{u}/jobs/{jid}/vertices/{v}/metrics")
                        if m["id"][:1].isdigit() and m["id"].endswith("__Writer.numRecordsIn")})
        if not names: return None
        r = get(f"{u}/jobs/{jid}/vertices/{v}/subtasks/metrics?get={urllib.parse.quote(names[0])}&agg=sum")
        return int(r[0]["sum"]) if r else None
    except Exception: return None

def c_flink():
    us = URLS("FLINK_URL")
    if not us: return None
    jobs, errs = [], []
    for u in us:
        try:
            js = [dict(jid=j["jid"], name=j["name"], state=j["state"], start=j["start-time"], tasks=j["tasks"], site=((site_label(u) or "")[:1] or None), _u=u)
                  for j in get(u + "/jobs/overview")["jobs"]]
            with cf.ThreadPoolExecutor(8) as ex:   # 出力件数 (Kafka に直接つながらない環境の代替)
                for j, n in zip(js, ex.map(lambda j: _sink_records(u, j["jid"]) if j["state"] == "RUNNING" else None, js)): j["out"] = n
            for j in js: j.pop("_u")
            jobs += js
        except Exception as e: errs.append(str(e)[:120])
    if errs and len(errs) == len(us): return dict(reachable=False, error=errs[0], jobs=[])
    return dict(reachable=True, jobs=jobs, **({"warn": errs} if errs else {}))

def c_apicurio():
    us = URLS("APICURIO_URL")
    if not us: return None
    subs, errs = set(), []
    for u in us:
        try: subs |= {a["id"] for a in get(u + "/apis/registry/v2/search/artifacts?limit=500")["artifacts"]}
        except Exception as e: errs.append(str(e)[:120])
    if errs and len(errs) == len(us): return dict(reachable=False, error=errs[0], subjects=[])
    return dict(reachable=True, subjects=sorted(subs))

def _multi(env, path):
    us = URLS(env)
    if not us: return None
    errs = []
    for u in us:
        try: get(u + path); return dict(reachable=True)
        except urllib.error.HTTPError: return dict(reachable=True)   # 応答はある
        except Exception as e: errs.append(str(e)[:120])
    return dict(reachable=False, error=errs[0])

def c_lakekeeper(): return _multi("LAKEKEEPER_URL", "/health")

_SA = "/var/run/secrets/kubernetes.io/serviceaccount/"

def c_skupper():
    """Skupper (VAN) の状態。DH の Site リソースの status.network には、ネットワークに参加している全サイトと
    そのリンクの稼働が入っているので、この 1 回の読み取りで A/B/C との接続をまとめて確認できる。
    SKUPPER_NAMESPACE / SKUPPER_SITE (Site の名前) が未設定なら確認しない。"""
    ns, name = os.environ.get("SKUPPER_NAMESPACE", "").strip(), os.environ.get("SKUPPER_SITE", "").strip()
    if not ns or not name: return None
    import ssl
    try:
        tok = open(_SA + "token").read().strip()
        ctx = ssl.create_default_context(cafile=_SA + "ca.crt")
        url = f"https://{os.environ['KUBERNETES_SERVICE_HOST']}:{os.environ.get('KUBERNETES_SERVICE_PORT', '443')}/apis/skupper.io/v2alpha1/namespaces/{ns}/sites/{name}"
        with urllib.request.urlopen(urllib.request.Request(url, headers={"Authorization": "Bearer " + tok}), timeout=6, context=ctx) as r:
            st = (json.loads(r.read()) or {}).get("status") or {}
    except urllib.error.HTTPError as e:
        return dict(reachable=False, error=f"Site を読めません (HTTP {e.code}。権限か名前を確認)")
    except Exception as e:
        return dict(reachable=False, error=str(e)[:120])
    ready = next((c for c in st.get("conditions", []) if c.get("type") == "Ready"), {})
    sites = {}
    for n in st.get("network") or []:
        links = n.get("links") or []
        sites[n.get("name", "")] = dict(links=len(links), up=sum(1 for l in links if l.get("operational")))
    return dict(reachable=True, ready=ready.get("status") == "True", message=ready.get("message") or st.get("message", ""),
                sites=sites, count=st.get("sitesInNetwork"), me=name)

_DBZ_TYPE = {"PostgresConnector": "PostgreSQL", "MySqlConnector": "MySQL", "MongoDbConnector": "MongoDB", "SqlServerConnector": "SQL Server",
             "OracleConnector": "Oracle", "Db2Connector": "Db2", "MariaDbConnector": "MariaDB"}

def debezium_detail():
    """watcher が各サイトから集めた KafkaConnector の状態。class が io.debezium. で始まるものを Debezium と判定する。"""
    import watch
    out = []
    for site, v in sorted((watch.connectors() or {}).items()):
        for c in v.get("items", []):
            cls = c.get("class") or ""
            dbz = cls.startswith("io.debezium.")
            tasks = c.get("tasks") or []
            bad = [t for t in tasks if t.get("state") != "RUNNING"]
            ok = c.get("state") == "RUNNING" and not bad and c.get("ready") == "True"
            out.append(dict(site=site, name=c.get("name"), cluster=c.get("cluster"), cls=cls, debezium=dbz,
                            type=_DBZ_TYPE.get(cls.rsplit(".", 1)[-1], cls.rsplit(".", 1)[-1]) if dbz else "",
                            state=c.get("state") or "-", ready=c.get("ready"), ok=ok, tasks=tasks,
                            version=c.get("version") or "", ctype=c.get("type") or "", tasks_max=c.get("tasksMax"), topics=c.get("topics") or [],
                            worker=c.get("worker") or "", config=c.get("config") or {}, pod=c.get("pod"), age=int(time.time() * 1000) - v.get("at", 0)))
    return dict(ok=True, connectors=out, received=bool(out))

def postgres_detail():
    """watcher が各サイトから集めた PostgresCluster の状態 (DB へは接続しない)。"""
    import watch
    out = []
    for site, v in sorted((watch.postgres() or {}).items()):
        for c in v.get("items", []):
            pods = c.get("pods") or []
            inst = c.get("instances") or []
            ready = bool(inst) and all(i.get("ready", 0) >= i.get("replicas", 1) > 0 for i in inst)
            live = [p for p in pods if p.get("role") in ("master", "replica", "primary", "repo-host")]
            podsok = all(p.get("phase") == "Running" and p.get("ready", "0/1").split("/")[0] == p.get("ready", "0/1").split("/")[1] for p in live)
            out.append(dict(site=site, name=c.get("name"), version=c.get("version"), instances=inst, ready=ready, ok=ready and podsok,
                            pgbouncer=c.get("pgbouncer"), monitoring=c.get("monitoring"), pods=pods, pvcs=c.get("pvcs") or [],
                            backup_last=c.get("backup_last") or "", tables=c.get("tables"), age=int(time.time() * 1000) - v.get("at", 0)))
    return dict(ok=True, clusters=out, received=bool(out))

# ---- 運用上の問題の一覧 (AI チャットの運用エージェント用。OpsManager が画面に出している状態と同じ元のデータを、問題のある箇所に絞ってまとめる。読み取りだけ) ----
def _dur_ja(sec):
    if sec is None: return "不明"
    sec = int(sec)
    return "%d 秒" % sec if sec < 90 else "%d 分" % round(sec / 60) if sec < 5400 else "%d 時間" % round(sec / 3600) if sec < 172800 else "%d 日" % round(sec / 86400)

def ops_summary():
    import watch
    snap = snapshot()
    probs, unknown = [], []
    def add(level, area, target, msg): probs.append(dict(level=level, area=area, target=target, message=msg))
    for c in snap.get("platform") or []:
        st = c.get("state")
        if st in ("down", "warn"): add(st, "基盤", c.get("name"), c.get("detail") or "")
        elif st == "unknown": unknown.append(c.get("name"))
    prods = snap.get("products") or []
    for p in prods:
        title = p.get("title") or p.get("id")
        fl = p.get("flink") or {}
        if fl.get("state") in ("down", "warn"): add(fl["state"], "Flink ジョブ", title, "ジョブの状態: %s" % (fl.get("detail") or "不明"))
        for o in p.get("outs") or []:
            if o.get("state") in ("down", "warn"):
                bits = ["出力トピック %s" % o.get("topic")]
                if o.get("age") is not None: bits.append("最後の書き込みから %s 経過" % _dur_ja(o["age"]))
                if o.get("rate") is not None: bits.append("流量 %.1f 件/分" % o["rate"])
                if o.get("count") is not None: bits.append("件数 %s" % o["count"])
                add(o["state"], "データの鮮度", title, " / ".join(bits))
        for sc in p.get("schemas") or []:
            if sc.get("state") in ("down", "warn"): add(sc["state"], "スキーマ", title, "スキーマ %s の状態が %s" % (sc.get("subject"), sc["state"]))
    try:
        for c in debezium_detail().get("connectors", []):
            if c.get("debezium") and not c.get("ok"):
                bad = [t for t in (c.get("tasks") or []) if t.get("state") != "RUNNING"]
                tr = next((str(t.get("trace") or "") for t in bad if t.get("trace")), "")
                add("down", "Debezium", "%s サイト %s" % (str(c.get("site", ""))[:1].upper(), c.get("name")),
                    "コネクタ %s / 失敗したタスク %s%s" % (c.get("state"), ",".join("%s=%s" % (t.get("id"), t.get("state")) for t in bad) or "なし", (" / エラー: " + tr[:200].replace("\n", " ")) if tr else ""))
    except Exception as e: unknown.append("Debezium (%s)" % type(e).__name__)
    try:
        for c in postgres_detail().get("clusters", []):
            who = "%s サイト %s" % (str(c.get("site", ""))[:1].upper(), c.get("name"))
            if not c.get("ok"):
                inst = ", ".join("%s %s/%s" % (i.get("name"), i.get("ready"), i.get("replicas")) for i in c.get("instances") or [])
                badp = [p.get("name") for p in c.get("pods") or [] if p.get("role") in ("master", "replica", "primary", "repo-host") and p.get("phase") != "Running"]
                add("down", "PostgreSQL", who, "起動していない (インスタンス: %s)%s" % (inst or "なし", (" / 起動していない Pod: " + ", ".join(badp)) if badp else ""))
            for pd in c.get("pods") or []:
                if (pd.get("restarts") or 0) >= 5 and pd.get("role") in ("master", "replica", "primary", "repo-host"):
                    add("warn", "PostgreSQL", who, "Pod %s の再起動が %s 回" % (pd.get("name"), pd.get("restarts")))
    except Exception as e: unknown.append("PostgreSQL (%s)" % type(e).__name__)
    try: pending = len(watch.list_proposals("open"))
    except Exception: pending = None
    order = {"down": 0, "warn": 1}
    probs.sort(key=lambda x: (order.get(x["level"], 9), x["area"]))
    cnt = dict(down=sum(1 for x in probs if x["level"] == "down"), warn=sum(1 for x in probs if x["level"] == "warn"))
    text = "問題なし (確認した範囲では、異常な箇所はありません)" if not probs else "異常 %d 件、注意 %d 件" % (cnt["down"], cnt["warn"])
    return dict(ok=True, generated=int(time.time() * 1000), mock=bool(snap.get("mock")), snapshot_age_sec=int(time.time() - _cache[0]) if _cache[0] else None,
                summary=text, counts=cnt, problems=probs[:60], not_checked=unknown, pending_approvals=pending,
                checked=dict(platform=len(snap.get("platform") or []), products=len(prods)),
                note="Debezium・PostgreSQL・Lakekeeper の情報は watcher の定期実行 (15 分おき) の時点の値。Kafka・Flink・Trino などは Console が直接取得した値。")

def c_postgres():
    r = postgres_detail()
    if not r["received"]: return dict(reachable=None, error="PostgreSQL の情報を未受信 (watcher の実行を待っています)")
    return dict(reachable=True, clusters=r["clusters"])

def c_debezium():
    r = debezium_detail()
    if not r["received"]: return dict(reachable=None, error="コネクタ情報を未受信 (watcher の実行を待っています)")
    return dict(reachable=True, connectors=[c for c in r["connectors"] if c["debezium"]] or r["connectors"])

def c_simple(env, path):
    return lambda: _multi(env, path)

def _kafka_site(bootstrap, want):
    """1 サイト分: 対象トピックの件数と最終レコード時刻 (confluent-kafka。外部リスナーは認証なし)。"""
    from confluent_kafka import Consumer, TopicPartition
    c = Consumer({"bootstrap.servers": bootstrap, "group.id": "datamesh-console-status", "enable.auto.commit": False,
                  "socket.timeout.ms": 5000, "session.timeout.ms": 10000})
    try:
        md = c.list_topics(timeout=6)
        topics, mirrors, tail = {}, {}, []
        for t, tm in md.topics.items():
            if tm.error is not None: continue
            # 接頭辞なし = このサイトで書かれた元データ。"<別名>.<トピック>" = MirrorMaker2 が他サイトから複製したコピー (DefaultReplicationPolicy)
            mir = tuple(t.split(".", 1)) if "." in t and t.split(".", 1)[1] in want else None
            if t not in want and not mir: continue
            count = 0
            for pid in tm.partitions:
                lo, hi = c.get_watermark_offsets(TopicPartition(t, pid), timeout=4)
                count += hi - lo
                if hi > lo: tail.append(TopicPartition(t, pid, hi - 1))
            (mirrors.__setitem__(t, dict(alias=mir[0], topic=mir[1], count=count, last_ts=None)) if mir else topics.__setitem__(t, dict(count=count, last_ts=None)))
        if tail:                                   # 最終レコードの時刻 = 鮮度 (全パーティションをまとめて 1 回で読む)
            c.assign(tail); got, end = 0, time.time() + 4
            while got < len(tail) and time.time() < end:
                m = c.poll(0.5)
                if m is None or m.error(): continue
                got += 1; ts = m.timestamp()[1]
                tgt = topics.get(m.topic()) or mirrors.get(m.topic())
                if ts and tgt is not None: tgt["last_ts"] = max(tgt["last_ts"] or 0, ts)
        return topics, mirrors
    finally:
        c.close()

def c_kafka():
    named = [(x, os.environ["SITE_%s_BOOTSTRAP" % x]) for x in "ABC" if os.environ.get("SITE_%s_BOOTSTRAP" % x)]
    if not named and os.environ.get("KAFKA_BOOTSTRAP"): named = [("", os.environ["KAFKA_BOOTSTRAP"])]
    sites = [b for _, b in named]
    if not sites: return None
    want = {t for p in DEF["products"] for t in p["inputs"] + p["outputs"]} | {t for a in DEF["apps"] for t in a["produces"] + a["consumes"]}
    try:
        import confluent_kafka  # noqa: F401
    except ImportError: return dict(reachable=None, error="confluent-kafka 未導入", topics={})
    topics, errs, by_site = {}, [], {}
    with cf.ThreadPoolExecutor(len(sites)) as ex:
        futs = [(nm, ex.submit(_kafka_site, b, want)) for nm, b in named]
        for nm, f in futs:
            try:
                tp, mr = f.result()
                lab = (nm + " サイト") if nm else "Kafka"
                for t, v in tp.items():
                    o = topics.get(t)
                    topics[t] = v if not o else dict(count=o["count"] + v["count"], last_ts=max(o["last_ts"] or 0, v["last_ts"] or 0) or None)
                    by_site.setdefault(t, dict(sites=[], mirrors=[]))["sites"].append(dict(site=lab, count=v["count"], last_ts=v["last_ts"]))
                for m in mr.values():
                    by_site.setdefault(m["topic"], dict(sites=[], mirrors=[]))["mirrors"].append(dict(site=lab, alias=m["alias"], count=m["count"], last_ts=m["last_ts"]))
            except Exception as e: errs.append(str(e)[:80])
    if not topics and errs: return dict(reachable=False, error=errs[0], topics={})
    return dict(reachable=True, topics=topics, by_site=by_site, sites=len(sites), errors=errs)

def _sites_ready(by):
    return all(by.get(s) for s in "ABC")


def sync_connection(app, entry):
    """1 アプリ分の接続の検査をして、結果を提案 (connection_issue) に合わせる。A / B は、3 サイトのトピックの一覧が揃っているときだけ判断する
    (揃っていないと、別のサイトにあるトピックを、誤って「どこにもない」としてしまうため)。何も書き換えない (提案だけ)。"""
    import ledger, watch
    by = watch.site_topics()
    ready = _sites_ready(by)
    r = ledger.inspect(app, entry, by if ready else {}, DEF["products"])
    if not r.get("error"):
        watch.sync_connection_issues(app["id"], r["checks"], watch.CONN_ISSUE_KINDS if ready else ("direct_write",))
    return r


def recheck_connections():
    """保存済みの台帳に、いまのトピックの一覧で、全アプリの検査を当てる (GitHub は読まない)。トピックの一覧が変わったとき・台帳を更新したときに呼ぶ。"""
    try:
        import ledger
        apps = (ledger.load().get("apps") or {})
        for a in all_apps():
            e = apps.get(a["id"])
            if e and not e.get("error"): sync_connection(a, e)
    except Exception as e: print("WARN: 接続の再検査に失敗:", type(e).__name__, str(e)[:120])


def inspect_change(pid, ev):
    """アプリの変更 (CI) を受けたとき、そのアプリの台帳を、その版で作り直し、接続の検査を提案に添える。何も書き換えない。"""
    try:
        import analyzer, ledger, watch
        app = ledger.app_for(all_apps(), ev)
        if not app: return                                     # source のないアプリは、検査しない
        head = str(ev.get("headRevision") or "")
        url = app["source"] + ("/tree/" + head if re.match(r"^[0-9a-f]{7,40}$", head) else "")
        tok = os.environ.get("GITHUB_TOKEN", "")
        entry = ledger.build_one(app, lambda u: analyzer.fetch(u, tok), analyzer.analyze, url)
        if not entry.get("error"): ledger.update(app["id"], entry)
        watch.attach_connection(pid, dict(sync_connection(app, entry), app=app["id"], ref=head[:12]))
    except Exception as e: print("WARN: 接続の検査に失敗:", type(e).__name__, str(e)[:120])

def collect_live():
    with cf.ThreadPoolExecutor(8) as ex:
        fs = dict(flink=ex.submit(c_flink), apicurio=ex.submit(c_apicurio), lakekeeper=ex.submit(c_lakekeeper),
                  trino=ex.submit(c_simple("TRINO_URL", "/v1/info")), minio=ex.submit(c_simple("MINIO_URL", "/minio/health/live")),
                  kafka=ex.submit(c_kafka), skupper=ex.submit(c_skupper), debezium=ex.submit(c_debezium), postgres=ex.submit(c_postgres))
        return {k: v.result() for k, v in fs.items()}

def collect_mock():
    now = int(time.time() * 1000)
    names = ["sales_trends_5m", "sales_trends_daily", "order_events", "qdca10_lead_time", "customer_360", "component_stock", "stockout_risk"]
    jobs = [dict(name="insert-into_default_catalog.default_database." + n, state="RUNNING", start=now - 3.6e6,
                 tasks=dict(running=2, failed=0)) for n in names]
    topics = {t: dict(count=1200, last_ts=now - 40_000) for p in DEF["products"] for t in p["inputs"] + p["outputs"]}
    stalled = {"dataproduct-sales-trends-daily", "dataproduct-assembly-lead-time-qdca10pro"}
    for t, v in topics.items():
        if t not in stalled: v["count"] = 1200 + int((time.time() - T0) * 3)
    topics["dataproduct-sales-trends-daily"]["last_ts"] = now - 9 * 86400_000      # 鮮度切れの例
    topics["dataproduct-assembly-lead-time-qdca10pro"]["last_ts"] = now - 4000_000
    subs = sorted({s for p in DEF["products"] for s in p["subjects"]} - {"qdca10pro-lead-time-value"})
    return dict(flink=dict(reachable=True, jobs=[j for j in jobs if "qdca10pro" not in j["name"]]),
                apicurio=dict(reachable=True, subjects=subs), lakekeeper=dict(reachable=True),
                skupper=dict(reachable=True, ready=True, message="OK", count=4, me="skupper-rhdh",
                             sites={"skupper-rhdh": dict(links=6, up=6), "skupper-asite": dict(links=4, up=4), "skupper-bsite": dict(links=2, up=2), "skupper-csite": dict(links=0, up=0)}),
                trino=dict(reachable=True), minio=dict(reachable=True), kafka=dict(reachable=True, topics=topics), debezium=c_debezium(), postgres=c_postgres(), _mock=True)

# ---- 判定 ----
def age(ts): return None if not ts else (time.time() * 1000 - ts) / 1000

_PREV = {}
_OBS = {}   # topic -> (最新の件数, 件数が増えた最後の時刻, 初回観測時刻)  (Flink 件数での鮮度判定用)

def _flink_out(t, p, js):
    """Kafka に接続できないとき、Flink ジョブのシンク書き込み件数で出力トピックの状態を代わりに出す。"""
    key = t.replace("dataproduct-", "").replace("-", "_")
    cand = [j for j in js if key in j["name"].replace("-", "_")]
    if not cand and len(p["outputs"]) == 1: cand = js
    vals = [j["out"] for j in cand if j.get("out") is not None]
    if not vals: return dict(topic=t, state="unknown", detail="Flink の出力件数を取得できません", source="flink")
    # 同じジョブが複数 (再起動の重複) 並ぶことがあるため、最大のものを採用
    count = max(vals); now = time.time()
    c0, ch, seen = _OBS.get(t, (count, now, now))
    if count != c0: ch = now
    _OBS[t] = (count, ch, seen)
    a = now - ch
    rate = None
    if count != c0 or t in _OBS: rate = 0.0 if count == c0 else None
    st = "warn" if count == 0 or (a > STALE_SEC and now - seen > STALE_SEC) else "ok"
    return dict(topic=t, state=st, count=count, age=a, rate=rate, source="flink",
                detail="Flink シンクの書き込み件数 (ジョブ開始後の累計)")

def _skupper_state(r):
    """Skupper の判定。Site が Ready でない、または期待するサイトが見えない → down。
    全サイトが見えていて、稼働していないリンクがある → warn (冗長なリンクの不通を含む)。"""
    want = [x.strip() for x in os.environ.get("SKUPPER_EXPECT", "skupper-asite,skupper-bsite,skupper-csite").split(",") if x.strip()]
    sites = r.get("sites") or {}
    missing = [w for w in want if w not in sites]
    links = sum(v["links"] for v in sites.values()); up = sum(v["up"] for v in sites.values())
    if not r.get("ready"): return "down", f"Site が Ready ではありません: {r.get('message') or '不明'}"
    if missing: return "down", "見えないサイト: " + ", ".join(missing)
    msg = f"{len(sites)} サイト接続 / リンク {up}/{links} 稼働"
    return ("ok", msg) if up == links else ("warn", msg + " (未稼働のリンクあり)")

# ---- トピックの発生元サイトの Kafka Console (UI) へのリンク ----
# 発生元 = 接頭辞なしのトピックに件数があるサイト (件数が最も多いサイト)。UI の URL は KAFKA_UI_SITES="A=https://...,B=...,C=..." で指定でき、
# 未指定なら FLINK_URL などのルートのドメインから "shop-console-quarkusdroneshop-demo.<ドメイン>" を組み立てる。
_tl_cache = {}   # サイト文字 -> (期限, {トピック名: (kafka_id, topic_id)})

def kafka_ui_sites():
    out = {}
    for part in os.environ.get("KAFKA_UI_SITES", "").split(","):
        k, _, v = part.partition("=")
        if k.strip() and v.strip(): out[k.strip().upper()] = v.strip().rstrip("/")
    for env in ("FLINK_URL", "LAKEKEEPER_URL", "APICURIO_URL", "MINIO_URL"):
        for u in URLS(env):
            m = re.search(r"-demo(-[abc])?\.(apps\.ocp\.\w+\..+?)(?:[:/]|$)", u); lab = site_label(u)
            if m and lab and lab[0] not in out: out[lab[0]] = "https://shop-console-quarkusdroneshop-demo%s.%s" % (m.group(1) or "", m.group(2))
    return out

def _tl_ids(letter):
    c = _tl_cache.get(letter)
    if c and c[0] > time.time(): return c[1]
    base = kc_sites().get(letter.lower() + "site"); ids = {}
    if base:
        try:
            for k in get(base + "/api/kafkas", timeout=5).get("data", []):
                d = get("%s/api/kafkas/%s/topics?fields%%5Btopics%%5D=name&page%%5Bsize%%5D=500" % (base, k["id"]), timeout=8)
                for t in d.get("data", []): ids[t["attributes"]["name"]] = (k["id"], t["id"])
                break
        except Exception: ids = {}
    _tl_cache[letter] = (time.time() + (600 if ids else 60), ids)
    return ids

def topic_links(by_site):
    ui = kafka_ui_sites(); out = {}
    for t, v in (by_site or {}).items():
        has = [x for x in v.get("sites", []) if x.get("count", 0) > 0 and x.get("site", "")[:1] in ui]
        if not has: continue
        top = max(has, key=lambda x: x["count"]); letter = top["site"][0]
        kt = _tl_ids(letter).get(t)
        if kt: out[t] = dict(site=top["site"], url="%s/kafka/%s/topics/%s/messages" % (ui[letter], kt[0], kt[1]))
    return out

# ---- トピックの状態 (ヘルス・ディスク・件数・コンシューマー)。発生元サイトの Kafka Console API から取得 ----
_td_cache = {}

def topic_detail(topic, letter):
    key = (topic, letter)
    c = _td_cache.get(key)
    if c and c[0] > time.time(): return c[1]
    try:
        base = kc_sites().get(letter.lower() + "site"); kt = _tl_ids(letter).get(topic)
        if not base or not kt: raise RuntimeError("Kafka Console にトピックが見つかりません")
        a = get("%s/api/kafkas/%s/topics/%s" % (base, kt[0], kt[1]), timeout=8)["data"]["attributes"]
        parts = []
        for p in a.get("partitions") or []:
            off = p.get("offsets") or {}
            lo, hi = ((off.get("earliest") or {}).get("offset")), ((off.get("latest") or {}).get("offset"))
            reps = [dict(node=r.get("nodeId"), in_sync=bool(r.get("inSync")), size=(r.get("localStorage") or {}).get("size"), lag=(r.get("localStorage") or {}).get("offsetLag"),
                         leader=r.get("nodeId") == p.get("leaderId")) for r in p.get("replicas") or []]
            parts.append(dict(partition=p.get("partition"), leader=p.get("leaderId"), status=p.get("status"), earliest=lo, latest=hi, last_ts=((off.get("maxTimestamp") or {}).get("timestamp")),
                              count=(hi - lo) if lo is not None and hi is not None else None, size=p.get("leaderLocalStorage"), replicas=reps))
        try:
            groups = []
            for g in get("%s/api/kafkas/%s/topics/%s/groups" % (base, kt[0], kt[1]), timeout=8).get("data", []):
                gi = dict(id=g["attributes"].get("groupId"), state=g["attributes"].get("state"), offsets={}, lag=None)
                try:  # コミット済みオフセットとラグ (パーティションごと)
                    for o in get("%s/api/kafkas/%s/groups/%s" % (base, kt[0], g["id"]), timeout=8)["data"]["attributes"].get("offsets") or []:
                        if o.get("topicName") == topic: gi["offsets"][str(o.get("partition"))] = dict(offset=o.get("offset"), lag=o.get("lag"))
                    gi["lag"] = sum((v["lag"] or 0) for v in gi["offsets"].values())
                except Exception: pass
                groups.append(gi)
        except Exception: groups = None
        # ブローカー単位の CPU・メモリ・ディスク (Kafka Console API のノードメトリクス。直近 15 分)
        def _nm(nid):
            try:
                m = get("%s/api/kafkas/%s/nodes/%s/metrics?duration%%5Bmetrics%%5D=15" % (base, kt[0], nid), timeout=10)["data"]["attributes"]["metrics"].get("ranges") or {}
                def ser(k):
                    r = (m.get(k) or [{}])[0].get("range") or []
                    r = r[::2] if len(r) > 40 else r
                    return [[x[0], float(x[1])] for x in r]
                return dict(node=nid, cpu=ser("cpu_usage_seconds"), mem=ser("memory_usage_bytes"), disk=ser("volume_stats_used_bytes"), disk_cap=ser("volume_stats_capacity_bytes"))
            except Exception as e:
                return dict(node=nid, error=(type(e).__name__ + ": " + str(e))[:100])
        nids = sorted({str(r["node"]) for p in parts for r in p["replicas"] if r.get("node") is not None}, key=lambda x: int(x) if x.isdigit() else 0)
        with cf.ThreadPoolExecutor(max_workers=max(1, len(nids))) as ex: brokers = list(ex.map(_nm, nids))
        bad = [p for p in parts if p["status"] != "FullyReplicated"]
        res = dict(ok=True, site=letter + " サイト", name=a.get("name"), status=a.get("status"), visibility=a.get("visibility"), num_partitions=a.get("numPartitions") or len(parts),
                   log_bytes=a.get("totalLeaderLogBytes"), partitions=parts, groups=groups, brokers=brokers,
                   replicas_total=sum(len(p["replicas"]) for p in parts), replicas_in_sync=sum(1 for p in parts for r in p["replicas"] if r["in_sync"]),
                   health="down" if any(p["status"] in ("Offline",) for p in parts) else "warn" if bad else "ok")
    except Exception as e:
        res = dict(ok=False, error=(type(e).__name__ + ": " + str(e))[:160])
    _td_cache[key] = (time.time() + 15, res)
    return res

# ---- サイトごとのリンク: 登録済みの URL (A サイトのもの等) のドメイン部分を、各サイトのドメインに置き換える ----
def site_links(links):
    dom = {}
    for env in ("FLINK_URL", "LAKEKEEPER_URL", "APICURIO_URL", "MINIO_URL"):
        for u in URLS(env):
            m = re.search(r"(apps\.ocp\.[^/:]+)", u); lab = site_label(u)
            ns = _SITE_NS.search(u)
            if m and lab and lab[0] not in dom: dom[lab[0]] = (m.group(1), ns.group(0) if ns else None)
    out = {}
    for letter, (d, ns) in dom.items():
        o = {}
        for k in ("flink", "apicurio", "lakekeeper", "minio", "trino", "skupper"):
            u = (links.get(k) or "").split(",")[0].strip()
            if u and re.search(r"apps\.ocp\.[^/:]+", u):
                o[k] = re.sub(r"apps\.ocp\.[^/:]+", d, u, count=1)
                if ns: o[k] = _SITE_NS.sub(ns, o[k])
        ku = kafka_ui_sites().get(letter)
        if ku: o["kafka"] = ku
        out[letter] = o
    return out

# ---- Flink ジョブの状態と TaskManager の CPU・メモリ (OpsManager のノード詳細・ポップアップ用) ----
from collections import deque
_fl_hist = {}   # (site, tm id) -> deque([ts, cpu, heap_used, heap_max, managed_used, managed_total, nonheap])
_FL_M = "Status.JVM.CPU.Load,Status.JVM.Memory.Heap.Used,Status.JVM.Memory.Heap.Max,Status.Flink.Memory.Managed.Used,Status.Flink.Memory.Managed.Total,Status.JVM.Memory.NonHeap.Used"

def _fl_url(site):
    return next((u for u in URLS("FLINK_URL") if (site_label(u) or "")[:1] == site), None)

def _fl_sample(site, u):
    out = []
    for t in get(u + "/taskmanagers", timeout=6).get("taskmanagers", []):
        try:
            m = {x["id"]: float(x["value"]) for x in get("%s/taskmanagers/%s/metrics?get=%s" % (u, urllib.parse.quote(t["id"], safe=""), _FL_M), timeout=6)}
            h = _fl_hist.setdefault((site, t["id"]), deque(maxlen=90))
            now = time.time()
            if not h or now - h[-1][0] >= 10:
                h.append([now, m.get("Status.JVM.CPU.Load"), m.get("Status.JVM.Memory.Heap.Used"), m.get("Status.JVM.Memory.Heap.Max"), m.get("Status.Flink.Memory.Managed.Used"), m.get("Status.Flink.Memory.Managed.Total"), m.get("Status.JVM.Memory.NonHeap.Used")])
        except Exception: pass
        hw = t.get("hardware") or {}
        out.append(dict(id=t["id"], slots=t.get("slotsNumber"), free=t.get("freeSlots"), cores=hw.get("cpuCores"), memory=hw.get("physicalMemory"), series=list(_fl_hist.get((site, t["id"]), []))))
    return out

def _fl_sampler():   # 15 秒ごとに全サイトの TaskManager を記録 (開いていなくても履歴がたまる)
    while True:
        for u in URLS("FLINK_URL"):
            st = (site_label(u) or "")[:1]
            if st:
                try: _fl_sample(st, u)
                except Exception: pass
        time.sleep(15)

_fj_cache = {}

def flink_job_detail(site, jid):
    c = _fj_cache.get((site, jid))
    if c and c[0] > time.time(): return c[1]
    u = _fl_url(site)
    try:
        if not u: raise RuntimeError("Flink の URL がありません")
        j = get("%s/jobs/%s" % (u, jid), timeout=8)
        vs = [dict(name=v["name"], parallelism=v.get("parallelism"), status=v.get("status"), read=(v.get("metrics") or {}).get("read-records"), write=(v.get("metrics") or {}).get("write-records"),
                   duration=v.get("duration")) for v in j.get("vertices", [])]
        try:
            jm = {x["id"]: x["value"] for x in get("%s/jobs/%s/metrics?get=numRestarts,lastCheckpointDuration" % (u, jid), timeout=6)}
        except Exception: jm = {}
        try:
            ck = get("%s/jobs/%s/checkpoints" % (u, jid), timeout=6); lc = (ck.get("latest") or {}).get("completed") or {}
            cks = dict(counts=ck.get("counts"), last_id=lc.get("id"), last_ts=lc.get("latest_ack_timestamp"), last_ms=lc.get("end_to_end_duration"), state_size=lc.get("state_size"))
        except Exception: cks = None
        try:
            ex = get("%s/jobs/%s/exceptions" % (u, jid), timeout=6); re_ = (ex.get("root-exception") or "")[:600]; ets = ex.get("timestamp")
        except Exception: re_, ets = "", None
        res = dict(ok=True, site=site + " サイト", name=j.get("name"), state=j.get("state"), start=j.get("start-time"), duration=j.get("duration"),
                   restarts=int(float(jm["numRestarts"])) if jm.get("numRestarts") not in (None, "") else None, vertices=vs, checkpoints=cks,
                   exception=re_, exception_ts=ets, taskmanagers=_fl_sample(site, u))
    except Exception as e:
        res = dict(ok=False, error=(type(e).__name__ + ": " + str(e))[:160])
    _fj_cache[(site, jid)] = (time.time() + 8, res)
    return res

def flink_tm(site):
    u = _fl_url(site)
    try: return dict(ok=True, site=site + " サイト", taskmanagers=_fl_sample(site, u) if u else [])
    except Exception as e: return dict(ok=False, error=(type(e).__name__ + ": " + str(e))[:160])

def evaluate(raw):
    plat = {}
    for p in DEF["platform"]:
        r = raw.get(p["id"])
        if r is None and p["id"] == "skupper": continue    # Skupper を使わない構成 (1 クラスタ) では、枠を出さない
        if r is None: st, d = "unknown", "URL 未設定"
        elif r.get("reachable") is False: st, d = "down", r.get("error", "接続できません")
        elif r.get("reachable") is None: st, d = "unknown", r.get("error", "")
        else:
            st, d = "ok", ""
            if p["id"] == "flink":
                run = [j for j in r["jobs"] if j["state"] == "RUNNING"]
                st = "ok" if run else "down"; d = f"RUNNING ジョブ {len(run)} / {len(r['jobs'])}"
            if p["id"] == "apicurio": d = f"スキーマ {len(r['subjects'])} 件"
            if p["id"] == "skupper": st, d = _skupper_state(r)
            if p["id"] == "postgres":
                cs = r["clusters"]; run = [c for c in cs if c["ok"]]
                st = "ok" if len(run) == len(cs) else "down"; d = f"クラスター {len(run)} / {len(cs)} 正常 (" + " ".join(c["site"] + ":" + str(sum(i.get("ready", 0) for i in c["instances"])) + "/" + str(sum(i.get("replicas", 0) for i in c["instances"])) for c in cs) + ")"
            if p["id"] == "debezium":
                cs = r["connectors"]; run = [c for c in cs if c["ok"]]
                st = "ok" if len(run) == len(cs) else "down"; d = f"コネクタ {len(run)} / {len(cs)} 稼働"
            if p["id"] == "kafka": d = f"トピック {len(r['topics'])} 件 / {r.get('sites', 1)} サイト" + (" (一部接続不可)" if r.get("errors") else "")
        plat[p["id"]] = dict(p, state=st, detail=d)
    products = []
    for p in DEF["products"]:
        flink, kafka, api = raw.get("flink"), raw.get("kafka"), raw.get("apicurio")
        jid = None; js = []
        # Flink: ジョブ名に flink_job を含み RUNNING があるか
        if not p.get("flink_job"): fs, fd = "ok", "Flink ジョブなし (スキーマ管理のみ)"
        elif flink is None or not flink.get("reachable"): fs, fd = "unknown", "Flink 未取得"
        else:
            js = [j for j in flink["jobs"] if p["flink_job"] in j["name"].replace("-", "_")]
            jid = (js[0].get("jid") if js else None)
            if any(j["state"] == "RUNNING" for j in js): fs, fd, jid = "ok", "RUNNING", next(j.get("jid") for j in js if j["state"] == "RUNNING")
            elif js: fs, fd = "down", ",".join(sorted({j["state"] for j in js}))
            else: fs, fd = "down", "ジョブが存在しない (未投入/消失)"
        # Kafka 出力の鮮度
        outs = []
        for t in p["outputs"]:
            ti = (kafka or {}).get("topics", {}).get(t) if kafka else None
            if not p.get("flink_job") and ti is None:   # Flink ジョブを持たない (スキーマ管理のみ) プロダクトは件数で判定しない
                outs.append(dict(topic=t, state="ok", detail="スキーマ管理 (件数は OrderEvents 側で確認)")); continue
            if ti is None and not kafka and flink and flink.get("reachable"):
                outs.append(_flink_out(t, p, js))
            elif ti is None: outs.append(dict(topic=t, state="unknown", detail="未取得"))
            else:
                a = age(ti["last_ts"])
                s = "down" if ti["count"] == 0 else "warn" if a is not None and a > STALE_SEC else "ok"
                pv = _PREV.get(t); rate = None
                if pv and time.time() > pv[1]: rate = max(0.0, (ti["count"] - pv[0]) / ((time.time() - pv[1]) / 60))
                outs.append(dict(topic=t, state=s, count=ti["count"], age=a, rate=rate))
        ins = [dict(topic=t) for t in p["inputs"]]
        ss = []
        for s in p["subjects"]:
            ss.append(dict(subject=s, state="unknown" if not api or not api.get("reachable") else ("ok" if s in api["subjects"] else "down")))
        prod_states = [fs] + [o["state"] for o in outs] + [x["state"] for x in ss]
        worst = "down" if "down" in prod_states else "warn" if "warn" in prod_states else "unknown" if "unknown" in prod_states else "ok"
        products.append(dict(p, flink=dict(state=fs, detail=fd, jid=jid, site=next((j.get("site") for j in js if j.get("jid") == jid), None)), outs=outs, ins=ins, schemas=ss,
                             iceberg=[dict(name=n, state=plat["lakekeeper"]["state"]) for n in p["iceberg"]],
                             trino=[dict(name=n, state=plat["trino"]["state"]) for n in p["trino"]], state=worst))
    if raw.get("kafka"):
        for t, v in raw["kafka"].get("topics", {}).items(): _PREV[t] = (v["count"], time.time())
    saved = load_settings()["links"]
    ui = lambda k: saved.get(k) or ENV(k.upper() + "_UI_URL") or (ENV(k.upper() + "_URL") if k != "kafka" else "")
    links = {k: ui(k) for k in LINK_KEYS}
    return dict(links={k: v for k, v in links.items() if v}, generated=int(time.time() * 1000), mock=bool(raw.get("_mock")), stale_sec=STALE_SEC, platform=list(plat.values()), products=products, topic_sites=(kafka or {}).get("by_site") or {}, topic_links=topic_links((kafka or {}).get("by_site") or {}), site_links=site_links({k: v for k, v in links.items() if v}))


def parse_contract(text):
    """説明文の「契約内容」節 (見出し + 箇条書き "キー: 値") を [{k,v}] に変換する。"""
    t = re.sub(r"\s+(#{1,4}\s)", r"\n\1", text or "")
    t = re.sub(r"\s+[-*]\s", "\n- ", t)
    out, on = [], False
    for l in t.split("\n"):
        l = l.strip()
        if l.startswith("#"): on = "契約" in l; continue
        m = re.match(r"^[-*]\s+([^:：]+)[:：]\s*(.+)$", l)
        if on and m: out.append(dict(k=m.group(1).strip(), v=m.group(2).strip()))
    return out

def avro_to_jsonschema(a, names=None):
    """Avro スキーマを JSON Schema (AsyncAPI のペイロード) に変換する。"""
    names = {} if names is None else names
    prim = {"string": "string", "int": "integer", "long": "integer", "float": "number", "double": "number",
            "boolean": "boolean", "bytes": "string", "null": "null"}
    if isinstance(a, list): return {"oneOf": [avro_to_jsonschema(x, names) for x in a]}
    if isinstance(a, str): return {"type": prim[a]} if a in prim else dict(names.get(a, {}))
    if not isinstance(a, dict): return {}
    t = a.get("type")
    if isinstance(t, (list, dict)): return avro_to_jsonschema(t, names)
    lt = a.get("logicalType")
    if t == "record":
        out = {"type": "object", "properties": {f["name"]: avro_to_jsonschema(f["type"], names) for f in a.get("fields", [])}}
        if a.get("name"): names[a["name"]] = out
    elif t == "array": out = {"type": "array", "items": avro_to_jsonschema(a.get("items"), names)}
    elif t == "map": out = {"type": "object", "additionalProperties": avro_to_jsonschema(a.get("values"), names)}
    elif t == "enum": out = {"type": "string", "enum": a.get("symbols", [])}
    elif t == "fixed": out = {"type": "string"}
    else: out = {"type": prim.get(t, "string")}
    if lt in ("timestamp-millis", "timestamp-micros", "local-timestamp-millis"): out["description"] = "エポック時刻 (%s)" % lt
    elif lt == "date": out["description"] = "日付 (エポック日数)"
    if a.get("doc"): out["description"] = a["doc"]
    return out

def _schema_for(p, topic, tops):
    """リポジトリ管理のスキーマ (schemas/<topic>.avsc) を優先し、無ければ Apicurio から取る。"""
    f = os.path.join(os.path.dirname(os.path.abspath(__file__)), "schemas", topic + ".avsc")
    if os.path.exists(f):
        try: return json.load(open(f))
        except Exception: pass
    stem = topic.replace("dataproduct-", "")
    for u in URLS("APICURIO_URL"):
        for sj in [x for x in (p.get("subjects") or []) if len(tops) == 1 or x.replace("-value", "") in stem or stem in x]:
            try:
                with urllib.request.urlopen(u + "/apis/registry/v2/groups/default/artifacts/" + urllib.parse.quote(sj), timeout=3) as r:
                    return json.loads(r.read())
            except Exception: pass
    return None

def asyncapi_doc(p, topic, tops, key=None):
    sc = _schema_for(p, key or topic, tops)
    payload = (avro_to_jsonschema(sc) if sc.get("type") == "record" else sc) if isinstance(sc, dict) else {"type": "object", "description": "スキーマは Apicurio Registry を参照"}
    msg = {"name": topic + "-value", "title": p["title"] + " イベント", "contentType": "application/json", "payload": payload}
    return {"asyncapi": "2.6.0", "info": {"title": topic, "version": str(p.get("version", "1.0")), "description": p.get("description", "")},
            "channels": {topic: {"description": p["title"] + " の出力ポート (Kafka トピック)", "subscribe": {"operationId": "consume_" + re.sub(r"\W", "_", topic), "message": msg}}}}

def catalog_yaml():
    """データプロダクトの Kafka 出力トピックを Backstage (Developer Hub) の API(asyncapi, タグ data-product) として返す。"""
    cat = catalog(); om = (ENV("OPENMETADATA_URL") or "").rstrip("/")
    q = lambda v: json.dumps(str(v), ensure_ascii=False)
    docs = []
    for p in cat["products"]:
        tops = [t for t in p.get("outputs", []) if t.startswith("dataproduct-")]
        ents = [(t, t) for t in tops]
        if p.get("source_app"):   # スキーマ管理のみのプロダクト (orders-up) はサービスごとに API 名を分ける
            ents += [(t, "%s-%s" % (t, p["source_app"])) for t in p.get("outputs", []) if not t.startswith("dataproduct-")]
        for t, key in ents:
            ann = ["    datamesh/product-id: " + q(p["id"])]
            if p.get("usage"): ann.append("    datamesh/usage: " + q(p["usage"]))
            if p.get("contract"): ann.append("    datamesh/contract: " + q("; ".join(c["k"] + ": " + c["v"] for c in p["contract"])))
            links = "  links:\n    - url: %s\n      title: OpenMetadata データカタログ\n" % q(om + "/dataProduct") if om else ""
            docs.append("apiVersion: backstage.io/v1alpha1\nkind: API\nmetadata:\n  name: %s\n  title: %s\n  description: %s\n  annotations:\n%s\n%s  tags:\n    - kafka\n    - kafka-topic\n    - data-product\nspec:\n  type: asyncapi\n  lifecycle: production\n  owner: group:default/admins\n  definition: %s\n"
                        % (key, q(key), q(p.get("description") or p["title"]), "\n".join(ann), links, q(json.dumps(asyncapi_doc(p, t, tops, key), ensure_ascii=False))))
    # 承認済みトピックも API (asyncapi) として載せる (Developer Hub が次回の取り込みで拾う)
    for t in cat.get("topics", []):
        key = re.sub(r"[^A-Za-z0-9._-]", "-", "%s-%s" % (t["name"], t["site"].lower() + "site"))[:63].strip("-._")
        desc = t.get("description") or "%sサイトの Kafka トピック" % t["site"]
        doc = {"asyncapi": "2.6.0", "info": {"title": t["name"], "version": "1.0", "description": desc},
               "channels": {t["name"]: {"description": desc, "subscribe": {"operationId": "consume_" + re.sub(r"\W", "_", t["name"]), "message": {"name": t["name"] + "-value", "contentType": "application/json", "payload": {"type": "object"}}}}}}
        docs.append("apiVersion: backstage.io/v1alpha1\nkind: API\nmetadata:\n  name: %s\n  title: %s\n  description: %s\n  annotations:\n    datamesh/site: %s\n  tags:\n    - kafka\n    - kafka-topic\nspec:\n  type: asyncapi\n  lifecycle: production\n  owner: group:default/admins\n  definition: %s\n"
                    % (key, q(t["name"] + " (" + t["site"] + "サイト)"), q(desc), q(t["site"]), q(json.dumps(doc, ensure_ascii=False))))
    # データプロダクトは、出力トピックの API (asyncapi) に、タグ data-product を付けて表す (Resource としては出さない)。
    # 左メニューの「DataProduct」は、このタグで絞り込む。
    return "\n---\n".join(docs).encode()

def asyncapi_ops(pid):
    """データプロダクトの出力トピックごとの AsyncAPI (Developer Hub の API 定義と同じ内容) を返す。"""
    cat = catalog(); p = next((x for x in cat["products"] if x["id"] == pid), None)
    if not p: return None
    tops = [t for t in p.get("outputs", []) if t.startswith("dataproduct-")]
    ents = [(t, t) for t in tops]
    if p.get("source_app"):
        ents += [(t, "%s-%s" % (t, p["source_app"])) for t in p.get("outputs", []) if not t.startswith("dataproduct-")]
    return [dict(key=k, topic=t, doc=asyncapi_doc(p, t, tops, k)) for t, k in ents]

# ---- OpenMetadata 連携 (設定は settings.json に 0600 で保存。トークンは画面に返さない) ----
SETTINGS_FILE = os.environ.get("SETTINGS_FILE", os.path.join(HERE, "settings.json"))
LINK_KEYS = ("flink", "kafka", "apicurio", "lakekeeper", "minio", "trino", "skupper", "developerhub")
def load_settings():
    d = {"om_url": ENV("OPENMETADATA_URL"), "om_token": os.environ.get("OPENMETADATA_TOKEN", ""), "links": {}}
    try:
        f = json.load(open(SETTINGS_FILE))
        d.update({k: v for k, v in f.items() if k in ("om_url", "om_token") and v is not None})
        d["links"] = {k: v for k, v in (f.get("links") or {}).items() if k in LINK_KEYS and isinstance(v, str)}
    except Exception: pass
    return d
def save_settings(d):
    fd = os.open(SETTINGS_FILE, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as f: json.dump(d, f)
    os.chmod(SETTINGS_FILE, 0o600)

def view_catalog():
    """画面向けの台帳。情報ソース (OpenMetadata か Developer Hub の URL) が無いときは、データプロダクトとアプリを空で返す。
    内蔵の台帳を見せたいとき (手元のデモやテスト) は、SAMPLE_CATALOG=1。Developer Hub が読み込む YAML などは、変えない。"""
    cat, st = catalog(), load_settings()
    if st.get("om_url") or st["links"].get("developerhub") or os.environ.get("SAMPLE_CATALOG") == "1": return cat
    return dict(cat, products=[], apps=[], topics=[], no_source=True)

def om_get(path, st, timeout=8):
    req = urllib.request.Request(st["om_url"].rstrip("/") + path, headers={"Accept": "application/json"})
    if st.get("om_token"): req.add_header("Authorization", "Bearer " + st["om_token"])
    with urllib.request.urlopen(req, timeout=timeout) as r: return json.loads(r.read() or b"null")

def _om_pipelines():
    """OpenMetadata のパイプライン一覧 (実行状況つき)。読めなければ空 (呼び出し側は、何も変えない)。"""
    st = load_settings()
    if not st.get("om_url"): return []
    out, after = [], None
    for _ in range(20):
        q = "/api/v1/services/ingestionPipelines?limit=100&fields=pipelineStatuses" + ("&after=" + urllib.parse.quote(after) if after else "")
        try: page = om_get(q, st, timeout=20)
        except Exception as e:
            print("WARN: om_pipelines:", type(e).__name__, e); return []
        out += page.get("data", [])
        after = (page.get("paging") or {}).get("after")
        if not after: break
    return out

def norm(x): return "".join(c for c in (x or "").lower() if c.isalnum())
def match_local(dp):
    """OpenMetadata の dataProduct に最も近いローカル定義を返す (完全一致 > 最長一致。QDCA10 が QDCA10pro に誤一致しないように)。"""
    names = [norm(dp.get(k)) for k in ("name", "displayName", "fullyQualifiedName")]
    best, score = None, 0
    for p in DEF["products"]:
        for k in (norm(p["id"]), norm(p["title"])):
            for n in names:
                if not (k and n): continue
                sc = 10000 + len(k) if k == n else (len(k) if (k in n or n in k) else 0)
                if sc > score: best, score = p["id"], sc
    return best

def om_send(path, body, st, method="POST", timeout=15):
    req = urllib.request.Request(st["om_url"].rstrip("/") + path, json.dumps(body).encode(), {"Content-Type": "application/json", "Accept": "application/json"}, method=method)
    if st.get("om_token"): req.add_header("Authorization", "Bearer " + st["om_token"])
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r: return json.loads(r.read() or b"null")
    except urllib.error.HTTPError as e:
        raise ValueError("OpenMetadata への書き込みに失敗しました (HTTP %s): %s" % (e.code, e.read()[:200].decode("utf-8", "replace")))

def glossary_write_relation(pr):
    """承認された用語の関係を OpenMetadata に書く。書く前に最新の用語を引き直して確かめる (失敗したら承認しない)。"""
    import glossary
    act = pr["action"]; st = load_settings()
    globals()["_GLOSS"] = (0, None)
    path, body = glossary.relation_request(glossary_terms(), act["from_term"], act["to_term"], act["relation"])
    res = om_send(path, body, st)
    globals()["_GLOSS"] = (0, None)
    return dict(path=path, relation=act["relation"], from_term=act["from_term"], to_term=act["to_term"], ok=bool(res))

def glossary_auto_approve(new, source):
    """規則で決まる calculatedFrom だけを、自動で承認する (autoapprove.py。既定はオフ)。新しく作られた提案だけが対象。"""
    import autoapprove, watch
    def approve(p, reason):
        d = watch.make_decision(p, "approved", None, reason, autoapprove.WHO); d["auto"] = True
        d["applied"] = watch.applied_summary("om_relation", dict(p.get("action") or {}, ok=True))
        watch.set_status(p["id"], "approved", decision=d)
    done = lambda: watch.count_decided_by(autoapprove.WHO, int(time.time() * 1000) - 24 * 3600 * 1000)
    r = autoapprove.run(new, source, glossary_write_relation, approve, done)
    if r["approved"]: globals()["_cache"] = (0, None)
    return r


def glossary_lineage():
    """Flink SQL から読み取ったトピック間の辺 (lineage.json。tools/sql_lineage.py で作る)。無い・壊れているときは None (総当たりに戻る)。"""
    try: return json.load(open(os.path.join(HERE, "lineage.json")))
    except (OSError, ValueError): return None


_GLOSS = (0, None)
def glossary_terms():
    """OpenMetadata の用語集 (GLOSSARY_NAME。既定 QuarkusDroneShopGlossary) の用語を、relatedTerms 付きで返す。60 秒キャッシュ。"""
    global _GLOSS
    if _GLOSS[1] is not None and time.time() - _GLOSS[0] < 60: return _GLOSS[1]
    st = load_settings()
    if not st["om_url"]: raise RuntimeError("OpenMetadata の URL が未設定です")
    g = om_get("/api/v1/glossaries/name/" + urllib.parse.quote(os.environ.get("GLOSSARY_NAME", "QuarkusDroneShopGlossary")), st)
    out, after = [], ""
    while True:
        d = om_get("/api/v1/glossaryTerms?glossary=%s&fields=relatedTerms&limit=100%s" % (g["id"], ("&after=" + urllib.parse.quote(after)) if after else ""), st, timeout=15)
        out += d.get("data", []); after = (d.get("paging") or {}).get("after") or ""
        if not after: break
    _GLOSS = (time.time(), out)
    return out

_OMC = (0, None)
def om_raw(st):
    """OpenMetadata の dataProducts を取得 (30 秒キャッシュ)。(items|None, error)"""
    global _OMC
    if _OMC[1] and _OMC[1][0] == st["om_url"] and time.time() - _OMC[0] < 30: return _OMC[1][1], ""
    items, last = None, ""
    for fields in ("domains,owners,assets,tags,certification", "domains,owners,assets,tags", "domain,owners,assets,tags", "domains,owners,assets", "domain,owners,assets", ""):   # OpenMetadata の版で項目名が違うため順に試す
        try:
            items = om_get("/api/v1/dataProducts?limit=100" + (f"&fields={fields}" if fields else ""), st).get("data", []); break
        except Exception as e: last = str(e)[:160]
    if items is not None: _OMC = (time.time(), (st["om_url"], items))
    return items, last

_OMD = (0, None)
def om_domains(st):
    """OpenMetadata のドメイン一覧 (30 秒キャッシュ)。取れなければ None。"""
    global _OMD
    if _OMD[1] and _OMD[1][0] == st["om_url"] and time.time() - _OMD[0] < 30: return _OMD[1][1]
    try: items = om_get("/api/v1/domains?limit=100", st).get("data", [])
    except Exception: return None
    _OMD = (time.time(), (st["om_url"], items))
    return items

_OMCT = {}
def om_contract(st, dpid):
    """OpenMetadata のデータ契約 (バージョン/状態/SLA/検証結果) を取得 (30 秒キャッシュ)。無ければ None。"""
    k = (st["om_url"], dpid); hit = _OMCT.get(k)
    if hit and time.time() - hit[0] < 30: return hit[1]
    try: c = om_get("/api/v1/dataContracts/entity?entityId=%s&entityType=dataProduct&fields=*" % dpid, st)
    except Exception: c = None
    _OMCT[k] = (time.time(), c); return c

_UNIT = {"second": 1, "minute": 60, "hour": 3600, "day": 86400, "week": 604800, "month": 2592000, "year": 31536000}
def contract_view(c, link):
    """画面用に整形。sla は項目名を日本語にして秒換算 (latency_sec) も持たせる。"""
    if not c: return None
    sla = c.get("sla") or {}; items = []
    def dur(d): return "%s %s" % (d.get("value", d.get("interval", d.get("period"))), d.get("unit", "")) if d else ""
    def sec(d):
        n = d.get("value", d.get("interval", d.get("period"))) if d else None
        return n * _UNIT.get(d.get("unit", ""), 0) if n is not None else None
    if sla.get("maxLatency"): items.append(dict(key="latency", k="最大レイテンシ (データ鮮度)", v=dur(sla["maxLatency"]), sec=sec(sla["maxLatency"])))
    if sla.get("refreshFrequency"): items.append(dict(key="refresh", k="更新頻度", v=dur(sla["refreshFrequency"]), sec=sec(sla["refreshFrequency"])))
    if sla.get("availabilityTime"): items.append(dict(key="avail", k="可用性", v=str(sla["availabilityTime"])))
    if sla.get("retention"): items.append(dict(key="retention", k="保持期間", v=dur(sla["retention"])))
    if sla.get("timezone"): items.append(dict(key="tz", k="タイムゾーン", v=sla["timezone"]))
    cls = (c.get("security") or {}).get("dataClassification")
    if cls: items.append(dict(key="class", k="データ分類", v=cls))
    lr = c.get("latestResult") or {}
    return dict(name=c.get("displayName") or c.get("name"), version=c.get("version"), status=c.get("entityStatus"),
                updated_at=c.get("updatedAt"), updated_by=c.get("updatedBy"), result=lr.get("status"), result_at=lr.get("timestamp"),
                sla=items, link=link)

def om_name(x): return x.get("displayName") or x.get("name") or ""
# ---- 実行時に追加されたアプリ (チャットボット等から POST /api/apps で登録。products.json は書き換えない) ----
APPS_FILE = os.environ.get("APPS_FILE", "/tmp/extra-apps.json")
APPS_TOKEN = os.environ.get("APPS_API_TOKEN", "")
_APP_ID = __import__("re").compile(r"^[a-z0-9][a-z0-9-]{0,62}$")

def load_extra_apps():
    try: return json.load(open(APPS_FILE))
    except Exception: return []

def save_extra_apps(apps):
    tmp = APPS_FILE + ".tmp"
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as f: json.dump(apps, f, ensure_ascii=False, indent=1)
    os.replace(tmp, APPS_FILE)

# ---- 承認されたトピック (チャットボットの承認ボタンから POST /api/topics で登録。Console と Developer Hub に載る) ----
TOPICS_FILE = os.environ.get("TOPICS_FILE", "/tmp/extra-topics.json")
_TOPIC_NAME = __import__("re").compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,200}$")

def load_extra_topics():
    try: return json.load(open(TOPICS_FILE))
    except Exception: return []

def save_extra_topics(items):
    tmp = TOPICS_FILE + ".tmp"
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as f: json.dump(items, f, ensure_ascii=False, indent=1)
    os.replace(tmp, TOPICS_FILE)

def validate_topic(b):
    if not isinstance(b, dict): raise ValueError("JSON オブジェクトが必要です")
    site = str(b.get("site") or "").upper(); name = str(b.get("name") or "").strip()
    if site not in ("A", "B", "C"): raise ValueError("site は A / B / C のいずれかにしてください")
    if not _TOPIC_NAME.match(name): raise ValueError("トピック名が不正です")
    return dict(site=site, name=name, description=str(b.get("description") or "")[:500], added=_now_iso())

def _now_iso(): return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())

def _src(v):
    """ソース (GitHub の URL)。台帳の更新と、接続の検査が、このアプリのソースを読むために使う。空なら、台帳の対象にならない。"""
    v = str(v or "").strip()
    if v and not v.startswith(("http://", "https://")): raise ValueError("source は http:// か https:// で始まる URL にしてください")
    return v[:300]


def _purpose(v):
    v = str(v or "").strip()
    if v not in ("", "operational", "analytics"): raise ValueError("purpose は operational か analytics にしてください")
    return v


def all_apps():
    """組み込み (products.json) と、承認や画面で登録したアプリ。台帳・接続の検査の対象。"""
    return DEF["apps"] + load_extra_apps()


def validate_app(b):
    """登録内容を検証して正規化する。consumes はデータプロダクトの出力トピック、feeds は既存アプリの id でなければならない。"""
    if not isinstance(b, dict): raise ValueError("JSON オブジェクトが必要です")
    aid = str(b.get("id") or "").strip()
    if not _APP_ID.match(aid): raise ValueError("id は英小文字・数字・ハイフン (63 文字以内) にしてください")
    if aid in {a["id"] for a in DEF["apps"]}: raise ValueError("id '%s' は組み込みアプリです (上書きできません)" % aid)
    topics = {t for p in DEF["products"] for t in p["inputs"] + p["outputs"]} | {t for a in DEF["apps"] for t in a["produces"]}
    app_ids = {a["id"] for a in DEF["apps"]} | {a["id"] for a in load_extra_apps()} | {aid}
    lst = lambda k: [str(x) for x in (b.get(k) or [])] if isinstance(b.get(k) or [], list) else (_ for _ in ()).throw(ValueError(k + " は配列にしてください"))
    consumes, produces, feeds = lst("consumes"), lst("produces"), lst("feeds")
    bad = [t for t in consumes + produces if t not in topics]
    if bad: raise ValueError("未知のトピック: " + ", ".join(bad))
    badf = [f for f in feeds if f not in app_ids]
    if badf: raise ValueError("未知のアプリ (feeds): " + ", ".join(badf))
    dom = str(b.get("domain") or "homeoffice"); team = str(b.get("team") or dom)
    if dom not in {d["id"] for d in DEF["domains"]}: raise ValueError("未知のドメイン: " + dom)
    return dict(id=aid, name=str(b.get("name") or aid)[:80], type=str(b.get("type") or "consumer"), domain=dom, team=team,
                produces=produces, consumes=consumes, feeds=feeds, url=str(b.get("url") or "")[:300], added=True,
                source=_src(b.get("source")), purpose=_purpose(b.get("purpose")))

def set_app_domain(aid, domain):
    """登録されたアプリ (extra-apps.json) の所属ドメインを変える。team はドメインと同じにする。
    組み込みのアプリは products.json (配線情報) なので変えられない。"""
    domain = str(domain or "").strip()
    if aid in {a["id"] for a in DEF["apps"]}: raise ValueError("'%s' は組み込みのアプリです (products.json で管理しているため、画面からは変えられません)" % aid)
    if domain not in {d["id"] for d in DEF["domains"]}: raise ValueError("未知のドメイン: " + domain)
    cur = load_extra_apps(); app = next((a for a in cur if a["id"] == aid), None)
    if app is None: raise LookupError("登録されたアプリがありません: " + aid)
    app["domain"] = domain; app["team"] = domain
    save_extra_apps(cur); globals()["_cache"] = (0, None)
    return app

def catalog():
    cat = _catalog0()
    try:
        import layout
        cat["layout"] = layout.load()
    except Exception: cat["layout"] = {}
    return cat

def _catalog0():
    """products.json (配線情報) に OpenMetadata のメタ情報 (名称・説明・ドメイン・オーナー・タグ) を重ねる。書き込みはしない。"""
    cat = json.loads(json.dumps(DEF)); st = load_settings()
    cat["apps"] = cat["apps"] + load_extra_apps()
    cat["topics"] = load_extra_topics()
    if not st["om_url"]: return cat
    try: items, _ = om_raw(st)
    except Exception: items = None
    if not items: return cat
    dom_by = {}
    for d in cat["domains"]: dom_by[norm(d["id"])] = dom_by[norm(d["name"])] = d["id"]
    pal = ["#0a7ea4", "#8a5cc2", "#b8860b", "#2e8b57", "#c0504d"]
    for dp in items:
        pid = match_local(dp)
        p = next((x for x in cat["products"] if x["id"] == pid), None)
        if not p: continue
        synced = []
        if om_name(dp): p["title"] = om_name(dp); synced.append("name")
        if (dp.get("description") or "").strip(): p["description"] = html.unescape(dp["description"].strip()); synced.append("description")
        ct = parse_contract(p.get("description", ""))
        if ct: p["contract"] = ct; synced.append("contract")
        doms = dp.get("domains") or ([dp["domain"]] if dp.get("domain") else [])
        if doms:
            nm = om_name(doms[0]); did = dom_by.get(norm(nm)) or dom_by.get(norm(doms[0].get("name")))
            if not did:
                did = norm(nm) or "om"; cat["domains"].append(dict(id=did, name=nm, color=pal[len(cat["domains"]) % len(pal)], description="OpenMetadata のドメイン")); dom_by[norm(nm)] = did
            p["domain"] = did; synced.append("domain")
        ow = [o for o in dp.get("owners", []) if om_name(o)]
        own = [om_name(o) for o in ([o for o in ow if o.get("type") == "team"] or ow)]   # チームがオーナーならチーム名を優先
        if own:
            tid = next((k for k, v in cat["teams"].items() if norm(own[0]) in (norm(k), norm(v))), None)   # 既存チームと同名なら統合
            if tid and len(own) == 1: p["team"] = tid
            else: p["team"] = own[0]; cat["teams"][own[0]] = ", ".join(own)
            synced.append("owner")
        tg = [t.get("tagFQN", "").split(".")[-1] for t in dp.get("tags", []) if t.get("tagFQN")]
        if tg: p["tags"] = tg; synced.append("tags")
        cert = ((dp.get("certification") or {}).get("tagLabel") or {}).get("tagFQN", "")
        if cert: p["certification"] = cert.split(".")[-1]; synced.append("certification")
        ctv = contract_view(om_contract(st, dp.get("id")), st["om_url"].rstrip("/") + "/dataProduct/" + urllib.parse.quote(dp.get("fullyQualifiedName") or dp.get("name") or "", safe="") + "/contract")
        if ctv:
            p["contract_om"] = ctv; synced.append("contract-om")
            if ctv.get("version") is not None: p["version"] = str(ctv["version"])
        p["om"] = dict(fqn=dp.get("fullyQualifiedName") or dp.get("name"), synced=synced,
                       link=st["om_url"].rstrip("/") + "/dataProduct/" + urllib.parse.quote(dp.get("fullyQualifiedName") or dp.get("name") or "", safe=""))
    # データプロダクトがまだ入っていない OpenMetadata のドメインも、一覧に載せる (OpenMetadata のドメインがすべて見えるように)
    for d in om_domains(st) or []:
        nm = om_name(d)
        if not nm or dom_by.get(norm(nm)) or dom_by.get(norm(d.get("name"))): continue
        did = norm(nm); dom_by[did] = did
        cat["domains"].append(dict(id=did, name=nm, color=pal[len(cat["domains"]) % len(pal)], description=html.unescape((d.get("description") or "").strip())[:300] or "OpenMetadata のドメイン"))
    return cat

def om_fetch():
    st = load_settings()
    if not st["om_url"]: return dict(configured=False)
    try:
        ver = om_get("/api/v1/system/version", st).get("version", "")
    except urllib.error.HTTPError as e:
        return dict(configured=True, ok=False, error=f"HTTP {e.code} (トークン/URL を確認)")
    except Exception as e:
        return dict(configured=True, ok=False, error=str(e)[:160])
    items, last = om_raw(st)
    if items is None: return dict(configured=True, ok=False, error="dataProducts 取得失敗: " + last)
    out = []
    for d in items:
        dom = d.get("domains") or ([d["domain"]] if d.get("domain") else [])
        out.append(dict(name=d.get("displayName") or d.get("name"), fqn=d.get("fullyQualifiedName") or d.get("name"),
                        description=(d.get("description") or "")[:300],
                        domains=[x.get("displayName") or x.get("name") for x in dom],
                        owners=[x.get("displayName") or x.get("name") for x in d.get("owners", [])],
                        assets=len(d.get("assets", [])), local=match_local(d),
                        link=st["om_url"].rstrip("/") + "/dataProduct/" + urllib.parse.quote(d.get("fullyQualifiedName") or d.get("name") or "", safe="")))
    return dict(configured=True, ok=True, version=ver, url=st["om_url"], items=out)

_cache = (0, None)
_snap_lock = threading.Lock()      # 問い合わせ (Kafka / レジストリ等) は同時に 1 つだけ実行する
_SNAP_TTL, _SNAP_MAX_STALE = 5, 60  # 5 秒を過ぎたら裏で更新し、60 秒を超えた古い値は返さず待たせる

def _snap_compute():
    live = any(ENV(k) for k in ("FLINK_URL", "APICURIO_URL", "LAKEKEEPER_URL", "TRINO_URL")) or os.environ.get("KAFKA_BOOTSTRAP") or any(os.environ.get("SITE_%s_BOOTSTRAP" % x) for x in "ABC")
    return evaluate(collect_live() if live and os.environ.get("MOCK") != "1" else collect_mock())

def _snap_refresh():
    """問い合わせて、キャッシュを更新する。すでに実行中なら、その完了を待つだけ (重複して実行しない)。"""
    global _cache
    with _snap_lock:
        if time.time() - _cache[0] < _SNAP_TTL and _cache[1]: return _cache[1]    # 待っている間に、他が更新した
        data = _snap_compute()
        _cache = (time.time(), data); return data

def snapshot():
    age = time.time() - _cache[0]
    if _cache[1] is not None and age < _SNAP_TTL: return _cache[1]
    if _cache[1] is not None and age < _SNAP_MAX_STALE:         # 古い値をすぐ返し、裏で更新する (待たせない)
        if not _snap_lock.locked(): threading.Thread(target=_snap_refresh, daemon=True).start()
        return _cache[1]
    return _snap_refresh()                                      # 初回と、長く使われなかったあとだけ待たせる

# ---- Kafka Console (Streams for Apache Kafka Console) のノード情報 ----
# 各サイトの Console API (console-api, 8080) を Skupper (external-shop-cluster-kafka-console-<site>) 経由で読む。
# KAFKA_CONSOLE_URL="asite=http://...:8080,bsite=...,csite=..." で上書きできる。
_KC_DEFAULT = {s: "http://external-shop-cluster-kafka-console-%s.quarkusdroneshop-rhdh.svc:8080" % s for s in ("asite", "bsite", "csite")}
_kc_cache = (0, None)

def kc_sites():
    out = {}
    for part in os.environ.get("KAFKA_CONSOLE_URL", "").split(","):
        k, _, v = part.partition("=")
        if k.strip() and v.strip(): out[k.strip()] = v.strip().rstrip("/")
    return out or dict(_KC_DEFAULT)

def _kc_node(n):
    a = n.get("attributes") or {}
    b, c = a.get("broker") or {}, a.get("controller") or {}
    st = b.get("status") or c.get("status") or ""
    healthy = st in ("Running", "QuorumLeader", "QuorumFollower")
    used, cap = a.get("storageUsed"), a.get("storageCapacity")
    return dict(id=str(n.get("id")), roles=a.get("roles") or [], pool=a.get("nodePool"), host=a.get("host"), rack=a.get("rack"),
                state="ok" if healthy else ("unknown" if not st else "down"), status=st,
                metadata=(a.get("metadataState") or {}).get("status"), lag=(a.get("metadataState") or {}).get("lag"),
                leaders=b.get("leaderCount"), replicas=b.get("replicaCount"), used=used, capacity=cap,
                pct=round(used * 100 / cap, 1) if used is not None and cap else None)

def _kc_site(site, base):
    try:
        clusters = []
        for k in get(base + "/api/kafkas", timeout=6).get("data", []):
            d = get("%s/api/kafkas/%s/nodes" % (base, k["id"]), timeout=8)
            ka = k.get("attributes") or {}
            summ = (d.get("meta") or {}).get("summary") or {}
            nodes = sorted((_kc_node(n) for n in d.get("data", [])), key=lambda x: (0 if "controller" in x["roles"] and "broker" not in x["roles"] else 1, int(x["id"]) if x["id"].isdigit() else 0))
            clusters.append(dict(name=ka.get("name"), namespace=ka.get("namespace"), version=ka.get("kafkaVersion"), status=ka.get("status"),
                                 statuses=summ.get("statuses") or {}, pools=summ.get("nodePools") or {}, leader=summ.get("leaderId"), nodes=nodes))
        return dict(site=site, ok=True, clusters=clusters)
    except Exception as e:
        return dict(site=site, ok=False, error=(type(e).__name__ + ": " + str(e))[:160], clusters=[])

def kafka_nodes():
    global _kc_cache
    if time.time() - _kc_cache[0] < 20 and _kc_cache[1] is not None: return _kc_cache[1]
    sites = kc_sites()
    with cf.ThreadPoolExecutor(max_workers=len(sites) or 1) as ex:
        res = list(ex.map(lambda kv: _kc_site(*kv), sites.items()))
    _kc_cache = (time.time(), dict(sites=res, fetched=int(time.time() * 1000)))
    return _kc_cache[1]

# ---- Apicurio Registry のスキーマ一覧 (OpsManager のポップアップ用) ----
_ap_cache = (0, None)

def _ap_one(u):
    try:
        info = get(u + "/apis/registry/v2/system/info", timeout=6)
        try: rules = get(u + "/apis/registry/v2/admin/rules", timeout=6)
        except Exception: rules = None
        arts = get(u + "/apis/registry/v2/search/artifacts?limit=500", timeout=8).get("artifacts", [])
        def ver(a):
            g = a.get("groupId") or "default"
            try: return get("%s/apis/registry/v2/groups/%s/artifacts/%s/versions?limit=1" % (u, urllib.parse.quote(g, safe=""), urllib.parse.quote(a["id"], safe="")), timeout=6).get("count")
            except Exception: return None
        with cf.ThreadPoolExecutor(max_workers=8) as ex: counts = list(ex.map(ver, arts[:100]))
        items = [dict(id=a["id"], group=a.get("groupId") or "default", type=a.get("type"), state=a.get("state"), versions=(counts[i] if i < len(counts) else None),
                      modified=a.get("modifiedOn"), created=a.get("createdOn")) for i, a in enumerate(arts)]
        items.sort(key=lambda x: x["modified"] or "", reverse=True)
        return dict(url=u, site=site_label(u), ok=True, version=info.get("version"), rules=rules, items=items)
    except Exception as e:
        return dict(url=u, site=site_label(u), ok=False, error=(type(e).__name__ + ": " + str(e))[:160], items=[])

def apicurio_detail():
    global _ap_cache
    if time.time() - _ap_cache[0] < 20 and _ap_cache[1] is not None: return _ap_cache[1]
    us = URLS("APICURIO_URL")
    res = list(map(_ap_one, us)) if us else []
    _ap_cache = (time.time(), dict(configured=bool(us), registries=res))
    return _ap_cache[1]

# ---- Flink の概要とジョブ状態 (OpsManager のポップアップ用。FLINK_URL の各サイト) ----
_fl_cache = (0, None)
_SITE_BY_CLUSTER = {"5v9sq": "A サイト", "jkxjh": "B サイト", "rs8bq": "C サイト"}   # ocp.<id> から推定。当てはまらなければホスト名

# 1 クラスタ構成は全サイトが同じドメインなので、Namespace の末尾 (-a・-b・-c) でサイトを見分ける
_SITE_NS = re.compile(r"quarkusdroneshop-demo-([abc])(?![-\w])")

def site_label(u):
    ns = _SITE_NS.search(u)
    if ns: return "%s サイト" % ns.group(1).upper()
    m = re.search(r"\.ocp\.(\w+)\.", u)
    return _SITE_BY_CLUSTER.get(m.group(1)) if m else None

def _fl_one(u):
    try:
        ov = get(u + "/overview", timeout=6)
        jobs = [dict(id=j["jid"], name=j["name"], state=j["state"], start=j.get("start-time"), duration=j.get("duration"),
                     running=(j.get("tasks") or {}).get("running"), total=(j.get("tasks") or {}).get("total"),
                     failed=(j.get("tasks") or {}).get("failed"))
                for j in get(u + "/jobs/overview", timeout=8).get("jobs", [])]
        order = {"FAILED": 0, "FAILING": 0, "RESTARTING": 1, "CANCELED": 3, "FINISHED": 3}
        jobs.sort(key=lambda j: (order.get(j["state"], 2), j["name"]))
        return dict(url=u, site=site_label(u), ok=True, flink=ov.get("flink-version"), taskmanagers=ov.get("taskmanagers"),
                    slots_total=ov.get("slots-total"), slots_free=ov.get("slots-available"),
                    counts={k: ov.get(k, 0) for k in ("jobs-running", "jobs-finished", "jobs-cancelled", "jobs-failed")}, jobs=jobs)
    except Exception as e:
        return dict(url=u, site=site_label(u), ok=False, error=(type(e).__name__ + ": " + str(e))[:160], jobs=[])

def flink_detail():
    global _fl_cache
    if time.time() - _fl_cache[0] < 10 and _fl_cache[1] is not None: return _fl_cache[1]
    us = URLS("FLINK_URL")
    with cf.ThreadPoolExecutor(max_workers=len(us) or 1) as ex: res = list(ex.map(_fl_one, us))
    _fl_cache = (time.time(), dict(configured=bool(us), sites=res))
    return _fl_cache[1]

# ---- Lakekeeper (Iceberg REST) のウェアハウス・テーブル情報 (OpsManager のポップアップ用。LAKEKEEPER_URL の各サイト) ----
_lk_cache = (0, None)

def _lk_table(u, wid, ns, name):
    try:
        t = get("%s/catalog/v1/%s/namespaces/%s/tables/%s" % (u, wid, urllib.parse.quote(ns, safe=""), urllib.parse.quote(name, safe="")), timeout=10)
        m = t.get("metadata") or {}
        snaps = sorted(m.get("snapshots") or [], key=lambda s: s.get("timestamp-ms", 0))
        cur = next((s for s in snaps if s.get("snapshot-id") == m.get("current-snapshot-id")), snaps[-1] if snaps else None)
        sm = (cur or {}).get("summary") or {}
        num = lambda k: int(sm[k]) if sm.get(k) not in (None, "") else None
        schema = next((s for s in m.get("schemas", []) if s.get("schema-id") == m.get("current-schema-id")), (m.get("schemas") or [{}])[-1])
        spec = next((s for s in m.get("partition-specs", []) if s.get("spec-id") == m.get("default-spec-id")), (m.get("partition-specs") or [{}])[-1])
        cols = {f["id"]: f["name"] for f in schema.get("fields", [])}
        return dict(name=name, ns=ns, location=m.get("location"), format=m.get("format-version"), columns=len(schema.get("fields", [])),
                    column_names=[f["name"] for f in schema.get("fields", [])][:40],
                    partition=[("%s(%s)" % (f.get("transform"), cols.get(f.get("source-id"), "?")) if f.get("transform") != "identity" else cols.get(f.get("source-id"), "?")) for f in spec.get("fields", [])],
                    snapshots=len(snaps), updated=m.get("last-updated-ms"), op=sm.get("operation") or (cur or {}).get("operation"),
                    snap_time=(cur or {}).get("timestamp-ms"), records=num("total-records"), files=num("total-data-files"), bytes=num("total-files-size"),
                    added=num("added-records"),
                    history=[dict(t=s.get("timestamp-ms"), op=(s.get("summary") or {}).get("operation"), added=(s.get("summary") or {}).get("added-records")) for s in snaps[-5:]][::-1])
    except Exception as e:
        return dict(name=name, ns=ns, error=(type(e).__name__ + ": " + str(e))[:120])

def _lk_one(u):
    try:
        info = get(u + "/management/v1/info", timeout=6)
        whs = []
        for w in get(u + "/management/v1/warehouse", timeout=8).get("warehouses", []):
            wid = w.get("id") or w.get("warehouse-id"); sp = w.get("storage-profile") or {}
            tables = []
            nss = [".".join(n) for n in get("%s/catalog/v1/%s/namespaces" % (u, wid), timeout=8).get("namespaces", [])]
            jobs = []
            for ns in nss:
                for i in get("%s/catalog/v1/%s/namespaces/%s/tables" % (u, wid, urllib.parse.quote(ns, safe="")), timeout=8).get("identifiers", []):
                    jobs.append((ns, i["name"]))
            with cf.ThreadPoolExecutor(max_workers=8) as ex: tables = list(ex.map(lambda j: _lk_table(u, wid, *j), jobs))
            tables.sort(key=lambda t: (t.get("updated") or 0), reverse=True)
            whs.append(dict(id=wid, name=w.get("name"), status=w.get("status"), storage=dict(type=sp.get("type"), bucket=sp.get("bucket"), endpoint=sp.get("endpoint"), region=sp.get("region")),
                            namespaces=nss, tables=tables))
        return dict(url=u, site=site_label(u), ok=True, version=info.get("version"), authz=info.get("authz-backend"), warehouses=whs)
    except Exception as e:
        return dict(url=u, site=site_label(u), ok=False, error=(type(e).__name__ + ": " + str(e))[:160], warehouses=[])

def lakekeeper_detail():
    global _lk_cache
    if not (time.time() - _lk_cache[0] < 20 and _lk_cache[1] is not None):
        us = URLS("LAKEKEEPER_URL")
        with cf.ThreadPoolExecutor(max_workers=len(us) or 1) as ex: res = list(ex.map(_lk_one, us))
        _lk_cache = (time.time(), dict(configured=bool(us), sites=res))
    return _lk_with_resources(_lk_cache[1])

def _lk_with_resources(base):
    """キャッシュした Lakekeeper の情報に、watcher が集めた Pod の CPU・メモリ・PVC 容量をサイトごとに付ける (キャッシュ自体は変えない)。"""
    import watch
    got = watch.lakekeeper() or {}
    now = int(time.time() * 1000)
    sites = []
    for s in base.get("sites", []):
        v = got.get(((s.get("site") or "")[:1].lower() + "site") if s.get("site") else "")
        sites.append(dict(s, resources=(v.get("items") if v else None), resources_age=(now - v.get("at", 0)) if v else None))
    return dict(base, sites=sites)

# ---- MinIO (S3) の状態 (OpsManager のポップアップ用。MINIO_URL の各サイト。認証なしの Prometheus / health エンドポイントのみ使用) ----
_mn_cache = (0, None)
_PROM = re.compile(r'^([a-zA-Z_:][a-zA-Z0-9_:]*)(?:\{([^}]*)\})?\s+(\S+)')

def _text(url, timeout=6):
    with urllib.request.urlopen(url, timeout=timeout) as r: return r.status, r.read().decode("utf-8", "replace")

def _prom(txt):
    out = []
    for ln in txt.splitlines():
        if ln.startswith("#"): continue
        m = _PROM.match(ln)
        if not m: continue
        try: v = float(m.group(3))
        except ValueError: continue
        out.append((m.group(1), dict(re.findall(r'(\w+)="([^"]*)"', m.group(2) or "")), v))
    return out

def _status(url):
    try: return _text(url, 5)[0]
    except urllib.error.HTTPError as e: return e.code
    except Exception: return None

def _mn_one(u):
    site = site_label(u)
    try:
        live = _status(u + "/minio/health/live"); cluster = _status(u + "/minio/health/cluster")
        cm = _prom(_text(u + "/minio/v2/metrics/cluster", 8)[1])
        try: bm = _prom(_text(u + "/minio/v2/metrics/bucket", 8)[1])
        except Exception: bm = []
        one = lambda n: next((v for k, l, v in cm if k == n), None)
        ival = lambda n: None if one(n) is None else int(one(n))
        apis = {}
        for k, l, v in cm:
            if k in ("minio_s3_requests_errors_total", "minio_s3_requests_4xx_errors_total", "minio_s3_requests_5xx_errors_total", "minio_s3_requests_total") and l.get("api"):
                apis.setdefault(l["api"], {})[k.replace("minio_s3_requests_", "").replace("_total", "")] = int(v)
        top = sorted(({"api": a, "requests": d.get("total", 0), "e4": d.get("4xx_errors", 0), "e5": d.get("5xx_errors", 0)} for a, d in apis.items()),
                     key=lambda x: -(x["e4"] + x["e5"]))
        top = [t for t in top if t["e4"] or t["e5"]][:5]
        buckets = {}
        for k, l, v in bm:
            b = l.get("bucket")
            if not b: continue
            if k == "minio_bucket_usage_object_total": buckets.setdefault(b, {})["objects"] = int(v)
            elif k == "minio_bucket_usage_total_bytes": buckets.setdefault(b, {})["bytes"] = int(v)
        blist = sorted(({"name": b, **d} for b, d in buckets.items()), key=lambda x: -(x.get("bytes") or 0))
        return dict(url=u, site=site, ok=True, live=live, cluster=cluster,
                    total=ival("minio_cluster_capacity_usable_total_bytes"), free=ival("minio_cluster_capacity_usable_free_bytes"), used=ival("minio_cluster_usage_total_bytes"),
                    objects=ival("minio_cluster_usage_object_total"), bucket_total=ival("minio_cluster_bucket_total"),
                    drives=dict(online=ival("minio_cluster_drive_online_total"), offline=ival("minio_cluster_drive_offline_total"), total=ival("minio_cluster_drive_total")),
                    nodes=dict(online=ival("minio_cluster_nodes_online_total"), offline=ival("minio_cluster_nodes_offline_total")),
                    health=ival("minio_cluster_health_status"), healing=ival("minio_cluster_health_erasure_set_healing_drives"),
                    uptime=ival("minio_node_process_uptime_seconds"), requests=ival("minio_s3_requests_incoming_total"),
                    errors4=sum(int(v) for k, l, v in cm if k == "minio_s3_requests_4xx_errors_total"),
                    errors5=sum(int(v) for k, l, v in cm if k == "minio_s3_requests_5xx_errors_total"),
                    top_errors=top, buckets=blist)
    except Exception as e:
        return dict(url=u, site=site, ok=False, error=(type(e).__name__ + ": " + str(e))[:160])

def minio_detail():
    global _mn_cache
    if time.time() - _mn_cache[0] < 15 and _mn_cache[1] is not None: return _mn_cache[1]
    us = URLS("MINIO_URL")
    with cf.ThreadPoolExecutor(max_workers=len(us) or 1) as ex: res = list(ex.map(_mn_one, us))
    _mn_cache = (time.time(), dict(configured=bool(us), sites=res))
    return _mn_cache[1]

# ---- Trino の稼働状態 (OpsManager のポップアップ用。TRINO_URL の各サイト。認証なしの /v1/info と /v1/status のみ) ----
_tr_cache = (0, None)

_tr_tok = {}   # url -> (期限, トークン)

def _tr_auth(i):
    """TRINO_TOKEN_URL / TRINO_CLIENT_ID / TRINO_CLIENT_SECRET (TRINO_URL と同じ順のカンマ区切り) が揃っていれば i 番目のサイトの設定を返す。"""
    ts, ids, ss = URLS("TRINO_TOKEN_URL"), URLS("TRINO_CLIENT_ID"), URLS("TRINO_CLIENT_SECRET")
    return (ts[i], ids[i], ss[i]) if i < min(len(ts), len(ids), len(ss)) else None

def _tr_token(u, auth):
    t = _tr_tok.get(u)
    if t and t[0] > time.time() + 20: return t[1]
    body = urllib.parse.urlencode(dict(grant_type="client_credentials", scope="openid", client_id=auth[1], client_secret=auth[2])).encode()
    with urllib.request.urlopen(urllib.request.Request(auth[0], data=body), timeout=6) as r: d = json.loads(r.read())
    _tr_tok[u] = (time.time() + int(d.get("expires_in", 60)), d["access_token"])
    return d["access_token"]

def _tr_api(u, path, tok):
    # X-Trino-User は付けない (付けるとなりすまし扱いで拒否される)
    with urllib.request.urlopen(urllib.request.Request(u + path, headers={"Authorization": "Bearer " + tok}), timeout=8) as r: return json.loads(r.read())

def _tr_extra(u, i):
    a = _tr_auth(i)
    if not a: return dict(auth=False)
    try:
        tok = _tr_token(u, a)
        nodes = _tr_api(u, "/v1/node", tok); qs = _tr_api(u, "/v1/query", tok)
        cnt = {}
        for q in qs: cnt[q.get("state")] = cnt.get(q.get("state"), 0) + 1
        qs.sort(key=lambda q: (q.get("queryStats") or {}).get("createTime") or "", reverse=True)
        return dict(auth=True, workers=len(nodes), worker_list=[dict(id=n.get("nodeId") or n.get("uri"), version=n.get("nodeVersion"), recent_failures=n.get("recentFailures"), age=n.get("lastResponseTime")) for n in nodes],
                    qcount=cnt, queries=[dict(id=q.get("queryId"), state=q.get("state"), created=(q.get("queryStats") or {}).get("createTime"), elapsed=(q.get("queryStats") or {}).get("elapsedTime"),
                                              error=(q.get("errorCode") or {}).get("name") if q.get("state") == "FAILED" else None) for q in qs[:10]])
    except Exception as e:
        _tr_tok.pop(u, None)
        return dict(auth=True, extra_error=(type(e).__name__ + ": " + str(e))[:140])

def _tr_one(a):
    idx, u = a
    try:
        i = get(u + "/v1/info", timeout=6)
        try: st = get(u + "/v1/status", timeout=6)
        except Exception: st = {}
        pool = st.get("memoryInfo", {}).get("pool", {})
        return dict(url=u, site=site_label(u), ok=True, version=(i.get("nodeVersion") or {}).get("version"), starting=bool(i.get("starting")),
                    uptime=i.get("uptime"), environment=i.get("environment"), coordinator=i.get("coordinator"),
                    cpus=st.get("processors"), cpu_proc=st.get("processCpuLoad"), cpu_sys=st.get("systemCpuLoad"),
                    heap_used=st.get("heapUsed"), heap_max=st.get("heapAvailable"), nonheap=st.get("nonHeapUsed"),
                    pool_max=pool.get("maxBytes"), pool_free=pool.get("freeBytes"), history=list(_tr_hist.get(u, [])), **_tr_extra(u, idx))
    except Exception as e:
        return dict(url=u, site=site_label(u), ok=False, error=(type(e).__name__ + ": " + str(e))[:160])

# ---- Trino のヒープ・CPU の履歴 (グラフ用)。/v1/status を 30 秒ごとに記録し、直近 3 時間をメモリに持つ。/data にも保存して再起動で消えないようにする ----
_tr_hist = {}   # Trino の URL -> deque([ミリ秒, ヒープ使用, ヒープ最大, プロセス CPU, システム CPU])
_TR_HIST_MAX = int(os.environ.get("TRINO_HISTORY_POINTS", "360"))
_TR_HIST_SEC = int(os.environ.get("TRINO_HISTORY_INTERVAL", "30"))
_TR_HIST_FILE = os.environ.get("TRINO_HISTORY_FILE", "/data/trino-history.json")

def _tr_sample(u):
    st = get(u + "/v1/status", timeout=6)
    h = _tr_hist.setdefault(u, deque(maxlen=_TR_HIST_MAX))
    h.append([int(time.time() * 1000), st.get("heapUsed"), st.get("heapAvailable"), st.get("processCpuLoad"), st.get("systemCpuLoad")])

def _tr_hist_load():
    try:
        d = json.load(open(_TR_HIST_FILE))
        for u, pts in d.items():
            _tr_hist[u] = deque(([p for p in pts if isinstance(p, list) and len(p) == 5])[-_TR_HIST_MAX:], maxlen=_TR_HIST_MAX)
    except Exception: pass          # 無い・壊れているときは、空から始める

def _tr_hist_save():
    if not _tr_hist: return          # 記録するものが無い (Trino 未設定) ときは書かない
    try:
        os.makedirs(os.path.dirname(_TR_HIST_FILE) or ".", exist_ok=True)
        tmp = _TR_HIST_FILE + ".tmp"
        json.dump({u: list(h) for u, h in _tr_hist.items()}, open(tmp, "w"))
        os.replace(tmp, _TR_HIST_FILE)
    except Exception as e: print("trino history save error:", e)

def _tr_sampler():   # 開いていなくても履歴がたまる。数分おきに保存する
    _tr_hist_load()
    n = 0
    while True:
        for u in URLS("TRINO_URL"):
            try: _tr_sample(u)
            except Exception: pass
        n += 1
        if n % max(1, 300 // max(1, _TR_HIST_SEC)) == 0: _tr_hist_save()
        time.sleep(_TR_HIST_SEC)

def trino_detail():
    global _tr_cache
    if time.time() - _tr_cache[0] < 10 and _tr_cache[1] is not None: return _tr_cache[1]
    us = URLS("TRINO_URL")
    with cf.ThreadPoolExecutor(max_workers=len(us) or 1) as ex: res = list(ex.map(_tr_one, enumerate(us)))
    _tr_cache = (time.time(), dict(configured=bool(us), sites=res))
    return _tr_cache[1]

# ---- Skupper Network Observer の情報 (OpsManager のポップアップ用。SKUPPER_UI_URL の API。認証なし) ----
_sk_cache = (0, None)

def _sk_url():
    try: u = (load_settings().get("links") or {}).get("skupper")
    except Exception: u = None
    return (u or ENV("SKUPPER_UI_URL") or "").rstrip("/")

def _sk_get(u, path): return get(u + "/api/v2alpha1/" + path, timeout=8).get("results") or []

def skupper_detail():
    global _sk_cache
    if time.time() - _sk_cache[0] < 10 and _sk_cache[1] is not None: return _sk_cache[1]
    u = _sk_url()
    if not u: return dict(configured=False)
    try:
        with cf.ThreadPoolExecutor(max_workers=4) as ex:
            f = {k: ex.submit(_sk_get, u, k) for k in ("sites", "routers", "routerlinks", "connections")}
            sites, routers, rls, conns = (f[k].result() for k in ("sites", "routers", "routerlinks", "connections"))
        ids = {x["identity"]: x["name"] for x in sites}
        # ルーターリンクは両端のルーターが報告するため、(送信元, 宛先) で一意にする。宛先が解決できない down は件数のみ数える
        seen, links, unresolved = set(), [], {}
        for l in rls:
            sn, dn = l.get("sourceSiteName"), l.get("destinationSiteName")
            if not dn:
                if l.get("status") != "up": unresolved[sn] = unresolved.get(sn, 0) + 1
                continue
            if (sn, dn) in seen: continue
            seen.add((sn, dn)); links.append(dict(src=sn, dst=dn, cost=l.get("cost"), status=l.get("status"), role=l.get("role"), created=l.get("startTime"), name=l.get("name")))
        out = []
        for st in sorted(sites, key=lambda x: x["name"]):
            n = st["name"]
            rs = [dict(name=r.get("hostName") or r.get("name"), mode=r.get("mode")) for r in routers if r.get("siteId") == st["identity"]]
            agg_c, agg_s = {}, {}
            for c in conns:
                a, b = c.get("sourceSiteName"), c.get("destSiteName")
                oc, orv = c.get("octetCount") or 0, c.get("octetCountReverse") or 0
                for tab, key, me in ((agg_c, a, b), (agg_s, b, a)):
                    if me == n and key and key != n:
                        d = tab.setdefault(key, dict(site=key, connections=0, out=0, back=0)); d["connections"] += 1; d["out"] += oc; d["back"] += orv
            out.append(dict(id=st["identity"], name=n, namespace=st.get("namespace"), platform=st.get("platform"), provider=st.get("provider"), version=st.get("version"),
                            routers=rs, started=st.get("startTime"), ended=st.get("endTime"),
                            outgoing=[l for l in links if l["src"] == n], incoming=[l for l in links if l["dst"] == n], unresolved=unresolved.get(n, 0),
                            clients=sorted(agg_c.values(), key=lambda x: x["site"]), servers=sorted(agg_s.values(), key=lambda x: x["site"])))
        res = dict(configured=True, ok=True, url=u, sites=out)
    except Exception as e:
        res = dict(configured=True, ok=False, url=u, error=(type(e).__name__ + ": " + str(e))[:160])
    _sk_cache = (time.time(), res)
    return res

_ONB_LIMIT = _onb.RateLimiter()


def _register_consumer(req):
    """承認した利用者を、地図と影響分析に載せる。"""
    import access
    product = next(p for p in DEF["products"] if p["id"] == req["product"])
    app = validate_app(access.consumer_app(req, product))
    save_extra_apps([x for x in load_extra_apps() if x["id"] != app["id"]] + [app])


class H(BaseHTTPRequestHandler):
    def log_message(self, *a): pass
    _GZ_TYPES = ("text/", "application/json", "application/javascript", "image/svg+xml")
    def send(self, code, body, ct):
        self.send_response(code); self.send_header("Content-Type", ct); self.send_header("Cache-Control", "no-store")
        # 1KB 以上のテキスト・JSON は、受け手が対応していれば gzip で送る (遠いクラスターでの転送時間を減らす)
        if len(body) >= 1024 and ct.startswith(H._GZ_TYPES) and "gzip" in self.headers.get("Accept-Encoding", ""):
            import gzip
            body = gzip.compress(body, 5); self.send_header("Content-Encoding", "gzip")
        self.send_header("Vary", "Accept-Encoding"); self.send_header("Content-Length", str(len(body)))
        self.end_headers(); self.wfile.write(body)
    # ---- 承認の認証: Keycloak の署名付きトークン (ロール admin) か、サービス間の X-Console-Token ----
    _JWKS = None
    def _jwks(self):
        if H._JWKS is None:
            import jwt
            iss = os.environ.get("OIDC_ISSUER", "").rstrip("/")
            H._JWKS = jwt.PyJWKClient(os.environ.get("OIDC_JWKS_URL") or iss + "/protocol/openid-connect/certs", cache_keys=True, lifespan=3600)
        return H._JWKS
    def _verified_claims(self):
        auth = self.headers.get("Authorization", "")
        iss = os.environ.get("OIDC_ISSUER", "").rstrip("/")
        if not iss or not auth.lower().startswith("bearer "): return None
        try:
            import jwt
            tok = auth.split(" ", 1)[1]
            c = jwt.decode(tok, self._jwks().get_signing_key_from_jwt(tok).key, algorithms=["RS256"], issuer=iss, options={"verify_aud": False})
            allowed = [x for x in os.environ.get("OIDC_ALLOWED_CLIENTS", "datamesh-console,chat-ui").split(",") if x]
            return c if (not allowed or c.get("azp") in allowed) else None
        except Exception as e:
            print("token verification failed:", str(e)[:120]); return None
    def _decider(self):
        """承認・却下をしてよいか判定して、操作者名を返す。不可なら 401/403 を返して None。
        AUTH_ENFORCE=true で強制。false の間は警告を出して通す。"""
        import hmac
        enforce = os.environ.get("AUTH_ENFORCE", "false").lower() == "true"
        need = set(x for x in os.environ.get("APPROVER_ROLES", "admin").split(",") if x)
        svc = self.headers.get("X-Console-Token", "")
        if APPS_TOKEN and svc and hmac.compare_digest(svc, APPS_TOKEN):      # orchestrator 等。操作者は X-Actor (検証済みのユーザー名) を受け取る
            return self.headers.get("X-Actor") or "service"
        c = self._verified_claims()
        if c is None:
            if enforce: self.send(401, json.dumps(dict(ok=False, error="ログインが必要です (Keycloak)", login=True)).encode(), "application/json"); return None
            print("WARN: 未認証の承認操作 (AUTH_ENFORCE=false)"); return self.headers.get("X-Forwarded-Email") or self.headers.get("X-Forwarded-User") or "anonymous"
        who = c.get("preferred_username") or c.get("sub", "unknown")
        if need and not (need & set(c.get("realm_access", {}).get("roles", []))):
            if enforce: self.send(403, json.dumps(dict(ok=False, error="承認には役割 %s が必要です" % ",".join(sorted(need)))).encode(), "application/json"); return None
            print("WARN: ロール不足 (AUTH_ENFORCE=false):", who)
        return who
    def _registration(self, pr, approve):
        """トピック追加/削除の承認で、OpenMetadata・Console・Developer Hub の登録/削除を orchestrator に依頼する。
        承認した人のトークンをそのまま渡す(orchestrator 側でも検証・操作者を記録)。失敗なら例外。"""
        kind = pr.get("kind")
        if not approve or kind not in ("topic_added", "topic_removed"): return None
        base = os.environ.get("ORCHESTRATOR_URL", "").rstrip("/")
        if not base: raise ValueError("ORCHESTRATOR_URL が未設定のため、トピックの登録ができません")
        path = "/api/v1/topics/register" if kind == "topic_added" else "/api/v1/topics/unregister"
        hdr = {"Content-Type": "application/json"}
        if self.headers.get("Authorization"): hdr["Authorization"] = self.headers["Authorization"]
        req = urllib.request.Request(base + path, json.dumps(dict(site=pr["site"], topic=pr["key"])).encode(), hdr, method="POST")
        try:
            with urllib.request.urlopen(req, timeout=60) as r: res = json.loads(r.read())
        except urllib.error.HTTPError as e:
            raise ValueError("登録に失敗しました (HTTP %s): %s" % (e.code, e.read()[:200].decode("utf-8", "replace")))
        except Exception as e:
            raise ValueError("登録に失敗しました: %s" % e)
        if not res.get("ok"): raise ValueError("登録に失敗しました: %s" % json.dumps({k: res.get(k) for k in ("openmetadata", "console")}, ensure_ascii=False))
        return res
    def _apps_auth(self):
        if not APPS_TOKEN: self.send(403, json.dumps(dict(ok=False, error="APPS_API_TOKEN が未設定のためアプリ登録 API は無効です")).encode(), "application/json"); return False
        import hmac
        if not hmac.compare_digest(self.headers.get("X-Console-Token", ""), APPS_TOKEN): self.send(401, json.dumps(dict(ok=False, error="トークンが違います")).encode(), "application/json"); return False
        return True
    def do_DELETE(self):
        if self.path.startswith("/api/topics/"):
            if not self._apps_auth(): return
            parts = urllib.parse.unquote(self.path.split("/api/topics/", 1)[1].split("?")[0]).split("/", 1)
            if len(parts) != 2: return self.send(400, json.dumps(dict(ok=False, error="/api/topics/<site>/<name> の形式で指定してください")).encode(), "application/json")
            site, name = parts[0].upper(), parts[1]
            cur = load_extra_topics(); new = [t for t in cur if not (t["site"] == site and t["name"] == name)]
            if len(new) == len(cur): return self.send(404, json.dumps(dict(ok=False, error="登録されたトピックがありません")).encode(), "application/json")
            save_extra_topics(new); globals()["_cache"] = (0, None)
            return self.send(200, json.dumps(dict(ok=True, removed=name, site=site)).encode(), "application/json")
        if not self.path.startswith("/api/apps/"): return self.send(404, b"{}", "application/json")
        if not self._apps_auth(): return
        aid = urllib.parse.unquote(self.path.split("/api/apps/", 1)[1].split("?")[0])
        cur = load_extra_apps(); new = [a for a in cur if a["id"] != aid]
        if len(new) == len(cur): return self.send(404, json.dumps(dict(ok=False, error="登録されたアプリがありません (組み込みは削除できません)")).encode(), "application/json")
        save_extra_apps(new); globals()["_cache"] = (0, None)
        self.send(200, json.dumps(dict(ok=True, removed=aid)).encode(), "application/json")
    def _post_layout(self):
        """POST /api/layout: 地図の配置 (ドラッグした位置・中央に寄せる帯) を保存する。承認と同じ認可 (ログイン + 承認ロール)。"""
        raw = self.rfile.read(int(self.headers.get("Content-Length", 0)) or 0)
        who = self._decider()
        if who is None: return
        try:
            import layout
            res = layout.update(json.loads(raw or b"{}"))
            print("map layout changed by", who)
            return self.send(200, json.dumps(dict(ok=True, by=who, layout=layout.load())).encode(), "application/json")
        except ValueError as e: return self.send(400, json.dumps(dict(ok=False, error=str(e))).encode(), "application/json")
    def do_PATCH(self):
        """PATCH /api/apps/<id> {"domain": "..."}: 登録されたアプリの所属ドメインを変える (承認と同じ認可: ログイン + 承認ロール)。"""
        if not self.path.startswith("/api/apps/"): return self.send(404, b"{}", "application/json")
        raw = self.rfile.read(int(self.headers.get("Content-Length", 0)) or 0)     # 認証で断るときも、本文は先に読む (読まずに閉じると、相手が接続切れになる)
        who = self._decider()
        if who is None: return
        aid = urllib.parse.unquote(self.path.split("/api/apps/", 1)[1].split("?")[0])
        try:
            app = set_app_domain(aid, (json.loads(raw or b"{}") or {}).get("domain"))
            print("app domain changed:", aid, "->", app["domain"], "by", who)
            return self.send(200, json.dumps(dict(ok=True, app=app, by=who)).encode(), "application/json")
        except LookupError as e: return self.send(404, json.dumps(dict(ok=False, error=str(e))).encode(), "application/json")
        except Exception as e: return self.send(400, json.dumps(dict(ok=False, error=str(e))).encode(), "application/json")
    def _feedback(self, pr, d):
        """承認・却下の記録を FeedbackEvent にする (失敗しても承認の結果は変えない)。昇格の提案が承認されたら、元のイベントを昇格済みにする。"""
        try:
            import feedback
            if pr.get("kind") == "rule_promotion" and d.get("outcome") == "approved":
                feedback.mark_promoted((pr.get("promotion") or {}).get("rule", ""))
            else:
                feedback.from_decision(pr, d)
        except Exception as e: print("WARN: feedback:", e)
    def _json_body(self):
        return json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0)) or 0) or b"{}")
    def do_POST(self):
        if self.path == "/api/layout": return self._post_layout()
        if self.path == "/api/watch/k8s":
            if not self._apps_auth(): return
            try:
                import watch
                b = self._json_body()
                if b.get("site") not in ("A", "B", "C"): raise ValueError("site は A / B / C")
                n = watch.ingest_k8s(b["site"], b, DEF["apps"] + load_extra_apps())
                return self.send(200, json.dumps(dict(ok=True, open=n)).encode(), "application/json")
            except Exception as e: return self.send(400, json.dumps(dict(ok=False, error=str(e))).encode(), "application/json")
        if self.path == "/api/watch/api-change":     # Tekton (api-change-detection) が送る API 変更イベント。提案を作るだけで、反映は承認後
            if not self._apps_auth(): return
            try:
                import watch
                ev = self._json_body()
                p = watch.ingest_api_change(ev)
                if p: threading.Thread(target=inspect_change, args=(p["id"], ev), daemon=True).start()   # 提案は先に返す。接続の検査は、あとから添える (失敗しても提案は残る)
                return self.send(200, json.dumps(dict(ok=True, id=p["id"] if p else None, skipped=p is None)).encode(), "application/json")
            except Exception as e: return self.send(400, json.dumps(dict(ok=False, error=str(e))).encode(), "application/json")
        if self.path == "/api/watch/heartbeat":    # 成功した Job (trino-token-refresh など) が「動いた」と知らせる。止まりの検知に使うだけ
            if not self._apps_auth(): return
            try:
                import watch
                b = self._json_body()
                watch.ingest_heartbeat(str(b.get("site", "")), str(b.get("stream", "")))
                return self.send(200, json.dumps(dict(ok=True)).encode(), "application/json")
            except Exception as e: return self.send(400, json.dumps(dict(ok=False, error=str(e))).encode(), "application/json")
        if self.path == "/api/watch/topics":      # watcher (sense) が読んだ Kafka のトピック名の一覧。差分から提案を作るだけ
            if not self._apps_auth(): return
            try:
                import watch
                b = self._json_body()
                n = watch.ingest_topics(str(b.get("site", "")), b.get("topics"))
                recheck_connections()          # トピックの一覧が変わったので、全アプリの接続を、保存済みの台帳で検査し直す (失敗しても、取り込みは成功)
                return self.send(200, json.dumps(dict(ok=True, topics=n)).encode(), "application/json")
            except Exception as e: return self.send(400, json.dumps(dict(ok=False, error=str(e))).encode(), "application/json")
        if self.path == "/api/watch/registry":      # watcher (sense) が読んだ Apicurio のスキーマ一覧。差分から提案を作るだけ (反映は承認後)
            if not self._apps_auth(): return
            try:
                import watch, samples
                b = self._json_body()
                n = watch.ingest_registry(str(b.get("site", "")), b.get("artifacts"), lambda x: samples.site_info(x)["registry"] if os.environ.get("SITE_%s_REGISTRY" % x) else "")
                return self.send(200, json.dumps(dict(ok=True, artifacts=n)).encode(), "application/json")
            except Exception as e: return self.send(400, json.dumps(dict(ok=False, error=str(e))).encode(), "application/json")
        if self.path == "/api/watch/feedback":       # CI の検証ゲート失敗などを FeedbackEvent として記録する。閾値を超えたルールは昇格候補の提案になる
            if not self._apps_auth(): return
            try:
                import feedback
                e, made = feedback.record(self._json_body())
                return self.send(200, json.dumps(dict(ok=True, eventId=e["eventId"], promotions=made)).encode(), "application/json")
            except Exception as e: return self.send(400, json.dumps(dict(ok=False, error=str(e))).encode(), "application/json")
        if self.path in ("/api/watch/topic-onboarding", "/api/topic-onboarding"):   # 既存 Topic のデータプロダクト化の依頼。提案を作るだけ (反映は承認後)。前者は Developer Hub / CI (トークン必須)、後者は画面のフォーム (/api/analyze と同じ扱い)
            if self.path.startswith("/api/watch/") and not self._apps_auth(): return
            import onboarding
            n = int(self.headers.get("Content-Length", 0) or 0)
            if n > onboarding.MAX_BODY:
                return self.send(413, json.dumps(dict(ok=False, error="依頼が大きすぎます (上限 %d バイト)" % onboarding.MAX_BODY)).encode(), "application/json")
            who = (self.headers.get("X-Forwarded-For") or "").split(",")[-1].strip() or self.client_address[0]
            if not _ONB_LIMIT.allow(who):
                return self.send(429, json.dumps(dict(ok=False, error="依頼が多すぎます。しばらく待ってから出し直してください")).encode(), "application/json")
            try:
                import samples
                cat = catalog()
                b = self._json_body()
                src = str((b or {}).get("source_topic") or "") if isinstance(b, dict) else ""
                site = str((b or {}).get("site") or "").upper() if isinstance(b, dict) else ""
                reg = samples.site_info(site)["registry"] if site in ("A", "B", "C") and os.environ.get("SITE_%s_REGISTRY" % site) else ""
                affected = [x["title"] for x in cat["products"] if src in x.get("inputs", [])] + [x.get("name") or x["id"] for x in cat["apps"] if src in (x.get("consumes") or [])]
                p = onboarding.ingest(b, {d["id"] for d in cat["domains"]}, {x["id"] for x in cat["products"]},
                                      {t for x in cat["products"] for t in x.get("outputs", [])}, reg, affected)
                import base64
                d = p.get("pr_draft") or {}
                files = [dict(path=f["path"], content_b64=base64.b64encode(f["content"].encode()).decode()) for f in d.get("files", [])]      # Developer Hub が、このブランチにコミットする (main には書かない)
                return self.send(200, json.dumps(dict(ok=True, id=p["id"], risk=(p.get("review") or {}).get("risk"), branch=d.get("branch"), files=files)).encode(), "application/json")
            except Exception as e: return self.send(400, json.dumps(dict(ok=False, error=str(e))).encode(), "application/json")
        m = re.match(r"^/api/topic-onboarding/([0-9a-f]{6,16})/committed$", self.path)
        if m:             # Developer Hub がコミットした後に、そのコミットの検査 (Tekton) を起動する。起動するのは、読み取りだけの検査
            n = int(self.headers.get("Content-Length", 0) or 0)
            if n > 2000: return self.send(413, json.dumps(dict(ok=False, error="大きすぎます")).encode(), "application/json")
            who = (self.headers.get("X-Forwarded-For") or "").split(",")[-1].strip() or self.client_address[0]
            if not _ONB_LIMIT.allow(who):
                return self.send(429, json.dumps(dict(ok=False, error="依頼が多すぎます。しばらく待ってから出し直してください")).encode(), "application/json")
            try:
                import pipeline_run, samples
                b = self._json_body()
                pl = pipeline_run.start(m.group(1), (b or {}).get("sha") if isinstance(b, dict) else "",
                                        lambda site: samples.site_info(site)["registry"] if os.environ.get("SITE_%s_REGISTRY" % site) else "")
                return self.send(200, json.dumps(dict(ok=True, pipeline=dict(status=pl["status"], run=pl["run"]))).encode(), "application/json")
            except Exception as e: return self.send(400, json.dumps(dict(ok=False, error=str(e))).encode(), "application/json")
        m = re.match(r"^/api/onboarding/([0-9a-f]{6,16})/close$", self.path)
        if m:             # 不要になった、マージ待ちの依頼を、一覧から外す (承認の権限が要る)
            who = self._decider()
            if who is None: return
            try:
                import onboarding
                b = self._json_body()
                onboarding.close_release(m.group(1), (b or {}).get("note", "") if isinstance(b, dict) else "")
                print("onboarding close:", m.group(1), "by", who)
                return self.send(200, json.dumps(dict(ok=True)).encode(), "application/json")
            except Exception as e: return self.send(400, json.dumps(dict(ok=False, error=str(e))).encode(), "application/json")
        m = re.match(r"^/api/onboarding/([0-9a-f]{6,16})/retry$", self.path)
        if m:             # 止まったリリースを、人が、もう一度試せるようにする (承認の権限が要る)
            who = self._decider()
            if who is None: return
            try:
                import onboarding
                prev = onboarding.retry_release(m.group(1))
                print("onboarding retry:", m.group(1), "by", who, "prev", prev.get("status"))
                return self.send(200, json.dumps(dict(ok=True)).encode(), "application/json")
            except Exception as e: return self.send(400, json.dumps(dict(ok=False, error=str(e))).encode(), "application/json")
        m = re.match(r"^/api/onboarding/([0-9a-f]{6,16})/released$", self.path)
        if m:             # サイト側のリリースの報告 (サービス用のトークン必須)。報告のあった依頼は、承認の一覧から外れる
            if not self._apps_auth(): return
            try:
                import onboarding
                b = self._json_body()
                rel = onboarding.record_release(m.group(1), (b or {}).get("status") if isinstance(b, dict) else "", (b or {}).get("message", "") if isinstance(b, dict) else "")
                return self.send(200, json.dumps(dict(ok=True, release=rel)).encode(), "application/json")
            except Exception as e: return self.send(400, json.dumps(dict(ok=False, error=str(e))).encode(), "application/json")
        if self.path == "/api/watch/app-candidate":  # スキャフォールドが送る新しいアプリ。承認待ちの提案を作るだけ (マップへの追加は承認後)
            if not self._apps_auth(): return
            try:
                import watch
                p = watch.ingest_app_candidate(self._json_body())
                return self.send(200, json.dumps(dict(ok=True, id=p["id"], status=p["status"])).encode(), "application/json")
            except Exception as e: return self.send(400, json.dumps(dict(ok=False, error=str(e))).encode(), "application/json")
        if self.path == "/api/watch/gpu-stall":      # watcher の GPU ノード待機が長引いたときの通知 (提案として表示するだけ)
            if not self._apps_auth(): return
            try:
                import watch
                p = watch.ingest_gpu_stall(self._json_body())
                return self.send(200, json.dumps(dict(ok=True, id=p["id"] if p else None)).encode(), "application/json")
            except Exception as e: return self.send(400, json.dumps(dict(ok=False, error=str(e))).encode(), "application/json")
        if self.path == "/api/watch/api-change/enrich":    # LLM の再解析結果 (watcher が書き込む)。承認前に人が確認・修正する
            if not self._apps_auth(): return
            try:
                import watch
                b = self._json_body()
                p = watch.enrich_api_change(str(b.get("id")), b)
                return self.send(200 if p else 404, json.dumps(dict(ok=bool(p))).encode(), "application/json")
            except Exception as e: return self.send(400, json.dumps(dict(ok=False, error=str(e))).encode(), "application/json")
        if self.path == "/api/connections/refresh":   # 台帳を作り直す (アプリのソースを読むだけ。何も書き換えない)
            if not self._apps_auth(): return
            try:
                import analyzer, ledger
                tok = os.environ.get("GITHUB_TOKEN", "")
                old = ledger.load()
                lg = ledger.build(all_apps(), lambda u: analyzer.fetch(u, tok), analyzer.analyze)
                ledger.save(lg)
                import watch
                chs = ledger.changes(old, lg)
                watch.sync_app_changes(chs)      # 前回と違う接続は、提案にする (CI の通知を取りこぼしたときの拾い直し)
                recheck_connections()
                return self.send(200, json.dumps(dict(ok=True, changed=[c["app"] for c in chs], apps=len(lg["apps"]), errors=[k for k, v in lg["apps"].items() if v.get("error")])).encode(), "application/json")
            except Exception as e: return self.send(400, json.dumps(dict(ok=False, error=str(e))).encode(), "application/json")
        if self.path == "/api/analyze":          # 人が画面から GitHub の URL を渡す (提案を作るだけ。反映は承認後)
            try:
                import analyzer, watch, connection_check
                b = self._json_body()
                url = str(b.get("url", "")).strip()
                facts = analyzer.analyze(analyzer.fetch(url, os.environ.get("GITHUB_TOKEN", "")))
                app = analyzer.draft(facts, url)
                purpose = str(b.get("purpose", "")).strip()
                purpose = purpose if purpose in ("analytics", "operational") else ""     # 書かれていなければ、規則 C は出さない
                app["purpose"] = purpose
                conn = connection_check.check(facts, watch.site_topics(), purpose=purpose, products=DEF["products"])   # 規則で決まる検査 (何も変えない)
                p = watch.add_analysis(url, app, facts, analyzer.catalog_info(app, facts, url), conn)
                return self.send(200, json.dumps(dict(ok=True, id=p["id"])).encode(), "application/json")
            except Exception as e: return self.send(400, json.dumps(dict(ok=False, error=str(e))).encode(), "application/json")
        if self.path == "/api/watch/enrich":
            if not self._apps_auth(): return
            try:
                import watch, analyzer
                b = self._json_body()
                pr = watch.get(str(b.get("id")))
                if not pr or pr["kind"] != "app_analysis": return self.send(404, json.dumps(dict(ok=False)).encode(), "application/json")
                doms = {d["id"] for d in DEF.get("domains", [])}
                dom = str(b.get("domain") or "")
                app = dict(pr["action"]["app"]); app["description"] = str(b.get("description") or "")[:300]; app["team"] = str(b.get("team") or "")[:60]
                lineage = [str(x)[:120] for x in (b.get("lineage") or []) if isinstance(x, (str,))]
                p = watch.enrich(pr["id"], app["description"], dom if dom in doms else "", app["team"], lineage, str(b.get("note") or ""),
                                 analyzer.catalog_info(app, pr["facts"], pr["action"]["app"].get("source", "")))
                return self.send(200, json.dumps(dict(ok=bool(p))).encode(), "application/json")
            except Exception as e: return self.send(400, json.dumps(dict(ok=False, error=str(e))).encode(), "application/json")
        if self.path == "/api/watch/suggest":
            if not self._apps_auth(): return
            try:
                import watch
                b = self._json_body()
                known = {t for pr in DEF["products"] for t in pr["outputs"]}
                cons = [t for t in (b.get("consumes") or []) if t in known]          # 未知のトピックは捨てる
                p = watch.suggest(str(b.get("id")), cons, str(b.get("note") or ""))
                return self.send(200 if p else 404, json.dumps(dict(ok=bool(p), consumes=cons)).encode(), "application/json")
            except Exception as e: return self.send(400, json.dumps(dict(ok=False, error=str(e))).encode(), "application/json")
        if self.path.split("?")[0] == "/api/glossary/relations/propose":     # 用語の関係の候補を、承認待ちの提案にする (提案を作るだけ。書き込みは承認後)
            if not self._apps_auth(): return
            try:
                import glossary, watch
                if "mentions" in urllib.parse.urlparse(self.path).query:      # 説明の文から推測した候補 (partOf / relatedTo)。根拠の文つき
                    scope = "rest" if "mentions=rest" in urllib.parse.urlparse(self.path).query else "first"
                    made = watch.ingest_glossary_relations(glossary.mention_candidates(glossary_terms(), scope))
                    return self.send(200, json.dumps(dict(ok=True, proposals=len(made), source="mentions")).encode(), "application/json")
                r = glossary.candidates(DEF["products"], glossary_terms(), glossary_lineage())
                before = watch.proposal_ids()
                made = watch.ingest_glossary_relations(r["candidates"])
                auto = glossary_auto_approve([p for p in made if p["id"] not in before], r["source"])     # 既定はオフ (AUTO_APPROVE)
                return self.send(200, json.dumps(dict(ok=True, proposals=len(made), exists=len(r["exists"]), unmapped=r["unmapped"], auto=auto), ensure_ascii=False).encode(), "application/json")
            except Exception as e: return self.send(400, json.dumps(dict(ok=False, error=str(e))).encode(), "application/json")
        if self.path == "/api/access-requests":      # データプロダクトの利用申請 (画面のフォーム)。作るだけで、承認は別
            import access
            who = (self.headers.get("X-Forwarded-For") or "").split(",")[-1].strip() or self.client_address[0]
            if not _ONB_LIMIT.allow(who):
                return self.send(429, json.dumps(dict(ok=False, error="依頼が多すぎます。しばらく待ってから出し直してください")).encode(), "application/json")
            try:
                if int(self.headers.get("Content-Length", 0) or 0) > 4000: raise ValueError("申請が大きすぎます")
                r = access.create(self._json_body(), {p["id"] for p in DEF["products"]}, {d["id"] for d in DEF["domains"]})
                import watch      # 管理者が、変更検知で承認する
                prod = next(p for p in DEF["products"] if p["id"] == r["product"]); dom = next((d for d in DEF["domains"] if d["id"] == r["team"]), {})
                watch.ingest_access_request(r, prod.get("title") or prod["id"], dom.get("name") or r["team"])
                return self.send(200, json.dumps(dict(ok=True, request=r)).encode(), "application/json")
            except Exception as e: return self.send(400, json.dumps(dict(ok=False, error=str(e))).encode(), "application/json")
        m = re.match(r"^/api/access-requests/([0-9a-f]{12})/(approve|reject)$", self.path)
        if m:                                           # 所有者が利用申請を承認/却下する
            import access
            who = self._decider()
            if who is None: return
            register = _register_consumer
            try:
                r = access.decide(m.group(1), m.group(2) == "approve", self._json_body().get("reason"), who, register)
                import watch      # 変更検知の提案も、処理済みにする
                _p = watch.get(watch.proposal_for_request(m.group(1)))
                if _p and _p["status"] == "open": watch.set_status(_p["id"], "approved" if m.group(2) == "approve" else "rejected", note="利用申請の画面から処理")
                globals()["_cache"] = (0, None)
                return self.send(200, json.dumps(dict(ok=True, request=r)).encode(), "application/json")
            except KeyError as e: return self.send(404, json.dumps(dict(ok=False, error=str(e.args[0]))).encode(), "application/json")
            except Exception as e: return self.send(400, json.dumps(dict(ok=False, error=str(e))).encode(), "application/json")
        m = re.match(r"^/api/blocked/(fb-[0-9a-f]{12})/reject$", self.path)
        if m:                                           # 所有者が、止めた変更を却下した記録を残す
            import feedback
            who = self._decider()
            if who is None: return
            try:
                e = feedback.reject(m.group(1), self._json_body().get("reason"), who)
                return self.send(200, json.dumps(dict(ok=True, decision=e["decision"])).encode(), "application/json")
            except KeyError as e: return self.send(404, json.dumps(dict(ok=False, error=str(e.args[0]))).encode(), "application/json")
            except Exception as e: return self.send(400, json.dumps(dict(ok=False, error=str(e))).encode(), "application/json")
        m = re.match(r"^/api/demo/([a-z0-9-]+)/(run|restore|note)$", self.path)
        if m:                                           # デモの操作。クラスタを変えるので、AUTH_ENFORCE に関係なくログインした承認者に限る
            import demo
            c = self._verified_claims()
            need = set(x for x in os.environ.get("APPROVER_ROLES", "admin").split(",") if x)
            if c is None: return self.send(401, json.dumps(dict(ok=False, error="ログインが必要です (Keycloak)", login=True)).encode(), "application/json")
            if need and not (need & set(c.get("realm_access", {}).get("roles", []))):
                return self.send(403, json.dumps(dict(ok=False, error="カオスモンキーには役割 %s が必要です" % ",".join(sorted(need)))).encode(), "application/json")
            who = c.get("preferred_username") or c.get("sub", "unknown")
            op, action = m.groups()
            try:
                if action == "restore": demo.restore(op)
                elif action == "note": demo.set_note(op, self._json_body().get("note"), who)
                else: demo.start(op, who)
                print("demo:", op, action, "by", who)
                return self.send(200, json.dumps(dict(ok=True)).encode(), "application/json")
            except KeyError as e: return self.send(404, json.dumps(dict(ok=False, error=str(e.args[0]))).encode(), "application/json")
            except ValueError as e: return self.send(400, json.dumps(dict(ok=False, error=str(e))).encode(), "application/json")
            except Exception as e: return self.send(502, json.dumps(dict(ok=False, error="操作に失敗しました: %s" % type(e).__name__)).encode(), "application/json")
        m = re.match(r"^/api/proposals/([0-9a-f]{12})/(approve|reject)$", self.path)
        if m:                                           # 人が画面で承認/却下する
            import watch
            who = self._decider()                       # 認証を最初に行う (提案の有無を未認証者に教えない)
            if who is None: return
            pr = watch.get(m.group(1))
            if not pr or pr["status"] != "open": return self.send(404, json.dumps(dict(ok=False, error="対象の提案がありません (処理済み)")).encode(), "application/json")
            if m.group(2) == "reject":
                try:
                    b = self._json_body()
                    d = watch.make_decision(pr, "rejected", b.get("checks"), b.get("reason"), who)
                    if pr["action"]["type"] == "access_decide":      # 利用申請の側も、却下にする (理由は申請の一覧に出る)
                        import access
                        try: access.decide(pr["action"]["request"], False, b.get("reason") or "却下", who)
                        except KeyError: pass
                    watch.set_status(pr["id"], "rejected", note=d["reason"], decision=d)
                    self._feedback(pr, d)
                    return self.send(200, json.dumps(dict(ok=True)).encode(), "application/json")
                except Exception as e: return self.send(400, json.dumps(dict(ok=False, error=str(e))).encode(), "application/json")
            try:
                b = self._json_body()
                decision = watch.make_decision(pr, "approved", b.get("checks"), b.get("reason"), who, b.get("final"))    # API 変更はチェックリスト未確認なら 400
                approval = None
                if pr["kind"] == "topic_onboarding":
                    import onboarding
                    approval = onboarding.approval_gate(pr, b)       # PII の判定・検査の結果・コミットの一致を確かめる (満たさなければ 400)
                act = pr["action"]
                reg = self._registration(pr, True)       # トピック追加/削除は、先に登録(失敗したら承認しない)
                if act["type"] == "register_app":
                    app_in = dict(act["app"])
                    if isinstance(b.get("consumes"), list): app_in["consumes"] = [str(x) for x in b["consumes"]]   # 承認時に人が調整できる
                    if b.get("domain"): app_in["domain"] = str(b["domain"]); app_in["team"] = app_in["domain"]       # 所属ドメインも承認時に選べる (team はドメインと同じ。未知のドメインは validate_app が弾く)
                    a = validate_app(app_in)
                    save_extra_apps([x for x in load_extra_apps() if x["id"] != a["id"]] + [a])
                    reg = dict(app=a["id"], domain=a.get("domain"), consumes=a.get("consumes", []))
                elif act["type"] == "access_decide":
                    import access
                    rq = access.decide(act["request"], True, b.get("reason"), who, _register_consumer)     # 地図に載せる (失敗したら承認しない)
                    reg = dict(applicant=rq["applicant"], product=rq["product"])
                elif act["type"] == "om_relation":
                    reg = glossary_write_relation(pr)      # 先に書く (失敗したら承認しない)
                elif act["type"] == "remove_app":
                    save_extra_apps([x for x in load_extra_apps() if x["id"] != act["id"]])
                    reg = dict(app=act["id"], removed=True)
                globals()["_cache"] = (0, None)
                decision["applied"] = watch.applied_summary(act["type"], reg)       # 何を反映したか (記録のみの承認は、反映なし)
                watch.set_status(pr["id"], "approved", decision=decision)
                if approval:
                    import onboarding
                    onboarding.record_approval(pr["id"], approval)
                self._feedback(pr, decision)
                return self.send(200, json.dumps(dict(ok=True, action=act["type"], by=who, registration=reg)).encode(), "application/json")
            except Exception as e: return self.send(400, json.dumps(dict(ok=False, error=str(e))).encode(), "application/json")
        if self.path == "/api/topics":
            if not self._apps_auth(): return
            try:
                t = validate_topic(json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0)) or 0) or b"{}"))
                cur = [x for x in load_extra_topics() if not (x["site"] == t["site"] and x["name"] == t["name"])] + [t]
                save_extra_topics(cur); globals()["_cache"] = (0, None)
                return self.send(200, json.dumps(dict(ok=True, topic=t)).encode(), "application/json")
            except Exception as e: return self.send(400, json.dumps(dict(ok=False, error=str(e))).encode(), "application/json")
        if self.path == "/api/apps":
            if not self._apps_auth(): return
            try:
                a = validate_app(json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0)) or 0) or b"{}"))
                cur = [x for x in load_extra_apps() if x["id"] != a["id"]] + [a]
                save_extra_apps(cur); globals()["_cache"] = (0, None)
                return self.send(200, json.dumps(dict(ok=True, app=a)).encode(), "application/json")
            except Exception as e: return self.send(400, json.dumps(dict(ok=False, error=str(e))).encode(), "application/json")
        if self.path != "/api/settings": return self.send(404, b"{}", "application/json")
        try:
            b = json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0)) or 0) or b"{}")
            st = load_settings(); url = (b.get("om_url") or "").strip().rstrip("/")
            if url and not url.startswith(("http://", "https://")): raise ValueError("URL は http:// か https:// で始めてください")
            st["om_url"] = url
            if b.get("clear_token"): st["om_token"] = ""
            elif b.get("om_token"): st["om_token"] = b["om_token"].strip()
            if isinstance(b.get("links"), dict):
                nl = {}
                for k in LINK_KEYS:
                    v = (b["links"].get(k) or "").strip()
                    if v and not v.startswith(("http://", "https://")): raise ValueError(f"{k} の URL は http:// か https:// で始めてください")
                    if v: nl[k] = v
                st["links"] = nl
            global _cache; _cache = (0, None)
            save_settings(st); self.send(200, json.dumps(dict(ok=True, has_token=bool(st["om_token"]))).encode(), "application/json")
        except Exception as e: self.send(400, json.dumps(dict(ok=False, error=str(e))).encode(), "application/json")
    def do_GET(self):
        if self.path.startswith("/api/status"): return self.send(200, json.dumps(snapshot()).encode(), "application/json")
        if self.path == "/api/me":
            me = _me(self)
            return self.send(200 if me else 401, json.dumps(me or dict(ok=False, login=True)).encode(), "application/json")
        if self.path == "/api/auth-config":
            return self.send(200, json.dumps(dict(issuer=os.environ.get("OIDC_ISSUER", "").rstrip("/"), clientId=(os.environ.get("OIDC_ALLOWED_CLIENTS", "datamesh-console,chat-ui").split(",")[0] or "datamesh-console"), apiUrl=os.environ.get("ORCHESTRATOR_URL", "").rstrip("/"))).encode(), "application/json")
        if self.path.split("?")[0] == "/api/glossary/relations":    # OpenMetadata の用語集と突き合わせた、calculatedFrom の候補 (読み取り専用。OpenMetadata へは書かない)
            import glossary
            try:
                if "mentions" in urllib.parse.urlparse(self.path).query: return self.send(200, json.dumps(dict(source="mentions", candidates=glossary.mention_candidates(glossary_terms(), "rest" if "mentions=rest" in urllib.parse.urlparse(self.path).query else "first")), ensure_ascii=False).encode(), "application/json")
                return self.send(200, json.dumps(glossary.candidates(DEF["products"], glossary_terms(), glossary_lineage()), ensure_ascii=False).encode(), "application/json")
            except Exception as e: return self.send(502, json.dumps(dict(ok=False, error="OpenMetadata から用語を取得できません: " + type(e).__name__)).encode(), "application/json")
        if self.path.split("?")[0] == "/api/connections":    # 接続台帳と、宣言とのずれ (読み取り専用。提案にはしない)
            import ledger
            lg = ledger.load()
            return self.send(200, json.dumps(dict(ledger=lg, drift=ledger.drift(all_apps(), lg), ignored=ledger.ignored(all_apps(), lg)), ensure_ascii=False).encode(), "application/json")
        if self.path.split("?")[0] == "/api/impact":         # 影響分析: 起点 (Topic・プロダクト・アプリ・用語) の下流/上流をたどる (読み取り専用)
            import impact
            q = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
            try: terms = glossary_terms()      # 取れないときは用語なしで続ける (用語の起点は使えない)
            except Exception as e: terms = []; print("WARN: impact: 用語を取得できません:", type(e).__name__)
            try: return self.send(200, json.dumps(impact.analyze((q.get("start") or [""])[0], DEF["products"], DEF["apps"] + load_extra_apps(), terms, (q.get("direction") or ["downstream"])[0]), ensure_ascii=False).encode(), "application/json")
            except ValueError as e: return self.send(400, json.dumps(dict(ok=False, error=str(e)), ensure_ascii=False).encode(), "application/json")
        if self.path.split("?")[0] == "/api/jsonld":        # カタログを JSON-LD で返す (読み取り専用。ODS の Metadata Exchange 向けの形)
            import jsonld
            try: terms = glossary_terms()      # 取れないときは、用語なしで返す (カタログ自体は止めない)
            except Exception as e: terms = None; print("WARN: jsonld: 用語を取得できません:", type(e).__name__)
            return self.send(200, json.dumps(jsonld.to_jsonld(catalog(), terms=terms), ensure_ascii=False).encode(), "application/ld+json; charset=utf-8")
        if self.path.startswith("/catalog/dataproducts.yaml"): return self.send(200, catalog_yaml(), "text/yaml; charset=utf-8")
        if self.path.split("?")[0] == "/api/kpi":           # 自律改善の KPI (週ごと)
            import feedback
            q = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
            try: w = int((q.get("weeks") or ["8"])[0])
            except ValueError: w = 8
            return self.send(200, json.dumps(feedback.kpi(w)).encode(), "application/json")
        if self.path.split("?")[0] == "/api/feedback":      # FeedbackEvent の集計と昇格候補
            import feedback
            return self.send(200, json.dumps(feedback.summary()).encode(), "application/json")
        if self.path.split("?")[0] == "/api/cases":         # 過去事例の検索 (承認・却下・解消の記録)
            import knowledge, watch
            q = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
            return self.send(200, json.dumps(dict(cases=knowledge.search((q.get("q") or [""])[0], watch.list_proposals(), (q.get("kind") or [""])[0]))).encode(), "application/json")
        if self.path.split("?")[0] == "/api/onboarding/approved":      # サイト側のリリースが、取りに来る (サービス用のトークン必須)
            if not self._apps_auth(): return
            import onboarding
            site = (urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query).get("site") or [""])[0].upper()
            if site not in ("A", "B", "C"): return self.send(400, json.dumps(dict(ok=False, error="site は A / B / C です")).encode(), "application/json")
            return self.send(200, json.dumps(dict(ok=True, site=site, approved=onboarding.approved_for_site(site))).encode(), "application/json")
        if self.path.split("?")[0] == "/api/proposals/metrics":     # 承認率・承認までの時間 (kind ごと)
            import watch
            return self.send(200, json.dumps(watch.metrics()).encode(), "application/json")
        if self.path.startswith("/api/proposals"):
            import watch
            q =urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
            try: watch.check_sense()      # watcher (sense) の巡回が止まっていないか (止まっていれば提案にする)
            except Exception as e: print("WARN: check_sense:", type(e).__name__, e)
            try: watch.check_pipelines(lambda: _om_pipelines())      # OpenMetadata のパイプラインが、動いていない / 失敗していないか (5 分に 1 回)
            except Exception as e: print("WARN: check_pipelines:", type(e).__name__, e)
            ps = watch.list_proposals((q.get("status") or [None])[0], bool(q.get("needs_llm")))
            if not (q.get("status") or q.get("needs_llm")):          # 全件を返すときだけ、承認待ちに、似た過去の判断を付ける
                import knowledge
                knowledge.attach(ps)
            try:
                import impact
                try: terms = glossary_terms()
                except Exception as e: terms = []; print("WARN: impact: 用語を取得できません:", type(e).__name__)
                impact.attach(ps, DEF["products"], DEF["apps"] + load_extra_apps(), terms)      # 承認の材料: 影響を受ける下流 (保存はしない)
            except Exception as e: print("WARN: impact attach:", type(e).__name__, e)
            return self.send(200, json.dumps(dict(proposals=ps, open=len([x for x in ps if x["status"] == "open"]), sense=watch.sense_status())).encode(), "application/json")
        if self.path == "/api/demo":                        # デモの操作の状態と、効果のカウンター
            import demo, feedback
            n = len(feedback.blocked(DEF["products"], DEF["apps"] + load_extra_apps(), []))
            return self.send(200, json.dumps(demo.status(n), ensure_ascii=False).encode(), "application/json")
        if self.path.split("?")[0] == "/api/blocked":       # 配備前に止めた変更と、影響を受ける利用者
            import feedback
            try: terms = glossary_terms()
            except Exception as e: terms = []; print("WARN: blocked: 用語を取得できません:", type(e).__name__)
            return self.send(200, json.dumps(dict(changes=feedback.blocked(DEF["products"], DEF["apps"] + load_extra_apps(), terms)), ensure_ascii=False).encode(), "application/json")
        if self.path.split("?")[0] == "/api/access-requests":
            import access
            return self.send(200, json.dumps(dict(requests=access.list_requests())).encode(), "application/json")
        if self.path.startswith("/api/samples/"):
            import samples
            pid = urllib.parse.unquote(self.path.split("/api/samples/", 1)[1].split("?")[0])
            pr = next((x for x in catalog()["products"] if x["id"] == pid), None)
            return self.send(200 if pr else 404, json.dumps(samples.samples_for(DEF, pr) if pr else []).encode(), "application/json")
        if self.path.startswith("/api/sample/"):
            import samples
            u = urllib.parse.urlparse(self.path)
            topic = urllib.parse.unquote(u.path.split("/api/sample/", 1)[1])
            known = {t for p in DEF["products"] for t in p["outputs"]}
            if topic not in known:
                return self.send(404, json.dumps(dict(ok=False, error="未知のトピック")).encode(), "application/json")
            n = (urllib.parse.parse_qs(u.query).get("n") or ["5"])[0]
            return self.send(200, json.dumps(samples.live_sample(DEF, topic, n if n.isdigit() else 5), default=str).encode(), "application/json")
        if self.path.startswith("/api/asyncapi/"):
            r = asyncapi_ops(urllib.parse.unquote(self.path.split("/api/asyncapi/", 1)[1].split("?")[0]))
            return self.send(200 if r is not None else 404, json.dumps(r or []).encode(), "application/json")
        if self.path.startswith("/api/flink-job"):
            q = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query); sx, jd = (q.get("site") or [""])[0].upper(), (q.get("jid") or [""])[0]
            if sx not in ("A", "B", "C"): return self.send(400, b'{"error":"site(A|B|C) required"}', "application/json")
            return self.send(200, json.dumps(flink_job_detail(sx, jd) if jd else flink_tm(sx)).encode(), "application/json")
        if self.path.startswith("/api/topic-detail"):
            q = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query); t, l = (q.get("topic") or [""])[0], (q.get("site") or [""])[0].upper()
            if not t or l not in ("A", "B", "C"): return self.send(400, b'{"error":"topic and site(A|B|C) required"}', "application/json")
            return self.send(200, json.dumps(topic_detail(t, l)).encode(), "application/json")
        if self.path == "/api/postgres": return self.send(200, json.dumps(postgres_detail()).encode(), "application/json")
        if self.path == "/api/ops-summary": return self.send(200, json.dumps(ops_summary()).encode(), "application/json")
        if self.path == "/api/debezium": return self.send(200, json.dumps(debezium_detail()).encode(), "application/json")
        if self.path == "/api/skupper": return self.send(200, json.dumps(skupper_detail()).encode(), "application/json")
        if self.path == "/api/trino": return self.send(200, json.dumps(trino_detail()).encode(), "application/json")
        if self.path == "/api/minio": return self.send(200, json.dumps(minio_detail()).encode(), "application/json")
        if self.path == "/api/lakekeeper": return self.send(200, json.dumps(lakekeeper_detail()).encode(), "application/json")
        if self.path == "/api/flink": return self.send(200, json.dumps(flink_detail()).encode(), "application/json")
        if self.path == "/api/apicurio": return self.send(200, json.dumps(apicurio_detail()).encode(), "application/json")
        if self.path == "/api/kafka-nodes": return self.send(200, json.dumps(kafka_nodes()).encode(), "application/json")
        if self.path == "/api/catalog": return self.send(200, json.dumps(view_catalog()).encode(), "application/json")
        if self.path.split("?")[0].rstrip("/") == "/marketplace":   # 旧 URL は /console へ転送 (#以降はブラウザが引き継ぐ)
            self.send_response(301); self.send_header("Location", "/console"); self.end_headers(); return
        if self.path.split("?")[0].rstrip("/") == "/console":
            return self.send(200, open(os.path.join(HERE, "static", "console.html"), "rb").read(), "text/html; charset=utf-8")
        if self.path == "/api/settings":
            st = load_settings(); return self.send(200, json.dumps(dict(om_url=st["om_url"], has_token=bool(st["om_token"]), links=st["links"])).encode(), "application/json")
        if self.path.startswith("/api/openmetadata"): return self.send(200, json.dumps(om_fetch()).encode(), "application/json")
        if self.path == "/healthz": return self.send(200, b"ok", "text/plain")
        p = self.path.split("?")[0].rstrip("/")
        if p in ("", "/index.html"):   # 入口は Datamesh Console
            self.send_response(302); self.send_header("Location", "/console"); self.end_headers(); return
        if p == "/vendor/chart.umd.js":   # Chart.js 4.4.1 (MIT)。外部の CDN に依存しないよう同梱する
            return self.send(200, open(os.path.join(HERE, "static", "vendor", "chart.umd.js"), "rb").read(), "application/javascript; charset=utf-8")
        if p in ("/auth.js", "/chat.js", "/access.js", "/blocked.js", "/demo.js", "/i18n.js", "/i18n-en.js"):            # Console と OpsManager で共通のチャット部品
            return self.send(200, open(os.path.join(HERE, "static", p[1:]), "rb").read(), "application/javascript; charset=utf-8")
        if p == "/settings.js":
            return self.send(200, open(os.path.join(HERE, "static", "settings.js"), "rb").read(), "application/javascript; charset=utf-8")
        if p == "/theme.css":
            return self.send(200, open(os.path.join(HERE, "static", "theme.css"), "rb").read(), "text/css; charset=utf-8")
        if p == "/hub-icon.svg":
            return self.send(200, open(os.path.join(HERE, "static", "hub-icon.svg"), "rb").read(), "image/svg+xml")
        if p == "/opsmanager":
            return self.send(200, open(os.path.join(HERE, "static", "index.html"), "rb").read(), "text/html; charset=utf-8")
        return self.send(404, b"not found", "text/plain")

# ---- ログイン必須 (LOGIN_REQUIRED) ----
# Route 経由の /api/* は、Keycloak のログインが要る。役割 admin (APPROVER_ROLES) は全機能、
# それ以外の利用者は、データプロダクト・データメッシュ・利用申請に要る API だけ。
# 通さないのは次の 3 つだけ: 画面のファイル (ログインは画面が行う)・/healthz・/api/auth-config。
# サービス間 (X-Console-Token) と、Route を通らない呼び出し (X-Forwarded-For が無い = クラスタ内の watcher / orchestrator) は、従来どおり。
def _login_required():
    v = os.environ.get("LOGIN_REQUIRED", "").lower()
    if v in ("true", "false"): return v == "true"
    return bool(os.environ.get("OIDC_ISSUER")) and os.environ.get("AUTH_ENFORCE", "false").lower() == "true"

_USER_GET = ("/api/me", "/api/catalog", "/api/status", "/api/openmetadata", "/api/access-requests")
_USER_GET_PREFIX = ("/api/asyncapi/", "/api/samples/")

def _user_may(method, path):
    p = path.split("?")[0]
    if method == "GET": return p in _USER_GET or p.startswith(_USER_GET_PREFIX)
    return method == "POST" and p == "/api/access-requests"

def _gate(h, method):
    """通してよければ True。だめなら、401/403 を返して False。"""
    path = h.path
    # Developer Hub のテンプレートが、公開 URL 経由で、トークンなしで呼ぶ窓口。提案を作るだけ (承認は管理者)。回数・大きさの制限つき
    if method == "POST" and path.split("?")[0] == "/api/topic-onboarding": return True
    if not path.startswith("/api/") or path.split("?")[0] == "/api/auth-config" or not _login_required(): return True
    import hmac
    svc = h.headers.get("X-Console-Token", "")
    if APPS_TOKEN and svc and hmac.compare_digest(svc, APPS_TOKEN): return True
    internal = not (h.headers.get("X-Forwarded-For") or h.headers.get("Forwarded"))
    if internal and os.environ.get("LOGIN_TRUST_INTERNAL", "true").lower() != "false": return True
    c = h._verified_claims()
    if c is None:
        h.send(401, json.dumps(dict(ok=False, error="ログインが必要です", login=True)).encode(), "application/json"); return False
    h.claims = c
    if _is_admin(c) or _user_may(method, path): return True
    h.send(403, json.dumps(dict(ok=False, error="この操作の権限がありません (管理者のみ)")).encode(), "application/json"); return False

def _is_admin(claims):
    need = set(x for x in os.environ.get("APPROVER_ROLES", "admin").split(",") if x)
    return (not need) or bool(need & set((claims.get("realm_access") or {}).get("roles", [])))

def _me(h):
    """ログイン中の人の名前と、管理者かどうか (画面のメニューを決める)。ログイン必須でなければ、管理者として扱う。"""
    if not _login_required(): return dict(name="", admin=True, required=False)
    c = getattr(h, "claims", None) or h._verified_claims()
    if c is None: return None
    return dict(name=c.get("preferred_username") or c.get("sub", ""), admin=_is_admin(c), required=True)

def _wrap_gate():
    for m in ("GET", "POST", "PATCH", "DELETE"):
        orig = getattr(H, "do_" + m, None)
        if orig is None: continue
        def make(orig, m):
            def f(self):
                if _gate(self, m): return orig(self)
            return f
        setattr(H, "do_" + m, make(orig, m))
_wrap_gate()

if __name__ == "__main__":
    port = int(os.environ.get("PORT", "8088"))
    print(f"Datamesh Console http://localhost:{port}/console  OpsManager http://localhost:{port}/opsmanager  (mode: {'mock' if snapshot()['mock'] else 'live'})")
    def _pipeline_loop():       # 実行中の検査 (Tekton) の結果を、提案に取り込む。実行中のものが無ければ、API を呼ばない
        import pipeline_run
        while True:
            try: pipeline_run.refresh()
            except Exception as e: print("pipeline refresh error:", e)
            time.sleep(15)
    threading.Thread(target=_pipeline_loop, daemon=True).start()
    def _demo_loop():           # デモで止めた複製を、期限で戻す
        import demo
        while True:
            try: demo.tick()
            except Exception as e: print("demo restore error:", e)
            time.sleep(2)
    threading.Thread(target=_demo_loop, daemon=True).start()
    threading.Thread(target=_snap_refresh, daemon=True).start()     # 起動時に状態を取っておき、最初の画面を待たせない
    threading.Thread(target=_fl_sampler, daemon=True).start()
    threading.Thread(target=_tr_sampler, daemon=True).start()
    ThreadingHTTPServer((os.environ.get("HOST", "127.0.0.1"), port), H).serve_forever()
