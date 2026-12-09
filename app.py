import re, html
#!/usr/bin/env python3
"""OpsManager: Dataproduct のデータの流れと基盤 OSS の状態を 1 画面に出す。
標準ライブラリのみ。環境変数で各 API の URL を渡すとライブ収集、未指定ならモック。
  FLINK_URL=http://dataproducts-flink-rest:8081   APICURIO_URL=http://droneshop-apicurioregistry-kafkasql-service:8080
  LAKEKEEPER_URL=http://dataproducts-lakekeeper:8181  TRINO_URL=http://trino:8080  MINIO_URL=http://minio:9000
  KAFKA_BOOTSTRAP=host:9092 (kafka-python が入っている場合のみ。トピックの件数/鮮度)
"""
import json, os, time, urllib.request, urllib.parse, urllib.error, concurrent.futures as cf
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
            js = [dict(jid=j["jid"], name=j["name"], state=j["state"], start=j["start-time"], tasks=j["tasks"], _u=u)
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

def c_simple(env, path):
    return lambda: _multi(env, path)

def c_kafka():
    b = os.environ.get("KAFKA_BOOTSTRAP")
    if not b: return None
    try:
        from kafka import KafkaConsumer, TopicPartition
        c = KafkaConsumer(bootstrap_servers=b, request_timeout_ms=4000, consumer_timeout_ms=3000)
        topics = {}
        for t in c.topics():
            tps = [TopicPartition(t, p) for p in (c.partitions_for_topic(t) or [])]
            end = c.end_offsets(tps); beg = c.beginning_offsets(tps)
            count = sum(end[p] - beg[p] for p in tps); last = None
            for tp in tps:                      # 最終レコードの時刻 = 鮮度
                if end[tp] > beg[tp]:
                    c.assign([tp]); c.seek(tp, end[tp] - 1)
                    for m in c.poll(timeout_ms=1500).get(tp, []): last = max(last or 0, m.timestamp)
            topics[t] = dict(count=count, last_ts=last)
        c.close()
        return dict(reachable=True, topics=topics)
    except ImportError: return dict(reachable=None, error="kafka-python 未導入", topics={})
    except Exception as e: return dict(reachable=False, error=str(e)[:120], topics={})

def collect_live():
    with cf.ThreadPoolExecutor(8) as ex:
        fs = dict(flink=ex.submit(c_flink), apicurio=ex.submit(c_apicurio), lakekeeper=ex.submit(c_lakekeeper),
                  trino=ex.submit(c_simple("TRINO_URL", "/v1/info")), minio=ex.submit(c_simple("MINIO_URL", "/minio/health/live")),
                  kafka=ex.submit(c_kafka))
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
                trino=dict(reachable=True), minio=dict(reachable=True), kafka=dict(reachable=True, topics=topics), _mock=True)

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

def evaluate(raw):
    plat = {}
    for p in DEF["platform"]:
        r = raw.get(p["id"])
        if r is None: st, d = "unknown", "URL 未設定"
        elif r.get("reachable") is False: st, d = "down", r.get("error", "接続できません")
        elif r.get("reachable") is None: st, d = "unknown", r.get("error", "")
        else:
            st, d = "ok", ""
            if p["id"] == "flink":
                run = [j for j in r["jobs"] if j["state"] == "RUNNING"]
                st = "ok" if run else "down"; d = f"RUNNING ジョブ {len(run)} / {len(r['jobs'])}"
            if p["id"] == "apicurio": d = f"スキーマ {len(r['subjects'])} 件"
            if p["id"] == "kafka": d = f"トピック {len(r['topics'])} 件"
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
        products.append(dict(p, flink=dict(state=fs, detail=fd, jid=jid), outs=outs, ins=ins, schemas=ss,
                             iceberg=[dict(name=n, state=plat["lakekeeper"]["state"]) for n in p["iceberg"]],
                             trino=[dict(name=n, state=plat["trino"]["state"]) for n in p["trino"]], state=worst))
    if raw.get("kafka"):
        for t, v in raw["kafka"].get("topics", {}).items(): _PREV[t] = (v["count"], time.time())
    saved = load_settings()["links"]
    ui = lambda k: saved.get(k) or ENV(k.upper() + "_UI_URL") or (ENV(k.upper() + "_URL") if k != "kafka" else "")
    links = {k: ui(k) for k in LINK_KEYS}
    return dict(links={k: v for k, v in links.items() if v}, generated=int(time.time() * 1000), mock=bool(raw.get("_mock")), stale_sec=STALE_SEC, platform=list(plat.values()), products=products)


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
    """データプロダクトの Kafka 出力トピックを Backstage (Developer Hub) の API(asyncapi) として返す。"""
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
            docs.append("apiVersion: backstage.io/v1alpha1\nkind: API\nmetadata:\n  name: %s\n  title: %s\n  description: %s\n  annotations:\n%s\n%s  tags:\n    - kafka\n    - kafka-topic\nspec:\n  type: asyncapi\n  lifecycle: production\n  owner: group:default/admins\n  definition: %s\n"
                        % (key, q(key), q(p.get("description") or p["title"]), "\n".join(ann), links, q(json.dumps(asyncapi_doc(p, t, tops, key), ensure_ascii=False))))
    # データプロダクト自体は Resource (type: data-product) として別メニュー「DataProduct」に出す
    for p in cat["products"]:
        docs.append("apiVersion: backstage.io/v1alpha1\nkind: Resource\nmetadata:\n  name: %s\n  title: %s\n  description: %s\n  annotations:\n    datamesh/product-id: %s\n  tags:\n    - data-product\nspec:\n  type: data-product\n  lifecycle: production\n  owner: group:default/admins\n"
                    % ("dataproduct-" + p["id"] if not p["id"].startswith("dataproduct-") else p["id"], q(p["title"]), q(p.get("description") or p["title"]), q(p["id"])))
    return "\n---\n".join(docs).encode()

# ---- OpenMetadata 連携 (設定は settings.json に 0600 で保存。トークンは画面に返さない) ----
SETTINGS_FILE = os.environ.get("SETTINGS_FILE", os.path.join(HERE, "settings.json"))
LINK_KEYS = ("flink", "kafka", "apicurio", "lakekeeper", "minio", "trino", "developerhub")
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

def om_get(path, st, timeout=8):
    req = urllib.request.Request(st["om_url"].rstrip("/") + path, headers={"Accept": "application/json"})
    if st.get("om_token"): req.add_header("Authorization", "Bearer " + st["om_token"])
    with urllib.request.urlopen(req, timeout=timeout) as r: return json.loads(r.read() or b"null")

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

def om_name(x): return x.get("displayName") or x.get("name") or ""
def catalog():
    """products.json (配線情報) に OpenMetadata のメタ情報 (名称・説明・ドメイン・オーナー・タグ) を重ねる。書き込みはしない。"""
    cat = json.loads(json.dumps(DEF)); st = load_settings()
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
        p["om"] = dict(fqn=dp.get("fullyQualifiedName") or dp.get("name"), synced=synced,
                       link=st["om_url"].rstrip("/") + "/dataProduct/" + urllib.parse.quote(dp.get("fullyQualifiedName") or dp.get("name") or "", safe=""))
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
def snapshot():
    global _cache
    if time.time() - _cache[0] < 5 and _cache[1]: return _cache[1]
    live = any(ENV(k) for k in ("FLINK_URL", "APICURIO_URL", "LAKEKEEPER_URL", "TRINO_URL")) or os.environ.get("KAFKA_BOOTSTRAP")
    data = evaluate(collect_live() if live and os.environ.get("MOCK") != "1" else collect_mock())
    _cache = (time.time(), data); return data

class H(BaseHTTPRequestHandler):
    def log_message(self, *a): pass
    def send(self, code, body, ct):
        self.send_response(code); self.send_header("Content-Type", ct); self.send_header("Cache-Control", "no-store")
        self.end_headers(); self.wfile.write(body)
    def do_POST(self):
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
        if self.path.startswith("/catalog/dataproducts.yaml"): return self.send(200, catalog_yaml(), "text/yaml; charset=utf-8")
        if self.path == "/api/catalog": return self.send(200, json.dumps(catalog()).encode(), "application/json")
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
        if p == "/settings.js":
            return self.send(200, open(os.path.join(HERE, "static", "settings.js"), "rb").read(), "application/javascript; charset=utf-8")
        if p == "/hub-icon.svg":
            return self.send(200, open(os.path.join(HERE, "static", "hub-icon.svg"), "rb").read(), "image/svg+xml")
        if p == "/opsmanager":
            return self.send(200, open(os.path.join(HERE, "static", "index.html"), "rb").read(), "text/html; charset=utf-8")
        return self.send(404, b"not found", "text/plain")

if __name__ == "__main__":
    port = int(os.environ.get("PORT", "8088"))
    print(f"Datamesh Console http://localhost:{port}/console  OpsManager http://localhost:{port}/opsmanager  (mode: {'mock' if snapshot()['mock'] else 'live'})")
    ThreadingHTTPServer((os.environ.get("HOST", "127.0.0.1"), port), H).serve_forever()
