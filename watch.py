"""A/B/C サイトの変化を検知して「提案 (アラート)」にし、人が承認したものだけを Console に反映する。

- 検知元
    * k8s (Route / Deployment): AI Agent 基盤の watcher (CronJob) が POST /api/watch/k8s で送ってくる
    * kafka (トピック) / registry (Apicurio のスキーマ): Console 自身が定期的に取得する
- 初回は基準 (baseline) として記録するだけで、提案は作らない。2 回目以降の差分を提案にする。
- 提案の承認 (approve) で実行するのは Console のマップ操作 (アプリの追加・削除) のみ。
  OpenMetadata / Developer Hub への反映は、提案に付けたチャット用の依頼文 (suggest_prompt) で、
  チャットボット (承認制) に頼む。
"""
import hashlib, json, os, re, threading, time, urllib.request

WATCH_FILE = os.environ.get("WATCH_FILE", "/data/watch.json")
_LOCK = threading.RLock()
_UI_RE = re.compile(r"(-ui|-web|-app|-portal)$")
_INFRA_RE = re.compile(r"(apicurio|kafka|flink|trino|minio|lakekeeper|openmetadata|console|test-report|grafana|prometheus|alertmanager|keycloak|pgadmin|postgres|skupper|bootstrap|broker|metrics)", re.I)
# リリース前の確認用 (ArgoCD のゲートで、candidate をテストする) の Route。本番のアプリではないので、新しいアプリとして検知しない
_CANDIDATE_RE = re.compile(r"-candidate$", re.I)
_HIDE_TOPIC = re.compile(r"^(__|_|mm2-|connect-|.*\.internal$|.*-changelog$|.*-repartition$|heartbeats$|.*\.checkpoints\.internal$)")


def _now():
    return int(time.time() * 1000)


def _load():
    try:
        return json.load(open(WATCH_FILE))
    except Exception:
        return dict(snapshot={}, proposals=[], updated=0)


def _save(st):
    os.makedirs(os.path.dirname(WATCH_FILE) or ".", exist_ok=True)
    tmp = WATCH_FILE + ".tmp"
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as f:
        json.dump(st, f, ensure_ascii=False, indent=1)
    os.replace(tmp, WATCH_FILE)


def _pid(kind, site, key):
    return hashlib.sha1(("%s|%s|%s" % (kind, site, key)).encode()).hexdigest()[:12]


def _title(name):
    return " ".join(w.capitalize() for w in re.split(r"[-_]", name)) or name


def _add(st, kind, site, key, title, detail, action=None, targets=("datamesh-console",), prompt="", needs_llm=False):
    """同じ (kind, site, key) の提案が既にあれば作り直さない (却下済みも再提案しない)。"""
    pid = _pid(kind, site, key)
    ex = next((p for p in st["proposals"] if p["id"] == pid), None)
    if ex:
        if ex["status"] == "resolved":      # 解消した問題が再発した
            ex.update(status="open", created=_now(), detail=detail)
        return ex
    p = dict(id=pid, kind=kind, site=site, key=key, title=title, detail=detail, status="open", created=_now(),
             action=action or dict(type="ack"), targets=list(targets), suggest_prompt=prompt, needs_llm=needs_llm)
    st["proposals"].append(p)
    return p


def _resolve(st, kind, site, key):
    pid = _pid(kind, site, key)
    for p in st["proposals"]:
        if p["id"] == pid and p["status"] == "open":
            p["status"] = "resolved"
            p["resolved"] = _now()


def _rearm(st, kind, site, key):
    """トピックの追加/削除は繰り返し起こりうる(削除→再作成など)。処理済み(承認/却下)の同じ提案があれば、
    再発として新しい提案にできるよう解消済みに戻す。open のものはそのまま。"""
    pid = _pid(kind, site, key)
    for p in st["proposals"]:
        if p["id"] == pid and p["status"] in ("approved", "rejected"):
            p["status"] = "resolved"
            p["resolved"] = _now()


def known_app_hosts(apps):
    return {re.sub(r"^https?://", "", (a.get("url") or "")).split("/")[0] for a in apps if a.get("url")}


# ---------------- 差分 ----------------
def diff_k8s(st, site, new, apps):
    old = st["snapshot"].setdefault("k8s", {}).get(site)
    st["snapshot"]["k8s"][site] = new
    app_ids = {a["id"] for a in apps}
    for p in st["proposals"]:                    # 宣言 (products.json) などで、もうマップに載っているアプリの「新しいアプリ」は、未処理のまま残さない
        if p["kind"] == "app_candidate" and p["status"] == "open" and p["key"] in app_ids:
            p.update(status="resolved", resolved=_now())
    if old is None:
        return                                   # baseline
    hosts = known_app_hosts(apps)
    old_routes = {r["name"] for r in old.get("routes", [])}
    for r in new.get("routes", []):
        n = r["name"]
        # 画面 (-ui 等) だけでなく、Route を持つバックエンドのサービス (例: reward) も新アプリの候補にする。
        # 基盤コンポーネントは _INFRA_RE で、確認用の *-candidate は _CANDIDATE_RE で除外する。承認するまでマップには載らない。
        if n in old_routes or n in app_ids or r.get("host") in hosts or _INFRA_RE.search(n) or _CANDIDATE_RE.search(n):
            continue
        url = "https://%s/" % r["host"] if r.get("host") else ""
        _add(st, "app_candidate", site, n, "新しいアプリを検知: %s (%sサイト)" % (n, site),
             "Route %s (%s) が追加されました。データメッシュのマップに載せますか? 使うデータプロダクト (consumes) は承認後に Console の画面で、またはチャットボットで設定できます。" % (n, r.get("host", "")),
             action=dict(type="register_app", app=dict(id=n, name=_title(n), type="consumer", domain="homeoffice", consumes=[], produces=[], feeds=[], url=url)),
             targets=("datamesh-console",), needs_llm=True,
             prompt="%sサイトに新しいアプリ %s (%s) が追加されました。マップに追加してください。" % (site, n, url))
    new_names = {x["name"] for x in new.get("routes", [])}
    for r in old.get("routes", []):
        if r["name"] not in new_names and r["name"] in app_ids:
            _add(st, "app_gone", site, r["name"], "アプリの Route が消えました: %s (%sサイト)" % (r["name"], site),
                 "マップに載っているアプリ %s の Route が %sサイトから無くなりました。マップから外しますか?" % (r["name"], site),
                 action=dict(type="remove_app", id=r["name"]))
        elif r["name"] not in new_names and new_names:
            # マップに載せていないアプリの Route が消えた (削除して、作り直す途中)。同じ名前で、また作られたときに、
            # 新しいアプリとして提案し直せるよう、処理済み (承認/却下) の提案を解消済みに戻す。
            # new_names が空のときは、取得の失敗かもしれないので、何もしない (全ての却下を、誤って戻さないため)。
            _rearm(st, "app_candidate", site, r["name"])
    # Deployment の健全性
    for d in new.get("deployments", []):
        key = d["name"]
        if d.get("desired", 0) > 0 and d.get("ready", 0) < d.get("desired", 0):
            _add(st, "deployment_unhealthy", site, key, "Pod が揃っていません: %s (%sサイト)" % (key, site),
                 "%s: Ready %s / %s。原因は『Platform Ops』のログ確認で調べてください。" % (key, d.get("ready", 0), d.get("desired")))
        else:
            _resolve(st, "deployment_unhealthy", site, key)


def diff_topics(st, site, topics):
    topics = sorted(t for t in topics if not _HIDE_TOPIC.match(t))
    old = st["snapshot"].setdefault("kafka", {}).get(site)
    st["snapshot"]["kafka"][site] = topics
    if old is None:
        return
    for t in sorted(set(topics) - set(old)):
        _rearm(st, "topic_added", site, t)
        _resolve(st, "topic_removed", site, t)    # 戻ってきたので、削除の提案は不要
        _add(st, "topic_added", site, t, "新しい Kafka トピック: %s (%sサイト)" % (t, site),
             "%sサイトにトピック %s が追加されました。OpenMetadata / Developer Hub に反映するには、チャットボットで登録してください。" % (site, t),
             targets=("openmetadata", "developerhub"), prompt="%sサイトの Kafka トピック %s を OpenMetadata に登録してください。" % (site, t))
    for t in sorted(set(old) - set(topics)):
        _rearm(st, "topic_removed", site, t)
        _resolve(st, "topic_added", site, t)
        _add(st, "topic_removed", site, t, "Kafka トピックが消えました: %s (%sサイト)" % (t, site),
             "%sサイトからトピック %s が無くなりました。OpenMetadata / Developer Hub の登録を整理してください。" % (site, t),
             targets=("openmetadata", "developerhub"), prompt="%sサイトの Kafka トピック %s は削除されました。OpenMetadata の登録を確認してください。" % (site, t))


def diff_registry(st, site, arts):
    """arts: {artifactId: modifiedOn}"""
    old = st["snapshot"].setdefault("registry", {}).get(site)
    st["snapshot"]["registry"][site] = arts
    if old is None:
        return
    for a, v in sorted(arts.items()):
        if a not in old:
            _add(st, "schema_added", site, a + "@" + str(v), "新しいスキーマ: %s (%sサイト)" % (a, site),
                 "Apicurio (%sサイト) にスキーマ %s が登録されました。" % (site, a), targets=("openmetadata", "developerhub"),
                 prompt="%sサイトの Apicurio に新しいスキーマ %s が登録されました。OpenMetadata に反映してください。" % (site, a))
        elif old[a] != v:
            _add(st, "schema_changed", site, a + "@" + str(v), "スキーマが更新されました: %s (%sサイト)" % (a, site),
                 "スキーマ %s の新しいバージョンが %sサイトに登録されました。互換性と OpenMetadata の定義を確認してください。" % (a, site),
                 targets=("openmetadata",), prompt="%sサイトのスキーマ %s が更新されました。OpenMetadata の定義を更新してください。" % (site, a))


_STREAM_LBL = {"k8s": "Route・Deployment", "registry": "スキーマ", "topics": "Kafka トピック", "trino_token": "OpenMetadata の Trino 接続のトークン更新"}
# 止まりとみなす秒数 (既定は SENSE_STALE_SEC)。トークンは 6 時間ごとに更新し、10 時間で切れるので、8 時間で気づく。
_STREAM_LIMIT = {"trino_token": ("TRINO_TOKEN_STALE_SEC", 8 * 3600)}
_STREAM_JOB = {"trino_token": ("trino-token-refresh", "OpenMetadata が Trino に接続できなくなります (取り込み・テストが失敗)")}
HEARTBEAT_STREAMS = ("trino_token",)       # 成功したら知らせてくる Job (巡回の本体 sense とは別)


def ingest_heartbeat(site, stream):
    """Job が成功したことを受け取り、最後に受け取った時刻を記録する。失敗は知らせてこない (時間が経つと検知される)。"""
    if site not in ("A", "B", "C"): raise ValueError("site は A / B / C です")
    if stream not in HEARTBEAT_STREAMS: raise ValueError("stream が不明です")
    with _LOCK:
        st = _load()
        _touch(st, site, stream)
        _save(st)


def _touch(st, site, stream):
    """watcher (sense) から、このサイトのこの種類の情報を受け取った時刻を記録する (止まりを見つけるため)。"""
    st.setdefault("sense", {}).setdefault(site, {})[stream] = _now()


def sense_status(now=None):
    """{サイト: {種類: 最後に受け取ってからの秒}}。一度も受け取っていないものは含めない。"""
    now = now or _now()
    with _LOCK:
        return {s: {k: max(0, int((now - t) / 1000)) for k, t in v.items()} for s, v in _load().get("sense", {}).items()}


def _limit(stream, stale_sec):
    if stale_sec is not None: return int(stale_sec)
    env, default = _STREAM_LIMIT.get(stream, ("SENSE_STALE_SEC", 300))
    return int(os.environ.get(env, default))


def _stale_detail(stream, age):
    job, impact = _STREAM_JOB.get(stream, ("datamesh-watcher-sense", "この間、%sの変化は検知されません" % _STREAM_LBL.get(stream, stream)))
    who = "watcher (sense)" if stream not in _STREAM_JOB else "Job %s" % job
    return "%s から %s秒 (%s分) 受け取っていません。CronJob %s の状態を確認してください。この間、%s。" % (who, age, age // 60, job, impact)


def check_sense(now=None, stale_sec=None):
    """最後に受け取ってから、種類ごとの秒数 (既定 300 秒。トークン更新は 8 時間) を超えたものは「巡回の停止」の提案にし、また届いたら解消する。
    一度も受け取っていない種類は見ない (入れていないサイトや、新規の導入を、誤って警告しないため)。"""
    now = now or _now()
    with _LOCK:
        st = _load()
        changed = False
        for site, streams in st.get("sense", {}).items():
            for stream, t in streams.items():
                age = int((now - t) / 1000)
                if age > _limit(stream, stale_sec):
                    n = len(st["proposals"])
                    p = _add(st, "watcher_stale", site, stream, "巡回が止まっています: %sサイトの %s" % (site, _STREAM_LBL.get(stream, stream)),
                             _stale_detail(stream, age), targets=("datamesh-console",))
                    changed = changed or len(st["proposals"]) != n
                    if p["status"] == "open": p["detail"] = _stale_detail(stream, age); changed = True
                else:
                    pid = _pid("watcher_stale", site, stream)
                    if any(p["id"] == pid and p["status"] == "open" for p in st["proposals"]):
                        _resolve(st, "watcher_stale", site, stream); changed = True
        if changed:
            _save(st)


# ---- OpenMetadata の取り込み・テストのパイプラインが動いていないことの検知 ----
# 設定の誤りなどで Job が起動直後に落ちると、OpenMetadata に実行の記録が残らず、画面に失敗として出ない
# (2026-12-11 に作られた TestSuite 3 本が 11 日間、一度も動かなかった)。記録が無いこと自体を検知する。
_PIPE_CHECKED = [0]


def _latest_status(p):
    ps = p.get("pipelineStatuses") or {}
    if isinstance(ps, list):
        ps = max(ps, key=lambda x: x.get("startDate") or x.get("timestamp") or 0, default={})
    return ps or {}


def pipeline_problems(pipelines, now=None, grace_sec=None):
    """{fqn: (種類, タイトル, 詳細)}。有効かつデプロイ済みで、(a) 実行の記録が一度も無く、更新から grace_sec (既定 6 時間) 経ったもの、
    (b) 直近の実行が失敗しているもの。無効なもの、デプロイされていないもの、作ったばかりのものは見ない。"""
    now = now or _now()
    grace = int(grace_sec if grace_sec is not None else os.environ.get("PIPELINE_GRACE_SEC", 6 * 3600)) * 1000
    out = {}
    for p in pipelines or []:
        if not p.get("enabled", True) or not p.get("deployed"): continue
        fqn = _s(p.get("fullyQualifiedName") or p.get("name"), 200)
        if not fqn: continue
        ps = _latest_status(p)
        state = ps.get("pipelineState")
        typ = _s(p.get("pipelineType"), 30)
        if not state:
            if now - (p.get("updatedAt") or now) < grace: continue
            out[fqn] = ("never_ran", "取り込み・テストが一度も動いていません: %s" % fqn,
                        "OpenMetadata のパイプライン %s (%s) は、有効でデプロイ済みですが、実行の記録がありません。起動の時点で失敗している可能性があります "
                        "(設定の誤り、接続情報、イメージの取得など)。画面には失敗として出ないので、Kubernetes の Job と Pod のログ (namespace openmetadata) を確認してください。" % (fqn, typ))
        elif state == "failed":
            out[fqn] = ("failed", "取り込み・テストが失敗しています: %s" % fqn,
                        "OpenMetadata のパイプライン %s (%s) の直近の実行が失敗しています。OpenMetadata の画面で、そのパイプラインのログを確認してください。" % (fqn, typ))
    return out


def check_pipelines(fetch, now=None, min_interval=None):
    """fetch() が返す OpenMetadata のパイプライン一覧から、問題のあるものを「取り込みの異常」の提案にし、直ったら解消する。
    読めなかったとき、一覧が空のときは、何も変えない (全部が直ったと誤って判断しないため)。5 分に 1 回までしか読まない。"""
    now = now or _now()
    gap = int(min_interval if min_interval is not None else os.environ.get("PIPELINE_CHECK_SEC", "300")) * 1000
    with _LOCK:
        if now - _PIPE_CHECKED[0] < gap: return False
        _PIPE_CHECKED[0] = now
    pipes = fetch()
    if not pipes: return False
    problems = pipeline_problems(pipes, now)
    with _LOCK:
        st = _load()
        changed = False
        for fqn, (kind, title, detail) in problems.items():
            pid = _pid("pipeline_stuck", "OM", fqn)
            before = next((q["status"] for q in st["proposals"] if q["id"] == pid), None)
            p = _add(st, "pipeline_stuck", "OM", fqn, title, detail, targets=("openmetadata",))
            changed = changed or before != p["status"]          # 新しく作った / 解消済みが再発して開き直した
            if p["status"] == "open" and p["detail"] != detail: p["detail"] = detail; p["title"] = title; changed = True
        for p in st["proposals"]:
            if p["kind"] == "pipeline_stuck" and p["status"] == "open" and p["key"] not in problems:
                _resolve(st, "pipeline_stuck", p["site"], p["key"]); changed = True
        if changed: _save(st)
    return True


def ingest_topics(site, topics):
    """watcher (sense) が読んだ Kafka のトピック名の一覧を受け、差分から提案を作る 。
    空の一覧は受けない (全部のトピックが消えたと誤検知するため)。"""
    if site not in ("A", "B", "C"): raise ValueError("site は A / B / C です")
    if not isinstance(topics, list) or not topics or len(topics) > 5000: raise ValueError("topics は 1〜5000 件の配列です")
    clean = sorted({_s(t, 200) for t in topics if isinstance(t, str) and t})
    with _LOCK:
        st = _load()
        _touch(st, site, "topics")
        diff_topics(st, site, clean)
        st["updated"] = _now()
        _save(st)
    return len(clean)


def ingest_registry(site, arts, registry_of):
    """watcher (sense) が読んだ Apicurio のスキーマ一覧 ({artifactId: modifiedOn}) を受け、差分から提案を作る。
    巡回は watcher (sense) だけが行う。同じ変更を何度送られても、提案は 1 件にまとまる (diff_registry が差分だけを見る)。"""
    if site not in ("A", "B", "C"): raise ValueError("site は A / B / C です")
    if not isinstance(arts, dict) or len(arts) > 5000: raise ValueError("artifacts は 5000 件までのオブジェクトです")
    clean = {_s(k, 200): _s(v, 80) for k, v in arts.items() if isinstance(k, str) and isinstance(v, (str, int, float, type(None)))}
    with _LOCK:
        st = _load()
        _touch(st, site, "registry")
        diff_registry(st, site, clean)
        st["updated"] = _now()
        _save(st)
    enrich_schema_changes(registry_of)
    return len(clean)


# ---------------- 公開 API ----------------
def ingest_k8s(site, data, apps):
    display_only = "routes" not in data and "deployments" not in data      # 表示用データだけの送信 (enrich)。k8s の差分は取らず、k8s を受け取った時刻も更新しない
    with _LOCK:
        st = _load()
        if not display_only: _touch(st, site, "k8s")
        new = dict(routes=[dict(name=str(r.get("name")), host=str(r.get("host", "")), svc=str(r.get("to_service", ""))) for r in data.get("routes", [])][:500],
                   deployments=[dict(name=str(d.get("name")), ready=int(d.get("ready") or 0), desired=int(d.get("desired") or 0)) for d in data.get("deployments", [])][:500])
        if not display_only: diff_k8s(st, site, new, apps)
        if isinstance(data.get("connectors"), list):    # Debezium など (表示用。提案は作らない)
            st.setdefault("connectors", {})[site] = dict(at=_now(), items=[
                {k: c.get(k) for k in ("name", "cluster", "class", "state", "ready", "tasks", "version", "type", "tasksMax", "topics", "worker", "config", "pod")} for c in data["connectors"][:100]])
        if isinstance(data.get("postgres"), list):    # PostgreSQL (PGO) の状態 (表示用。提案は作らない)
            st.setdefault("postgres", {})[site] = dict(at=_now(), items=data["postgres"][:20])
        if isinstance(data.get("lakekeeper"), list):    # Lakekeeper の Pod・CPU/メモリ・PVC (表示用。提案は作らない)
            st.setdefault("lakekeeper", {})[site] = dict(at=_now(), items=data["lakekeeper"][:10])
        st["updated"] = _now()
        _save(st)
        return len([p for p in st["proposals"] if p["status"] == "open"])


def postgres():
    """ingest_k8s が最後に受け取った PostgresCluster の状態 (サイト別)。"""
    return _load().get("postgres", {})


def lakekeeper():
    """ingest_k8s が最後に受け取った Lakekeeper のリソース情報 (サイト別)。"""
    return _load().get("lakekeeper", {})


def connectors():
    """ingest_k8s が最後に受け取った KafkaConnector の状態 (サイト別)。"""
    return _load().get("connectors", {})


def enrich_schema_changes(registry_of):
    """スキーマが更新された提案に、直近 2 バージョンの互換性チェックを付ける (承認する人の材料。判定できないときは、そう書く)。"""
    import schema_compat
    with _LOCK:
        todo = [(p["id"], p["site"], p["key"].split("@")[0]) for p in _load()["proposals"]
                if p.get("kind") == "schema_changed" and p["status"] == "open" and "review" not in p]
    for pid, site, artifact in todo[:10]:
        reg = registry_of(site)
        if not reg:
            continue
        res = schema_compat.summarize(schema_compat.fetch(reg, artifact))     # 取得中はロックを持たない
        with _LOCK:
            st = _load()
            p = next((x for x in st["proposals"] if x["id"] == pid), None)
            if p and "review" not in p:
                p["review"] = dict(schema=res)
                _save(st)


def list_proposals(status=None, needs_llm=False):
    with _LOCK:
        ps = [p for p in _load()["proposals"] if p.get("kind") != "gpu_stall"]     # 以前に作られた GPU 起動の提案も、承認には出さない
    if status:
        ps = [p for p in ps if p["status"] == status]
    if needs_llm:
        ps = [p for p in ps if p.get("needs_llm") and p["status"] == "open"]
    return sorted(ps, key=lambda p: -p["created"])


def set_status(pid, status, note="", decision=None):
    with _LOCK:
        st = _load()
        p = next((x for x in st["proposals"] if x["id"] == pid), None)
        if not p:
            return None
        p.update(status=status, decided=_now(), note=note)
        if decision is not None:
            p["decision"] = decision
        _save(st)
        return p


# ---------------- 承認の記録 (判断基準の標準化・一致率の計測用) ----------------
CHECKLIST_VERSION = "v0"
CHECKLIST_IDS = ("technical", "semantic", "safety", "impact", "evidence")    # 画面の REVIEW_ITEMS と同じ順序


def checklist_plan(ctype, bcount, changelog, watched):
    """変更の影響がある確認項目だけを必須にする。戻り値: (必須の id 一覧, {対象外の id: 理由})。
    API・スキーマの差分が無く設定ファイルだけの変更なら、技術・意味の確認は対象外にする。"""
    api = bool(bcount) or bool(changelog) or ctype in ("breaking", "initial")
    sql = any(re.search(r"\.sql$|db/|schema/|migration", f) for f in watched)
    skipped = {}
    if not (api or sql):
        skipped["technical"] = "API・スキーマの差分なし (設定ファイル等の変更のみ)"
        skipped["semantic"] = "項目の定義・用語に影響する差分なし"
    if not (api or sql or watched):
        skipped["safety"] = "利用者・権限・公開範囲に影響する変更なし"
        skipped["impact"] = "下流の連携に影響する変更なし"
    return [k for k in CHECKLIST_IDS if k not in skipped], skipped


def required_checks(p):
    """承認に必要な確認項目。記録が無い古い提案は全項目 (対象外は検知時に決めたものだけ)。"""
    req = (p.get("review") or {}).get("checklist_required")
    ok = [k for k in req if k in CHECKLIST_IDS] if isinstance(req, list) else []
    return ok or list(CHECKLIST_IDS)


def needs_checklist(p):
    """API 変更の提案は、承認時にチェックリスト全項目の確認が必要 (検知失敗は対象外)。"""
    return p.get("kind") == "api_change" and (p.get("event") or {}).get("changeType") != "detect-failed"


_CHG = ("added", "removed", "type-changed", "renamed", "other")


def clean_analysis(a):
    """LLM または人が書いた解析 (semantic_changes) を検証して整える。仕様書由来の文字列が入りうるので、型・長さ・語彙を絞る。"""
    a = a if isinstance(a, dict) else {}
    items = []
    for i in (a.get("semantic_changes") if isinstance(a.get("semantic_changes"), list) else [])[:30]:
        if not isinstance(i, dict):
            continue
        field = _s(i.get("field"), 120).strip()
        if not field:
            continue
        chg = _s(i.get("change"), 20)
        items.append(dict(field=field, change=chg if chg in _CHG else "other", definition=_s(i.get("definition"), 300).strip(), term=_s(i.get("term"), 120).strip()))
    return dict(summary=_s(a.get("summary"), 300).strip(), semantic_changes=items, risk_notes=_s(a.get("risk_notes"), 300).strip(), note=_s(a.get("note"), 400).strip())


def _sig(a):
    return {(i["field"], i["change"], i["definition"], i["term"]) for i in a["semantic_changes"]}


def compare_analysis(llm, final):
    """LLM の提案と、人が承認した内容の比較。unchanged = 修正なしで承認、edited = 人が直した。"""
    l, f = _sig(llm), _sig(final)
    if l == f and llm["summary"] == final["summary"]:
        return dict(outcome="unchanged", edits=0, added=0, removed=0)
    return dict(outcome="edited", edits=max(len(l - f), len(f - l)), added=len(f - l), removed=len(l - f))


def make_decision(p, outcome, checks, reason, who, final=None):
    """承認/却下の記録を作る。承認で必要なチェックが揃っていなければ ValueError。"""
    checks = checks if isinstance(checks, dict) else {}
    if outcome == "approved" and needs_checklist(p):
        missing = [k for k in required_checks(p) if checks.get(k) is not True]
        if missing:
            raise ValueError("チェックリストが未確認です: %s" % ", ".join(missing))
    llm = None
    if p.get("llm"):                                   # LLM の提案があるときは、人の最終内容との差分を記録する (一致率の元データ)
        if outcome == "approved":
            fin = clean_analysis(final) if isinstance(final, dict) else p["llm"]
            llm = dict(compare_analysis(p["llm"], fin), final=fin)
        else:
            llm = dict(outcome="rejected", edits=0, added=0, removed=0)
    return dict(outcome=outcome, llm=llm, checklist_version=CHECKLIST_VERSION,
                checks={k: checks.get(k) is True for k in CHECKLIST_IDS} if needs_checklist(p) else {},
                reason=_s(reason, 300), by=_s(who, 120), at=_now(), seconds=max(0, (_now() - p.get("created", _now())) // 1000),
                risk=(p.get("review") or {}).get("risk", ""), kind=p.get("kind", ""))


def applied_summary(kind, res):
    """承認で反映した内容を、記録 (decision.applied) に残す短い形にする。何も反映しない承認 (記録のみ) は None。"""
    res = res if isinstance(res, dict) else {}
    if kind == "om_relation":
        return dict(type=kind, target="OpenMetadata", text="%s —%s→ %s" % (res.get("from_term", "?"), res.get("relation", "?"), res.get("to_term", "?")))
    if kind == "register_app":
        return dict(type=kind, target="Console", text="アプリ %s を登録 (ドメイン %s、読むトピック %d 件)" % (res.get("app", "?"), res.get("domain") or "-", len(res.get("consumes") or [])))
    if kind == "remove_app":
        return dict(type=kind, target="Console", text="アプリ %s を削除" % res.get("app", "?"))
    if kind == "access_decide":
        return dict(type=kind, target="Console", text="利用者 %s を、データメッシュの地図に載せた (データプロダクト %s)" % (res.get("applicant", "?"), res.get("product", "?")))
    if kind in ("topic_added", "topic_removed") or res.get("openmetadata") is not None or res.get("console") is not None:
        return dict(type=kind, target="OpenMetadata / Console / Developer Hub", text=json.dumps({k: res.get(k) for k in ("openmetadata", "console", "developerhub") if k in res}, ensure_ascii=False)[:400])
    return None


def metric_key(p):
    """承認の指標の集計の単位。用語の関係は、関係の種類ごとに分ける。規則で決まる calculatedFrom と、説明文からの推測 (partOf / relatedTo) は、
    性質が違う (承認率を混ぜると、推測まで自動にしてよいように見える)。"""
    if p.get("kind") == "glossary_relation":
        rel = (p.get("action") or {}).get("relation")
        if rel: return "glossary_relation:%s" % rel
    return p["kind"]


def metrics():
    """承認の指標: 種類 (kind) ごとの承認率・却下率と、承認までの時間。自動承認へ広げる根拠にする。"""
    with _LOCK:
        ps = _load()["proposals"]
    out = {}
    for p in ps:
        m = out.setdefault(metric_key(p), dict(total=0, open=0, approved=0, rejected=0, resolved=0, auto=0, _secs=[]))
        m["total"] += 1
        m[p["status"]] = m.get(p["status"], 0) + 1
        d = p.get("decision")
        if p["status"] == "approved" and d and d.get("auto"): m["auto"] += 1       # 自動承認 (autoapprove.py) の数
        if d and d.get("seconds") is not None:
            m["_secs"].append(d["seconds"])
        if d and d.get("llm"):
            m["llm_decided"] = m.get("llm_decided", 0) + 1
            m["llm_unchanged"] = m.get("llm_unchanged", 0) + (d["llm"].get("outcome") == "unchanged")
    for m in out.values():
        s = sorted(m.pop("_secs"))
        decided = m["approved"] + m["rejected"]
        m["match_rate"] = round(m["llm_unchanged"] / m["llm_decided"], 3) if m.get("llm_decided") else None   # LLM の提案が修正なしで承認された割合
        m["approve_rate"] = round(m["approved"] / decided, 3) if decided else None
        m["median_decision_seconds"] = s[len(s) // 2] if s else None
    return out


def get(pid):
    with _LOCK:
        return next((x for x in _load()["proposals"] if x["id"] == pid), None)


def suggest(pid, consumes, note):
    """LLM が決めた consumes の候補を提案に書き込む (承認前に人が確認できる)。"""
    with _LOCK:
        st = _load()
        p = next((x for x in st["proposals"] if x["id"] == pid), None)
        if not p or p["action"].get("type") != "register_app":
            return None
        p["action"]["app"]["consumes"] = list(consumes)
        p["llm_note"] = note[:400]
        p["needs_llm"] = False
        _save(st)
        return p


def site_topics():
    """watcher (sense) が集めた、サイトごとの Kafka トピック名 ({"A": [...], ...})。"""
    with _LOCK:
        return dict(_load()["snapshot"].get("kafka", {}))


def add_analysis(url, app, facts, cinfo, conn=None):
    """Git の URL を解析した結果を、承認待ちの提案にする。conn は接続の検査の結果 (connection_check.check)。"""
    with _LOCK:
        st = _load()
        p = _add(st, "app_analysis", "-", url, "Quarkus アプリを解析しました: %s" % app["name"],
                 "%s を解析しました。内容を確認し、承認するとマップに追加します。OpenMetadata / Developer Hub への反映は、下の依頼文と catalog-info.yaml を使います。" % url
                 + ("".join("\n【接続の検査】%s" % c["text"] for c in conn) if conn else ""),
                 action=dict(type="register_app", app=app), targets=("datamesh-console", "openmetadata", "developerhub"), needs_llm=True,
                 prompt="次の Quarkus アプリを OpenMetadata に登録してください。アプリ: %s / ソース: %s / 使うトピック: %s / 出すトピック: %s" % (
                     app["id"], url, ", ".join(x["topic"] for x in facts["kafka"]["consumes"]) or "なし", ", ".join(x["topic"] for x in facts["kafka"]["produces"]) or "なし"))
        p["facts"] = facts
        p["connection"] = conn or []
        p["catalog_info"] = cinfo
        p["needs_llm"] = p.get("llm_note") is None
        p["status"] = "open"
        _save(st)
        return p


def enrich(pid, description, domain, team, lineage, note, cinfo):
    """LLM が作った説明・ドメイン・オーナー候補・リネージ候補を、承認前の提案に書き込む (人が確認できる)。"""
    with _LOCK:
        st = _load()
        p = next((x for x in st["proposals"] if x["id"] == pid), None)
        if not p or p["kind"] != "app_analysis":
            return None
        app = p["action"]["app"]
        if description:
            app["description"] = description[:300]
        if domain:
            app["domain"] = domain
        if team:
            app["team"] = team[:60]
        p["lineage"] = lineage[:20]
        p["llm_note"] = note[:400] or "AI の補助を実行しました"
        p["catalog_info"] = cinfo
        p["needs_llm"] = False
        _save(st)
        return p


# ---------------- CI (Tekton api-change-detection) からの API 変更イベント ----------------
_APP_RE = re.compile(r"^[a-z0-9][a-z0-9._-]{0,62}$")
_CODE_RE = re.compile(r"^[A-Za-z0-9._-]{1,80}$")
_CHANGE_TYPES = ("initial", "breaking", "compatible", "detect-failed")
_CHANGE_LABEL = dict(initial="初回登録", breaking="非互換変更", compatible="互換変更", **{"detect-failed": "検知失敗"})


def _s(v, n):
    return str(v if v is not None else "")[:n]


_SHA_RE = re.compile(r"^[0-9a-f]{7,40}$")


def _commits(v, n=30):
    """コミット履歴 (sha と件名)。sha は 16 進のみ、件名は表示専用でチャットへの依頼文には入れない。"""
    out = []
    for c in (v if isinstance(v, list) else [])[:n]:
        if isinstance(c, dict) and _SHA_RE.match(_s(c.get("sha"), 40)):
            d = dict(sha=_s(c.get("sha"), 40), subject=_s(c.get("subject"), 120))
            if c.get("body"):
                d["body"] = _s(c.get("body"), 600)       # コミット本文 (変更の理由。表示と AI の再解析用)
            out.append(d)
    return out


def _items(v, n):
    """oasdiff の変更一覧を表示用に絞る (id は英数字記号のみ。説明文は表示専用で、チャットへの依頼文には入れない)。"""
    out = []
    for i in (v if isinstance(v, list) else [])[:n]:
        if isinstance(i, dict):
            out.append(dict(id=_s(i.get("id"), 80) if _CODE_RE.match(_s(i.get("id"), 80)) else "",
                            text=_s(i.get("text"), 300), level=i.get("level") if isinstance(i.get("level"), int) else None,
                            operation=_s(i.get("operation"), 12), path=_s(i.get("path"), 200)))
    return out


def ingest_api_change(ev):
    """Tekton (api-change-notify) が送る API 変更イベントを、承認待ちの提案にする。

    変更なし (none) は作らない。同じ (アプリ, コミット) は 1 件にまとめる。
    ここでは提案を作るだけ。OpenMetadata / Developer Hub への反映は、承認後にチャットボット (承認制) で行う。
    """
    if not isinstance(ev, dict):
        raise ValueError("JSON オブジェクトで送ってください")
    ctype = _s(ev.get("changeType"), 20)
    if ctype == "none":
        return None
    if ctype not in _CHANGE_TYPES:
        raise ValueError("changeType が不正です: %s" % ctype)
    app = _s(ev.get("app"), 63)
    if not _APP_RE.match(app):
        raise ValueError("app が不正です (英小文字・数字・. _ - のみ)")
    head = _s(ev.get("headRevision"), 64)
    rev = head[:12] if re.match(r"^[0-9a-fA-F]{7,64}$", head) else _s(ev.get("pipelineRun"), 63) or "unknown"
    breaking = _items(ev.get("breaking"), 50)
    bcount = ev.get("breakingCount") if isinstance(ev.get("breakingCount"), int) else len(breaking)
    watched = [_s(f, 200) for f in (ev.get("watchedFiles") or [])[:30]] if isinstance(ev.get("watchedFiles"), list) else []
    pstatus = _s(ev.get("pipelineStatus"), 20)
    label = _CHANGE_LABEL[ctype]
    codes = sorted({b["id"] for b in breaking if b["id"]})[:10]

    if ctype == "detect-failed":
        detail = "%s の変更検知 (CI) が失敗しました。PipelineRun %s を確認してください。API の変更を見落としている可能性があります。" % (app, _s(ev.get("pipelineRun"), 63) or "-")
    else:
        detail = "%s の %s を検知しました (非互換 %d 件 / 監視対象の変更 %d 件)。差分と影響範囲を確認し、承認すると OpenMetadata への反映をチャットボットに依頼できます。" % (app, label, bcount, len(watched))
    prompt = "アプリ %s の API が変更されました (種別: %s%s)。変更内容を確認して OpenMetadata の定義を更新してください。コミット: %s" % (
        app, ctype, (" / 非互換: " + ", ".join(codes)) if codes else "", rev)

    with _LOCK:
        st = _load()
        p = _add(st, "api_change", "-", "%s@%s" % (app, rev), "API の%s: %s" % (label, app), detail,
                 targets=("openmetadata", "developerhub"), prompt=prompt, needs_llm=(ctype != "detect-failed"))
        if p["status"] == "open" and "event" not in p:   # 処理済み (承認/却下) や再送 (同じコミット) は上書きしない
            p["event"] = dict(app=app, changeType=ctype, specPath=_s(ev.get("specPath"), 200), graphqlPath=_s(ev.get("graphqlPath"), 200), baseRevision=_s(ev.get("baseRevision"), 64),
                              headRevision=head, repoUrl=_s(ev.get("repoUrl"), 300), prUrl=_s(ev.get("prUrl"), 300),
                              breaking=breaking, breakingCount=bcount, changelog=_items(ev.get("changelog"), 50), watchedFiles=watched, commits=_commits(ev.get("commits")),
                              schemaDiff=_s(ev.get("schemaDiff"), 20000), sourceDiff=_s(ev.get("sourceDiff"), 20000),   # AI の再解析用 (CI 側で秘密情報は伏せ済み)
                              pipelineRun=_s(ev.get("pipelineRun"), 63), pipelineStatus=pstatus, detectedAt=_s(ev.get("detectedAt"), 40))
            # 承認者 (データプラットフォームエンジニア) が最初に見る、機械で判定済みの項目
            p["review"] = dict(risk="high" if (ctype in ("breaking", "detect-failed") or bcount) else ("medium" if watched else "low"),
                               auto_checks=dict(spec_found=bool(ev.get("specPath") or ev.get("graphqlPath")), breaking_count=bcount, pipeline_ok=(pstatus in ("Succeeded", "Completed", ""))),
                               checklist_version="v0")
            req, skipped = checklist_plan(ctype, bcount, p["event"]["changelog"], watched)
            p["review"]["checklist_required"] = req
            p["review"]["checklist_skipped"] = skipped
        st["updated"] = _now()
        _save(st)
        return p



_NEW_APP_RE = re.compile(r"^[a-z0-9][a-z0-9-]{0,62}$")      # app.py の _APP_ID と同じ (承認時の validate_app が弾かないように)


def attach_connection(pid, conn):
    """API 変更の提案に、接続の検査 (規則 A・B・C と、台帳と宣言のずれ) を添える。未処理の提案だけ。"""
    with _LOCK:
        st = _load()
        p = next((x for x in st["proposals"] if x["id"] == pid), None)
        if not p or p.get("kind") != "api_change" or p.get("status") != "open":
            return None
        p["connection"] = conn
        lines = ["【接続の検査】" + ("台帳を作れませんでした (%s)" % conn["error"] if conn.get("error") else
                 ("問題なし (宣言とのずれ・接続先の誤りは、ありません)" if not conn.get("checks") and not conn.get("drift") else ""))]
        lines += ["【接続の検査】%s" % c["text"] for c in conn.get("checks", [])]
        lines += ["【宣言とのずれ】%s %s %s (%s)" % (d["app"], d["direction"], d["topic"], "ソースにあるが宣言にない" if d["kind"] == "undeclared" else "宣言にあるがソースにない") for d in conn.get("drift", [])]
        extra = "\n".join(x for x in lines if x.strip() and x != "【接続の検査】")
        if extra and "【接続の検査】" not in p["detail"] and "【宣言とのずれ】" not in p["detail"]:
            p["detail"] = p["detail"] + "\n" + extra
        st["updated"] = _now()
        _save(st)
        return p


CONN_ISSUE_KINDS = ("missing", "wrong_site", "direct_write")      # 規則 A / B / D (規則 C は info なので、提案にしない)
_CONN_TITLE = dict(missing="接続先のトピックがありません", wrong_site="接続先のサイトが違います", direct_write="データプロダクトの出力に、アプリが直接書いています")
_CONN_HINT = dict(
    missing="トピック名 (つづり・接頭辞) を直すか、トピックを作ってください。意図したもの (あとで作る・環境変数で切り替えるなど) なら、却下してください。",
    wrong_site="接続先のサイト (bootstrap.servers) か、ミラーの接頭辞を直してください。意図したものなら、却下してください。",
    direct_write="意図した例外なら、products.json の writes に宣言してください。意図しないなら、アプリを直してください (書き手は Flink のジョブのはずです)。")


def sync_connection_issues(app_id, checks, kinds=CONN_ISSUE_KINDS):
    """アプリの接続の検査 (connection_check.check の結果) を、承認待ちの提案 connection_issue に合わせる。
    - warn の A / B / D だけを提案にする。同じ (アプリ・種類・向き・トピック・サイト) は 1 件。却下 (意図したもの) は、再提案しない。
    - 今回の検査 (kinds) で出なくなったものは、解消する (処理済みも。あとで再発したら、また提案にする)。
    - kinds に入っていない種類は、触らない (サイトのトピックの一覧が揃っていないときに、A / B を判断しないため)。"""
    kinds = tuple(kinds)
    want = {}
    for c in checks or []:
        if c.get("level") != "warn" or c.get("kind") not in kinds:
            continue
        want["|".join((app_id, c["kind"], c.get("direction", ""), c["topic"], c.get("site") or "-"))] = c
    ids = []
    with _LOCK:
        st = _load()
        for key, c in want.items():
            ids.append(_add(st, "connection_issue", "-", key, "%s: %s (%s)" % (_CONN_TITLE[c["kind"]], c["topic"], app_id),
                            "アプリ %s: %s\n%s" % (app_id, c["text"], _CONN_HINT[c["kind"]]))["id"])
        for p in st["proposals"]:
            if p["kind"] == "connection_issue" and p["key"].startswith(app_id + "|") and p["key"].split("|")[1] in kinds \
                    and p["key"] not in want and p["status"] in ("open", "approved", "rejected"):
                p["status"] = "resolved"
                p["resolved"] = _now()
        st["updated"] = _now()
        _save(st)
    return ids


def sync_app_changes(chs):
    """台帳の更新 (1 日 1 回など) で、アプリの接続 (読む・書くトピック) が変わっていたら、提案 app_changed にする。
    CI の通知を取りこぼしたときの、拾い直し。同じ変更は 1 件。承認は記録だけ (反映は、products.json の宣言と台帳のずれの一覧で確かめる)。"""
    ids = []
    with _LOCK:
        st = _load()
        for c in chs or []:
            sig = hashlib.sha1(json.dumps([c["added"], c["removed"]], ensure_ascii=False).encode()).hexdigest()[:8]
            fmt = lambda xs: ", ".join("%s %s" % (d, t) for d, t in xs) or "なし"
            ids.append(_add(st, "app_changed", "-", "%s|%s" % (c["app"], sig),
                            "アプリの接続が変わりました: %s (読む・書く +%d / -%d)" % (c["app"], len(c["added"]), len(c["removed"])),
                            "アプリ %s のソースを読み直したところ、前回の台帳から、接続が変わっていました。\n増えた接続: %s\n減った接続: %s\n"
                            "意図した変更なら、products.json の宣言 (consumes / produces / reads / writes) を直してください。台帳とのずれは、接続の台帳の画面で確かめられます。"
                            % (c["app"], fmt(c["added"]), fmt(c["removed"])))["id"])
        st["updated"] = _now()
        _save(st)
    return ids


def ingest_app_candidate(ev):
    """スキャフォールド (Developer Hub) が送る「新しいアプリ」を、承認待ちの提案にする。

    マップに載せるのは承認後 (action=register_app は /api/proposals の承認で実行される)。
    Route の検知 (diff_k8s) が先に同じアプリを提案していれば、それを返して二重に作らない。
    consumes は承認時の validate_app が検証する (未知のトピックなら、承認時に人が直す)。
    """
    if not isinstance(ev, dict):
        raise ValueError("JSON オブジェクトで送ってください")
    app = str(ev.get("app") or "").strip()           # 切り詰めずに検査する (長すぎる名前を、短くして通さない)
    if not _NEW_APP_RE.match(app):
        raise ValueError("app が不正です (英小文字・数字・ハイフンのみ、63 文字以内)")
    site = _s(ev.get("site"), 1) or "-"
    if site not in ("A", "B", "C", "-"):
        raise ValueError("site は A / B / C です")
    lst = lambda k: [_s(x, 100) for x in ev.get(k)[:30]] if isinstance(ev.get(k), list) else []
    consumes, produces = lst("consumes"), lst("produces")
    domain = _s(ev.get("domain"), 40) or "homeoffice"
    repo = _s(ev.get("repoUrl"), 300)
    url = _s(ev.get("url"), 300)
    with _LOCK:
        st = _load()
        ex = next((p for p in st["proposals"] if p["kind"] == "app_candidate" and p["key"] == app), None)
        if ex:
            return ex
        p = _add(st, "app_candidate", site, app, "新しいアプリ (スキャフォールド): %s" % app,
                 "Developer Hub のテンプレートで %s が作られました%s。データメッシュのマップに載せますか? 購読 (consumes) は承認時に調整できます。" % (
                     app, (" (リポジトリ: %s)" % repo) if repo else ""),
                 action=dict(type="register_app", app=dict(id=app, name=_s(ev.get("name"), 80) or _title(app), type=_s(ev.get("type"), 20) or "consumer",
                                                           domain=domain, consumes=consumes, produces=produces, feeds=[], url=url)),
                 targets=("datamesh-console",), needs_llm=False,
                 prompt="新しいアプリ %s が作られました。マップに追加してください。" % app)
        st["updated"] = _now()
        _save(st)
        return p


def ingest_access_request(req, product_title, team_name):
    """利用者の利用申請を、管理者が変更検知で承認できる提案にする。承認すると、利用者が地図 (データメッシュ) に載る。"""
    with _LOCK:
        st = _load()
        p = _add(st, "access_request", "-", req["id"], "利用申請: %s → %s" % (req["applicant"], product_title),
                 "%s (所属ドメイン: %s) が、データプロダクト %s の利用を申請しました。利用の目的: %s。承認すると、データメッシュの地図と影響分析に載ります。" % (
                     req["applicant"], team_name, product_title, req["purpose"]),
                 action=dict(type="access_decide", request=req["id"], product=req["product"]), targets=("datamesh-console",), needs_llm=False)
        st["updated"] = _now()
        _save(st)
        return p


def proposal_for_request(rid):
    return _pid("access_request", "-", rid)


def ingest_glossary_relations(cands):
    """glossary.candidates() の候補を、承認待ちの提案にする (用語間の関係。承認で OpenMetadata へ書く)。同じ候補は 1 件にまとまる。"""
    made = []
    with _LOCK:
        st = _load()
        for c in cands:
            rel = c.get("relation")
            if rel not in ("calculatedFrom", "partOf", "relatedTo"): continue
            a, b = c["from_term"].split(".")[-1], c["to_term"].split(".")[-1]
            if rel == "calculatedFrom":
                title = "用語の関係: %s は %s から計算される" % (a, b)
                detail = ("データプロダクト %s は、入力トピック %s (プロダクト %s) から %s を作っています。OpenMetadata の用語集に、%s → %s の calculatedFrom を追加しますか?" % (
                          c["product"], c["to_topic"], c["upstream_product"], c["from_topic"], a, b))
            else:
                ev = _s(c.get("evidence") or "", 300)
                title = "用語の関係 (推測): %s は %s の一部" % (a, b) if rel == "partOf" else "用語の関係 (推測): %s と %s は関連" % (a, b)
                detail = ("%s の説明に、%s が出てきます。根拠の文: 「%s」\n説明の文からの推測です。文を読んで、関係が正しいときだけ承認してください。%sOpenMetadata の用語集に、%s → %s の %s を追加します。" % (
                          a, b, ev, "(複数のエンティティで使われうる汎用的なフィールド名のときは、1 つのエンティティだけとの関係にならないか、確かめてください。)\n" if rel == "partOf" else "", a, b, rel))
            p = _add(st, "glossary_relation", "-", "%s>%s" % (c["from_term"], c["to_term"]),
                     title, detail,
                     action=dict(type="om_relation", relation=rel, from_term=c["from_term"], to_term=c["to_term"]),
                     prompt="")
            made.append(p)
        st["updated"] = _now()
        _save(st)
    return made


def proposal_ids():
    """今ある提案の id (新しく作られたかの判定用)。"""
    with _LOCK:
        return {p["id"] for p in _load()["proposals"]}


def count_decided_by(who, since_ms):
    """since_ms 以降に、who が承認した提案の数 (自動承認の 24 時間の上限の判定用)。"""
    with _LOCK:
        return sum(1 for p in _load()["proposals"]
                   if p.get("status") == "approved" and (p.get("decision") or {}).get("by") == who and (p.get("decided") or 0) >= since_ms)


def enrich_api_change(pid, analysis):
    """LLM が作った再解析 (要約・意味の変更候補) を、承認前の提案に書き込む。人はこれを見て直してから承認する。"""
    with _LOCK:
        st = _load()
        p = next((x for x in st["proposals"] if x["id"] == pid), None)
        if not p or p.get("kind") != "api_change" or p.get("status") != "open":
            return None
        if p.get("llm"):                                # 再送で、人が見始めた内容を差し替えない
            return p
        p["llm"] = clean_analysis(analysis)
        p["llm"]["at"] = _now()
        p["needs_llm"] = False
        _save(st)
        return p


# ---------------- GPU マシン起動の滞り (watcher が送る) ----------------
_MS_RE = re.compile(r"^[a-z0-9]([a-z0-9.-]{0,60}[a-z0-9])?$")
_GPU_STATES = {"waiting": "滞っています", "timeout": "確保できませんでした", "ready": "完了しました"}


def ingest_gpu_stall(ev):
    """ウォッチャーの GPU ノード待機が長引いたときの通知。ジョブごとに 1 件の提案 (key=MachineSet@ジョブ) を作り、
    続報は同じ提案を更新する。GPU が起動したら自動で解消済みにする。通知だけで、何も操作しない。"""
    ev = ev if isinstance(ev, dict) else {}
    ms = _s(ev.get("machineSet"), 63)
    if not _MS_RE.match(ms):
        raise ValueError("machineSet が不正です")
    job = _s(ev.get("job"), 63)
    job = job if _MS_RE.match(job) else "-"
    state = _s(ev.get("state"), 10)
    if state not in _GPU_STATES:
        raise ValueError("state が不正です")
    num = lambda k: ev.get(k) if isinstance(ev.get(k), int) and 0 <= ev.get(k) < 10**7 else 0
    waited, limit = num("waitedSeconds"), num("limitSeconds")
    info = dict(machineSet=ms, job=job, state=state, waitedSeconds=waited, limitSeconds=limit,
                progress=_s(ev.get("progress"), 200), machinePhase=_s(ev.get("machinePhase"), 40),
                machineMessage=_s(ev.get("machineMessage"), 300), updatedAt=_now())
    detail = "MachineSet %s の GPU ノードが %d 分経っても使えません (待機の上限 %d 分)。" % (ms, waited // 60, limit // 60)
    if info["machinePhase"]:
        detail += " マシンの状態: %s。" % info["machinePhase"]
    if info["machineMessage"]:
        detail += " 理由: %s" % info["machineMessage"]
    detail += " クラウドの容量やクォータ、ウォッチャーのジョブ (%s) を確認してください。" % job
    return None     # 承認には出さない。GPU 起動の滞りは、watcher が AI チャットの定期実行の報告にまとめて載せる (旧版の watcher からの通知は、受けても何もしない)
    with _LOCK:
        st = _load()
        key = "%s@%s" % (ms, job)
        if state == "ready":
            _resolve(st, "gpu_stall", "-", key)
            p = next((x for x in st["proposals"] if x["id"] == _pid("gpu_stall", "-", key)), None)
        else:
            p = _add(st, "gpu_stall", "-", key, "GPU マシンの起動が%s: %s" % (_GPU_STATES[state], ms), detail)
            if p["status"] in ("open", "resolved"):         # 承認済み (確認済み) のものは書き換えない
                p["status"] = "open"
                p["title"] = "GPU マシンの起動が%s: %s" % (_GPU_STATES[state], ms)
                p["detail"] = detail
        if p is not None and p["status"] != "approved":
            p["gpu"] = info
        st["updated"] = _now()
        _save(st)
        return p
