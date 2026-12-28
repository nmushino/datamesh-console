"""カオスモンキー (デモの操作 F-20) と、効果のカウンター (F-21)。

回線の切断は、拠点間の複製 (KafkaMirrorMaker2) の一時停止で起こす。Kafka 本体とネットワーク設定には触れない。
アプリの停止は、Deployment の台数を 0 にし、止める前の台数へ戻す。
止めた操作は、AUTO_RESTORE_SEC 後に自動で戻す。期限はファイルに残すので、Console が再起動しても戻す。
接続先がない拠点の操作は、使えないと表示する。

1 回の実験は、実行前・実行中・復旧後の 3 回、確認用の注文を送って定常状態を測り、仮説どおりか反証かを出す。
対照群は作れないので、実行前と比べる。測れなかった値は、出さない。
"""
import json
import os
import random
import ssl
import threading
import time
import urllib.request
import uuid

AUTO_RESTORE_SEC = 60
BURST_COUNT = 30
PROBE_COUNT = 10
DURING_WAIT_SEC = 10          # 止めてから測るまでの待ち
AFTER_WAIT_SEC = 20           # 戻してから測るまでの待ち
# 正常とみなす範囲 (注文の受付)
MAX_ERROR_RATE = float(os.environ.get("DEMO_MAX_ERROR_RATE", "1"))
MAX_P95_MS = float(os.environ.get("DEMO_MAX_P95_MS", "2000"))
NAMESPACE = os.environ.get("DEMO_NAMESPACE", "quarkusdroneshop-demo")
# 操作 -> (表示名, 止める複製の (拠点, KafkaMirrorMaker2 の名前))
LINES = {
    "cloud-dc": ("クラウドと DC の回線を切る", (("A", "mm2-from-backoffice"), ("B", "mm2-from-dc"))),
    "factory-dc": ("工場と DC の回線を切る", (("B", "mm2-from-factory"), ("F", "mm2-from-b"))),
}
# アプリの停止: 操作 -> (拠点, Deployment 名)。Kafka と工場の安全に関わるものは入れない
APPS = {
    "stop-counter": ("A", "counter"),
    "stop-production-control": ("B", "production-control"),
    "stop-qdca10": ("B", "qdca10"),
    "stop-qdca10pro": ("B", "qdca10pro"),
    "stop-inventory": ("B", "inventory"),
}
HYPOTHESES = {
    "cloud-dc": "回線を切っても、注文は受け付け続け、戻すとたまった指示が届く",
    "factory-dc": "回線を切っても、受領済みの製造は続き、戻すと進捗が届く",
    "stop-counter": "counter が止まっても、注文は受け付け続け、復帰後に処理される",
    "stop-production-control": "生産管理が止まっても、注文は受け付け続け、復帰後に指図が作られる",
    "stop-qdca10": "qdca10 が止まっても、注文は受け付け続け、復帰後に製造が進む",
    "stop-qdca10pro": "qdca10pro が止まっても、注文は受け付け続け、復帰後に製造が進む",
    "stop-inventory": "在庫が止まっても、注文は受け付け続ける",
    "burst": "注文が集中しても、エラーと応答時間は正常の範囲に収まる",
}
UNSUPPORTED = ("ネットワーク遅延を入れる", "パケットロスを入れる", "納期遵守分析を止める")
_LOCK = threading.RLock()
_BUSY = threading.Lock()      # 実験の準備から「実行中」の測定が終わるまで、次の実験を受け付けない
sleep = time.sleep


def spawn(target):
    threading.Thread(target=target, daemon=True).start()


def _path():
    base = os.path.dirname(os.environ.get("APPS_FILE", "/tmp/extra-apps.json")) or "."
    return os.environ.get("DEMO_FILE") or os.path.join(base, "demo.json")


def _load():
    try:
        with open(_path(), encoding="utf-8") as f:
            return json.load(f)
    except FileNotFoundError:
        return dict(active={}, experiments=[])


def _save(state):
    tmp = _path() + ".tmp"
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as f:
        json.dump(state, f, ensure_ascii=False, indent=1)
    os.replace(tmp, _path())


def site(name):
    api, token = os.environ.get("DEMO_SITE_%s_API" % name, ""), os.environ.get("DEMO_SITE_%s_TOKEN" % name, "")
    return dict(api=api.rstrip("/"), token=token, ca=os.environ.get("DEMO_SITE_%s_CA" % name) or None,
                namespace=os.environ.get("DEMO_SITE_%s_NAMESPACE" % name) or NAMESPACE) if api and token else None


def _kube(s, method, name, body=None):
    """name が "scale:<Deployment>" なら台数 (scale)、それ以外は KafkaMirrorMaker2。"""
    if name.startswith("scale:"):
        path = "apis/apps/v1/namespaces/%s/deployments/%s/scale" % (s.get("namespace") or NAMESPACE, name[6:])
    else:
        path = "apis/kafka.strimzi.io/v1/namespaces/%s/kafkamirrormaker2s/%s" % (s.get("namespace") or NAMESPACE, name)
    url = "%s/%s" % (s["api"], path)
    headers = {"Authorization": "Bearer " + s["token"]}
    if body is not None:
        headers["Content-Type"] = "application/merge-patch+json"
    req = urllib.request.Request(url, data=None if body is None else json.dumps(body).encode(), headers=headers, method=method)
    with urllib.request.urlopen(req, timeout=10, context=ssl.create_default_context(cafile=s["ca"])) as res:
        return json.load(res)


def set_state(site_name, mm2, state, kube=_kube):
    """複製の全コネクタを paused / running にする。merge-patch は配列を置き換えるので、今の定義を読んで書き戻す。"""
    s = site(site_name)
    if s is None:
        raise ValueError("%s サイトの接続先がありません" % site_name)
    mirrors = kube(s, "GET", mm2)["spec"]["mirrors"]
    for m in mirrors:
        m.setdefault("sourceConnector", {})["state"] = state
    kube(s, "PATCH", mm2, {"spec": {"mirrors": mirrors}})


def scale(site_name, deployment, replicas=None, kube=_kube):
    """台数を変える。replicas が None なら、今の台数を返すだけ。"""
    s = site(site_name)
    if s is None:
        raise ValueError("%s サイトの接続先がありません" % site_name)
    if replicas is None:
        return kube(s, "GET", "scale:" + deployment)["spec"].get("replicas", 0)
    kube(s, "PATCH", "scale:" + deployment, {"spec": {"replicas": replicas}})


def _targets(op):
    return (APPS[op],) if op in APPS else LINES[op][1]


def restore(op, kube=_kube, measure_after=True):
    """操作を元に戻す。戻せなかった複製が残るあいだは、操作中のままにして、あとで再び試す。"""
    with _LOCK:
        st = _load()
        run = st["active"].get(op)
        if run is None:
            raise KeyError("その操作は実行中ではありません")
        failed, done = [], None
        for site_name, name in _targets(op):
            try:
                if op in APPS:
                    scale(site_name, name, run["replicas"], kube)
                else:
                    set_state(site_name, name, "running", kube)
            except Exception as e:
                failed.append("%s/%s: %s" % (site_name, name, type(e).__name__))
        if failed:
            run["error"] = "戻せていません: " + ", ".join(failed)
        else:
            del st["active"][op]
            done = run.get("exp")
        _save(st)
    if failed:
        raise RuntimeError(run["error"])
    if done:
        _update(done, restored=int(time.time() * 1000))

        def after():
            sleep(AFTER_WAIT_SEC)
            with _BUSY:                       # 次の実験の影響が、復旧後の値に混ざらないようにする
                _phase(done, "after", measure(PROBE_COUNT))
        if measure_after:
            spawn(after)


def cut(op, who, kube=_kube, now=time.time, exp=None):
    """回線を切る、またはアプリを止める。途中で失敗したら、止めた分を戻す。"""
    if op not in LINES and op not in APPS:
        raise ValueError("未知の操作です")
    if any(site(n) is None for n, _ in _targets(op)):
        raise ValueError("この操作に必要な拠点の接続先がありません")
    with _LOCK:
        st = _load()
        if st["active"]:
            raise ValueError("別の操作が実行中です。戻してから実行してください")
        run = dict(exp=exp) if exp else {}
        if op in APPS:                    # 戻す台数を、止める前に読んで残す
            run["replicas"] = scale(*APPS[op], kube=kube)
            if not run["replicas"]:
                raise ValueError("このアプリは、すでに止まっています")
        start = now()
        # 先に期限を残す (止めている途中で Console が落ちても、戻せるように)
        st["active"][op] = dict(run, by=who, started=int(start * 1000), until=int((start + AUTO_RESTORE_SEC) * 1000))
        _save(st)
        try:
            for site_name, name in _targets(op):
                if op in APPS:
                    scale(site_name, name, 0, kube)
                else:
                    set_state(site_name, name, "paused", kube)
        except Exception:
            try:
                restore(op, kube, measure_after=False)
            except RuntimeError:
                pass                      # 操作中のまま残り、定期の処理が戻し直す
            raise


def tick(kube=_kube, now=time.time):
    """期限が過ぎた操作を戻す。"""
    for op, run in list(_load()["active"].items()):
        if run["until"] <= now() * 1000:
            try:
                restore(op, kube)
            except Exception as e:
                print("WARN: demo: 自動で戻せません:", e)


def _send(body):
    req = urllib.request.Request(os.environ["DEMO_ORDER_URL"], data=json.dumps(body, ensure_ascii=False).encode(),
                                 headers={"Content-Type": "application/json"}, method="POST")
    with urllib.request.urlopen(req, timeout=10):
        pass


post_order = _send


def measure(count, clock=time.monotonic):
    """確認用の注文を続けて送り、エラー率、応答時間 (95 パーセンタイル)、受け付けた件数/秒を返す。送り先がなければ None。"""
    if not os.environ.get("DEMO_ORDER_URL"):
        return None
    times, failed, start = [], 0, clock()
    for _ in range(count):
        body = dict(id=str(uuid.uuid4()), storeId="TOKYO", orderSource="WEB",
                    qdca10Items=[dict(item="QDC_A101", name="テスト", price=100)], total=100)
        t = clock()
        try:
            post_order(body)
            times.append((clock() - t) * 1000)
        except Exception:
            failed += 1
    elapsed = max(clock() - start, 0.001)
    times.sort()
    return dict(sent=count, failed=failed, errorRate=round(100 * failed / count, 1),
                p95=round(times[max(0, -(-95 * len(times) // 100) - 1)]) if times else None,
                throughput=round(len(times) / elapsed, 1))


def normal(m):
    return m["errorRate"] <= MAX_ERROR_RATE and m["p95"] is not None and m["p95"] <= MAX_P95_MS


def verdict(phases):
    before, during, after = (phases.get(k) for k in ("before", "during", "after"))
    if not (before and during and after):
        return "未判定"
    if not normal(before):
        return "判定できません (実行前から正常の範囲外)"
    return "仮説どおり" if normal(during) and normal(after) else "反証"


def _update(exp_id, **values):
    with _LOCK:
        st = _load()
        for e in st.setdefault("experiments", []):
            if e["id"] == exp_id:
                e.update(values)
        _save(st)


def _phase(exp_id, name, result):
    with _LOCK:
        st = _load()
        for e in st.setdefault("experiments", []):
            if e["id"] == exp_id:
                e["phases"][name] = result
        _save(st)


def start(op, who, kube=_kube):
    """実験を始める。測定に時間がかかるので、残りは裏で進める。"""
    if op == "random":
        ready = [k for k, v in APPS.items() if site(v[0])]
        if not ready:
            raise ValueError("止められるアプリの接続先がありません")
        op = random.choice(ready)
    if op == "burst":
        if not os.environ.get("DEMO_ORDER_URL"):
            raise ValueError("注文の送り先 (DEMO_ORDER_URL) がありません")
    elif op not in LINES and op not in APPS:
        raise ValueError("未知の操作です")
    elif any(site(n) is None for n, _ in _targets(op)):
        raise ValueError("この操作に必要な拠点の接続先がありません")
    if not _BUSY.acquire(blocking=False):
        raise ValueError("別の実験が実行中です")
    try:
        with _LOCK:
            st = _load()
            if st["active"]:
                raise ValueError("別の操作が実行中です。戻してから実行してください")
            exp = dict(id=uuid.uuid4().hex[:12], op=op, by=who, started=int(time.time() * 1000), phases={}, note="")
            st["experiments"] = (st.get("experiments", []) + [exp])[-30:]
            _save(st)
    except BaseException:
        _BUSY.release()
        raise

    def run():
        try:
            _phase(exp["id"], "before", measure(PROBE_COUNT))
            if op == "burst":
                _phase(exp["id"], "during", measure(BURST_COUNT))
                _phase(exp["id"], "after", measure(PROBE_COUNT))
            else:
                cut(op, who, kube, exp=exp["id"])
                sleep(DURING_WAIT_SEC)
                _phase(exp["id"], "during", measure(PROBE_COUNT))
        except Exception as e:
            _update(exp["id"], error="実行できませんでした: %s" % type(e).__name__)
            print("WARN: demo:", op, type(e).__name__)
        finally:
            _BUSY.release()
    spawn(run)
    return exp["id"]


def set_note(exp_id, note, who):
    """反証の原因と、直すことを記録する。"""
    note = str(note or "").strip()[:1000]
    with _LOCK:
        st = _load()
        e = next((x for x in st.get("experiments", []) if x["id"] == exp_id), None)
        if e is None:
            raise KeyError("その実験の記録がありません")
        e.update(note=note, noteBy=who)
        _save(st)


def status(blocked_count):
    st = _load()
    ops = [dict(id=k, label=v[0], available=all(site(n) for n, _ in v[1])) for k, v in LINES.items()]
    ops += [dict(id=k, label="%s を止める" % v[1], available=site(v[0]) is not None) for k, v in APPS.items()]
    ops.append(dict(id="burst", label="注文を集中させる (模擬の注文 %d 件)" % BURST_COUNT, available=bool(os.environ.get("DEMO_ORDER_URL"))))
    for o in ops:
        o["hypothesis"] = HYPOTHESES[o["id"]]
    ops += [dict(id="", label=x, available=False) for x in UNSUPPORTED]
    # その場で測った値だけを出す。測っていないものは value を None にする
    counters = [dict(label="公開前に止めた、契約に合わない変更の数", value=blocked_count),
                dict(label="新しい利用者がデータを使い始めるまでの時間", value=None),
                dict(label="利用者の追加で提供元を改修した件数", value=None),
                dict(label="障害中に失われた件数", value=None),
                dict(label="工程の完了から画面への反映時間", value=None)]
    experiments = [dict(e, verdict=verdict(e["phases"])) for e in st.get("experiments", [])[::-1][:10]]
    return dict(ops=ops, active=st["active"], busy=_BUSY.locked(), experiments=experiments, counters=counters,
                autoRestoreSec=AUTO_RESTORE_SEC, measurable=bool(os.environ.get("DEMO_ORDER_URL")),
                limits=dict(errorRate=MAX_ERROR_RATE, p95=MAX_P95_MS), probeCount=PROBE_COUNT)
