"""デモの操作 (F-20) と、効果のカウンター (F-21)。

回線の切断は、拠点間の複製 (KafkaMirrorMaker2) の一時停止で起こす。Kafka 本体とネットワーク設定には触れない。
アプリの停止は、Deployment の台数を 0 にし、止める前の台数へ戻す。
止めた操作は、AUTO_RESTORE_SEC 後に自動で戻す。期限はファイルに残すので、Console が再起動しても戻す。
接続先がない拠点の操作は、使えないと表示する。
"""
import json
import os
import ssl
import threading
import time
import urllib.request
import uuid

AUTO_RESTORE_SEC = 60
BURST_COUNT = 30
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
_LOCK = threading.RLock()


def _path():
    base = os.path.dirname(os.environ.get("APPS_FILE", "/tmp/extra-apps.json")) or "."
    return os.environ.get("DEMO_FILE") or os.path.join(base, "demo.json")


def _load():
    try:
        with open(_path(), encoding="utf-8") as f:
            return json.load(f)
    except FileNotFoundError:
        return dict(active={}, history=[])


def _save(state):
    tmp = _path() + ".tmp"
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as f:
        json.dump(state, f, ensure_ascii=False, indent=1)
    os.replace(tmp, _path())


def site(name):
    api, token = os.environ.get("DEMO_SITE_%s_API" % name, ""), os.environ.get("DEMO_SITE_%s_TOKEN" % name, "")
    return dict(api=api.rstrip("/"), token=token, ca=os.environ.get("DEMO_SITE_%s_CA" % name) or None) if api and token else None


def _kube(s, method, name, body=None):
    """name が "scale:<Deployment>" なら台数 (scale)、それ以外は KafkaMirrorMaker2。"""
    if name.startswith("scale:"):
        path = "apis/apps/v1/namespaces/%s/deployments/%s/scale" % (NAMESPACE, name[6:])
    else:
        path = "apis/kafka.strimzi.io/v1/namespaces/%s/kafkamirrormaker2s/%s" % (NAMESPACE, name)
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


def restore(op, kube=_kube):
    """操作を元に戻す。戻せなかった複製が残るあいだは、操作中のままにして、あとで再び試す。"""
    with _LOCK:
        st = _load()
        run = st["active"].get(op)
        if run is None:
            raise KeyError("その操作は実行中ではありません")
        failed = []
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
            st["history"] = (st["history"] + [dict(run, op=op, restored=int(time.time() * 1000), error=None)])[-50:]
        _save(st)
    if failed:
        raise RuntimeError(run["error"])


def cut(op, who, kube=_kube, now=time.time):
    """回線を切る、またはアプリを止める。途中で失敗したら、止めた分を戻す。"""
    if op not in LINES and op not in APPS:
        raise ValueError("未知の操作です")
    if any(site(n) is None for n, _ in _targets(op)):
        raise ValueError("この操作に必要な拠点の接続先がありません")
    with _LOCK:
        st = _load()
        if st["active"]:
            raise ValueError("別の操作が実行中です。戻してから実行してください")
        run = {}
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
                restore(op, kube)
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


def burst(who, post=None, count=BURST_COUNT):
    """模擬の注文をまとめて送る (負荷)。"""
    url = os.environ.get("DEMO_ORDER_URL", "")
    if not url:
        raise ValueError("注文の送り先 (DEMO_ORDER_URL) がありません")

    def send(body):
        req = urllib.request.Request(url, data=json.dumps(body).encode(), headers={"Content-Type": "application/json"}, method="POST")
        with urllib.request.urlopen(req, timeout=10):
            pass

    sent = failed = 0
    for _ in range(count):
        body = dict(id=str(uuid.uuid4()), storeId="TOKYO", orderSource="WEB",
                    qdca10Items=[dict(item="QDC_A101", name="負荷テスト", price=100)], total=100)
        try:
            (post or send)(body)
            sent += 1
        except Exception:
            failed += 1
    with _LOCK:
        st = _load()
        st["history"] = (st["history"] + [dict(op="burst", by=who, started=int(time.time() * 1000), sent=sent, failed=failed)])[-50:]
        _save(st)
    return dict(sent=sent, failed=failed)


def status(blocked_count):
    st = _load()
    ops = [dict(id=k, label=v[0], available=all(site(n) for n, _ in v[1])) for k, v in LINES.items()]
    ops += [dict(id=k, label="%s を止める" % v[1], available=site(v[0]) is not None) for k, v in APPS.items()]
    ops.append(dict(id="burst", label="注文を集中させる (模擬の注文 %d 件)" % BURST_COUNT, available=bool(os.environ.get("DEMO_ORDER_URL"))))
    ops.append(dict(id="stop-analytics", label="納期遵守分析を止める", available=False))
    # その場で測った値だけを出す。測っていないものは value を None にする
    counters = [dict(label="公開前に止めた、契約に合わない変更の数", value=blocked_count),
                dict(label="新しい利用者がデータを使い始めるまでの時間", value=None),
                dict(label="利用者の追加で提供元を改修した件数", value=None),
                dict(label="障害中に失われた件数", value=None),
                dict(label="工程の完了から画面への反映時間", value=None)]
    return dict(ops=ops, active=st["active"], history=st["history"][::-1][:10], counters=counters, autoRestoreSec=AUTO_RESTORE_SEC)
