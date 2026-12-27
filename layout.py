"""データメッシュの地図の配置 (ドラッグで動かした位置・中央に寄せる帯) を、サーバーに保存して、全員で共通にする。

表示のモード (lane / block) ごとに持つ: {"lane": {"nodes": {"p:order-events": [x, y]}, "centered": ["production"]}, "block": {...}}
centered が無いときは、画面の既定 (生産管理・製造の帯を中央) を使う。保存は、承認と同じ認可 (ログイン + 承認ロール) で、app.py が行う。
"""
import json, os, re, threading

LAYOUT_FILE = os.environ.get("LAYOUT_FILE", os.path.join(os.path.dirname(os.environ.get("APPS_FILE", "/tmp/extra-apps.json")) or ".", "map-layout.json"))
_LOCK = threading.Lock()
MODES = ("lane", "block", "flow")
_NID = re.compile(r"^[ap]:[A-Za-z0-9][A-Za-z0-9._-]{0,80}$")
_DOM = re.compile(r"^[a-z0-9][a-z0-9-]{0,62}$")
MAX_NODES = 500


def load():
    try:
        d = json.load(open(LAYOUT_FILE))
        return d if isinstance(d, dict) else {}
    except Exception:
        return {}


def _save(d):
    os.makedirs(os.path.dirname(LAYOUT_FILE) or ".", exist_ok=True)
    tmp = LAYOUT_FILE + ".tmp"
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as f:
        json.dump(d, f, ensure_ascii=False, indent=1)
    os.replace(tmp, LAYOUT_FILE)


def _num(v):
    if isinstance(v, bool) or not isinstance(v, (int, float)) or v != v or not (0 <= v <= 20000):
        raise ValueError("座標は 0〜20000 の数にしてください")
    return round(float(v), 1)


def update(body):
    """body: {mode, nodes?: {id: [x,y]}, clear_nodes?: [id], centered?: [domain], reset?: true}。保存後のそのモードの配置を返す。"""
    if not isinstance(body, dict) or body.get("mode") not in MODES:
        raise ValueError("mode は lane か block です")
    mode = body["mode"]
    with _LOCK:
        d = load()
        cur = d.get(mode) if isinstance(d.get(mode), dict) else {}
        if body.get("reset"):
            d.pop(mode, None)
            _save(d)
            return {}
        nodes = dict(cur.get("nodes") or {})
        for k, v in (body.get("nodes") or {}).items():
            if not _NID.match(str(k)) or not (isinstance(v, (list, tuple)) and len(v) == 2):
                raise ValueError("ノードの指定が不正です: %s" % str(k)[:40])
            nodes[str(k)] = [_num(v[0]), _num(v[1])]
        for k in body.get("clear_nodes") or []:
            nodes.pop(str(k), None)
        if len(nodes) > MAX_NODES:
            raise ValueError("保存できるノードは %d 個までです" % MAX_NODES)
        out = dict(cur, nodes=nodes)
        if "centered" in body:
            cs = body["centered"]
            if not isinstance(cs, list) or not all(isinstance(x, str) and _DOM.match(x) for x in cs) or len(cs) > 50:
                raise ValueError("centered はドメイン id の配列にしてください")
            out["centered"] = sorted(set(cs))
        if "order" in body:
            od = body["order"]
            if not isinstance(od, list) or not all(isinstance(x, str) and _DOM.match(x) for x in od) or len(od) > 50 or len(set(od)) != len(od):
                raise ValueError("order はドメイン id の配列 (重複なし) にしてください")
            out["order"] = od
        d[mode] = out
        _save(d)
        return out
