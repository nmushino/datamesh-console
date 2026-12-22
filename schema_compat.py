"""Avro スキーマの互換性チェック (決定論) と、Apicurio Registry からの取得。

- 互換性: BACKWARD = 新しいスキーマで、古いデータを読める / FORWARD = 古いスキーマで、新しいデータを読める / FULL = 両方。
  Avro の解決規則 (読み手の項目に既定値があれば、書き手に無くてもよい、型の昇格、union、enum、名前付き型の参照) に従う。
  対応しない型・構造は「判定できない」として返す (互換と言い切らない)。
- 取得: Apicurio v2 API。最新と 1 つ前のバージョン、適用中の互換性ルール (成果物のルール → 全体のルール)。
- 結果は、承認する人が見る材料。PII の疑いは項目名からの推定で、判定は人が行う。
"""
import json, re, urllib.parse, urllib.request

MODES = ("BACKWARD", "FORWARD", "FULL")
_PROMO = {"int": {"long", "float", "double"}, "long": {"float", "double"}, "float": {"double"}, "string": {"bytes"}, "bytes": {"string"}}
_PRIM = {"null", "boolean", "int", "long", "float", "double", "bytes", "string"}
_PII = re.compile(r"(e-?mail|phone|tel(ephone)?$|address|postal|zip|birth|dob|ssn|passport|card_?(no|number)|first_?name|last_?name|full_?name|surname|customer_?name|loyalty_?member)", re.I)


class Unsupported(Exception):
    pass


def _index(schema, names=None):
    """名前付き型を、名前から引けるようにする。"""
    names = {} if names is None else names
    if isinstance(schema, list):
        for s in schema: _index(s, names)
    elif isinstance(schema, dict):
        t = schema.get("type")
        if t in ("record", "error", "enum", "fixed") and schema.get("name"):
            names[schema["name"]] = schema
            if schema.get("namespace"): names[schema["namespace"] + "." + schema["name"]] = schema
        if t in ("record", "error"):
            for f in schema.get("fields", []): _index(f.get("type"), names)
        elif t == "array": _index(schema.get("items"), names)
        elif t == "map": _index(schema.get("values"), names)
        elif isinstance(t, (dict, list)): _index(t, names)
    return names


def _resolve(s, names):
    if isinstance(s, str) and s not in _PRIM:
        if s not in names: raise Unsupported("未定義の型: %s" % s)
        return names[s]
    if isinstance(s, dict) and isinstance(s.get("type"), str) and s["type"] in _PRIM and len(s) >= 1 and "logicalType" not in s:
        return s["type"]
    return s


def _kind(s):
    return s if isinstance(s, str) else ("union" if isinstance(s, list) else s.get("type"))


def _short(n):
    return n.split(".")[-1]


def can_read(reader, rn, writer, wn, path, out, seen):
    """reader (読み手) が、writer (書き手) のデータを読めるか。読めない理由を out に追加する。"""
    reader, writer = _resolve(reader, rn), _resolve(writer, wn)
    key = (id(reader) if not isinstance(reader, str) else reader, id(writer) if not isinstance(writer, str) else writer)
    if key in seen: return
    seen = seen | {key}
    rk, wk = _kind(reader), _kind(writer)
    if wk == "union":
        for w in writer: can_read(reader, rn, w, wn, path, out, seen)
        return
    if rk == "union":
        for r in reader:
            tmp = []
            can_read(r, rn, writer, wn, path, tmp, seen)
            if not tmp: return
        out.append((path, "読み手の union に、書き手の型 %s を読める枝がありません" % (wk,)))
        return
    if rk in _PRIM or wk in _PRIM:
        if rk == wk or (isinstance(reader, str) and isinstance(writer, str) and rk in _PROMO.get(wk, ())): return
        out.append((path, "型が違います: %s → %s" % (wk, rk)))
        return
    if rk != wk:
        out.append((path, "型の種類が違います: %s → %s" % (wk, rk)))
        return
    if rk in ("record", "error"):
        if _short(reader.get("name", "")) != _short(writer.get("name", "")) and _short(writer.get("name", "")) not in [_short(a) for a in reader.get("aliases", [])]:
            out.append((path, "レコード名が違います: %s → %s" % (writer.get("name"), reader.get("name"))))
            return
        wf = {f["name"]: f for f in writer.get("fields", [])}
        for f in reader.get("fields", []):
            src = wf.get(f["name"]) or next((wf[a] for a in f.get("aliases", []) if a in wf), None)
            p = path + "." + f["name"]
            if src is None:
                if "default" not in f: out.append((p, "項目が追加されました。既定値がないので、古いデータを読めません"))
            else:
                can_read(f["type"], rn, src["type"], wn, p, out, seen)
    elif rk == "enum":
        miss = [x for x in writer.get("symbols", []) if x not in reader.get("symbols", [])]
        if miss and "default" not in reader: out.append((path, "enum の値が足りません: %s (default もありません)" % ", ".join(miss)))
    elif rk == "array":
        can_read(reader.get("items"), rn, writer.get("items"), wn, path + "[]", out, seen)
    elif rk == "map":
        can_read(reader.get("values"), rn, writer.get("values"), wn, path + "{}", out, seen)
    elif rk == "fixed":
        if reader.get("size") != writer.get("size") or _short(reader.get("name", "")) != _short(writer.get("name", "")): out.append((path, "fixed の名前またはサイズが違います"))
    else:
        raise Unsupported("対応していない型: %s" % rk)


def check(old, new, mode="BACKWARD"):
    """old → new の互換性。戻り値: dict(mode, compatible (True/False/None=判定できない), problems=[{path, message}], note)。"""
    mode = mode if mode in MODES else "BACKWARD"
    try:
        o, n = (json.loads(old) if isinstance(old, str) else old), (json.loads(new) if isinstance(new, str) else new)
        on, nn = _index(o), _index(n)
        problems = []
        if mode in ("BACKWARD", "FULL"):          # 新しいスキーマで、古いデータを読む
            out = []; can_read(n, nn, o, on, "$", out, frozenset())
            problems += [dict(path=p, message=m, direction="BACKWARD") for p, m in out]
        if mode in ("FORWARD", "FULL"):           # 古いスキーマで、新しいデータを読む
            out = []; can_read(o, on, n, nn, "$", out, frozenset())
            problems += [dict(path=p, message=m, direction="FORWARD") for p, m in out]
        return dict(mode=mode, compatible=not problems, problems=problems[:50], note="")
    except (Unsupported, ValueError, TypeError, KeyError, AttributeError) as e:
        return dict(mode=mode, compatible=None, problems=[], note="判定できません: %s" % e)


def fields_of(schema):
    """トップレベルのレコードの項目名と型 (画面に出す用)。"""
    try:
        s = json.loads(schema) if isinstance(schema, str) else schema
        names = _index(s); s = _resolve(s, names)
        return [dict(name=f["name"], type=json.dumps(f["type"], ensure_ascii=False)[:60], pii_suspect=bool(_PII.search(f["name"]))) for f in s.get("fields", [])][:100]
    except Exception:
        return []


# ---------------- Apicurio Registry (v2 API) ----------------
def _get(url, timeout=4):
    with urllib.request.urlopen(url, timeout=timeout) as r:
        return r.read().decode()


def _json(url):
    return json.loads(_get(url))


def fetch(registry, artifact_id, get=_get):
    """成果物の、最新と 1 つ前のバージョン・適用中の互換性ルールを取る。取れなかったときは error を入れる (例外にしない)。"""
    out = dict(artifact=artifact_id, group="", versions=0, rule=None, rule_scope="", latest=None, previous=None, error="", unreachable=False)
    try:
        registry = registry.rstrip("/")
        found = json.loads(get(registry + "/apis/registry/v2/search/artifacts?limit=500&orderby=name")).get("artifacts", [])
        a = next((x for x in found if x.get("id") == artifact_id), None)
        if a is None:
            out["error"] = "Registry に %s がありません" % artifact_id
            return out
        g = urllib.parse.quote(a.get("groupId") or "default", safe="")
        i = urllib.parse.quote(artifact_id, safe="")
        base = "%s/apis/registry/v2/groups/%s/artifacts/%s" % (registry, g, i)
        out["group"] = a.get("groupId") or "default"
        vs = json.loads(get(base + "/versions?limit=500&order=asc&orderby=createdOn")).get("versions", [])
        out["versions"] = len(vs)
        for key, v in (("latest", vs[-1] if vs else None), ("previous", vs[-2] if len(vs) > 1 else None)):
            if v is not None:
                out[key] = get("%s/versions/%s" % (base, urllib.parse.quote(str(v["version"]), safe="")))
        for scope, url in (("artifact", base + "/rules/COMPATIBILITY"), ("global", registry + "/apis/registry/v2/admin/rules/COMPATIBILITY")):
            try:
                out["rule"] = json.loads(get(url)).get("config"); out["rule_scope"] = scope
                break
            except Exception:
                continue
    except Exception as e:
        out["error"] = "Registry を読めませんでした: %s" % str(e)[:120]
        out["unreachable"] = True            # 「ない」のではなく、「確かめられなかった」
    return out


def summarize(info, mode="BACKWARD"):
    """画面に出す要約。最新と 1 つ前があれば、互換性もチェックする。"""
    r = dict(artifact=info["artifact"], versions=info["versions"], rule=info["rule"], rule_scope=info["rule_scope"], error=info["error"], unreachable=info.get("unreachable", False),
             fields=fields_of(info["latest"]) if info["latest"] else [], check=None)
    if info["latest"] and info["previous"]:
        r["check"] = check(info["previous"], info["latest"], info["rule"] if info["rule"] in MODES else mode)
    return r
