"""過去事例の検索 (決定論)。承認・却下・解消した提案の記録から、いまの提案に似た過去の判断を探す。

- 材料: watch の提案 (status が approved / rejected / resolved) と、その decision (結果・理由・リスク)。
- 近さ: 同じ種類 / 同じ対象 (artifact・topic・アプリ名) / 同じサイト / タイトル・詳細の文字 2-gram の重なり。
  どの理由で似ていると判断したか (why) も返す。AI は使わない。
- 出すもの: 結果・理由 (人が書いた短文)・日時・リスクだけ。判断した人の名前、仕様書由来の長い文章は出さない。
- 画面に出すだけで、チャットのプロンプトには入れない (プロンプト注入の防止)。
"""
import re

import watch

DONE = ("approved", "rejected", "resolved")
MIN_SCORE = 0.25


def _grams(s):
    s = re.sub(r"\s+", "", str(s or "").lower())
    return {s[i:i + 2] for i in range(len(s) - 1)}


def _base(p):
    """対象の名前。key の「@」より前 (artifact / app 名)。トピックはそのもの。"""
    return str(p.get("key", "")).split("@")[0].lower()


def _text(p):
    return "%s %s" % (p.get("title", ""), p.get("detail", ""))


def _jac(a, b):
    return len(a & b) / len(a | b) if a and b else 0.0


def score(p, q):
    """p (いまの提案) と q (過去の提案) の近さ 0..1 と、その理由。"""
    s, why = 0.0, []
    if p.get("kind") == q.get("kind"):
        s += 0.25; why.append("同じ種類")
    if _base(p) and _base(p) == _base(q):
        s += 0.4; why.append("同じ対象 (%s)" % _base(p)[:40])
    if p.get("site") == q.get("site") and p.get("site") not in (None, "", "-"):
        s += 0.1; why.append("同じサイト (%s)" % p["site"])
    j = _jac(_grams(_text(p)), _grams(_text(q)))
    if j >= 0.2:
        s += 0.25 * min(1.0, j / 0.6); why.append("文面が近い")
    return min(1.0, s), why


def _case(q, sc=None, why=None):
    d = q.get("decision") or {}
    out = d.get("outcome") or q.get("status")
    return dict(id=q["id"], kind=q.get("kind"), site=q.get("site"), title=str(q.get("title", ""))[:120], outcome=out,
                reason=str(d.get("reason") or q.get("note") or "")[:200], risk=d.get("risk", ""),
                at=d.get("at") or q.get("resolved") or q.get("created"), score=round(sc, 2) if sc is not None else None, why=why or [])


def _past(st_props, exclude=None):
    return [q for q in st_props if q["status"] in DONE and q["id"] != exclude and q.get("kind") != "gpu_stall"]


def similar(p, props, limit=3):
    """p に似た過去の判断。結果が一貫しているか (同じ対象で承認と却下が混在していないか) も返す。"""
    res = []
    for q in _past(props, p.get("id")):
        sc, why = score(p, q)
        if sc >= MIN_SCORE and (_base(p) == _base(q) or "文面が近い" in why):
            res.append((sc, q, why))
    res.sort(key=lambda x: (-x[0], -(x[1].get("created") or 0)))
    cases = [_case(q, sc, why) for sc, q, why in res[:limit]]
    outs = {c["outcome"] for c in cases if c["outcome"] in ("approved", "rejected")}
    return dict(cases=cases, mixed=len(outs) > 1)


def search(q, props, kind="", limit=20):
    """自由な語での検索。語 (空白区切り) がすべて、題・詳細・理由・対象のどこかに含まれるものを、新しい順に返す。"""
    words = [w for w in re.split(r"\s+", str(q or "").lower().strip()) if w][:6]
    out = []
    for p in _past(props):
        if kind and p.get("kind") != kind:
            continue
        hay = ("%s %s %s %s" % (_text(p), p.get("key", ""), (p.get("decision") or {}).get("reason", ""), p.get("note", ""))).lower()
        if all(w in hay for w in words):
            out.append(p)
    out.sort(key=lambda p: -((p.get("decision") or {}).get("at") or p.get("resolved") or p.get("created") or 0))
    return [_case(p) for p in out[:limit]]


def attach(props):
    """承認待ちの提案に、似た過去の判断を付ける (保存はしない。表示用)。"""
    for p in props:
        if p["status"] == "open":
            s = similar(p, props)
            if s["cases"]:
                p["similar"] = s
    return props
