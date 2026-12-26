"""FeedbackEvent の記録と、繰り返すミスのガードレールへの昇格候補 (rule_promotion) の起票。

- 記録元: CI の検証ゲート失敗 (POST /api/watch/feedback)、提案の承認・却下 (app.py が decision から自動で作る)
- 同じ ruleOrGateId が PROMO_WINDOW_DAYS 日以内に PROMO_THRESHOLD 回以上起きたら、昇格候補の提案を作る。
- 起票は自動、ルール・テンプレートの変更 (PR のマージ) は人が承認する。ここでは提案を作るだけで、ポリシーは書き換えない。
- 保存するのはルール ID・短い要約・参照 (artifactRef) のみ。実データ・PII の生値は受け取らない (長さと語彙を絞る)。
"""
import hashlib, json, os, re, threading, time

import pr_draft
import watch

FEEDBACK_FILE = os.environ.get("FEEDBACK_FILE", "/data/feedback.json")
PROMO_WINDOW_DAYS = int(os.environ.get("PROMO_WINDOW_DAYS", "30"))
PROMO_THRESHOLD = int(os.environ.get("PROMO_THRESHOLD", "3"))
MAX_EVENTS = 5000
CATEGORIES = ("ci_gate_failure", "pr_review_diff", "review_rejected", "llm_edited", "ops_incident")
SEVERITIES = ("low", "medium", "high")
TARGETS = ("ci_policy", "template", "agent_spec")          # 昇格先: OPA/CI ポリシー / Developer Hub テンプレート / エージェント出力仕様
TARGET_LABEL = {"ci_policy": "CI ポリシー (OPA 等)", "template": "Developer Hub テンプレート", "agent_spec": "エージェントの出力仕様"}
TEST_PRODUCT_RE = re.compile(r"-e2e-test$")      # 検証用のデータプロダクトの印。記録はするが、昇格の候補には数えない
_RULE_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,79}$")
_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
_LOCK = threading.RLock()


def _now():
    return int(time.time() * 1000)


def _s(v, n):
    return v[:n] if isinstance(v, str) else ""


def _load():
    try:
        return json.load(open(FEEDBACK_FILE))
    except Exception:
        return dict(events=[])


def _save(st):
    os.makedirs(os.path.dirname(FEEDBACK_FILE) or ".", exist_ok=True)
    tmp = FEEDBACK_FILE + ".tmp"
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as f:
        json.dump(st, f, ensure_ascii=False, indent=1)
    os.replace(tmp, FEEDBACK_FILE)


def default_target(rule):
    """ルール ID から、昇格先の既定を決める (イベントで明示されていればそちらを使う)。"""
    r = rule.upper()
    if r.startswith("TEMPLATE"):
        return "template"
    if r.startswith(("LLM-", "AGENT")):
        return "agent_spec"
    return "ci_policy"


def clean_event(ev):
    if not isinstance(ev, dict):
        raise ValueError("JSON オブジェクトで送ってください")
    cat = _s(ev.get("category"), 30)
    if cat not in CATEGORIES:
        raise ValueError("category が不正です: %s" % cat)
    rule = _s(ev.get("ruleOrGateId"), 80)
    if not _RULE_RE.match(rule):
        raise ValueError("ruleOrGateId が不正です (英数字と . _ : - のみ)")
    sev = _s(ev.get("severity"), 10)
    tgt = _s(ev.get("promoteTo"), 20)
    out = dict(category=cat, ruleOrGateId=rule, severity=sev if sev in SEVERITIES else "medium",
               promoteTo=tgt if tgt in TARGETS else default_target(rule),
               summary=_s(ev.get("summary"), 300).strip(), artifactRef=_s(ev.get("artifactRef"), 300))
    for k in ("domain", "dataProduct", "agentRunId"):
        v = _s(ev.get(k), 128)
        out[k] = v if _NAME_RE.match(v) else ""
    out["prNumber"] = ev["prNumber"] if isinstance(ev.get("prNumber"), int) and 0 < ev["prNumber"] < 10 ** 9 else None
    return out


def record(ev):
    """イベントを保存して、昇格候補があれば提案を作る。戻り値: (保存したイベント, 新しく作った提案 id の一覧)。"""
    e = clean_event(ev)
    ts = _now()
    e.update(ts=ts, promotedToRule=False,
             eventId="fb-" + hashlib.sha1(("%s|%s|%s|%s|%s" % (e["ruleOrGateId"], e["dataProduct"], e["prNumber"], e["artifactRef"], ts) + os.urandom(4).hex()).encode()).hexdigest()[:12])
    with _LOCK:
        st = _load()
        st["events"].append(e)
        st["events"] = st["events"][-MAX_EVENTS:]
        _save(st)
    return e, promote_candidates()


def from_decision(p, d):
    """承認・却下の記録 (decision) から FeedbackEvent を作る。却下と、AI の提案を人が直した/却下したときが対象。"""
    kind = p.get("kind", "other")
    ref = "proposal:%s" % p.get("id", "")
    out = []
    if d.get("outcome") == "rejected" and kind != "rule_promotion":
        out.append(dict(category="review_rejected", ruleOrGateId="REVIEW-REJECTED-%s" % kind, summary=d.get("reason") or p.get("title", ""), artifactRef=ref))
    llm = d.get("llm") or {}
    if llm.get("outcome") in ("edited", "rejected"):
        out.append(dict(category="llm_edited", ruleOrGateId="LLM-%s-%s" % (llm["outcome"].upper(), kind), artifactRef=ref,
                        summary="AI の提案を人が%s (修正 %s 件)" % ("直した" if llm["outcome"] == "edited" else "却下した", llm.get("edits", 0))))
    res = []
    for e in out:
        try:
            res.append(record(dict(e, severity=(d.get("risk") or "medium") if d.get("risk") in SEVERITIES else "medium", dataProduct=(p.get("event") or {}).get("app", "")))[0])
        except ValueError:
            pass
    return res


def _recent(events, now=None):
    cut = (now or _now()) - PROMO_WINDOW_DAYS * 86400 * 1000
    return [e for e in events if e["ts"] >= cut and not e.get("promotedToRule") and not TEST_PRODUCT_RE.search(e.get("dataProduct") or "")]


def candidates(events=None, now=None):
    """窓内で閾値以上起きたルールの一覧 (回数の多い順)。"""
    evs = _recent(events if events is not None else _load()["events"], now)
    g = {}
    for e in evs:
        g.setdefault(e["ruleOrGateId"], []).append(e)
    out = []
    for rule, es in g.items():
        if len(es) >= PROMO_THRESHOLD:
            out.append(dict(rule=rule, count=len(es), target=es[-1].get("promoteTo") or default_target(rule),
                            domains=sorted({e["domain"] for e in es if e["domain"]}), products=sorted({e["dataProduct"] for e in es if e["dataProduct"]})[:10],
                            last=max(e["ts"] for e in es), examples=[e["summary"] for e in es if e["summary"]][-3:]))
    return sorted(out, key=lambda c: -c["count"])


def promote_candidates():
    """閾値を超えたルールを、承認待ちの提案 (rule_promotion) にする。同じルールは 1 件 (処理済みは作り直さない)。"""
    made = []
    for c in candidates():
        tl = TARGET_LABEL.get(c["target"], c["target"])
        detail = "同じ指摘「%s」が %d 日以内に %d 回起きました。%s へのルール追加を検討してください。承認は『PR を作ってよい』という意味で、反映はレビュー後のマージで行います。" % (c["rule"], PROMO_WINDOW_DAYS, c["count"], tl)
        prompt = "承認済みの昇格候補 %s (昇格先: %s) について、提案の pr_draft のとおりに、下書き (Draft) の PR を作成してください。ブランチ: guardrail/%s。ルールの条件は雛形のままにし、マージはしないでください。" % (c["rule"], c["target"], pr_draft.slug(c["rule"]))
        with watch._LOCK:
            st = watch._load()
            n = len(st["proposals"])
            p = watch._add(st, "rule_promotion", "-", c["rule"], "ガードレール昇格候補: %s" % c["rule"], detail, targets=(c["target"],), prompt=prompt)
            if len(st["proposals"]) > n:
                p["promotion"] = dict(rule=c["rule"], target=c["target"], count=c["count"], examples=c["examples"])
                p["pr_draft"] = pr_draft.build(dict(c, window_days=PROMO_WINDOW_DAYS))      # 承認前に、何が作られるかを見せる (PR の作成は承認後・チャットボット)
                made.append(p["id"])
                st["updated"] = watch._now()
                watch._save(st)
    return made


def mark_promoted(rule):
    """昇格の提案が承認されたら、そのルールの過去イベントを昇格済みにする。"""
    with _LOCK:
        st = _load()
        n = 0
        for e in st["events"]:
            if e["ruleOrGateId"] == rule and not e.get("promotedToRule"):
                e["promotedToRule"] = True
                n += 1
        _save(st)
    return n


def summary():
    ev = _load()["events"]
    cut = _now() - PROMO_WINDOW_DAYS * 86400 * 1000
    win = [e for e in ev if e["ts"] >= cut]
    by = {}
    for e in win:
        by[e["ruleOrGateId"]] = by.get(e["ruleOrGateId"], 0) + 1
    recurring = sum(n for n in by.values() if n >= 2)
    return dict(window_days=PROMO_WINDOW_DAYS, threshold=PROMO_THRESHOLD, total=len(ev), in_window=len(win),
                recurring_issue_rate=round(recurring / len(win), 3) if win else None,       # 窓内で 2 回以上起きたルールの件数 / 全件数 (下がれば効いている)
                by_rule=dict(sorted(by.items(), key=lambda kv: -kv[1])[:20]), candidates=candidates(ev),
                recent=sorted(ev, key=lambda e: -e["ts"])[:50])


# ---------------- 自律改善の KPI (直近 N 週。7 日ごとの窓) ----------------
_OK_STATUS = ("Succeeded", "Completed", "")


def _med(a):
    a = sorted(a)
    return a[len(a) // 2] if a else None


def kpi(weeks=8, now=None):
    """週ごとの指標。分母が 0 の指標は None (画面は「データ不足」)。
    近似の指標を含む (正式な定義はコメント参照)。エージェントの PR は、まだ無いため、PR 単位の指標は出せない。"""
    now = (now or _now()) + 1        # 直近の窓に、今この瞬間のイベントも含める (窓は [開始, 終了) のため)
    W = 7 * 86400 * 1000
    wk = max(1, min(int(weeks), 26))
    starts = [now - (wk - i) * W for i in range(wk)]
    with _LOCK:
        events = _load()["events"]
    with watch._LOCK:
        props = watch._load()["proposals"]

    def win(i, t):
        return starts[i] <= t < starts[i] + W

    out = []
    for i, s in enumerate(starts):
        ev = [e for e in events if win(i, e["ts"])]
        by = {}
        for e in ev:
            by[e["ruleOrGateId"]] = by.get(e["ruleOrGateId"], 0) + 1
        recur = sum(n for n in by.values() if n >= 2)
        api = [p for p in props if p.get("kind") == "api_change" and win(i, p.get("created", 0))]
        ok = [p for p in api if (p.get("event") or {}).get("changeType") != "detect-failed" and (p.get("event") or {}).get("pipelineStatus", "") in _OK_STATUS]
        dec = [p["decision"] for p in props if p.get("decision") and win(i, p["decision"].get("at", 0))]
        llm = [d["llm"] for d in dec if d.get("llm")]
        unch = [x for x in llm if x.get("outcome") == "unchanged"]
        out.append(dict(
            start=s, events=len(ev),
            recurring_issue_rate=round(recur / len(ev), 3) if ev else None,                     # 同じルールの指摘が、窓内で 2 回以上だった割合
            detect_ci_success_rate=round(len(ok) / len(api), 3) if api else None,               # 近似: API 変更の検知 CI が成功した割合 (エージェントの PR の「初回 CI 通過率」ではない)
            llm_match_rate=round(len(unch) / len(llm), 3) if llm else None,                     # AI の提案が修正なしで承認された割合
            llm_avg_edits=round(sum(x.get("edits", 0) for x in llm) / len(llm), 2) if llm else None,   # 近似: 人が直した件数の平均 (「人間の修正量」)
            median_decision_seconds=_med([d["seconds"] for d in dec if d.get("seconds") is not None]),   # 近似: 提案から承認・却下までの時間 (「オンボーディングのリードタイム」ではない)
            decided=len(dec), llm_decided=len(llm)))
    promo = [p for p in props if p.get("kind") == "rule_promotion"]
    top = {}
    for e in events:
        if e["ts"] >= starts[0]:
            top[e["ruleOrGateId"]] = top.get(e["ruleOrGateId"], 0) + 1
    return dict(weeks=out, window_days=7,
                promotions=dict(open=sum(p["status"] == "open" for p in promo), approved=sum(p["status"] == "approved" for p in promo),
                                rejected=sum(p["status"] == "rejected" for p in promo)),
                top_rules=sorted(top.items(), key=lambda kv: -kv[1])[:10],
                not_measured=["エージェントが作った PR の初回 CI 通過率 (PR を作るエージェントが未稼働)", "データプロダクト化のリードタイム (オンボーディング機能が未実装)"])


# ---- 配備前に止めた変更 (F-26) ----
def blocked(products, apps, terms):
    """CI が止めた変更を新しい順に返し、影響を受ける下流 (プロダクトと利用者) を付ける。"""
    import impact
    names = {a["id"]: a.get("name") or a["id"] for a in apps}
    titles = {p["id"]: p.get("title") or p["id"] for p in products}
    out = []
    for e in reversed(_load()["events"]):
        if e.get("category") != "ci_gate_failure" or not e.get("dataProduct"):
            continue
        item = {k: e.get(k) for k in ("eventId", "ts", "dataProduct", "ruleOrGateId", "summary", "artifactRef", "decision")}
        item["affected"] = None                                   # 起点が分からないときは「特定できない」(影響なしとは区別する)
        for start in (e["dataProduct"], e["dataProduct"].replace("quarkusdroneshop-", "")):
            try:
                r = impact.analyze(start, products, apps, terms)
            except ValueError:
                continue
            item["affected"] = dict(products=[titles.get(x["id"], x["id"]) for x in r["products"]],
                                    apps=[names.get(x["id"], x["id"]) for x in r["apps"]])
            break
        out.append(item)
        if len(out) == 100:
            break
    return out


def reject(event_id, reason, who):
    """所有者が、止めた変更を却下した記録を残す。"""
    reason = _s(reason, 500).strip()
    if not reason:
        raise ValueError("却下の理由を入力してください")
    with _LOCK:
        st = _load()
        e = next((x for x in st["events"] if x.get("eventId") == event_id and x.get("category") == "ci_gate_failure"), None)
        if e is None or e.get("decision"):
            raise KeyError("対象の変更がありません (記録済み)")
        e["decision"] = dict(outcome="rejected", reason=reason, by=who, ts=_now())
        _save(st)
    return e
