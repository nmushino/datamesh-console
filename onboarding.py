"""既存の Kafka Topic を、データプロダクトにする依頼 (topic_onboarding) の受け口。

- 入力 (確定値) は、画面または Developer Hub から受け取り、ここで厳しく検証する。AI に決めさせない (domain / owner / visibility / output_topic)。
- 依頼は承認待ちの提案にする。承認 = 「PR を作ってよい」。PR の作成・Topic・ACL・OpenMetadata への反映は、承認後に、承認制のチャットボットと CD が行う。
- 提案には、機械で確かめた項目 (auto_checks)・リスク・PR の下書き (data-product.yaml・マッピング雛形・根拠の文書) を付ける。
  マッピングの中身 (項目の対応・変換) と PII の判定は、人が決める点として明示する。仮定で埋めない。
"""
import threading, time
import json, re

import passthrough
import schema_compat
import watch

_ID = re.compile(r"^[a-z0-9][a-z0-9-]{0,62}$")
_TOPIC = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,200}$")
_OWNER = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,79}$")
VISIBILITY = ("internal", "internal-restricted", "confidential")
COMPAT = ("BACKWARD", "FORWARD", "FULL")
PII = ("no", "yes", "unknown")


def _s(v, n):
    return v.strip()[:n] if isinstance(v, str) else ""


def _int(v, lo, hi):
    return v if isinstance(v, int) and not isinstance(v, bool) and lo <= v <= hi else None


def clean_request(b, domains):
    """検証して、整えた依頼を返す。不正なら ValueError (画面・API に、そのまま返す)。"""
    if not isinstance(b, dict):
        raise ValueError("JSON オブジェクトで送ってください")
    name = _s(b.get("name"), 80)
    if not _ID.match(name):
        raise ValueError("name は英小文字・数字・ハイフンのみ、63 文字以内にしてください")
    domain = _s(b.get("domain"), 40)
    if domain not in domains:
        raise ValueError("未知のドメインです: %s" % (domain or "(空)"))
    owner = _s(b.get("owner"), 80)
    if not _OWNER.match(owner):
        raise ValueError("owner が不正です (例: group:order-platform-team)")
    vis = _s(b.get("visibility"), 30)
    if vis not in VISIBILITY:
        raise ValueError("visibility は %s のいずれかです" % " / ".join(VISIBILITY))
    purpose = _s(b.get("purpose"), 300)
    if not purpose:
        raise ValueError("purpose (公開の目的) を書いてください")
    site = _s(b.get("site"), 1).upper()
    if site not in ("A", "B", "C"):
        raise ValueError("site は A / B / C です")
    src = _s(b.get("source_topic"), 201)
    if not _TOPIC.match(src):
        raise ValueError("source_topic が不正です")
    out = _s(b.get("output_topic"), 100) or "dataproduct-" + name
    if not re.match(r"^dataproduct-[a-z0-9-]{1,80}$", out):
        raise ValueError("output_topic は dataproduct- で始まる英小文字・数字・ハイフンにしてください")
    comp = _s(b.get("compatibility_mode"), 10) or "BACKWARD"
    if comp not in COMPAT:
        raise ValueError("compatibility_mode は %s のいずれかです" % " / ".join(COMPAT))
    pii = _s(b.get("contains_pii"), 10) or "unknown"
    if pii not in PII:
        raise ValueError("contains_pii は %s のいずれかです" % " / ".join(PII))
    cons = []
    for c in (b.get("existing_consumers") if isinstance(b.get("existing_consumers"), list) else [])[:20]:
        if isinstance(c, dict) and _s(c.get("name"), 100):
            cons.append(dict(name=_s(c.get("name"), 100), usage=_s(c.get("usage"), 200)))
    sla = dict(freshness_seconds=_int((b.get("sla") or {}).get("freshness_seconds") if isinstance(b.get("sla"), dict) else None, 1, 10 ** 7),
               availability_percent=(b["sla"].get("availability_percent") if isinstance(b.get("sla"), dict) and isinstance(b["sla"].get("availability_percent"), (int, float))
                                     and not isinstance(b["sla"].get("availability_percent"), bool) and 0 < b["sla"]["availability_percent"] <= 100 else None))
    return dict(name=name, domain=domain, owner=owner, visibility=vis, purpose=purpose, site=site, source_topic=src, output_topic=out,
                compatibility_mode=comp, contains_pii=pii, existing_consumers=cons, sla=sla,
                masked_sample_ref=_s(b.get("masked_sample_ref"), 300))


def schema_info(req, registry_url):
    """元の Topic のスキーマを Registry から取り、要約 (項目・適用中の互換性ルール・直近の互換性) を返す。取れなければ None。"""
    if not registry_url:
        return None
    t = req["source_topic"]
    names = []
    for n in (t, t.replace("_", "-")):          # Topic は component_stock_current、Artifact は component-stock-current-value のように、_ と - が違うことがある
        for aid in (n + "-value", n):
            if aid not in names: names.append(aid)
    for aid in names:
        info = schema_compat.fetch(registry_url, aid)
        if not info["error"]:
            out = schema_compat.summarize(info, req["compatibility_mode"])
            out["format_hint"] = "avro-confluent" if aid.endswith("-value") else "unknown"      # <topic>-value は、Flink / Confluent 形式の Avro の登録。ほかは、JSON の説明の可能性がある
            out["latest_text"] = info.get("latest") or ""                                       # 生成に使う。提案には、保存しない (ingest で取り除く)
            return out
        if info.get("unreachable"): break       # 読めないなら、他の名前を試しても同じ
    return dict(artifact=t + "-value", versions=0, rule=None, rule_scope="", error=info["error"], unreachable=bool(info.get("unreachable")), fields=[], check=None)


def auto_checks(req, st, product_ids, outputs, schema=None, affected=()):
    """機械で確かめる項目。取得できなかったものは None (未確認)。st は watch の状態 (snapshot の Kafka / スキーマ一覧)。"""
    kafka = (st.get("snapshot", {}).get("kafka") or {}).get(req["site"])
    reg = (st.get("snapshot", {}).get("registry") or {}).get(req["site"])
    return dict(
        topic_found=(req["source_topic"] in kafka) if kafka is not None else None,
        schema_found=(None if schema.get("unreachable") else not schema["error"]) if schema is not None else (any(a.startswith(req["source_topic"]) for a in reg) if reg is not None else None),    # Apicurio の artifactId は <topic>-value などの形
        compat_rule_matches=(schema["rule"] == req["compatibility_mode"]) if schema and schema.get("rule") else None,    # Registry に適用中のルールが、依頼の互換性と同じか
        source_recent_change_compatible=schema["check"]["compatible"] if schema and schema.get("check") else None,       # 元のスキーマの直近の変更が、互換だったか
        has_detected_consumers=bool(affected),
        name_free=req["name"] not in product_ids,
        output_topic_free=req["output_topic"] not in outputs,
        has_existing_consumers=bool(req["existing_consumers"]),
        pii_decided=req["contains_pii"] != "unknown")


def risk(req, checks):
    """high: 既存の利用者がいる / PII 不明・あり / 公開名が衝突 / Topic が見つからない。medium: 機械で確認できない項目がある。"""
    if checks["has_existing_consumers"] or checks.get("has_detected_consumers") or checks.get("source_recent_change_compatible") is False or checks.get("compat_rule_matches") is False or req["contains_pii"] != "no" or not checks["name_free"] or not checks["output_topic_free"] or checks["topic_found"] is False:
        return "high"
    if checks["topic_found"] is None or checks["schema_found"] is not True:
        return "medium"
    return "low"


def _q(v):
    return json.dumps(v, ensure_ascii=False)       # JSON の文字列は、YAML のスカラーとして、そのまま有効


def _yaml_product(r):
    sla = r["sla"]
    lines = ["apiVersion: dataproduct.io/v1alpha1", "kind: DataProduct", "metadata:", "  name: %s" % r["name"], "  domain: %s" % r["domain"], "  owner: %s" % _q(r["owner"]),
             "  tags: [kafka, topic-onboarding]", "spec:", "  purpose: %s" % _q(r["purpose"]), "  visibility: %s" % r["visibility"],
             "  inputs:", "    - kind: kafka-topic", "      site: %s" % r["site"], "      topic: %s" % _q(r["source_topic"]),
             "  outputs:", "    - kind: kafka-topic", "      topic: %s" % _q(r["output_topic"]), "      schema_compatibility: %s" % r["compatibility_mode"],
             "  pii:", "    contains_pii: %s      # unknown のままではマージしない (人が決める)" % r["contains_pii"]]
    if r["masked_sample_ref"]:
        lines.append("    masked_sample_ref: %s" % _q(r["masked_sample_ref"]))
    lines += ["  sla:", "    freshness_seconds: %s" % (sla["freshness_seconds"] if sla["freshness_seconds"] is not None else "null    # 人が決める"),
              "    availability_percent: %s" % (sla["availability_percent"] if sla["availability_percent"] is not None else "null    # 人が決める")]
    if r["existing_consumers"]:
        lines.append("  existing_consumers:    # 既存の利用の追認 (契約化) と、新規公開は分けて扱う")
        for c in r["existing_consumers"]:
            lines.append("    - {name: %s, usage: %s}" % (_q(c["name"]), _q(c["usage"])))
    else:
        lines.append("  existing_consumers: []")
    return "\n".join(lines) + "\n"


def _yaml_mapping(r):
    return """# 下書き: %(src)s (%(site)s サイト) → %(out)s の項目の対応。中身は、人が決めて書く (AI の下書きを入れる場合も、レビュー必須)。
mapping:
  sourceTopic: %(sq)s
  targetTopic: %(oq)s
  rules: []        # TODO(人が決める): [{source: <項目>, target: <項目>, transform: <変換>, pii: <true|false>}]
  # 事前条件 (入力の前提) と事後条件 (出力が必ず満たすこと) も、ここに書く
  preconditions: []
  postconditions: []
""" % dict(src=r["source_topic"], site=r["site"], out=r["output_topic"], sq=_q(r["source_topic"]), oq=_q(r["output_topic"]))


def _doc(r, checks, rk, affected=(), pt=None):
    def mark(v):
        return "未確認" if v is None else ("OK" if v else "NG")
    return """# データプロダクト: %(name)s

既存の Kafka Topic `%(src)s` (%(site)s サイト) を、データプロダクトとして公開する依頼 (Datamesh Console の topic_onboarding)。

## 機械で確かめた項目
- 元の Topic が存在する: %(t)s
- スキーマ (Apicurio) がある: %(s)s
- データプロダクト名が未使用: %(n)s
- 出力 Topic 名が未使用: %(o)s
- 既存の利用者 (入力): %(c)s
- 元の Topic を読んでいる既存のデータプロダクト・アプリ (自動検出): %(a)s
- Registry の互換性ルールが依頼と同じ: %(cr)s
- 元のスキーマの直近の変更が互換: %(sc)s
- リスク: **%(rk)s**
- 全項目コピーの配備物: %(pt)s

## 人が決める点 (仮定で埋めていない)
- [ ] 項目の対応と変換 (`mappings/` の rules)
- [ ] PII の有無と、マスクする項目 (contains_pii=%(pii)s)。全項目コピーは、個人情報を、そのまま出力 Topic に流す
- [ ] SLA (鮮度・可用性)
- [ ] 既存の利用者がいる場合: 追認 (契約化) と、新規公開の分け方、移行の手順
- [ ] 1 Topic = 1 データプロダクトでよいか (複数 Topic の束ねや、ストリーム加工が要るか)
""" % dict(name=r["name"], src=r["source_topic"], site=r["site"], t=mark(checks["topic_found"]), s=mark(checks["schema_found"]),
           n=mark(checks["name_free"]), o=mark(checks["output_topic_free"]), c="あり (%d 件)" % len(r["existing_consumers"]) if r["existing_consumers"] else "なし",
           rk=rk, pii=r["contains_pii"], a=", ".join(affected) or "なし",
           pt=("生成した (%d 列。変換・マスキングなし。キーは引き継がない)" % pt["columns"]) if pt and pt.get("supported") else ("生成していない: %s" % ((pt or {}).get("reason") or "未確認")), cr=mark(checks.get("compat_rule_matches")), sc=mark(checks.get("source_recent_change_compatible")))


def build_draft(r, checks, rk, affected=(), pt=None):
    base = "onboarding/%s" % r["name"]
    return dict(target="dataproduct", repo_hint="データプロダクトの定義を置くリポジトリ", branch="dataproduct/%s" % r["name"], draft=True,
                title="dataproduct: %s を追加する (下書き)" % r["name"],
                body="## 概要\n既存の Kafka Topic `%s` (%s サイト) を、データプロダクト `%s` として公開する下書き PR。\n\n## レビューしてほしい点\n- 項目の対応・PII・SLA は、雛形のまま (人が決める)。決まるまでマージしない。\n- リスク: **%s**。詳細は `%s/README.md`。\n" % (r["source_topic"], r["site"], r["name"], rk, base),
                files=[dict(path="%s/data-product.yaml" % base, content=_yaml_product(r)),
                       dict(path="%s/mappings/%s-to-%s.yaml" % (base, re.sub(r"[^A-Za-z0-9._-]", "_", r["source_topic"])[:80], r["output_topic"]), content=_yaml_mapping(r)),
                       dict(path="%s/README.md" % base, content=_doc(r, checks, rk, affected, pt))] + list((pt or {}).get("files") or []))


MAX_BODY = 20000          # 依頼 1 件の本文の上限 (バイト)。正しい依頼は 2 KB 程度
MAX_OPEN = 30             # 未処理の依頼の上限。超えたら、人が捌くまで受け付けない


class RateLimiter:
    """受け口 (認証なし) への連投を止める、単純な窓方式。key ごとと、全体の両方で数える。"""
    def __init__(self, per_key=10, total=30, window=60):
        self.per_key, self.total, self.window = per_key, total, window
        self._hits = {}
        self._lock = threading.Lock()

    def allow(self, key, now=None):
        now = time.time() if now is None else now
        with self._lock:
            for k in list(self._hits):
                self._hits[k] = [t for t in self._hits[k] if now - t < self.window]
                if not self._hits[k]: del self._hits[k]
            if sum(len(v) for v in self._hits.values()) >= self.total: return False
            h = self._hits.setdefault(key, [])
            if len(h) >= self.per_key: return False
            h.append(now)
            return True


def ingest(b, domains, product_ids, outputs, registry_url="", affected=()):
    """依頼を検証して、承認待ちの提案にする。同じデータプロダクト名の未処理の依頼は、1 件にまとめる。"""
    r = clean_request(b, domains)
    schema = schema_info(r, registry_url)          # ネットワークを使うので、ロックの外で取る
    latest = (schema or {}).pop("latest_text", "") if schema else ""
    pt = passthrough.build(r, latest, (schema or {}).get("format_hint", "unknown")) if schema else dict(supported=False, reason="Registry を確かめられないため、作りません", files=[], columns=0)
    affected = sorted(set(str(x)[:100] for x in affected))[:30]
    with watch._LOCK:
        st = watch._load()
        opened = [x for x in st["proposals"] if x["kind"] == "topic_onboarding" and x["status"] == "open"]
        if len(opened) >= MAX_OPEN and not any(x["key"] == r["name"] for x in opened):
            raise ValueError("未処理の依頼が %d 件を超えています。承認か却下で減らしてから、出し直してください" % MAX_OPEN)
        checks = auto_checks(r, st, product_ids, outputs, schema, affected)
        rk = risk(r, checks)
        prompt = "承認済みのデータプロダクト化の依頼 %s (元の Topic: %s) について、提案の pr_draft のとおりに、下書き (Draft) の PR を作成してください。ブランチ: dataproduct/%s。項目の対応・PII・SLA は雛形のままにし、マージはしないでください。" % (r["name"], r["source_topic"], r["name"])
        watch._rearm(st, "topic_onboarding", "-", r["name"])      # 却下・承認済みの同名の依頼は、直して出し直せる
        p = watch._add(st, "topic_onboarding", "-", r["name"], "%s (元の Topic: %s)" % (r["name"], r["source_topic"]),
                       "既存の Topic %s (%sサイト) を、データプロダクト %s として公開する依頼です。承認すると、下書き (Draft) の PR を作ってよい、という意味になります。項目の対応・PII・SLA は、PR のレビューで人が決めます。" % (r["source_topic"], r["site"], r["name"]),
                       targets=("developerhub", "openmetadata"), prompt=prompt)
        if p["status"] == "open":                                  # 未処理の同名の依頼は、最新の内容に更新する
            if p.get("event") and p["event"] != r and p.get("pipeline"):      # 内容が変わったら、前の検査の結果は、古い (回数は引き継ぐ)
                p["pipeline"] = dict(status="stale", runs=(p["pipeline"] or {}).get("runs", 0), run=(p["pipeline"] or {}).get("run"))
            p["event"] = r
            p["review"] = dict(risk=rk, auto_checks=checks, schema=schema, affected_consumers=affected,
                               pass_through=dict(supported=pt["supported"], reason=pt["reason"], columns=pt["columns"], files=[f["path"] for f in pt["files"]]))
            p["pr_draft"] = build_draft(r, checks, rk, affected, pt)
            st["updated"] = watch._now()
            watch._save(st)
        return p


# ---------------- 承認の条件と記録 (承認 = 「検査したコミットを、Sync してよい」) ----------------
def pii_suspects(p):
    """スキーマの項目名から、PII の疑いのあるもの (画面に出している pii_suspect と同じ)"""
    return [f["name"] for f in ((p.get("review") or {}).get("schema") or {}).get("fields", []) if f.get("pii_suspect")]


def approval_gate(p, body):
    """承認してよいか確かめて、承認の記録を返す。満たさなければ ValueError (理由は、そのまま画面に出す)。
    - PII の有無を、承認する人が決める (依頼者の申告とは別。未選択は、承認できない)
    - 検査 (パイプライン) が通っていて、検査したコミットが、Developer Hub が伝えたコミットと同じこと
    - 「含む」は、全項目コピーを Sync できない (個人情報が、そのまま出力 Topic に流れるため)
    - 「含まない」でも、PII らしい項目名があれば、判断の理由を書く"""
    body = body if isinstance(body, dict) else {}
    pii = body.get("pii")
    if pii not in ("no", "yes"):
        raise ValueError("PII の有無 (含む / 含まない) を、選んでください")
    pl = p.get("pipeline") or {}
    st = pl.get("status")
    if st != "done":
        raise ValueError("検査 (パイプライン) の結果が出ていません (%s)。コミットして検査を動かしてください" % {"running": "実行中", "stale": "依頼の内容が変わって、古くなりました", "error": "検査が失敗しました", None: "まだ動いていません"}.get(st, st))
    if not pl.get("ok"):
        raise ValueError("検査で、止める項目があります。内容を直して、出し直してください")
    if pl.get("commit_matches") is False:
        raise ValueError("検査したコミットが、Developer Hub が伝えたコミットと違います。ブランチが書き換わった可能性があります。確認して、出し直してください")
    pt = (p.get("review") or {}).get("pass_through") or {}
    deployable = bool(pt.get("supported"))
    reason = " ".join(str(body.get("pii_reason") or "").split())[:200]
    sus = pii_suspects(p)
    if pii == "yes" and deployable:
        raise ValueError("個人情報を含む Topic の全項目コピーは、承認できません。マスキングを入れたマッピングを、人が書いてください (この依頼は、却下してください)")
    if pii == "no" and sus and len(reason) < 5:
        raise ValueError("PII らしい項目名 (%s) があります。「含まない」と判断した理由を、書いてください" % ", ".join(sus[:5]))
    r = p["event"]
    return dict(name=r["name"], site=r["site"], branch="dataproduct/%s" % r["name"], commit=pl["commit"], source_topic=r["source_topic"], compat=r["compatibility_mode"], pii=pii, pii_reason=reason,
                deployable=deployable and pii == "no", approved_at=watch._now())


def record_approval(pid, approval):
    with watch._LOCK:
        st = watch._load()
        p = next((x for x in st["proposals"] if x["id"] == pid), None)
        if not p: return None
        p["approval"] = approval
        st["updated"] = watch._now()
        watch._save(st)
        return p


def approved_for_site(site):
    """サイト側のリリースが取りに来る一覧: 承認済みで、Sync してよく (deployable)、まだ報告 (release) の無いもの。
    承認した人の名前は、出さない。"""
    with watch._LOCK:
        ps = watch._load()["proposals"]
    return [dict(id=p["id"], name=a["name"], site=a["site"], branch=a["branch"], commit=a["commit"], source_topic=a.get("source_topic", ""), compat=a.get("compat", ""), pii=a["pii"], approved_at=a["approved_at"])
            for p in ps if p["kind"] == "topic_onboarding" and p["status"] == "approved"
            for a in [p.get("approval") or {}] if a.get("deployable") and a.get("site") == site and not p.get("release")]


def record_release(pid, status, message=""):
    """サイト側のリリースの報告。自動のやり直しはしないので、報告があった依頼は、一覧から外れる"""
    if status not in ("synced", "failed", "blocked", "merged"):
        raise ValueError("status は synced / failed / blocked / merged のどれかです")
    with watch._LOCK:
        st = watch._load()
        p = next((x for x in st["proposals"] if x["id"] == pid and x["kind"] == "topic_onboarding"), None)
        if not p or p["status"] != "approved" or not (p.get("approval") or {}).get("deployable"):
            raise ValueError("対象の依頼が、承認済み (Sync 可) ではありません")
        if status == "merged":                       # Sync 済みの依頼が、main に取り込まれた (サイト側が、Application を main に付け替えた)
            rel = p.get("release") or {}
            if rel.get("status") not in ("synced", "merged"):
                raise ValueError("Sync 済みの依頼だけ、main への取り込みを報告できます")
            rel.update(status="merged", merged_at=watch._now(), message=str(message or "")[:240])
            p["release"] = rel; st["updated"] = watch._now(); watch._save(st)
            return rel
        if p.get("release"):
            raise ValueError("すでに報告があります (%s)" % p["release"].get("status"))
        p["release"] = dict(status=status, message=str(message or "")[:240], at=watch._now())
        st["updated"] = watch._now()
        watch._save(st)
        return p["release"]


def retry_release(pid):
    """止まった (blocked / failed) リリースを、人が、もう一度試せるようにする (承認の記録は、そのまま。報告だけを消して、承認済みの一覧に戻す)。
    自動のやり直しではない: 呼べるのは、承認の権限のある人だけ。原因を直してから使う。"""
    with watch._LOCK:
        st = watch._load()
        p = next((x for x in st["proposals"] if x["id"] == pid and x["kind"] == "topic_onboarding"), None)
        rel = (p or {}).get("release") or {}
        if not p or p["status"] != "approved" or rel.get("status") not in ("blocked", "failed"):
            raise ValueError("止まったリリース (blocked / failed) のある、承認済みの依頼ではありません")
        p.setdefault("release_history", []).append(rel)
        del p["release"]
        st["updated"] = watch._now()
        watch._save(st)
        return p["release_history"][-1]


def close_release(pid, note=""):
    """Sync 済みで、main に取り込まれないまま、不要になった依頼 (Application を削除した・取り込まない) を、マージ待ちの一覧から外す。
    承認の記録と Sync の記録は残す (status を closed にするだけ)。Application の削除や、ブランチの削除は、しない (人が、別に行う)"""
    with watch._LOCK:
        st = watch._load()
        p = next((x for x in st["proposals"] if x["id"] == pid and x["kind"] == "topic_onboarding"), None)
        rel = (p or {}).get("release") or {}
        if not p or p["status"] != "approved" or rel.get("status") != "synced":
            raise ValueError("main へのマージ待ち (Sync 済み・未取り込み) の依頼ではありません")
        rel.update(status="closed", closed_at=watch._now(), close_note=" ".join(str(note or "").split())[:200])
        p["release"] = rel
        st["updated"] = watch._now()
        watch._save(st)
        return rel
