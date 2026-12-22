"""用語の関係 (calculatedFrom) の自動承認。既定はオフ。

自動にしてよいのは、規則で決まる関係だけ:
  - Flink SQL の読み取り (lineage.json) から作った候補で (source == "flink-sql")、
  - 関係の種類が calculatedFrom で、
  - 今回の呼び出しで新しく作られた提案 (却下済み・承認済み・以前から開いているものは、触らない)。
説明文からの推測 (partOf / relatedTo) は、人が文を読んで承認する。ここでは、扱わない。

守り:
  - 環境変数 AUTO_APPROVE に `glossary_calculated_from` を入れたときだけ動く (既定: 空 = 動かない)。
  - 1 回の呼び出しの上限 AUTO_APPROVE_MAX_RUN (既定 10)、24 時間の上限 AUTO_APPROVE_MAX_DAY (既定 30)。超えた分は、人の承認待ちのまま。
  - 書き込みに失敗したら、そこで止める。失敗した提案も、人の承認待ちのまま。
  - 承認者は `auto`、理由に根拠を書く。人の承認と、区別できる。
"""
import os

RULE = "glossary_calculated_from"
WHO = "auto"
REASON = "SQL から決まる関係: Flink SQL の INSERT INTO ... FROM で、出力トピックが入力トピックを読んでいる (自動承認)"


def enabled(env=None):
    env = os.environ if env is None else env
    return RULE in {x.strip() for x in (env.get("AUTO_APPROVE") or "").split(",") if x.strip()}


def _int(env, key, default):
    try: return max(0, int(env.get(key) or default))
    except ValueError: return default


def eligible(p, source):
    """(自動にしてよいか, 理由)。"""
    if source != "flink-sql": return False, "SQL の読み取りから作った候補ではない"
    if p.get("kind") != "glossary_relation": return False, "用語の関係ではない"
    act = p.get("action") or {}
    if act.get("type") != "om_relation" or act.get("relation") != "calculatedFrom": return False, "calculatedFrom ではない"
    if p.get("status") != "open": return False, "承認待ちではない"
    return True, ""


def run(new, source, write, approve, done_today, env=None):
    """new: 今回新しく作られた提案。write(p): OpenMetadata に書く。approve(p, reason): 承認にする。done_today(): 24 時間の自動承認の数。
    戻り値: dict(enabled, approved=[id], skipped=[(id, 理由)], error)。"""
    env = os.environ if env is None else env
    res = dict(enabled=enabled(env), approved=[], skipped=[], error="")
    if not res["enabled"]: return res
    per_run, per_day = _int(env, "AUTO_APPROVE_MAX_RUN", 10), _int(env, "AUTO_APPROVE_MAX_DAY", 30)
    day = done_today()
    for p in new:
        ok, why = eligible(p, source)
        if not ok: res["skipped"].append((p["id"], why)); continue
        if len(res["approved"]) >= per_run: res["skipped"].append((p["id"], "1 回の上限 (%d 件) を超えた" % per_run)); continue
        if day + len(res["approved"]) >= per_day: res["skipped"].append((p["id"], "24 時間の上限 (%d 件) を超えた" % per_day)); continue
        try:
            write(p)                                  # 先に書く (失敗したら承認しない)
            approve(p, REASON)
            res["approved"].append(p["id"])
        except Exception as e:
            res["error"] = "%s: %s" % (p["id"], str(e)[:200]); res["skipped"].append((p["id"], "書き込みに失敗"))
            break                                     # 失敗したら止める。残りは、人の承認待ちのまま
    return res
