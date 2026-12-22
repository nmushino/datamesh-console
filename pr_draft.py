"""ガードレール昇格の PR 案 (rule_promotion) を、決まった形で作る。AI は使わず、同じ入力なら同じ出力になる。

作るのは下書きだけ: ファイル一式・ブランチ名・PR のタイトルと本文。PR の作成と push は、承認後に、承認制のチャットボットが行う。
ルールの中身 (何を禁止するか) は、繰り返された指摘だけからは決められないので、雛形と「人が決める点」を明示する。仮定で埋めない。
"""
import json
import re

REPO_HINT = {"ci_policy": "policy (OPA / Rego) を置くリポジトリ", "template": "Developer Hub のテンプレートのリポジトリ", "agent_spec": "datamesh-ai-agent-platform (エージェントの出力仕様)"}
DIR = {"ci_policy": "policy", "template": "templates", "agent_spec": "agent-spec"}


def slug(rule):
    s = re.sub(r"[^a-z0-9]+", "-", rule.lower()).strip("-")
    return (s or "rule")[:60].strip("-")


def _evidence(c):
    lines = ["- ルール ID: `%s`" % c["rule"], "- 回数: %d 回 / %d 日以内" % (c["count"], c["window_days"])]
    if c.get("products"): lines.append("- データプロダクト: " + ", ".join("`%s`" % p for p in c["products"]))
    if c.get("domains"): lines.append("- ドメイン: " + ", ".join("`%s`" % d for d in c["domains"]))
    for e in (c.get("examples") or [])[:3]: lines.append("- 例: " + e.replace("\n", " ")[:200])
    return "\n".join(lines)


def _pkg(sl):
    """Rego のパッケージ名。数字で始まる名前・予約語 (null / true など) を避けるため、必ず g_ を付ける。"""
    return "g_" + sl.replace("-", "_")


def _q(v):
    """Rego の文字列の中身に入れる。引用符・バックスラッシュ・改行を、JSON のエスケープにする (Rego の文字列と同じ規則)。"""
    return json.dumps(str(v), ensure_ascii=False)[1:-1]


def _rego(c, sl):
    return """# 下書き: %(rulec)s の再発 (%(n)d 回) を防ぐポリシーの雛形。条件は、人が決めて書く。
# input の構造は、まだ決まっていない (data-product.yaml を JSON にしたものを想定)。人が決める。
package datamesh.guardrails.%(pkg)s

import rego.v1

# TODO(人が決める): 何を違反とするか。下の条件は常に偽で、何も拒否しない。
deny contains msg if {
	false
	msg := "%(rule)s: <違反の説明を書く>"
}
""" % dict(rule=_q(c["rule"]), rulec=" ".join(str(c["rule"]).split()), n=c["count"], pkg=_pkg(sl))


def _rego_test(c, sl):
    return """package datamesh.guardrails.%(pkg)s_test

import data.datamesh.guardrails.%(pkg)s
import rego.v1

# 雛形のままでは何も拒否しない。条件を書いたら、違反する入力で拒否されるテストを足す (必須)。
test_valid_input_is_not_denied if {
	count(%(pkg)s.deny) == 0 with input as {}
}

# TODO(人が決める): test_<違反の種類>_is_denied を、再発した実例から作る。
""" % dict(pkg=_pkg(sl))


def _doc(c, sl):
    tl = REPO_HINT.get(c["target"], c["target"])
    return """# ガードレール: %(rule)s

同じ指摘が %(n)d 回再発したため、Datamesh Console の昇格候補になった。

## 根拠

%(ev)s

## 人が決める点 (仮定で埋めていない)

- [ ] 何を違反 / 必須とするか (条件)
- [ ] 適用範囲: 全データプロダクト / ドメイン限定 / 機密区分の限定
- [ ] 違反したときの扱い: CI を落とす / 警告のみ
- [ ] 既存のデータプロダクトへの影響 (導入時点で違反しているものがないか)

## 反映先

%(tl)s
""" % dict(rule=c["rule"], n=c["count"], ev=_evidence(c), tl=tl)


def build(c):
    """c: dict(rule, target, count, window_days, products, domains, examples)。"""
    sl = slug(c["rule"])
    d = DIR.get(c["target"], "guardrails")
    files = [dict(path="docs/guardrails/%s.md" % sl, content=_doc(c, sl))]
    if c["target"] == "ci_policy":
        files += [dict(path="%s/%s.rego" % (d, sl.replace("-", "_")), content=_rego(c, sl)),
                  dict(path="%s/%s_test.rego" % (d, sl.replace("-", "_")), content=_rego_test(c, sl))]
    title = "guardrail: %s の再発を防ぐルールを追加する (下書き)" % c["rule"]
    body = """## 概要
Datamesh Console のガードレール昇格候補 (承認済み) からの下書き PR。`%(rule)s` が %(n)d 回再発した。

## 根拠
%(ev)s

## レビューしてほしい点
- ルールの条件は雛形のまま (何も拒否しない)。条件とテストを人が書くまで、マージしない。
- 詳細は `docs/guardrails/%(sl)s.md` の「人が決める点」。

## 注意
- この PR は下書き (Draft) で作る。ポリシーは、レビューとマージ後に有効になる。
""" % dict(rule=c["rule"], n=c["count"], ev=_evidence(c), sl=sl)
    return dict(target=c["target"], repo_hint=REPO_HINT.get(c["target"], ""), branch="guardrail/%s" % sl, title=title, body=body, draft=True, files=files)
