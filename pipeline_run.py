"""Topic オンボーディングの依頼の検査 (Tekton Pipeline validate-dataproduct-onboarding) の、起動と、結果の取り込み。

流れ: Developer Hub がブランチ dataproduct/<名前> にコミットする → Console に sha を伝える (start) → Pipeline が動く
      → 結果 (report) を、提案に取り込む (refresh) → 人が、承認の画面で、検査の結果を見て判断する。
- Console は、データプロダクトのリポジトリには書かない。起動するのは、検査 (読み取りだけの Pipeline) だけ。
- 起動できるのは、未処理 (open) の依頼だけ。1 件の依頼につき、同時に 1 回・合計 MAX_RUNS 回まで (連打で、実行が増えないように)。
- 成功した実行は、取り込んだら消す (volumeClaimTemplate の PVC が、残らないように。結果は、提案に残る)。失敗した実行は、ログを見るために残し、同じ依頼の次の起動で消す。
- 検査したコミットと、Developer Hub が伝えたコミットが違えば、そう表示する (検査したものと、承認するものを、そろえるため)。
"""
import json
import os
import re
import ssl
import time
import urllib.error
import urllib.request

import watch

NS = os.environ.get("ONBOARD_PIPELINE_NS", "quarkusdroneshop-cicd")
PIPELINE = os.environ.get("ONBOARD_PIPELINE", "validate-dataproduct-onboarding")
MAX_RUNS = 5
TIMEOUT_MS = 30 * 60 * 1000
SHA_RE = re.compile(r"^[0-9a-f]{40}$")
_SA = "/var/run/secrets/kubernetes.io/serviceaccount/"


def enabled():
    return bool(os.environ.get("KUBERNETES_SERVICE_HOST")) and os.path.exists(_SA + "token")


def _api(method, path, body=None):
    """Kubernetes API。(HTTP の状態, JSON) を返す。"""
    tok = open(_SA + "token").read().strip()
    ctx = ssl.create_default_context(cafile=_SA + "ca.crt")
    url = "https://%s:%s%s" % (os.environ["KUBERNETES_SERVICE_HOST"], os.environ.get("KUBERNETES_SERVICE_PORT", "443"), path)
    req = urllib.request.Request(url, method=method, data=json.dumps(body).encode() if body is not None else None,
                                 headers={"Authorization": "Bearer " + tok, "Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=15, context=ctx) as r:
            return r.status, json.loads(r.read() or b"{}")
    except urllib.error.HTTPError as e:
        try: return e.code, json.loads(e.read() or b"{}")
        except Exception: return e.code, {}


def _runs_path(name=""):
    return "/apis/tekton.dev/v1/namespaces/%s/pipelineruns%s" % (NS, "/" + name if name else "")


def build_run(r, sha, registry_url, pid):
    """PipelineRun の本体。パラメーターは、依頼 (Console が検証済みの値) から作る。ブランチは、名前から決まる。"""
    return {
        "apiVersion": "tekton.dev/v1", "kind": "PipelineRun",
        "metadata": {"generateName": "dpo-%s-" % r["name"][:40].rstrip("-"),
                     "labels": {"app.kubernetes.io/part-of": "datamesh-console", "datamesh-console/proposal": pid},
                     "annotations": {"datamesh-console/expected-commit": sha}},
        "spec": {"pipelineRef": {"name": PIPELINE},
                 "params": [{"name": "BRANCH", "value": "dataproduct/%s" % r["name"]}, {"name": "NAME", "value": r["name"]},
                            {"name": "SITE", "value": r["site"]}, {"name": "SOURCE_TOPIC", "value": r["source_topic"]},
                            {"name": "COMPAT", "value": r["compatibility_mode"]}, {"name": "REGISTRY_URL", "value": registry_url or ""}],
                 "workspaces": [{"name": "shared-workspace", "volumeClaimTemplate": {"spec": {
                     "accessModes": ["ReadWriteOnce"], "resources": {"requests": {"storage": "1Gi"}}}}}]},
    }


def start(pid, sha, registry_of=lambda site: ""):
    """コミットの後に呼ぶ。検査を起動して、提案に記録する。失敗は ValueError (呼び出し側が、そのまま返す)。"""
    if not SHA_RE.match(str(sha or "")):
        raise ValueError("sha が 40 桁の 16 進数ではありません")
    if not enabled():
        raise ValueError("この Console は、クラスタの外で動いているため、検査を起動できません")
    with watch._LOCK:
        st = watch._load()
        p = next((x for x in st["proposals"] if x["id"] == pid and x["kind"] == "topic_onboarding"), None)
        if not p: raise ValueError("依頼が見つかりません")
        if p["status"] != "open": raise ValueError("この依頼は、すでに処理済みです")
        pl = p.get("pipeline") or {}
        if pl.get("status") == "running": raise ValueError("検査は、実行中です")
        if pl.get("runs", 0) >= MAX_RUNS: raise ValueError("検査の実行回数が、上限 (%d 回) に達しました。依頼を出し直してください" % MAX_RUNS)
        r = dict(p["event"])
        n = pl.get("runs", 0) + 1
    if pl.get("run") and pl.get("status") in ("error", "stale"):
        _api("DELETE", _runs_path(pl["run"]))                        # 前の失敗した実行 (ログ確認用に残してあったもの) を片付ける
    code, res = _api("POST", _runs_path(), build_run(r, sha, registry_of(r["site"]), pid))
    if code not in (200, 201):
        raise ValueError("検査を起動できませんでした (HTTP %s)" % code)
    with watch._LOCK:
        st = watch._load()
        p = next(x for x in st["proposals"] if x["id"] == pid)
        p["pipeline"] = dict(status="running", run=res["metadata"]["name"], expected=sha, started=watch._now(), runs=n)
        st["updated"] = watch._now()
        watch._save(st)
    return p["pipeline"]


def W_get(pid):
    return watch.get(pid)


def _results(run):
    out = {}
    for x in (run.get("status") or {}).get("results") or []:
        out[x.get("name")] = x.get("value")
    return out


def _finish(p, **kw):
    pl = p["pipeline"]
    pl.update(status=kw.pop("status"), finished=watch._now(), **kw)


def refresh():
    """実行中の検査の結果を、提案に取り込む。変わった件数を返す。"""
    if not enabled(): return 0
    with watch._LOCK:
        running = [(p["id"], p["pipeline"]["run"]) for p in watch._load()["proposals"]
                   if p["kind"] == "topic_onboarding" and (p.get("pipeline") or {}).get("status") == "running"]
    changed = 0
    for pid, run in running:
        code, doc = _api("GET", _runs_path(run))
        cond = next((c for c in (doc.get("status") or {}).get("conditions") or [] if c.get("type") == "Succeeded"), {}) if code == 200 else {}
        with watch._LOCK:
            st = watch._load()
            p = next((x for x in st["proposals"] if x["id"] == pid), None)
            if not p or (p.get("pipeline") or {}).get("run") != run: continue
            if code == 404:
                _finish(p, status="error", message="PipelineRun が見つかりません")
            elif code != 200:
                continue                                              # 一時的な失敗。次の回に、もう一度
            elif cond.get("status") == "True":
                res = _results(doc)
                try: rep = json.loads(res.get("report") or "")
                except Exception: rep = None
                if rep is None: _finish(p, status="error", message="検査の結果 (report) を読めません")
                else:
                    sha = res.get("commit") or ""
                    _finish(p, status="done", ok=bool(rep.get("ok")), commit=sha, report=rep,
                            commit_matches=(sha == p["pipeline"].get("expected")))
            elif cond.get("status") == "False":
                _finish(p, status="error", message=("検査が失敗しました: %s" % (cond.get("message") or cond.get("reason") or ""))[:240])
            elif watch._now() - p["pipeline"].get("started", 0) > TIMEOUT_MS:
                _finish(p, status="error", message="検査が、30 分たっても終わりません")
            else:
                continue
            st["updated"] = watch._now()
            watch._save(st)
            changed += 1
        if (W_get(pid) or {}).get("pipeline", {}).get("status") == "done":
            _api("DELETE", _runs_path(run))                          # 成功した実行は消す (PVC を残さない。結果は、提案に取り込み済み)
        # 失敗した実行は、ログを見られるように残す。同じ依頼で次に起動するときに、消す
    return changed
