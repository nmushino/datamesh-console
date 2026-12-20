import os, sys, tempfile

sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))
import watch as W


def _st():
    return {"snapshot": {}, "proposals": []}


def _k8s(*names):
    return {"routes": [{"name": n, "host": n + ".example.com", "svc": n} for n in names], "deployments": []}


def test_recreated_app_is_proposed_again_after_rejection():
    st = _st()
    W.diff_k8s(st, "B", _k8s("web"), [])                      # baseline
    W.diff_k8s(st, "B", _k8s("web", "reward"), [])            # 新しいアプリ → 提案
    p = next(x for x in st["proposals"] if x["kind"] == "app_candidate")
    p["status"] = "rejected"
    W.diff_k8s(st, "B", _k8s("web", "reward"), [])            # 同じ状態が続く → 再提案しない
    assert p["status"] == "rejected"
    W.diff_k8s(st, "B", _k8s("web"), [])                      # 削除
    assert p["status"] == "resolved"
    W.diff_k8s(st, "B", _k8s("web", "reward"), [])            # 作り直し → 再提案
    assert p["status"] == "open"


def test_empty_fetch_does_not_rearm_everything():
    st = _st()
    W.diff_k8s(st, "B", _k8s("web", "reward"), [])
    W.diff_k8s(st, "B", _k8s("web", "reward", "x"), [])
    for p in st["proposals"]:
        p["status"] = "rejected"
    W.diff_k8s(st, "B", _k8s(), [])                           # 取得の失敗 (空)
    assert all(p["status"] == "rejected" for p in st["proposals"])


def test_candidate_routes_are_not_detected_as_new_apps():
    st = _st()
    W.diff_k8s(st, "A", _k8s("web"), [])                                           # baseline
    W.diff_k8s(st, "A", _k8s("web", "counter-candidate", "web-candidate", "reward"), [])
    names = [p["key"] if "key" in p else p["id"] for p in st["proposals"] if p["kind"] == "app_candidate"]
    assert any("reward" in n for n in names)                                        # 通常の新アプリは、今までどおり検知する
    assert not any("candidate" in n for n in names)                                 # *-candidate は、検知しない
