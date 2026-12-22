import os, sys, tempfile

sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))
import autoapprove as A


def P(i, rel="calculatedFrom", status="open", kind="glossary_relation"):
    return dict(id=i, kind=kind, status=status, action=dict(type="om_relation", relation=rel, from_term="G.a", to_term="G.b"))


ON = {"AUTO_APPROVE": "glossary_calculated_from"}


def go(new, source="flink-sql", env=ON, day=0, write=None, approve=None):
    log = dict(w=[], a=[])
    def w(p):
        if write: write(p)
        log["w"].append(p["id"])
    def a(p, r): log["a"].append((p["id"], r))
    res = A.run(new, source, w, approve or a, lambda: day, env)
    return res, log


def test_off_by_default():
    res, log = go([P("1")], env={})
    assert res["enabled"] is False and res["approved"] == [] and log["w"] == [] and log["a"] == []
    assert A.enabled({"AUTO_APPROVE": "other"}) is False and A.enabled(ON) is True


def test_only_calculated_from_from_sql():
    res, log = go([P("1"), P("2", rel="partOf"), P("3", rel="relatedTo"), P("4", status="rejected"), P("5", kind="topic_added")])
    assert res["approved"] == ["1"] and {i for i, _ in res["skipped"]} == {"2", "3", "4", "5"}
    res, log = go([P("1")], source="products.json")       # 総当たりの候補は、対象外
    assert res["approved"] == [] and log["w"] == []


def test_write_first_and_decider_is_auto():
    order = []
    res, log = go([P("1")], write=lambda p: order.append("w"), approve=lambda p, r: order.append(("a", r)))
    assert order[0] == "w" and order[1][0] == "a" and "自動承認" in order[1][1] and A.WHO == "auto"


def test_run_and_day_limits():
    new = [P(str(i)) for i in range(15)]
    res, _ = go(new)
    assert len(res["approved"]) == 10                                  # 1 回の上限 (既定 10)
    res, _ = go(new, day=28)
    assert len(res["approved"]) == 2                                   # 24 時間の上限 (既定 30) のこり 2 件
    res, _ = go(new, env=dict(ON, AUTO_APPROVE_MAX_RUN="3", AUTO_APPROVE_MAX_DAY="100"))
    assert len(res["approved"]) == 3
    res, _ = go(new, day=30)
    assert res["approved"] == []


def test_failure_stops_and_leaves_rest_open():
    def boom(p):
        if p["id"] == "2": raise ValueError("用語が見つかりません")
    res, log = go([P("1"), P("2"), P("3")], write=boom)
    assert res["approved"] == ["1"] and "2" in res["error"] and log["w"] == ["1"]     # 2 で止まる。3 は触らない
    assert [i for i, _ in res["skipped"]] == ["2"]


def test_count_and_ids_in_watch():
    import time, watch
    old = watch.WATCH_FILE
    watch.WATCH_FILE = os.path.join(tempfile.mkdtemp(), "watch.json")
    try:
        now = int(time.time() * 1000)
        watch._save({"snapshot": {}, "proposals": [
            dict(id="a", status="approved", decided=now, decision=dict(by="auto")),
            dict(id="b", status="approved", decided=now - 3 * 24 * 3600 * 1000, decision=dict(by="auto")),   # 24 時間より前
            dict(id="c", status="approved", decided=now, decision=dict(by="nmushino")),                       # 人の承認は数えない
            dict(id="d", status="open")]})
        assert watch.proposal_ids() == {"a", "b", "c", "d"}
        assert watch.count_decided_by("auto", now - 24 * 3600 * 1000) == 1
    finally:
        watch.WATCH_FILE = old
