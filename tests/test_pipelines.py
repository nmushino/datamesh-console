import os, sys

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))
import watch as W

H = 3600 * 1000
NOW = 10**13


@pytest.fixture(autouse=True)
def _store(tmp_path, monkeypatch):
    monkeypatch.setattr(W, "WATCH_FILE", str(tmp_path / "w.json"))
    W._PIPE_CHECKED[0] = 0


def pipe(name, status=None, enabled=True, deployed=True, age_h=48, typ="TestSuite"):
    d = {"fullyQualifiedName": name, "name": name, "pipelineType": typ, "enabled": enabled, "deployed": deployed, "updatedAt": NOW - age_h * H}
    if status is not None: d["pipelineStatuses"] = status
    return d


def stuck(): return sorted((p["key"], p["status"]) for p in W.list_proposals() if p["kind"] == "pipeline_stuck")


def test_never_ran_and_failed_are_problems_but_others_are_not():
    pl = [pipe("ok", {"pipelineState": "success"}), pipe("never"), pipe("bad", [{"pipelineState": "failed", "startDate": 5}]),
          pipe("new", age_h=1), pipe("off", enabled=False), pipe("undeployed", deployed=False), pipe("running", {"pipelineState": "running"})]
    pr = W.pipeline_problems(pl, NOW)
    assert sorted(pr) == ["bad", "never"]
    assert pr["never"][0] == "never_ran" and "一度も" in pr["never"][1] and "namespace openmetadata" in pr["never"][2]
    assert pr["bad"][0] == "failed"


def test_latest_run_decides_when_status_is_a_list():
    pl = [pipe("a", [{"pipelineState": "failed", "startDate": 1}, {"pipelineState": "success", "startDate": 9}]),
          pipe("b", [{"pipelineState": "success", "startDate": 1}, {"pipelineState": "failed", "startDate": 9}])]
    assert sorted(W.pipeline_problems(pl, NOW)) == ["b"]


def test_check_creates_proposals_once_resolves_when_fixed_and_throttles():
    W.check_pipelines(lambda: [pipe("never"), pipe("ok", {"pipelineState": "success"})], now=NOW)
    assert stuck() == [("never", "open")]
    W.check_pipelines(lambda: [pipe("never")], now=NOW + 10)                 # 5 分以内は、読まない
    assert W.check_pipelines(lambda: pytest.fail("読んではいけない"), now=NOW + 20) is False
    W.check_pipelines(lambda: [pipe("never"), pipe("ok", {"pipelineState": "success"})], now=NOW + 400_000)
    assert stuck() == [("never", "open")]                                    # 重複しない
    W.check_pipelines(lambda: [pipe("never", {"pipelineState": "success"})], now=NOW + 900_000)
    assert stuck() == [("never", "resolved")]                                # 動けば解消する


def test_unreadable_or_empty_list_changes_nothing():
    W.check_pipelines(lambda: [pipe("never")], now=NOW)
    W.check_pipelines(lambda: [], now=NOW + 400_000)                         # 読めなかった (空) → 全部が直ったと判断しない
    assert stuck() == [("never", "open")]


def test_recurrence_reopens_a_resolved_proposal():
    W.check_pipelines(lambda: [pipe("p")], now=NOW)
    W.check_pipelines(lambda: [pipe("p", {"pipelineState": "success"})], now=NOW + 400_000)
    W.check_pipelines(lambda: [pipe("p", [{"pipelineState": "failed", "startDate": 1}])], now=NOW + 800_000)
    assert stuck() == [("p", "open")]
