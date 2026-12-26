import os, sys

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))
import demo


@pytest.fixture(autouse=True)
def env(tmp_path, monkeypatch):
    monkeypatch.setenv("DEMO_FILE", str(tmp_path / "demo.json"))
    for s in "ABF":
        monkeypatch.delenv("DEMO_SITE_%s_API" % s, raising=False)
    for s in "AB":
        monkeypatch.setenv("DEMO_SITE_%s_API" % s, "https://%s.invalid" % s)
        monkeypatch.setenv("DEMO_SITE_%s_TOKEN" % s, "t")


class Kube:
    def __init__(self, fail=()):
        self.state, self.fail = {}, set(fail)

    def __call__(self, s, method, mm2, body=None):
        if method == "GET":
            return dict(spec=dict(mirrors=[dict(sourceConnector=dict(tasksMax=3))]))
        state = body["spec"]["mirrors"][0]["sourceConnector"]["state"]
        if (mm2, state) in self.fail:
            raise OSError("boom")
        assert body["spec"]["mirrors"][0]["sourceConnector"]["tasksMax"] == 3     # ほかの設定は残す
        self.state[mm2] = state


def test_cut_pauses_both_directions_and_restores_after_deadline():
    kube = Kube()
    demo.cut("cloud-dc", "host", kube, now=lambda: 1000)
    assert kube.state == {"mm2-from-backoffice": "paused", "mm2-from-dc": "paused"}
    with pytest.raises(ValueError):
        demo.cut("cloud-dc", "host", kube)
    demo.tick(kube, now=lambda: 1059)
    assert kube.state["mm2-from-dc"] == "paused"
    demo.tick(kube, now=lambda: 1061)
    assert set(kube.state.values()) == {"running"} and demo.status(0)["active"] == {}


def test_partial_failure_is_rolled_back():
    kube = Kube(fail=[("mm2-from-dc", "paused")])
    with pytest.raises(OSError):
        demo.cut("cloud-dc", "host", kube)
    assert set(kube.state.values()) == {"running"} and demo.status(0)["active"] == {}


def test_failed_restore_stays_active_until_it_succeeds():
    kube = Kube(fail=[("mm2-from-dc", "running")])
    demo.cut("cloud-dc", "host", kube, now=lambda: 0)
    demo.tick(kube)
    assert "戻せていません" in demo.status(0)["active"]["cloud-dc"]["error"]
    kube.fail.clear()
    demo.tick(kube)
    assert demo.status(0)["active"] == {}


def test_unconfigured_sites_and_counters():
    with pytest.raises(ValueError):
        demo.cut("factory-dc", "host", Kube())
    s = demo.status(3)
    ops = {o["id"]: o["available"] for o in s["ops"]}
    assert ops["cloud-dc"] and ops["stop-counter"] and ops["stop-qdca10"]
    assert not (ops["factory-dc"] or ops["burst"] or ops["stop-analytics"])
    assert [c["value"] for c in s["counters"]] == [3, None, None, None, None]


def test_burst_counts_successes_and_failures(monkeypatch):
    monkeypatch.setenv("DEMO_ORDER_URL", "http://web.invalid/order")
    calls = []

    def post(body):
        calls.append(body["id"])
        if len(calls) == 2:
            raise OSError("boom")

    assert demo.burst("host", post, count=3) == dict(sent=2, failed=1)
    assert len(set(calls)) == 3


class Scale:
    def __init__(self, replicas=2):
        self.replicas, self.calls = replicas, []

    def __call__(self, s, method, name, body=None):
        assert name == "scale:counter"
        if method == "GET":
            return dict(spec=dict(replicas=self.replicas))
        self.replicas = body["spec"]["replicas"]
        self.calls.append(self.replicas)


def test_stop_app_restores_the_previous_replicas():
    kube = Scale(2)
    demo.cut("stop-counter", "host", kube, now=lambda: 0)
    assert kube.replicas == 0
    demo.tick(kube)
    assert kube.calls == [0, 2] and demo.status(0)["active"] == {}


def test_stopped_app_is_not_recorded_with_zero_replicas():
    with pytest.raises(ValueError):
        demo.cut("stop-counter", "host", Scale(0))
    assert demo.status(0)["active"] == {}
