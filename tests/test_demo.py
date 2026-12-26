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
    with pytest.raises(ValueError):
        demo.start("factory-dc", "host", Kube())
    s = demo.status(3)
    ops = {o["label"]: o["available"] for o in s["ops"]}
    assert ops["クラウドと DC の回線を切る"] and ops["qdca10 を止める"] and not ops["パケットロスを入れる"]
    assert [c["value"] for c in s["counters"]] == [3, None, None, None, None]
    assert demo.measure(3) is None                      # 送り先がなければ測らない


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


@pytest.fixture
def sync(monkeypatch):
    monkeypatch.setattr(demo, "spawn", lambda f: f())
    monkeypatch.setattr(demo, "sleep", lambda s: None)
    monkeypatch.setenv("DEMO_ORDER_URL", "http://web.invalid/order")


def test_experiment_measures_three_phases_and_falsifies(sync, monkeypatch):
    kube = Scale(1)

    def post(body):
        assert body["qdca10Items"][0]["name"] == "テスト"
        if kube.replicas == 0:
            raise OSError("down")

    monkeypatch.setattr(demo, "post_order", post)
    demo.start("stop-counter", "host", kube)
    assert demo.status(0)["experiments"][0]["verdict"] == "未判定"      # 戻すまで
    with pytest.raises(ValueError):
        demo.start("burst", "host", kube)                              # 実行中は次を受け付けない
    demo.restore("stop-counter", kube)
    exp = demo.status(0)["experiments"][0]
    assert [exp["phases"][k]["errorRate"] for k in ("before", "during", "after")] == [0, 100, 0]
    assert exp["verdict"] == "反証" and exp["phases"]["during"]["p95"] is None
    demo.set_note(exp["id"], "台数を 2 にする", "host")
    assert demo.status(0)["experiments"][0]["note"] == "台数を 2 にする"


def test_random_stops_one_app_and_load_holds(sync, monkeypatch):
    monkeypatch.setattr(demo, "post_order", lambda body: None)
    monkeypatch.setattr(demo.random, "choice", lambda items: "stop-counter")
    kube = Scale(1)
    demo.start("random", "host", kube)
    demo.restore("stop-counter", kube)
    assert demo.status(0)["experiments"][0]["verdict"] == "仮説どおり"
    demo.start("burst", "host", kube)
    exp = demo.status(0)["experiments"][0]
    assert exp["phases"]["during"]["sent"] == demo.BURST_COUNT and exp["verdict"] == "仮説どおり"
    assert demo.status(0)["busy"] is False


def test_failed_cut_is_recorded_and_releases_the_lock(sync, monkeypatch):
    monkeypatch.setattr(demo, "post_order", lambda body: None)

    def broken(s, method, name, body=None):
        raise OSError("boom")

    demo.start("stop-counter", "host", broken)
    s = demo.status(0)
    assert "実行できません" in s["experiments"][0]["error"] and not s["busy"] and s["active"] == {}
