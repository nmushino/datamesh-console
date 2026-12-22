import os, sys

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))
import watch as W


@pytest.fixture(autouse=True)
def _store(tmp_path, monkeypatch):
    monkeypatch.setattr(W, "WATCH_FILE", str(tmp_path / "w.json"))


def stale(): return [(p["site"], p["key"], p["status"]) for p in W.list_proposals() if p["kind"] == "watcher_stale"]


def test_nothing_received_yet_is_not_flagged():
    W.check_sense(now=10**13)
    assert stale() == []


def test_ingest_records_time_and_late_stream_becomes_a_proposal_then_resolves():
    W.ingest_topics("A", ["x"])
    W.ingest_registry("A", {"a": "1"}, lambda s: "")
    t = W._load()["sense"]["A"]["topics"]
    W.check_sense(now=t + 200_000)
    assert stale() == []                                       # 300 秒以内は警告しない
    W.check_sense(now=t + 400_000)
    assert sorted(stale()) == [("A", "registry", "open"), ("A", "topics", "open")]
    assert "分" in [p for p in W.list_proposals() if p["kind"] == "watcher_stale"][0]["detail"]
    W.ingest_topics("A", ["x"])                                # 届いたら、その種類だけ解消する
    st = W._load(); st["sense"]["A"]["registry"] = st["sense"]["A"]["topics"] - 400_000; W._save(st)      # スキーマは届かないまま
    W.check_sense(now=st["sense"]["A"]["topics"] + 1000)
    assert ("A", "topics", "resolved") in stale() and ("A", "registry", "open") in stale()


def test_repeated_checks_do_not_duplicate_and_status_reports_age():
    W.ingest_topics("B", ["x"])
    t = W._load()["sense"]["B"]["topics"]
    for _ in range(3): W.check_sense(now=t + 900_000)
    assert len([p for p in W.list_proposals() if p["kind"] == "watcher_stale"]) == 1
    assert W.sense_status(now=t + 90_000) == {"B": {"topics": 90}}


def test_threshold_is_configurable(monkeypatch):
    W.ingest_topics("C", ["x"])
    t = W._load()["sense"]["C"]["topics"]
    monkeypatch.setenv("SENSE_STALE_SEC", "30")
    W.check_sense(now=t + 60_000)
    assert stale() == [("C", "topics", "open")]


def test_heartbeat_stream_uses_its_own_limit_and_recovers():
    W.ingest_heartbeat("A", "trino_token")
    t = W._load()["sense"]["A"]["trino_token"]
    W.check_sense(now=t + 7 * 3600 * 1000)                      # 7 時間 (既定の 300 秒は超えるが、この種類は 8 時間まで待つ)
    assert stale() == []
    W.check_sense(now=t + 9 * 3600 * 1000)
    assert stale() == [("A", "trino_token", "open")]
    d = [p for p in W.list_proposals() if p["kind"] == "watcher_stale"][0]
    assert "trino-token-refresh" in d["detail"] and "OpenMetadata" in d["detail"] and "datamesh-watcher-sense" not in d["detail"]
    W.ingest_heartbeat("A", "trino_token")                      # 成功すれば解消する
    W.check_sense(now=W._load()["sense"]["A"]["trino_token"] + 1000)
    assert stale() == [("A", "trino_token", "resolved")]


def test_heartbeat_rejects_unknown_site_or_stream_and_never_alerts_before_first_success():
    for site, stream in (("Z", "trino_token"), ("A", "topics"), ("A", "x")):
        with pytest.raises(ValueError): W.ingest_heartbeat(site, stream)
    W.check_sense(now=10**13)
    assert stale() == []


def test_sense_streams_keep_the_300_second_limit_and_message():
    W.ingest_topics("A", ["x"])
    t = W._load()["sense"]["A"]["topics"]
    W.check_sense(now=t + 400_000)
    d = [p for p in W.list_proposals() if p["kind"] == "watcher_stale"][0]["detail"]
    assert "datamesh-watcher-sense" in d and "Kafka トピック" in d
