import os, sys

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))
import watch as W


@pytest.fixture(autouse=True)
def _store(tmp_path, monkeypatch):
    monkeypatch.setattr(W, "WATCH_FILE", str(tmp_path / "w.json"))


def kinds(): return sorted((p["kind"], p["key"]) for p in W.list_proposals())


def test_first_is_baseline_then_added_and_removed_make_proposals():
    assert W.ingest_topics("A", ["orders", "rewards"]) == 2
    assert kinds() == []
    W.ingest_topics("A", ["orders", "new-topic"])
    assert kinds() == [("topic_added", "new-topic"), ("topic_removed", "rewards")]


def test_internal_topics_are_hidden_and_repeat_does_not_duplicate():
    W.ingest_topics("B", ["x", "__consumer_offsets"])
    W.ingest_topics("B", ["x", "y", "__consumer_offsets", "mm2-offset-syncs.a.internal"])
    W.ingest_topics("B", ["x", "y", "__consumer_offsets", "mm2-offset-syncs.a.internal"])
    assert kinds() == [("topic_added", "y")]


def test_empty_or_invalid_is_rejected():
    for site, t in (("Z", ["a"]), ("A", []), ("A", None), ("A", "a"), ("A", ["t"] * 5001)):
        with pytest.raises(ValueError): W.ingest_topics(site, t)
    assert W._load()["snapshot"].get("kafka", {}).get("A") is None        # 拒否したときは、基準も変えない
