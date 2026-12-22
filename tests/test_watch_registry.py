import os, sys

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))
import watch as W


@pytest.fixture(autouse=True)
def _store(tmp_path, monkeypatch):
    monkeypatch.setattr(W, "WATCH_FILE", str(tmp_path / "w.json"))
    monkeypatch.setattr(W, "enrich_schema_changes", lambda registry_of: None)


def kinds(): return sorted((p["kind"], p["key"].split("@")[0]) for p in W.list_proposals())


def test_first_snapshot_is_baseline_then_changes_make_proposals():
    assert W.ingest_registry("A", {"orders-in-value": "t1"}, lambda s: "") == 1
    assert kinds() == []                                         # 最初は基準にするだけ
    W.ingest_registry("A", {"orders-in-value": "t2", "new-value": "t1"}, lambda s: "")
    assert kinds() == [("schema_added", "new-value"), ("schema_changed", "orders-in-value")]


def test_same_change_from_two_producers_is_one_proposal():
    W.ingest_registry("B", {"x": "1"}, lambda s: "")
    W.ingest_registry("B", {"x": "2"}, lambda s: "")
    W.ingest_registry("B", {"x": "2"}, lambda s: "")             # watcher と Console の巡回が続けて同じ状態を送っても増えない
    assert [k for k in kinds() if k[0] == "schema_changed"] == [("schema_changed", "x")]


def test_invalid_input_is_rejected():
    for site, arts in (("Z", {}), ("A", [1]), ("A", None), ("A", {str(i): "x" for i in range(5001)})):
        with pytest.raises(ValueError): W.ingest_registry(site, arts, lambda s: "")


def test_odd_values_are_dropped_and_long_ids_are_cut():
    W.ingest_registry("C", {"ok": "1", "bad": {"nested": 1}, "n" * 500: "1"}, lambda s: "")
    snap = W._load()["snapshot"]["registry"]["C"]
    assert "bad" not in snap and "ok" in snap and all(len(k) <= 200 for k in snap)
