import os, sys

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))
import watch as W


@pytest.fixture(autouse=True)
def _store(tmp_path, monkeypatch):
    monkeypatch.setattr(W, "WATCH_FILE", str(tmp_path / "w.json"))


def test_display_only_keeps_display_data_without_diff_or_touch():
    W.ingest_k8s("A", {"routes": [{"name": "r", "host": "h"}], "deployments": [{"name": "d", "ready": 1, "desired": 1}]}, [])
    t = W._load()["sense"]["A"]["k8s"]
    W.ingest_k8s("A", {"postgres": [{"name": "db", "tables": [1, 2]}]}, [])          # routes・deployments なし = 表示専用
    st = W._load()
    assert st["postgres"]["A"]["items"][0]["name"] == "db"
    assert st["sense"]["A"]["k8s"] == t                                               # k8s の受信時刻は進まない
    assert not [p for p in st["proposals"] if p["kind"] in ("deployment_gone", "app_gone")]
    assert st["snapshot"]["k8s"]["A"]["routes"] and st["snapshot"]["k8s"]["A"]["deployments"]      # 空で上書きされない


def test_full_payload_still_diffs_and_touches():
    W.ingest_k8s("B", {"routes": [], "deployments": [{"name": "d", "ready": 0, "desired": 1}]}, [])
    assert W._load()["sense"]["B"]["k8s"]
