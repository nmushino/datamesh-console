import os, sys, tempfile

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))
import watch as W


@pytest.fixture(autouse=True)
def _state(tmp_path, monkeypatch):
    monkeypatch.setattr(W, "WATCH_FILE", str(tmp_path / "watch.json"))


def test_candidate_is_open_and_register_app_only_on_approval():
    p = W.ingest_app_candidate({"app": "reward", "consumes": ["dataproduct-order-events"], "repoUrl": "https://github.com/o/quarkusdroneshop-reward"})
    assert p["status"] == "open" and p["kind"] == "app_candidate"
    assert p["action"]["type"] == "register_app" and p["action"]["app"]["id"] == "reward"
    assert p["action"]["app"]["consumes"] == ["dataproduct-order-events"]


def test_same_app_is_not_duplicated():
    a = W.ingest_app_candidate({"app": "reward"})
    b = W.ingest_app_candidate({"app": "reward", "site": "B"})
    assert a["id"] == b["id"]
    assert len([x for x in W._load()["proposals"] if x["kind"] == "app_candidate"]) == 1


def test_existing_route_proposal_is_reused():
    st = {"snapshot": {}, "proposals": []}
    W.diff_k8s(st, "B", {"routes": [], "deployments": []}, [])
    W.diff_k8s(st, "B", {"routes": [{"name": "reward", "host": "reward.example.com", "svc": "reward"}], "deployments": []}, [])
    W._save(st)
    p = W.ingest_app_candidate({"app": "reward"})
    assert p["site"] == "B"


@pytest.mark.parametrize("bad", [{"app": "Reward"}, {"app": "a_b"}, {"app": ""}, {"app": "x" * 64}, {"app": "ok", "site": "Z"}, []])
def test_invalid_input_is_rejected(bad):
    with pytest.raises(ValueError):
        W.ingest_app_candidate(bad)


def test_open_candidate_is_resolved_once_app_is_on_the_map():
    st = {"snapshot": {}, "proposals": []}
    W.diff_k8s(st, "B", {"routes": [], "deployments": []}, [])
    W.diff_k8s(st, "B", {"routes": [{"name": "production-control", "host": "pc.example.com", "svc": "pc"}], "deployments": []}, [])
    p = next(x for x in st["proposals"] if x["kind"] == "app_candidate")
    assert p["status"] == "open"
    W.diff_k8s(st, "B", {"routes": [{"name": "production-control", "host": "pc.example.com", "svc": "pc"}], "deployments": []}, [{"id": "production-control"}])
    assert p["status"] == "resolved"
