import os, sys

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))
import layout as L


@pytest.fixture(autouse=True)
def _f(tmp_path, monkeypatch):
    monkeypatch.setattr(L, "LAYOUT_FILE", str(tmp_path / "map-layout.json"))


def test_save_merge_clear_and_reset():
    L.update({"mode": "lane", "nodes": {"p:order-events": [10, 20]}})
    L.update({"mode": "lane", "nodes": {"a:web": [30.04, 40]}, "centered": ["production"]})
    d = L.load()["lane"]
    assert d["nodes"] == {"p:order-events": [10.0, 20.0], "a:web": [30.0, 40.0]} and d["centered"] == ["production"]
    L.update({"mode": "lane", "clear_nodes": ["a:web"]})
    assert list(L.load()["lane"]["nodes"]) == ["p:order-events"]
    L.update({"mode": "block", "nodes": {"p:x": [1, 2]}})
    L.update({"mode": "lane", "reset": True})
    assert "lane" not in L.load() and "block" in L.load()


@pytest.mark.parametrize("bad", [
    {"mode": "x"}, {"mode": "lane", "nodes": {"bad id": [1, 2]}}, {"mode": "lane", "nodes": {"p:a": [1]}},
    {"mode": "lane", "nodes": {"p:a": [-1, 2]}}, {"mode": "lane", "nodes": {"p:a": ["1", 2]}}, {"mode": "lane", "nodes": {"p:a": [True, 2]}},
    {"mode": "lane", "centered": "production"}, {"mode": "lane", "centered": ["Bad Name"]}, [],
])
def test_invalid_input_is_rejected(bad):
    with pytest.raises(ValueError):
        L.update(bad)


def test_band_order_is_saved_and_validated():
    L.update({"mode": "lane", "order": ["production", "sales"]})
    assert L.load()["lane"]["order"] == ["production", "sales"]
    for bad in ("sales", ["sales", "sales"], ["Bad Name"]):
        with pytest.raises(ValueError):
            L.update({"mode": "lane", "order": bad})
