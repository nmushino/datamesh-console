import os, sys

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))
import access


@pytest.fixture(autouse=True)
def store(tmp_path, monkeypatch):
    monkeypatch.setenv("ACCESS_FILE", str(tmp_path / "access.json"))


def body(**kw):
    return dict(dict(product="order-events", applicant="分析チーム", team="sales", purpose="集計"), **kw)


def create(**kw):
    return access.create(body(**kw), {"order-events"}, {"sales"})


def test_create_validates_and_rejects_duplicates():
    assert create()["status"] == "pending"
    for bad in (dict(product="nope"), dict(applicant=" "), dict(team="x"), dict(purpose=""), dict()):
        with pytest.raises(ValueError):
            create(**bad)


def test_approve_registers_consumer_and_cannot_repeat():
    r = create()
    seen = []
    assert access.decide(r["id"], True, "", "owner", seen.append)["status"] == "approved"
    app = access.consumer_app(seen[0], dict(outputs=["dataproduct-order-events"]))
    assert app["id"] == "use-" + r["id"] and app["consumes"] == ["dataproduct-order-events"]
    with pytest.raises(KeyError):
        access.decide(r["id"], True, "", "owner")


def test_reject_needs_reason_and_allows_new_request():
    r = create()
    with pytest.raises(ValueError):
        access.decide(r["id"], False, "", "owner")
    assert access.decide(r["id"], False, "目的が不明", "owner")["status"] == "rejected"
    assert create()["status"] == "pending"


def test_failed_registration_keeps_request_pending():
    r = create()

    def boom(_):
        raise ValueError("登録できません")

    with pytest.raises(ValueError):
        access.decide(r["id"], True, "", "owner", boom)
    assert access.list_requests()[0]["status"] == "pending"
