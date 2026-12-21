import json, os, sys

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))
import app as A


@pytest.fixture(autouse=True)
def _apps(tmp_path, monkeypatch):
    f = tmp_path / "extra-apps.json"
    monkeypatch.setattr(A, "APPS_FILE", str(f))
    A.save_extra_apps([A.validate_app({"id": "reward", "name": "Reward", "type": "consumer", "domain": "homeoffice",
                                       "consumes": ["dataproduct-assembly-order-work"]})])


def test_domain_and_team_follow_together():
    a = A.set_app_domain("reward", "sales")
    assert a["domain"] == "sales" and a["team"] == "sales"
    assert A.load_extra_apps()[0]["domain"] == "sales"


def test_other_fields_are_kept():
    A.set_app_domain("reward", "sales")
    a = A.load_extra_apps()[0]
    assert a["consumes"] == ["dataproduct-assembly-order-work"] and a["name"] == "Reward" and a["added"] is True


def test_unknown_domain_is_rejected_and_nothing_changes():
    with pytest.raises(ValueError):
        A.set_app_domain("reward", "nope")
    assert A.load_extra_apps()[0]["domain"] == "homeoffice"


def test_builtin_app_cannot_be_changed():
    with pytest.raises(ValueError):
        A.set_app_domain("web", "fulfillment")


def test_unregistered_app_is_not_found():
    with pytest.raises(LookupError):
        A.set_app_domain("nothing", "sales")


def test_approval_domain_is_validated_like_register():
    # 承認の処理と同じ組み立て (domain を上書き → validate_app)
    app_in = {"id": "reward", "name": "Reward", "domain": "homeoffice", "consumes": []}
    app_in["domain"] = "sales"; app_in["team"] = app_in["domain"]
    assert A.validate_app(app_in)["domain"] == "sales"
    app_in["domain"] = "nope"
    with pytest.raises(ValueError):
        A.validate_app(app_in)


# ---- PATCH /api/apps/<id> を、実際の HTTP で通す ----
import http.client, threading
from http.server import ThreadingHTTPServer


@pytest.fixture
def server(monkeypatch):
    monkeypatch.setattr(A, "APPS_TOKEN", "t0ken")
    monkeypatch.setenv("AUTH_ENFORCE", "true")
    srv = ThreadingHTTPServer(("127.0.0.1", 0), A.H)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    yield srv.server_address[1]
    srv.shutdown()


def _patch(port, path, body, token="t0ken"):
    c = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
    h = {"Content-Type": "application/json"}
    if token: h["X-Console-Token"] = token
    c.request("PATCH", path, json.dumps(body), h)
    r = c.getresponse(); return r.status, json.loads(r.read() or b"{}")


def test_patch_changes_domain(server):
    st, b = _patch(server, "/api/apps/reward", {"domain": "sales"})
    assert st == 200 and b["app"]["domain"] == "sales"


def test_patch_without_login_is_rejected(server):
    st, _ = _patch(server, "/api/apps/reward", {"domain": "sales"}, token=None)
    assert st == 401 and A.load_extra_apps()[0]["domain"] == "homeoffice"


def test_patch_errors(server):
    assert _patch(server, "/api/apps/reward", {"domain": "nope"})[0] == 400
    assert _patch(server, "/api/apps/web", {"domain": "sales"})[0] == 400
    assert _patch(server, "/api/apps/nothing", {"domain": "sales"})[0] == 404
