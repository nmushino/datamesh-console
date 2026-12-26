"""ログイン必須 (LOGIN_REQUIRED): 管理者は全部、利用者は 3 画面に要る API だけ、未ログインは 401。"""
import json, os, sys, threading, urllib.request, urllib.error
from http.server import ThreadingHTTPServer

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))
import app as A


@pytest.fixture()
def srv(monkeypatch):
    monkeypatch.setenv("LOGIN_REQUIRED", "true")
    monkeypatch.setenv("APPROVER_ROLES", "admin")
    monkeypatch.setattr(A, "APPS_TOKEN", "svc-token")
    claims = {}
    monkeypatch.setattr(A.H, "_verified_claims", lambda self: claims.get("c") if self.headers.get("Authorization") else None)
    s = ThreadingHTTPServer(("127.0.0.1", 0), A.H)
    threading.Thread(target=s.serve_forever, daemon=True).start()
    yield s.server_address[1], claims
    s.shutdown()


def call(port, path, method="GET", headers=None, body=None):
    h = {"X-Forwarded-For": "203.0.113.9"}      # Route を通った呼び出し
    h.update(headers or {})
    req = urllib.request.Request("http://127.0.0.1:%d%s" % (port, path), data=body, headers=h, method=method)
    try:
        with urllib.request.urlopen(req) as r: return r.status, r.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()


ADMIN = {"preferred_username": "alice", "realm_access": {"roles": ["admin"]}}
USER = {"preferred_username": "bob", "realm_access": {"roles": ["default-roles-ai-agent"]}}
BEARER = {"Authorization": "Bearer x"}


def test_anonymous_api_is_401_but_pages_and_health_are_public(srv):
    port, _ = srv
    assert call(port, "/api/catalog")[0] == 401
    assert call(port, "/api/proposals")[0] == 401
    assert call(port, "/healthz")[0] == 200
    assert call(port, "/console")[0] == 200
    assert call(port, "/api/auth-config")[0] == 200


def test_user_gets_only_the_three_screens_apis(srv):
    port, claims = srv; claims["c"] = USER
    for ok in ("/api/catalog", "/api/status", "/api/openmetadata", "/api/access-requests", "/api/me"):
        assert call(port, ok, headers=BEARER)[0] == 200, ok
    for ng in ("/api/proposals", "/api/kpi", "/api/connections", "/api/flink", "/api/trino", "/api/settings", "/api/blocked", "/api/feedback"):
        assert call(port, ng, headers=BEARER)[0] == 403, ng
    assert json.loads(call(port, "/api/me", headers=BEARER)[1]) == {"name": "bob", "admin": False, "required": True}


def test_user_cannot_decide_or_write(srv):
    port, claims = srv; claims["c"] = USER
    assert call(port, "/api/access-requests/0123456789ab/approve", "POST", BEARER, b"{}")[0] == 403
    assert call(port, "/api/proposals/x/approve", "POST", BEARER, b"{}")[0] == 403
    assert call(port, "/api/settings", "POST", BEARER, b"{}")[0] == 403
    assert call(port, "/api/analyze", "POST", BEARER, b"{}")[0] == 403


def test_user_can_create_an_access_request(srv):
    port, claims = srv; claims["c"] = USER
    st, _ = call(port, "/api/access-requests", "POST", dict(BEARER, **{"Content-Type": "application/json"}), b"{}")
    assert st == 400        # 通った (中身が足りないので、検査で 400)。403 ではない


def test_admin_can_use_everything(srv):
    port, claims = srv; claims["c"] = ADMIN
    for ok in ("/api/proposals", "/api/kpi", "/api/settings", "/api/catalog"):
        assert call(port, ok, headers=BEARER)[0] == 200, ok
    assert json.loads(call(port, "/api/me", headers=BEARER)[1])["admin"] is True


def test_service_token_and_internal_calls_still_work(srv):
    port, _ = srv
    assert call(port, "/api/topic-onboarding", "POST", {"Content-Type": "application/json"}, b"{}")[0] == 400   # Developer Hub のテンプレート: 通る (中身が足りないので 400)
    assert call(port, "/api/proposals", headers={"X-Console-Token": "svc-token"})[0] == 200
    assert call(port, "/api/catalog", headers={"X-Forwarded-For": ""})[0] == 200      # Route を通らない (クラスタ内)


def test_not_required_means_open_and_admin(monkeypatch):
    monkeypatch.setenv("LOGIN_REQUIRED", "false")
    s = ThreadingHTTPServer(("127.0.0.1", 0), A.H)
    threading.Thread(target=s.serve_forever, daemon=True).start()
    try:
        port = s.server_address[1]
        assert call(port, "/api/proposals")[0] == 200
        assert json.loads(call(port, "/api/me")[1])["admin"] is True
    finally:
        s.shutdown()
