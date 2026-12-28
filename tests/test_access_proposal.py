"""利用申請 → 変更検知の提案 → 管理者の承認 → 地図に載る、までの流れ。"""
import json, os, sys, tempfile, threading, urllib.request, importlib

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))


def _server(tmp):
    os.environ.update(MOCK="1", SAMPLE_CATALOG="1", APPS_FILE=os.path.join(tmp, "apps.json"), ACCESS_FILE=os.path.join(tmp, "acc.json"),
                      WATCH_FILE=os.path.join(tmp, "watch.json"), AUTH_ENFORCE="false")
    for k in ("OIDC_ISSUER",): os.environ.pop(k, None)
    import app, watch
    watch.WATCH_FILE = os.environ["WATCH_FILE"]
    from http.server import ThreadingHTTPServer
    srv = ThreadingHTTPServer(("127.0.0.1", 0), app.H)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv, app


def _req(srv, method, path, body=None):
    r = urllib.request.Request("http://127.0.0.1:%d%s" % (srv.server_port, path), method=method,
                               data=json.dumps(body).encode() if body is not None else None, headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(r) as f: return f.status, json.loads(f.read() or b"{}")
    except urllib.error.HTTPError as e: return e.code, json.loads(e.read() or b"{}")


def test_access_request_becomes_proposal_and_approval_registers_consumer():
    with tempfile.TemporaryDirectory() as tmp:
        srv, app = _server(tmp)
        try:
            cat = _req(srv, "GET", "/api/catalog")[1]
            pid, dom = cat["products"][0]["id"], cat["domains"][0]["id"]
            st, r = _req(srv, "POST", "/api/access-requests", dict(product=pid, applicant="hq-dash", team=dom, purpose="売上の確認"))
            assert st == 200, r
            ps = [p for p in _req(srv, "GET", "/api/proposals")[1]["proposals"] if p["kind"] == "access_request"]
            assert len(ps) == 1 and ps[0]["status"] == "open" and ps[0]["action"]["type"] == "access_decide"
            st, r2 = _req(srv, "POST", "/api/proposals/%s/approve" % ps[0]["id"], {})
            assert st == 200, r2
            acc = _req(srv, "GET", "/api/access-requests")[1]["requests"]
            assert acc[0]["status"] == "approved"
            apps = _req(srv, "GET", "/api/catalog")[1].get("apps") or []
            assert any(a["id"] == "use-" + r["request"]["id"] for a in apps)
        finally:
            srv.shutdown()


def test_reject_proposal_rejects_request():
    with tempfile.TemporaryDirectory() as tmp:
        srv, app = _server(tmp)
        try:
            cat = _req(srv, "GET", "/api/catalog")[1]
            st, r = _req(srv, "POST", "/api/access-requests", dict(product=cat["products"][0]["id"], applicant="x-team", team=cat["domains"][0]["id"], purpose="確認"))
            p = [p for p in _req(srv, "GET", "/api/proposals")[1]["proposals"] if p["kind"] == "access_request"][0]
            st, _ = _req(srv, "POST", "/api/proposals/%s/reject" % p["id"], {"reason": "目的が不明"})
            assert st == 200
            assert _req(srv, "GET", "/api/access-requests")[1]["requests"][0]["status"] == "rejected"
        finally:
            srv.shutdown()
