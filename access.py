"""データプロダクトの利用申請と承認 (F-12)。

申請 → 所有者 (承認の役割を持つ人) の承認 → 接続情報の受け取り、までの記録。
Kafka には認証がないので、承認は接続を制限しない。だれが何の目的で使うかを残し、
承認した利用者を地図と影響分析に載せるための手続きである。
"""
import json
import os
import threading
import time
import uuid

MAX_PENDING = 100
_LOCK = threading.Lock()


def _path():
    base = os.path.dirname(os.environ.get("APPS_FILE", "/tmp/extra-apps.json")) or "."
    return os.environ.get("ACCESS_FILE") or os.path.join(base, "access-requests.json")


def _load():
    try:
        with open(_path(), encoding="utf-8") as f:
            return json.load(f)
    except FileNotFoundError:
        return []


def _save(items):
    tmp = _path() + ".tmp"
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as f:
        json.dump(items, f, ensure_ascii=False, indent=1)
    os.replace(tmp, _path())


def list_requests(product=None):
    return sorted((r for r in _load() if not product or r["product"] == product),
                  key=lambda r: r["created"], reverse=True)


def create(body, product_ids, team_ids):
    """申請を作る。同じ利用者と製品の承認待ち・承認済みがあれば、作らない。"""
    if not isinstance(body, dict):
        raise ValueError("JSON オブジェクトが必要です")
    product = str(body.get("product") or "")
    applicant = str(body.get("applicant") or "").strip()
    team = str(body.get("team") or "")
    purpose = str(body.get("purpose") or "").strip()
    if product not in product_ids:
        raise ValueError("未知のデータプロダクトです")
    if not 1 <= len(applicant) <= 60:
        raise ValueError("利用者の名前を 60 文字以内で入力してください")
    if team not in team_ids:
        raise ValueError("所属のドメインを選んでください")
    if not 1 <= len(purpose) <= 500:
        raise ValueError("利用の目的を 500 文字以内で入力してください")
    with _LOCK:
        items = _load()
        if any(r["product"] == product and r["applicant"] == applicant and r["status"] != "rejected" for r in items):
            raise ValueError("同じ利用者の申請があります")
        if sum(r["status"] == "pending" for r in items) >= MAX_PENDING:
            raise ValueError("承認待ちが多すぎます")
        req = dict(id=uuid.uuid4().hex[:12], product=product, applicant=applicant, team=team, purpose=purpose,
                   status="pending", created=int(time.time() * 1000))
        _save(items + [req])
    return req


def decide(rid, approve, reason, who, on_approve=None):
    """承認か却下をする。却下には理由が要る。on_approve が失敗したら、承認しない。"""
    reason = str(reason or "").strip()[:500]
    if not approve and not reason:
        raise ValueError("却下の理由を入力してください")
    with _LOCK:
        items = _load()
        req = next((r for r in items if r["id"] == rid and r["status"] == "pending"), None)
        if req is None:
            raise KeyError("対象の申請がありません (処理済み)")
        if approve and on_approve:
            on_approve(req)
        req.update(status="approved" if approve else "rejected", reason=reason, decidedBy=who,
                   decided=int(time.time() * 1000))
        _save(items)
    return req


def consumer_app(req, product):
    """承認した利用者を、地図と影響分析に載せるアプリの形にする。"""
    return dict(id="use-" + req["id"], name=req["applicant"], type="consumer", domain=req["team"], team=req["team"],
                consumes=list(product["outputs"]))
