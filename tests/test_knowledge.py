import os, sys

sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))
import knowledge as K


def P(i, kind, key, status, title="", detail="", site="A", outcome=None, reason="", risk="", created=1000):
    p = dict(id=i, kind=kind, key=key, status=status, title=title, detail=detail, site=site, created=created)
    if outcome:
        p["decision"] = dict(outcome=outcome, reason=reason, risk=risk, at=created + 5, by="someone@example.com")
    return p


PAST = [
    P("a1", "schema_changed", "orders-in-value@1", "rejected", "スキーマが更新されました: orders-in-value", "互換性を確認してください", outcome="rejected", reason="既定値のない項目の追加は不可", created=1000),
    P("a2", "schema_changed", "orders-in-value@2", "approved", "スキーマが更新されました: orders-in-value", "互換性を確認してください", outcome="approved", reason="既定値を付けたので可", created=2000),
    P("a3", "topic_added", "web-updates", "approved", "Kafka トピックが追加されました: web-updates", "A サイトに追加", outcome="approved", reason="登録した", created=3000),
    P("a4", "gpu_stall", "x", "approved", "GPU", "d", outcome="approved"),
    P("o1", "schema_changed", "orders-in-value@3", "open", "スキーマが更新されました: orders-in-value", "互換性を確認してください", created=9000),
]


def test_similar_finds_same_target_and_flags_mixed_outcomes():
    s = K.similar(PAST[-1], PAST)
    assert [c["id"] for c in s["cases"]] == ["a2", "a1"] or [c["id"] for c in s["cases"]] == ["a1", "a2"]
    assert s["mixed"] is True and "同じ対象 (orders-in-value)" in s["cases"][0]["why"]
    assert all("by" not in c and "someone" not in str(c) for c in s["cases"])      # 判断した人は出さない


def test_unrelated_and_open_and_gpu_are_excluded():
    other = P("o2", "topic_removed", "zzz-unknown", "open", "別件", "まったく関係ない文面", site="C")
    assert K.similar(other, PAST)["cases"] == []
    s = K.similar(PAST[-1], PAST)
    assert "o1" not in [c["id"] for c in s["cases"]] and "a4" not in [c["id"] for c in s["cases"]]


def test_search_all_words_newest_first_and_kind_filter():
    r = K.search("orders-in 既定値", PAST)
    assert [c["id"] for c in r] == ["a2", "a1"]               # 理由の文面も対象
    assert [c["id"] for c in K.search("orders-in", PAST, kind="topic_added")] == []
    assert K.search("", PAST)[0]["id"] == "a3" and len(K.search("", PAST)) == 3     # 空なら新しい順に全件 (open と gpu_stall は除く)
    assert K.search("存在しない語", PAST) == []


def test_attach_only_open():
    ps = [dict(p) for p in PAST]
    K.attach(ps)
    assert "similar" in ps[-1] and all("similar" not in p for p in ps[:-1])
